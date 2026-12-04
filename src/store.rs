//! Coordinator state: donors (browser memory), the page table and the read/write/repair paths.
//!
//! - Donors are dumb byte arrays. The coordinator owns their allocation (slot offsets).
//! - Every page write gets a fresh generation id. Shards of a generation are written once into fresh
//!   slots and never modified; the page table switches to the new generation only after >= k donors
//!   ACKed (commit), and the old slots are freed later (after any read that may still use them).
//! - Availability first: a write commits with k ACKs; missing shards are repaired in the background.
//!   Nothing is persisted, there are no checksums, and forward progress is not guaranteed.

use crate::codec::{self, PAGE};
use futures::stream::{FuturesUnordered, StreamExt};
use log::{info, warn};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};

pub const EIO: u32 = 5;
pub const ENOSPC: u32 = 28;

const CLASS: u32 = 256; // slot size granularity
const OP_READ: u8 = 1;
const OP_WRITE: u8 = 2;

pub struct Config {
    pub device_size: u64,
    /// How long a disconnected donor keeps its shards (it may reconnect with its memory intact).
    pub grace: Duration,
    pub op_timeout: Duration,
    /// Reads start with k+1 shards; the rest are asked after this delay (or as soon as one fails).
    pub hedge: Duration,
    /// After k ACKs, how long a write still waits for the other shards. Longer than the SCTP minimum
    /// retransmission timeout (1 s in webrtc-rs), so one lost packet does not leave the shard missing.
    pub write_grace: Duration,
    /// Writes leave this fraction of every donor free (repair may use it).
    pub reserve: f64,
    pub donor_inflight: usize,
    pub repair_pages_per_sec: u32,
}

// ---- donor link --------------------------------------------------------------------------------

/// One live donor peer. Frames: op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload.
/// `rel` is the reliable (unordered) DataChannel and carries writes. `lossy` (unordered, maxRetransmits 0)
/// carries reads: a lost request or reply is retried by the application after an adaptive timeout,
/// 4 × the smoothed reply time of first tries (Karn), clamped to `retry` (each try is a new id; late
/// replies are ignored). Adaptive, so queueing under congestion does not turn into a retry storm.
pub struct Link {
    rel: mpsc::Sender<Vec<u8>>,
    lossy: mpsc::Sender<Vec<u8>>,
    retry: Retry,
    srtt_us: AtomicU64,
    pending: Mutex<HashMap<u32, oneshot::Sender<Vec<u8>>>>,
    next: AtomicU32,
    permits: Semaphore,
}

#[derive(Clone, Copy)]
pub struct Retry {
    pub min: Duration,
    pub max: Duration,
}

impl Link {
    pub fn new(rel: mpsc::Sender<Vec<u8>>, lossy: mpsc::Sender<Vec<u8>>, retry: Retry, inflight: usize) -> Self {
        Link { rel, lossy, retry, srtt_us: AtomicU64::new(retry.max.as_micros() as u64 / 4), pending: Mutex::default(), next: AtomicU32::new(1), permits: Semaphore::new(inflight) }
    }

    /// Delivers a donor reply. Error replies just drop the waiter (the call fails).
    pub fn on_reply(&self, b: &[u8]) {
        if b.len() < 16 {
            return;
        }
        let id = u32::from_be_bytes(b[4..8].try_into().unwrap());
        if let Some(tx) = self.pending.lock().unwrap().remove(&id) {
            if b[1] == 0 {
                let _ = tx.send(b[16..].to_vec());
            }
        }
    }

    pub fn fail_all(&self) {
        self.pending.lock().unwrap().clear();
    }

    async fn call(&self, op: u8, off: u32, len: u32, payload: &[u8], t: Duration) -> Option<Vec<u8>> {
        let lossy = op == OP_READ;
        let tx = if lossy { &self.lossy } else { &self.rel };
        tokio::time::timeout(t, async {
            let _permit = self.permits.acquire().await.ok()?;
            for attempt in 0.. {
                let after = if lossy {
                    Duration::from_micros(4 * self.srtt_us.load(Relaxed)).clamp(self.retry.min, self.retry.max)
                } else {
                    t
                };
                let sent = Instant::now();
                if attempt > 0 {
                    RETRIES.fetch_add(1, Relaxed);
                }
                let id = self.next.fetch_add(1, Relaxed);
                let (otx, rx) = oneshot::channel();
                self.pending.lock().unwrap().insert(id, otx);
                let mut f = Vec::with_capacity(16 + payload.len());
                f.extend_from_slice(&[op, 0, 0, 0]);
                for v in [id, off, len] {
                    f.extend_from_slice(&v.to_be_bytes());
                }
                f.extend_from_slice(payload);
                let r = match tx.send(f).await {
                    Ok(()) => tokio::time::timeout(after, rx).await,
                    Err(_) => return None,
                };
                self.pending.lock().unwrap().remove(&id);
                match r {
                    Ok(Ok(b)) => {
                        if attempt == 0 {
                            let us = sent.elapsed().as_micros() as u64;
                            let old = self.srtt_us.load(Relaxed);
                            self.srtt_us.store(old - old / 8 + us / 8, Relaxed);
                        }
                        return Some(b);
                    }
                    Ok(Err(_)) => return None, // donor error reply or link failed
                    Err(_) => {}               // timed out: lost on the lossy channel, retry
                }
            }
            unreachable!()
        })
        .await
        .ok()
        .flatten()
    }
}

/// Read retries on lossy channels (all donors), shown in the status.
static RETRIES: AtomicU64 = AtomicU64::new(0);

// ---- allocation ------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub struct Slot {
    off: u32,
    size: u32,
}

/// Size-class allocator over one donor's array: free lists per 256-byte class plus a bump pointer.
struct Alloc {
    cap: u32,
    bump: u32,
    free: BTreeMap<u32, Vec<u32>>, // slot size -> offsets
    used: u64,
}

impl Alloc {
    fn alloc(&mut self, len: usize, limit: u64) -> Option<Slot> {
        let size = (len as u32).div_ceil(CLASS).max(1) * CLASS;
        if self.used + size as u64 > limit {
            return None;
        }
        let slot = if let Some(off) = self.free.get_mut(&size).and_then(|v| v.pop()) {
            Slot { off, size }
        } else if self.bump as u64 + size as u64 <= self.cap as u64 {
            self.bump += size;
            Slot { off: self.bump - size, size }
        } else {
            // take a bigger free slot whole (wastes the rest until it is freed)
            let (&s, v) = self.free.range_mut(size..).find(|(_, v)| !v.is_empty())?;
            Slot { off: v.pop()?, size: s }
        };
        self.used += slot.size as u64;
        Some(slot)
    }

    fn free(&mut self, s: Slot) {
        self.used -= s.size as u64;
        self.free.entry(s.size).or_default().push(s.off);
    }
}

struct Donor {
    token: String,
    label: String,
    cap: u64,
    link: Option<Arc<Link>>,
    down_since: Option<Instant>,
    alloc: Alloc,
    joined: Instant,
}

impl Donor {
    /// Writes keep `reserve` of the donor free; repair may use all of it.
    fn limit(&self, reserve: Option<f64>) -> u64 {
        (self.cap as f64 * (1.0 - reserve.unwrap_or(0.0))) as u64
    }
}

// ---- page table ------------------------------------------------------------------------------

#[derive(Clone)]
enum Body {
    Fill(u8),
    Coded { comp: bool, clen: u16, k: u8, m: u8, shards: Vec<Option<(u32, Slot)>> },
}

#[derive(Clone)]
struct Page {
    gn: u64,
    body: Body,
}

#[derive(Default)]
struct Inner {
    donors: BTreeMap<u32, Donor>,
    next_donor: u32,
    pages: HashMap<u64, Page>,
    /// Slots to free once no read can still be using them.
    deferred: VecDeque<(Instant, u32, Slot)>,
}

impl Inner {
    fn live(&self, id: u32) -> Option<Arc<Link>> {
        self.donors.get(&id)?.link.clone()
    }

    fn defer(&mut self, slots: impl IntoIterator<Item = (u32, Slot)>) {
        let now = Instant::now();
        self.deferred.extend(slots.into_iter().map(|(d, s)| (now, d, s)));
    }

    fn slots(body: &Body) -> Vec<(u32, Slot)> {
        match body {
            Body::Fill(_) => vec![],
            Body::Coded { shards, .. } => shards.iter().flatten().copied().collect(),
        }
    }
}

#[derive(Default)]
struct Counters {
    reads: AtomicU64,
    writes: AtomicU64,
    read_err: AtomicU64,
    write_err: AtomicU64,
    shard_tx: AtomicU64,
    shard_rx: AtomicU64,
    repaired: AtomicU64,
    stale: AtomicU64,
    hedged: AtomicU64,
}

pub struct Store {
    pub cfg: Config,
    inner: Mutex<Inner>,
    gn: AtomicU64,
    c: Counters,
    last_shape: Mutex<(usize, usize)>,
    repair_backlog: AtomicU64,
    /// Upgrades (lowest priority re-encodes) pause after one hits ENOSPC.
    upgrade_pause: Mutex<Option<Instant>>,
    wake: Notify,
}

pub type PageBuf = Vec<u8>;

impl Store {
    pub fn new(cfg: Config) -> Arc<Self> {
        Arc::new(Store {
            cfg,
            inner: Mutex::default(),
            gn: AtomicU64::new(1),
            c: Counters::default(),
            last_shape: Mutex::new((0, 0)),
            repair_backlog: AtomicU64::new(0),
            upgrade_pause: Mutex::new(None),
            wake: Notify::new(),
        })
    }

    // ---- donors ----

    /// Attaches a WebSocket. Same token as a known donor = reconnect with memory intact (resume).
    pub fn attach(&self, token: &str, cap: u64, label: &str, link: Arc<Link>) -> (u32, bool) {
        let mut g = self.inner.lock().unwrap();
        if let Some((&id, d)) = g.donors.iter_mut().find(|(_, d)| d.token == token && d.cap == cap) {
            if let Some(old) = d.link.replace(link) {
                old.fail_all();
            }
            d.down_since = None;
            info!("donor {id} resumed");
            self.wake.notify_one();
            return (id, true);
        }
        g.next_donor += 1;
        let id = g.next_donor;
        let alloc = Alloc { cap: cap as u32, bump: 0, free: BTreeMap::new(), used: 0 };
        let d = Donor { token: token.into(), label: label.into(), cap, link: Some(link), down_since: None, alloc, joined: Instant::now() };
        g.donors.insert(id, d);
        info!("donor {id} joined ({} MiB, {label})", cap >> 20);
        self.wake.notify_one();
        (id, false)
    }

    /// Socket closed. `gone` = the page said Stop (memory released): no grace.
    pub fn detach(&self, id: u32, link: &Arc<Link>, gone: bool) {
        link.fail_all();
        let mut g = self.inner.lock().unwrap();
        let Some(d) = g.donors.get_mut(&id) else { return };
        if !d.link.as_ref().is_some_and(|l| Arc::ptr_eq(l, link)) {
            return; // already replaced by a newer connection
        }
        d.link = None;
        if gone {
            g.donors.remove(&id);
            info!("donor {id} left");
        } else {
            d.down_since = Some(Instant::now());
            info!("donor {id} disconnected, grace {:?}", self.cfg.grace);
        }
        self.wake.notify_one();
    }

    // ---- write ----

    fn commit(&self, pno: u64, gn: u64, body: Body, expect: Option<u64>) -> bool {
        let mut g = self.inner.lock().unwrap();
        let cur = g.pages.get(&pno).map_or(0, |p| p.gn);
        let ok = match expect {
            Some(e) => cur == e,
            None => cur < gn,
        };
        let old = if ok {
            g.pages.insert(pno, Page { gn, body }).map(|p| p.body)
        } else {
            self.c.stale.fetch_add(1, Relaxed);
            Some(body)
        };
        if let Some(b) = old {
            let s = Inner::slots(&b);
            g.defer(s);
        }
        ok
    }

    /// Writes one whole page as a new generation. `expect` = repair (commit only if unchanged).
    async fn write_page(&self, pno: u64, data: &[u8], expect: Option<u64>) -> Result<(), u32> {
        let gn = self.gn.fetch_add(1, Relaxed);
        if let Some(b) = codec::same_filled(data) {
            self.commit(pno, gn, Body::Fill(b), expect);
            return Ok(());
        }
        let (comp, c) = codec::compress(data);
        let reserve = if expect.is_some() { None } else { Some(self.cfg.reserve) };
        for _attempt in 0..2 {
            let (k, m, targets) = {
                let mut g = self.inner.lock().unwrap();
                let mut cands: Vec<(u32, u64)> = g
                    .donors
                    .iter()
                    .filter(|(_, d)| d.link.is_some())
                    .map(|(&id, d)| (id, d.limit(reserve).saturating_sub(d.alloc.used)))
                    .filter(|&(_, free)| free >= PAGE as u64)
                    .collect();
                let n = cands.len();
                if n == 0 {
                    return Err(EIO); // no live donor with space
                }
                // most free first; equal donors interleave as they fill
                cands.sort_by_key(|&(id, free)| (std::cmp::Reverse(free), id));
                // Preferred shape first. If the slots do not fit (free space is fragmented into the small
                // slots of k=4 shards), fall back to k=4 with less parity.
                let mut shapes = vec![codec::shape(n)];
                if n >= 5 && shapes[0].0 < 4 {
                    shapes.push((4, (n - 4).min(4)));
                }
                let mut chosen = None;
                for (k, m) in shapes {
                    let sl = codec::shard_len(c.len(), k);
                    let mut t = vec![];
                    for &(id, _) in cands.iter().take(k + m) {
                        let d = g.donors.get_mut(&id).unwrap();
                        let lim = d.limit(reserve);
                        if let Some(s) = d.alloc.alloc(sl, lim) {
                            t.push((id, s, d.link.clone().unwrap()));
                        }
                    }
                    if t.len() == k + m {
                        chosen = Some((k, m, t));
                        break;
                    }
                    for (id, s, _) in t {
                        g.donors.get_mut(&id).unwrap().alloc.free(s);
                    }
                }
                chosen.ok_or(ENOSPC)?
            };
            *self.last_shape.lock().unwrap() = (k, m);
            let shards = codec::split(&c, k, m);
            // ACK before commit: wait for every shard, but once k have ACKed give the rest only `write_grace`.
            let mut acks: Vec<Option<Vec<u8>>> = vec![None; targets.len()];
            {
                let mut running: FuturesUnordered<_> = targets
                    .iter()
                    .zip(&shards)
                    .enumerate()
                    .map(|(i, ((_, s, l), sh))| async move {
                        (i, l.call(OP_WRITE, s.off, sh.len() as u32, sh, self.cfg.op_timeout).await)
                    })
                    .collect();
                let (mut n_ok, mut deadline) = (0, None);
                loop {
                    let next = match deadline {
                        Some(d) => match tokio::time::timeout_at(d, running.next()).await {
                            Ok(r) => r,
                            Err(_) => break,
                        },
                        None => running.next().await,
                    };
                    let Some((i, r)) = next else { break };
                    if r.is_some() {
                        n_ok += 1;
                        if n_ok == k {
                            deadline = Some(tokio::time::Instant::now() + self.cfg.write_grace);
                        }
                    }
                    acks[i] = r;
                }
            }
            self.c.shard_tx.fetch_add(shards.len() as u64, Relaxed);
            let placed: Vec<Option<(u32, Slot)>> =
                targets.iter().zip(&acks).map(|((id, s, _), a)| a.as_ref().map(|_| (*id, *s))).collect();
            let failed: Vec<(u32, Slot)> =
                targets.iter().zip(&acks).filter(|(_, a)| a.is_none()).map(|((id, s, _), _)| (*id, *s)).collect();
            let n_ok = placed.iter().flatten().count();
            let mut g = self.inner.lock().unwrap();
            g.defer(failed); // a late write may still land there
            if n_ok >= k {
                drop(g);
                let body = Body::Coded { comp, clen: c.len() as u16, k: k as u8, m: m as u8, shards: placed };
                self.commit(pno, gn, body, expect);
                return Ok(());
            }
            g.defer(placed.into_iter().flatten());
            warn!("page {pno}: only {n_ok}/{} ACKs (k={k}), retrying", k + m);
        }
        Err(EIO)
    }

    // ---- read ----

    /// Returns (page, gn). Asks k+1 shards first; on failure or after `hedge`, the rest. First k win.
    async fn read_page(&self, pno: u64) -> Result<(PageBuf, u64), u32> {
        let (page, links) = {
            let g = self.inner.lock().unwrap();
            let Some(p) = g.pages.get(&pno).cloned() else { return Ok((vec![0; PAGE], 0)) };
            let links: Vec<Option<Arc<Link>>> = match &p.body {
                Body::Fill(_) => vec![],
                Body::Coded { shards, .. } => shards.iter().map(|s| s.and_then(|(d, _)| g.live(d))).collect(),
            };
            (p, links)
        };
        let Body::Coded { comp, clen, k, m, shards } = &page.body else {
            let Body::Fill(b) = page.body else { unreachable!() };
            return Ok((vec![b; PAGE], page.gn));
        };
        let (k, m, clen) = (*k as usize, *m as usize, *clen as usize);
        let sl = codec::shard_len(clen, k) as u32;
        let mut queue: VecDeque<usize> = (0..k + m).filter(|&i| links[i].is_some()).collect();
        if queue.len() < k {
            return Err(EIO);
        }
        let t = self.cfg.op_timeout;
        let ask = |i: usize| {
            let l = links[i].clone().unwrap();
            let off = shards[i].unwrap().1.off;
            async move { (i, l.call(OP_READ, off, sl, &[], t).await) }
        };
        let mut running = FuturesUnordered::new();
        for _ in 0..(k + 1).min(queue.len()) {
            running.push(ask(queue.pop_front().unwrap()));
        }
        let mut got: Vec<Option<Vec<u8>>> = vec![None; k + m];
        let mut n = 0;
        let hedge = tokio::time::sleep(self.cfg.hedge);
        tokio::pin!(hedge);
        let mut hedged = false;
        while n < k {
            tokio::select! {
                r = running.next() => match r {
                    None => break,
                    Some((i, Some(b))) if b.len() == sl as usize => { got[i] = Some(b); n += 1; }
                    Some(_) => if let Some(i) = queue.pop_front() { running.push(ask(i)); },
                },
                _ = &mut hedge, if !hedged => {
                    hedged = true;
                    if !queue.is_empty() { self.c.hedged.fetch_add(1, Relaxed); }
                    while let Some(i) = queue.pop_front() { running.push(ask(i)); }
                }
            }
        }
        self.c.shard_rx.fetch_add(n as u64, Relaxed);
        if n < k {
            return Err(EIO);
        }
        let c = codec::join(got, k, m, clen).ok_or(EIO)?;
        Ok((codec::decompress(*comp, &c).ok_or(EIO)?, page.gn))
    }

    // ---- NBD-facing byte ranges ----

    pub async fn read(&self, off: u64, len: usize) -> Result<Vec<u8>, u32> {
        self.c.reads.fetch_add(1, Relaxed);
        let first = off / PAGE as u64;
        let last = (off + len as u64).div_ceil(PAGE as u64);
        let pages = futures::future::join_all((first..last).map(|p| self.read_page(p))).await;
        let mut buf = Vec::with_capacity(((last - first) as usize) * PAGE);
        for p in pages {
            match p {
                Ok((b, _)) => buf.extend_from_slice(&b),
                Err(e) => {
                    self.c.read_err.fetch_add(1, Relaxed);
                    return Err(e);
                }
            }
        }
        let a = (off - first * PAGE as u64) as usize;
        Ok(buf[a..a + len].to_vec())
    }

    /// data = None writes zeroes (TRIM / WRITE_ZEROES).
    pub async fn write(&self, off: u64, len: usize, data: Option<&[u8]>) -> Result<(), u32> {
        self.c.writes.fetch_add(1, Relaxed);
        let first = off / PAGE as u64;
        let last = (off + len as u64).div_ceil(PAGE as u64);
        let r = futures::future::join_all((first..last).map(|p| async move {
            let ps = p * PAGE as u64;
            let a = off.max(ps);
            let b = (off + len as u64).min(ps + PAGE as u64);
            let mut page = if a == ps && b == ps + PAGE as u64 {
                vec![0u8; PAGE]
            } else {
                self.read_page(p).await?.0 // read-modify-write for partial pages
            };
            let dst = &mut page[(a - ps) as usize..(b - ps) as usize];
            match data {
                Some(d) => dst.copy_from_slice(&d[(a - off) as usize..(b - off) as usize]),
                None => dst.fill(0),
            }
            self.write_page(p, &page, None).await
        }))
        .await;
        let r = r.into_iter().collect::<Result<(), u32>>();
        if r.is_err() {
            self.c.write_err.fetch_add(1, Relaxed);
        }
        r
    }

    // ---- maintenance: grace expiry, deferred frees, repair ----

    /// Runs forever: once a second (or when donors change) expires grace, frees slots and repairs.
    pub async fn maintain(self: Arc<Self>) {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = self.wake.notified() => {}
            }
            let plan = self.housekeeping();
            self.repair_backlog.store(plan.len() as u64, Relaxed);
            // bounded repair traffic: at most repair_pages_per_sec, 8 pages in flight, re-planned every 2 s
            let gap = Duration::from_secs_f64(1.0 / self.cfg.repair_pages_per_sec.max(1) as f64);
            let budget = (self.cfg.repair_pages_per_sec as usize * 2).max(1);
            let started = Instant::now();
            futures::stream::iter(plan.into_iter().take(budget).enumerate())
                .for_each_concurrent(8, |(i, (prio, pno, gn))| {
                    let s = self.clone();
                    async move {
                        tokio::time::sleep_until((started + gap * i as u32).into()).await;
                        if let Ok((data, g)) = s.read_page(pno).await {
                            if g == gn {
                                match s.write_page(pno, &data, Some(gn)).await {
                                    Ok(()) => _ = s.c.repaired.fetch_add(1, Relaxed),
                                    Err(_) if prio >= 100 => *s.upgrade_pause.lock().unwrap() = Some(Instant::now()),
                                    Err(_) => {}
                                }
                            }
                        }
                    }
                })
                .await;
        }
    }

    /// Returns repair candidates, most urgent (fewest spare shards) first.
    fn housekeeping(&self) -> Vec<(i32, u64, u64)> {
        let mut g = self.inner.lock().unwrap();
        let now = Instant::now();
        let grace = self.cfg.grace;
        let expired: Vec<u32> =
            g.donors.iter().filter(|(_, d)| d.down_since.is_some_and(|t| now - t > grace)).map(|(&id, _)| id).collect();
        for id in expired {
            g.donors.remove(&id);
            warn!("donor {id} lost (grace expired)");
        }
        let hold = self.cfg.op_timeout * 2;
        while g.deferred.front().is_some_and(|(t, _, _)| now - *t > hold) {
            let (_, d, s) = g.deferred.pop_front().unwrap();
            if let Some(d) = g.donors.get_mut(&d) {
                d.alloc.free(s);
            }
        }
        let n_live = g.donors.values().filter(|d| d.link.is_some()).count();
        let want = codec::shape(n_live);
        let upgrades = self.upgrade_pause.lock().unwrap().is_none_or(|t| now - t > Duration::from_secs(30));
        let mut plan = vec![];
        for (&pno, p) in &g.pages {
            let Body::Coded { k, m, shards, .. } = &p.body else { continue };
            let (k, m) = (*k as i32, *m as usize);
            let (mut live, mut waiting) = (0, 0);
            for s in shards {
                match s.and_then(|(d, _)| g.donors.get(&d)) {
                    Some(d) if d.link.is_some() => live += 1,
                    Some(_) => waiting += 1,
                    None => {}
                }
            }
            let spare = live - k;
            let lost = shards.len() as i32 - live - waiting;
            if spare < 0 {
                continue; // unreadable now; maybe a donor in grace comes back
            }
            // lost shards: repair. Only in-grace shards: repair only if one more loss would lose the page.
            // Fully healthy but encoded for fewer donors than are now available: upgrade, lowest priority.
            if lost > 0 || (waiting > 0 && spare == 0) {
                plan.push((spare, pno, p.gn));
            } else if upgrades && waiting == 0 && (k as usize, m) != want && want.1 >= m {
                plan.push((100 + spare, pno, p.gn));
            }
        }
        plan.sort_unstable();
        plan
    }

    // ---- status for the page and /api/status ----

    pub fn status(&self) -> Status {
        let g = self.inner.lock().unwrap();
        let now = Instant::now();
        let (mut fill, mut coded, mut stored, mut degraded, mut unreadable, mut waiting_pages) = (0, 0, 0u64, 0, 0, 0);
        let mut shapes: BTreeMap<String, u64> = BTreeMap::new();
        for p in g.pages.values() {
            match &p.body {
                Body::Fill(0) => {}
                Body::Fill(_) => fill += 1,
                Body::Coded { k, m, shards, .. } => {
                    coded += 1;
                    *shapes.entry(format!("{k}+{m}")).or_default() += 1;
                    let (mut live, mut wait) = (0, 0);
                    for s in shards.iter().flatten() {
                        stored += s.1.size as u64;
                        match g.donors.get(&s.0) {
                            Some(d) if d.link.is_some() => live += 1,
                            Some(_) => wait += 1,
                            None => {}
                        }
                    }
                    if live < *k as usize {
                        if live + wait >= *k as usize { waiting_pages += 1 } else { unreadable += 1 }
                    } else if live < shards.len() {
                        degraded += 1;
                    }
                }
            }
        }
        let donors = g
            .donors
            .iter()
            .map(|(&id, d)| DonorStatus {
                id,
                label: d.label.clone(),
                cap: d.cap,
                used: d.alloc.used,
                state: if d.link.is_some() { "live" } else { "grace" },
                grace_left: d.down_since.map(|t| self.cfg.grace.saturating_sub(now - t).as_secs()),
                age: (now - d.joined).as_secs(),
            })
            .collect();
        let c = &self.c;
        Status {
            device_size: self.cfg.device_size,
            donors,
            pages_coded: coded,
            pages_filled: fill,
            logical_bytes: (coded + fill) * PAGE as u64,
            stored_bytes: stored,
            shapes,
            last_shape: { let (k, m) = *self.last_shape.lock().unwrap(); format!("{k}+{m}") },
            degraded,
            waiting_pages,
            unreadable,
            repair_backlog: self.repair_backlog.load(Relaxed),
            repaired: c.repaired.load(Relaxed),
            reads: c.reads.load(Relaxed),
            writes: c.writes.load(Relaxed),
            read_err: c.read_err.load(Relaxed),
            write_err: c.write_err.load(Relaxed),
            shard_tx: c.shard_tx.load(Relaxed),
            shard_rx: c.shard_rx.load(Relaxed),
            hedged: c.hedged.load(Relaxed),
            read_retries: RETRIES.load(Relaxed),
            stale: c.stale.load(Relaxed),
            deferred: g.deferred.len(),
        }
    }
}

#[derive(Serialize)]
pub struct DonorStatus {
    id: u32,
    label: String,
    cap: u64,
    used: u64,
    state: &'static str,
    grace_left: Option<u64>,
    age: u64,
}

#[derive(Serialize)]
pub struct Status {
    device_size: u64,
    donors: Vec<DonorStatus>,
    pages_coded: u64,
    pages_filled: u64,
    logical_bytes: u64,
    stored_bytes: u64,
    shapes: BTreeMap<String, u64>,
    last_shape: String,
    degraded: u64,
    waiting_pages: u64,
    unreadable: u64,
    repair_backlog: u64,
    repaired: u64,
    reads: u64,
    writes: u64,
    read_err: u64,
    write_err: u64,
    shard_tx: u64,
    shard_rx: u64,
    hedged: u64,
    read_retries: u64,
    stale: u64,
    deferred: usize,
}
