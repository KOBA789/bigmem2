//! Coordinator state: donors (browser memory), the page table and the read/write/repair paths.
//!
//! - Donors are dumb byte arrays; the coordinator owns their allocation (slot offsets).
//! - Every page write is a new generation in fresh slots. Each stored shard starts with its generation
//!   (8-byte fence); a read accepts a shard only if the fence matches, so a late write landing in a
//!   reused slot can cost a shard but never return wrong data.
//! - A write commits after k + ceil(m/2) ACKs (on a real shortage: once all answered, with >= k).
//!   Writes still running keep going after the commit: shard Pending → Stored (late ACK) or Missing.
//!   Only Missing shards and shards on lost donors are repaired, in place when possible.
//! - Committing a generation cancels the superseded one's queued (unsent) writes; sent data cannot be
//!   recalled. A slot is freed once nothing references it and no write to it is outstanding.
//! - Availability first: nothing is persisted, no checksums, forward progress is not guaranteed.

use crate::codec::{self, PAGE};
use futures::stream::{FuturesUnordered, StreamExt};
use log::{info, warn};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot};
use tokio::time::{Duration, Instant};

pub const EIO: u32 = 5;
pub const ENOSPC: u32 = 28;

const CLASS: u32 = 256; // slot size granularity
const FENCE: usize = 8;
const OP_READ: u8 = 1;
const OP_WRITE: u8 = 2;
/// Lossy reads ask at most this many bytes per message, so every reply fits one SCTP packet: a lost
/// packet then costs one small retry (multi-packet unreliable messages failed persistently under loss).
const READ_CHUNK: usize = 1024;

pub struct Config {
    pub device_size: u64,
    /// How long a disconnected donor keeps its shards (it may come back with its memory intact).
    pub grace: Duration,
    /// Reads: lossy channel, retried within this time.
    pub op_timeout: Duration,
    /// Writes: reliable channel (SCTP retransmits with a 1 s minimum RTO and backoff, so loss can delay a
    /// write by seconds). A dropped peer fails its writes at once; this only bounds a hung one.
    pub write_timeout: Duration,
    /// Reads ask k+1 shards first, the rest after this delay (or as soon as one fails).
    pub hedge: Duration,
    /// NBD writes leave this fraction of every donor free (repair may use it).
    pub reserve: f64,
    /// Per donor and traffic class: requests queued or in flight. Beyond that, callers wait.
    pub inflight: usize,
    pub repair_pages_per_sec: u32,
    pub retry: Retry,
}

/// Lossy-read retry timeout: 4 × smoothed reply time of first tries (Karn), clamped to [min, max].
#[derive(Clone, Copy)]
pub struct Retry {
    pub min: Duration,
    pub max: Duration,
}

// ---- donor link ------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Chan {
    /// reliable DataChannel: writes
    Rel,
    /// unordered, maxRetransmits 0: reads
    Lossy,
}

/// Traffic classes, sent in this order: reads, NBD writes, background (repair / re-encode).
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Class {
    Read = 0,
    Write = 1,
    Bg = 2,
}

type Cancel = Vec<Arc<AtomicBool>>;

struct Out {
    chan: Chan,
    frame: Vec<u8>,
    cancel: Cancel,
}

/// One live donor peer. Frames: op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload.
/// A caller takes an in-flight permit of its class (backpressure), then queues the frame; the transport
/// takes frames with `next_out` and hands replies to `on_reply`.
pub struct Link {
    q: [mpsc::Sender<Out>; 3],
    rx: tokio::sync::Mutex<[mpsc::Receiver<Out>; 3]>,
    permits: [Semaphore; 3],
    pending: Mutex<HashMap<u32, oneshot::Sender<Vec<u8>>>>,
    next: AtomicU32,
    retry: Retry,
    srtt_us: AtomicU64,
    pub retries: AtomicU64,
    pub canceled: AtomicU64,
}

impl Link {
    pub fn new(retry: Retry, inflight: usize) -> Self {
        let (t0, r0) = mpsc::channel(inflight);
        let (t1, r1) = mpsc::channel(inflight);
        // Background gets 1/8: once sent, frames share one SCTP association and its buffer with reads,
        // so app-level priority alone cannot keep a repair burst from delaying reads under loss.
        let bg = (inflight / 8).max(1);
        let (t2, r2) = mpsc::channel(bg);
        Link {
            q: [t0, t1, t2],
            rx: tokio::sync::Mutex::new([r0, r1, r2]),
            permits: [inflight, inflight, bg].map(Semaphore::new),
            pending: Mutex::default(),
            next: AtomicU32::new(1),
            retry,
            srtt_us: AtomicU64::new(retry.max.as_micros() as u64 / 4),
            retries: AtomicU64::new(0),
            canceled: AtomicU64::new(0),
        }
    }

    /// Next frame to transmit, by class priority. Frames made obsolete while queued are dropped here
    /// (their caller sees a failure).
    pub async fn next_out(&self) -> Option<(Chan, Vec<u8>)> {
        let mut g = self.rx.lock().await;
        let [r, w, b] = &mut *g;
        loop {
            let o = tokio::select! {
                biased;
                Some(o) = r.recv() => o,
                Some(o) = w.recv() => o,
                Some(o) = b.recv() => o,
                else => return None,
            };
            if o.cancel.iter().any(|c| c.load(Relaxed)) {
                self.canceled.fetch_add(1, Relaxed);
                self.pending.lock().unwrap().remove(&u32::from_be_bytes(o.frame[4..8].try_into().unwrap()));
                continue;
            }
            return Some((o.chan, o.frame));
        }
    }

    /// Delivers a donor reply. An error reply just drops the waiter (the call fails).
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

    fn saturated(&self, class: Class) -> bool {
        self.permits[class as usize].available_permits() == 0
    }

    async fn call(&self, class: Class, op: u8, off: u32, payload: &[u8], len: u32, cancel: &Cancel, t: Duration) -> Option<Vec<u8>> {
        let chan = if op == OP_READ { Chan::Lossy } else { Chan::Rel };
        tokio::time::timeout(t, async {
            let _permit = self.permits[class as usize].acquire().await.ok()?;
            for attempt in 0.. {
                if attempt > 0 {
                    self.retries.fetch_add(1, Relaxed);
                }
                // doubling per attempt: on a stalled association, every retry is one more chunk in flight
                let after = match chan {
                    Chan::Lossy => (Duration::from_micros(4 * self.srtt_us.load(Relaxed)).max(self.retry.min) * (1 << attempt.min(10))).min(self.retry.max),
                    Chan::Rel => t,
                };
                let id = self.next.fetch_add(1, Relaxed);
                let (tx, rx) = oneshot::channel();
                self.pending.lock().unwrap().insert(id, tx);
                let mut frame = Vec::with_capacity(16 + payload.len());
                frame.extend_from_slice(&[op, 0, 0, 0]);
                for v in [id, off, len] {
                    frame.extend_from_slice(&v.to_be_bytes());
                }
                frame.extend_from_slice(payload);
                let sent = Instant::now();
                // never blocks: the queue holds as many frames as there are permits
                self.q[class as usize].send(Out { chan, frame, cancel: cancel.clone() }).await.ok()?;
                let r = tokio::time::timeout(after, rx).await;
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
                    Ok(Err(_)) => return None,          // error reply, canceled, or link failed
                    Err(_) if chan == Chan::Lossy => {} // lost on the lossy channel: retry
                    Err(_) => return None,
                }
            }
            None
        })
        .await
        .ok()
        .flatten()
    }
}

// ---- allocation ------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq)]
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
}

impl Donor {
    fn limit(&self, class: Class, reserve: f64) -> u64 {
        let r = if class == Class::Bg { 0.0 } else { reserve };
        (self.cap as f64 * (1.0 - r)) as u64
    }
}

// ---- page table ------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
enum St {
    /// write sent, no answer yet: may still land, so it is not repaired
    Pending,
    Stored,
    /// write failed: repair it
    Missing,
}

#[derive(Clone, Copy, Debug)]
struct Shard {
    donor: u32,
    slot: Slot,
    st: St,
}

enum Body {
    Fill(u8),
    Coded { comp: bool, clen: u16, k: u8, m: u8, shards: Vec<Shard> },
}

struct Page {
    gn: u64,
    body: Body,
    /// set when this generation is superseded: its queued writes are dropped
    obsolete: Arc<AtomicBool>,
}

#[derive(Default)]
struct Inner {
    donors: BTreeMap<u32, Donor>,
    next_donor: u32,
    pages: HashMap<u64, Page>,
}

impl Inner {
    fn release(&mut self, donor: u32, slot: Slot) {
        if let Some(d) = self.donors.get_mut(&donor) {
            d.alloc.free(slot);
        }
    }

    fn live(&self, id: u32) -> Option<Arc<Link>> {
        self.donors.get(&id)?.link.clone()
    }

    /// Live donors except `skip`, unsaturated for `class` and emptiest first.
    fn candidates(&self, class: Class, reserve: f64, skip: &[u32]) -> Vec<u32> {
        let mut c: Vec<(bool, std::cmp::Reverse<u64>, u32)> = self
            .donors
            .iter()
            .filter(|(id, _)| !skip.contains(id))
            .filter_map(|(&id, d)| {
                Some((d.link.as_ref()?.saturated(class), std::cmp::Reverse(d.limit(class, reserve).saturating_sub(d.alloc.used)), id))
            })
            .collect();
        c.sort();
        c.into_iter().map(|e| e.2).collect()
    }

    fn alloc(&mut self, id: u32, len: usize, class: Class, reserve: f64) -> Option<(u32, Slot, Arc<Link>)> {
        let d = self.donors.get_mut(&id)?;
        let s = d.alloc.alloc(len, d.limit(class, reserve))?;
        Some((id, s, d.link.clone()?))
    }
}

#[derive(Default)]
struct Counters {
    reads: AtomicU64,
    writes: AtomicU64,
    read_err: AtomicU64,
    write_err: AtomicU64,
    fence_rejects: AtomicU64,
    repaired_shards: AtomicU64,
    reencoded: AtomicU64,
    stale: AtomicU64,
    hedged: AtomicU64,
}

pub struct Store {
    pub cfg: Config,
    inner: Mutex<Inner>,
    next_gen: AtomicU64,
    c: Counters,
    repair_backlog: AtomicU64,
    /// Re-encodes for a wider shape pause after one hits ENOSPC.
    upgrade_pause: Mutex<Option<Instant>>,
    wake: Notify,
}

/// Donors holding a shard of the page other than `idx` (a donor whose only shard failed may take it again).
fn holders(shards: &[Shard], idx: &[usize]) -> Vec<u32> {
    shards.iter().enumerate().filter(|(i, _)| !idx.contains(i)).map(|(_, s)| s.donor).collect()
}

fn fenced(gn: u64, shard: &[u8]) -> Vec<u8> {
    [&gn.to_be_bytes()[..], shard].concat()
}

#[derive(Debug, PartialEq)]
enum Fix {
    /// rewrite these shards of the same generation on donors not holding the page
    Shards(Vec<usize>),
    /// new generation with the current best shape
    Reencode,
}

impl Store {
    pub fn new(cfg: Config) -> Arc<Self> {
        Arc::new(Store {
            cfg,
            inner: Mutex::default(),
            next_gen: AtomicU64::new(1),
            c: Counters::default(),
            repair_backlog: AtomicU64::new(0),
            upgrade_pause: Mutex::new(None),
            wake: Notify::new(),
        })
    }

    // ---- donors ----

    /// Attaches a peer. Same token as a known donor = reconnect with memory intact (resume).
    pub fn attach(&self, token: &str, cap: u64, label: &str, link: Arc<Link>) -> (u32, bool) {
        let mut g = self.inner.lock().unwrap();
        self.wake.notify_one();
        if let Some((&id, d)) = g.donors.iter_mut().find(|(_, d)| d.token == token && d.cap == cap) {
            if let Some(old) = d.link.replace(link) {
                old.fail_all();
            }
            d.down_since = None;
            info!("donor {id} resumed");
            return (id, true);
        }
        g.next_donor += 1;
        let id = g.next_donor;
        let alloc = Alloc { cap: cap as u32, bump: 0, free: BTreeMap::new(), used: 0 };
        g.donors.insert(id, Donor { token: token.into(), label: label.into(), cap, link: Some(link), down_since: None, alloc });
        info!("donor {id} joined ({} MiB, {label})", cap >> 20);
        (id, false)
    }

    /// Peer gone. `gone` = the page said bye (memory released): no grace.
    pub fn detach(&self, id: u32, link: &Arc<Link>, gone: bool) {
        link.fail_all();
        let mut g = self.inner.lock().unwrap();
        let Some(d) = g.donors.get_mut(&id) else {
            return;
        };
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

    /// Picks k+m distinct live donors and a slot on each. If the preferred shape's slots do not fit
    /// (free space fragmented into the small slots of k=4 shards), falls back to k=4 with less parity.
    fn place(&self, clen: usize, class: Class) -> Result<(usize, usize, Vec<(u32, Slot, Arc<Link>)>), u32> {
        let mut g = self.inner.lock().unwrap();
        let reserve = self.cfg.reserve;
        let cands = g.candidates(class, reserve, &[]);
        let n = cands.len();
        if n == 0 {
            return Err(EIO);
        }
        let mut shapes = vec![codec::shape(n)];
        if n >= 5 && shapes[0].0 < 4 {
            shapes.push((4, (n - 4).min(4)));
        }
        for (k, m) in shapes {
            let len = FENCE + codec::shard_len(clen, k);
            let t: Vec<_> = cands.iter().filter_map(|&id| g.alloc(id, len, class, reserve)).take(k + m).collect();
            if t.len() == k + m {
                return Ok((k, m, t));
            }
            for (id, s, _) in t {
                g.release(id, s);
            }
        }
        Err(ENOSPC)
    }

    /// Switches the page to generation `gn` if newer (or, for a re-encode, if still at `expect`).
    /// A newer NBD write marks the old generation obsolete (dropping its queued writes) and frees its
    /// settled slots; Pending ones are freed when their write resolves.
    fn commit(&self, pno: u64, gn: u64, body: Body, expect: Option<u64>, obsolete: Arc<AtomicBool>) -> bool {
        let mut g = self.inner.lock().unwrap();
        let cur = g.pages.get(&pno).map_or(0, |p| p.gn);
        if !expect.map_or(cur < gn, |e| cur == e) {
            self.c.stale.fetch_add(1, Relaxed);
            return false;
        }
        if let Some(old) = g.pages.insert(pno, Page { gn, body, obsolete }) {
            if expect.is_none() {
                old.obsolete.store(true, Relaxed); // (a re-encode's own writes carry the old flag)
            }
            if let Body::Coded { shards, .. } = old.body {
                for s in shards.iter().filter(|s| s.st != St::Pending) {
                    g.release(s.donor, s.slot);
                }
            }
        }
        true
    }

    /// A shard write that was still running at commit time finished.
    fn resolved(&self, pno: u64, gn: u64, i: usize, donor: u32, slot: Slot, ok: bool) {
        let mut g = self.inner.lock().unwrap();
        if let Some(Page { gn: cur, body: Body::Coded { shards, .. }, .. }) = g.pages.get_mut(&pno) {
            if *cur == gn && shards[i].donor == donor && shards[i].slot == slot {
                shards[i].st = if ok { St::Stored } else { St::Missing };
                return;
            }
        }
        g.release(donor, slot); // superseded or never committed: nothing references the slot any more
    }

    /// Writes one whole page as a new generation. `expect` = re-encode of that generation.
    async fn write_page(self: &Arc<Self>, pno: u64, data: &[u8], class: Class, expect: Option<u64>) -> Result<(), u32> {
        let gn = self.next_gen.fetch_add(1, Relaxed);
        let obsolete = Arc::new(AtomicBool::new(false));
        if let Some(b) = codec::same_filled(data) {
            self.commit(pno, gn, Body::Fill(b), expect, obsolete);
            return Ok(());
        }
        let mut cancel = vec![obsolete.clone()];
        if expect.is_some() {
            if let Some(p) = self.inner.lock().unwrap().pages.get(&pno) {
                cancel.push(p.obsolete.clone()); // a newer NBD write makes this re-encode pointless
            }
        }
        let (comp, c) = codec::compress(data);
        for _attempt in 0..2 {
            let (k, m, targets) = self.place(c.len(), class)?;
            let t = self.cfg.write_timeout;
            let mut running: FuturesUnordered<_> = targets
                .iter()
                .zip(codec::split(&c, k, m))
                .enumerate()
                .map(|(i, ((_, s, l), sh))| {
                    let (l, off, cancel, payload) = (l.clone(), s.off, cancel.clone(), fenced(gn, &sh));
                    async move { (i, l.call(class, OP_WRITE, off, &payload, payload.len() as u32, &cancel, t).await.is_some()) }
                })
                .collect();
            let target = k + m.div_ceil(2);
            let mut st = vec![St::Pending; k + m];
            let mut acks = 0;
            while acks < target {
                let Some((i, ok)) = running.next().await else {
                    break;
                };
                st[i] = if ok { St::Stored } else { St::Missing };
                acks += ok as usize;
            }
            let shards: Vec<Shard> = targets.iter().zip(&st).map(|((d, s, _), &st)| Shard { donor: *d, slot: *s, st }).collect();
            let body = Body::Coded { comp, clen: c.len() as u16, k: k as u8, m: m as u8, shards: shards.clone() };
            let committed = (acks >= k).then(|| self.commit(pno, gn, body, expect, obsolete.clone()));
            if committed != Some(true) {
                obsolete.store(true, Relaxed);
                let mut g = self.inner.lock().unwrap();
                for s in shards.iter().filter(|s| s.st != St::Pending) {
                    g.release(s.donor, s.slot);
                }
            }
            // writes still running keep going; the outcome updates the page (late ACK) or frees the slot
            let s = self.clone();
            tokio::spawn(async move {
                while let Some((i, ok)) = running.next().await {
                    s.resolved(pno, gn, i, shards[i].donor, shards[i].slot, ok);
                }
            });
            match committed {
                Some(_) => return Ok(()), // committed, or superseded by a newer generation
                None if expect.is_some() => return Err(EIO),
                None => warn!("page {pno}: {acks}/{} ACKs (k={k}), retrying", k + m),
            }
        }
        Err(EIO)
    }

    // ---- read ----

    /// The page bytes and generation. Asks k+1 shards (Stored before Pending) first, the rest on a
    /// failure or after `hedge`; the first k replies with the right fence win.
    async fn read_page(&self, pno: u64, class: Class) -> Result<(Vec<u8>, u64), u32> {
        let (gn, comp, clen, k, m, cands) = {
            let g = self.inner.lock().unwrap();
            let Some(p) = g.pages.get(&pno) else {
                return Ok((vec![0; PAGE], 0));
            };
            let (comp, clen, k, m, shards) = match &p.body {
                Body::Fill(b) => return Ok((vec![*b; PAGE], p.gn)),
                Body::Coded { comp, clen, k, m, shards } => (*comp, *clen as usize, *k as usize, *m as usize, shards),
            };
            let mut cands = vec![];
            for want in [St::Stored, St::Pending] {
                for (i, s) in shards.iter().enumerate().filter(|(_, s)| s.st == want) {
                    if let Some(l) = g.live(s.donor) {
                        cands.push((i, s.slot, l));
                    }
                }
            }
            (p.gn, comp, clen, k, m, cands)
        };
        if cands.len() < k {
            return Err(EIO);
        }
        let sl = codec::shard_len(clen, k);
        let t = self.cfg.op_timeout;
        let no_cancel: &Cancel = &vec![];
        let ask = |(i, s, l): (usize, Slot, Arc<Link>)| async move {
            let n = FENCE + sl;
            let parts = futures::future::join_all((0..n).step_by(READ_CHUNK).map(|o| {
                l.call(class, OP_READ, s.off + o as u32, &[], READ_CHUNK.min(n - o) as u32, no_cancel, t)
            }));
            (i, parts.await.into_iter().collect::<Option<Vec<_>>>().map(|p| p.concat()))
        };
        let mut queue = cands.into_iter();
        let mut running: FuturesUnordered<_> = queue.by_ref().take(k + 1).map(ask).collect();
        let mut got: Vec<Option<Vec<u8>>> = vec![None; k + m];
        let mut n = 0;
        let hedge = tokio::time::sleep(self.cfg.hedge);
        tokio::pin!(hedge);
        let mut hedged = false;
        while n < k {
            tokio::select! {
                r = running.next() => match r {
                    None => break,
                    Some((i, Some(b))) if b.len() == FENCE + sl && b[..FENCE] == gn.to_be_bytes() => {
                        got[i] = Some(b[FENCE..].to_vec());
                        n += 1;
                    }
                    Some((_, r)) => {
                        if r.is_some() {
                            self.c.fence_rejects.fetch_add(1, Relaxed);
                        }
                        running.extend(queue.next().map(ask));
                    }
                },
                _ = &mut hedge, if !hedged => {
                    hedged = true;
                    let before = running.len();
                    running.extend(queue.by_ref().map(ask));
                    if running.len() > before {
                        self.c.hedged.fetch_add(1, Relaxed);
                    }
                }
            }
        }
        if n < k {
            return Err(EIO);
        }
        let c = codec::join(got, k, m, clen).ok_or(EIO)?;
        Ok((codec::decompress(comp, &c).ok_or(EIO)?, gn))
    }

    // ---- NBD-facing byte ranges ----

    pub async fn read(&self, off: u64, len: usize) -> Result<Vec<u8>, u32> {
        self.c.reads.fetch_add(1, Relaxed);
        let first = off / PAGE as u64;
        let last = (off + len as u64).div_ceil(PAGE as u64);
        let pages = futures::future::join_all((first..last).map(|p| self.read_page(p, Class::Read))).await;
        let mut buf = Vec::with_capacity((last - first) as usize * PAGE);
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
    pub async fn write(self: &Arc<Self>, off: u64, len: usize, data: Option<&[u8]>) -> Result<(), u32> {
        self.c.writes.fetch_add(1, Relaxed);
        let first = off / PAGE as u64;
        let last = (off + len as u64).div_ceil(PAGE as u64);
        let r = futures::future::join_all((first..last).map(|p| async move {
            let ps = p * PAGE as u64;
            let (a, b) = (off.max(ps), (off + len as u64).min(ps + PAGE as u64));
            let mut page = if b - a == PAGE as u64 {
                vec![0u8; PAGE]
            } else {
                self.read_page(p, Class::Read).await?.0 // read-modify-write for partial pages
            };
            let dst = &mut page[(a - ps) as usize..(b - ps) as usize];
            match data {
                Some(d) => dst.copy_from_slice(&d[(a - off) as usize..(b - off) as usize]),
                None => dst.fill(0),
            }
            self.write_page(p, &page, Class::Write, None).await
        }))
        .await;
        let r = r.into_iter().collect::<Result<(), u32>>();
        if r.is_err() {
            self.c.write_err.fetch_add(1, Relaxed);
        }
        r
    }

    // ---- maintenance: grace expiry and repair ----

    /// Runs forever: once a second (or when donors change) expires grace and repairs.
    pub async fn maintain(self: Arc<Self>) {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = self.wake.notified() => {}
            }
            self.repair_round().await;
        }
    }

    /// One plan + repair pass: pages start paced at repair_pages_per_sec, 8 at a time, for at most 2 s
    /// (so grace expiry and re-planning are not held up by slow repairs).
    async fn repair_round(self: &Arc<Self>) {
        let plan = self.plan();
        self.repair_backlog.store(plan.len() as u64, Relaxed);
        let gap = Duration::from_secs_f64(1.0 / self.cfg.repair_pages_per_sec.max(1) as f64);
        let budget = (self.cfg.repair_pages_per_sec as usize * 2).max(1);
        let started = Instant::now();
        futures::stream::iter(plan.into_iter().take(budget).enumerate())
            .for_each_concurrent(8, |(i, (prio, pno, gn, fix))| async move {
                tokio::time::sleep_until(started + gap * i as u32).await;
                if started.elapsed() > Duration::from_secs(2) {
                    return;
                }
                let r = match fix {
                    Fix::Shards(idx) => self.repair_shards(pno, gn, &idx).await,
                    Fix::Reencode => self.reencode(pno, gn).await,
                };
                if r == Err(ENOSPC) && prio >= 100 {
                    *self.upgrade_pause.lock().unwrap() = Some(Instant::now());
                }
            })
            .await;
    }

    async fn reencode(self: &Arc<Self>, pno: u64, gn: u64) -> Result<(), u32> {
        let (data, g) = self.read_page(pno, Class::Bg).await?;
        if g == gn {
            self.write_page(pno, &data, Class::Bg, Some(gn)).await?;
            self.c.reencoded.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// Rewrites shards `idx` of generation `gn` (same bytes: LZ4 and RS are deterministic) on donors
    /// holding no other shard of the page, then swaps them into the page if it is still at `gn`.
    async fn repair_shards(self: &Arc<Self>, pno: u64, gn: u64, idx: &[usize]) -> Result<(), u32> {
        let (data, g) = self.read_page(pno, Class::Bg).await?;
        if g != gn {
            return Ok(());
        }
        let (comp, c) = codec::compress(&data);
        let (k, m, mut holders, cancel) = {
            let g = self.inner.lock().unwrap();
            match g.pages.get(&pno) {
                Some(Page { gn: cur, body: Body::Coded { comp: pc, clen, k, m, shards }, obsolete })
                    if *cur == gn && *pc == comp && *clen as usize == c.len() =>
                {
                    (*k as usize, *m as usize, holders(shards, idx), vec![obsolete.clone()])
                }
                _ => return Ok(()),
            }
        };
        let shards = codec::split(&c, k, m);
        let len = FENCE + codec::shard_len(c.len(), k);
        for &i in idx {
            let target = {
                let mut g = self.inner.lock().unwrap();
                let cands = g.candidates(Class::Bg, 0.0, &holders);
                cands.into_iter().find_map(|id| g.alloc(id, len, Class::Bg, 0.0))
            };
            let Some((donor, slot, link)) = target else {
                return Err(ENOSPC);
            };
            holders.push(donor);
            let payload = fenced(gn, &shards[i]);
            let ok = link.call(Class::Bg, OP_WRITE, slot.off, &payload, payload.len() as u32, &cancel, self.cfg.write_timeout).await.is_some();
            let mut g = self.inner.lock().unwrap();
            match g.pages.get_mut(&pno) {
                Some(Page { gn: cur, body: Body::Coded { shards, .. }, .. }) if ok && *cur == gn && shards[i].st != St::Pending => {
                    let old = std::mem::replace(&mut shards[i], Shard { donor, slot, st: St::Stored });
                    g.release(old.donor, old.slot);
                    self.c.repaired_shards.fetch_add(1, Relaxed);
                }
                _ => g.release(donor, slot),
            }
        }
        Ok(())
    }

    /// Expires grace and returns repair work, most urgent (fewest spare shards) first.
    fn plan(&self) -> Vec<(i32, u64, u64, Fix)> {
        let mut g = self.inner.lock().unwrap();
        let now = Instant::now();
        let grace = self.cfg.grace;
        let expired: Vec<u32> = g.donors.iter().filter(|(_, d)| d.down_since.is_some_and(|t| now - t > grace)).map(|(&id, _)| id).collect();
        for id in expired {
            g.donors.remove(&id);
            warn!("donor {id} lost (grace expired)");
        }
        let n_live = g.donors.values().filter(|d| d.link.is_some()).count();
        let want = codec::shape(n_live);
        let upgrades = self.upgrade_pause.lock().unwrap().is_none_or(|t| now - t > Duration::from_secs(30));
        let mut plan = vec![];
        for (&pno, p) in &g.pages {
            let Body::Coded { k, m, shards, .. } = &p.body else {
                continue;
            };
            let (k, m) = (*k as usize, *m as usize);
            let (mut ok, mut waiting, mut lost) = (0, vec![], vec![]);
            for (i, s) in shards.iter().enumerate() {
                match g.donors.get(&s.donor) {
                    None => lost.push(i),
                    Some(_) if s.st == St::Missing => lost.push(i),
                    Some(d) if d.link.is_none() => waiting.push(i),
                    Some(_) => ok += 1, // Stored, or Pending (may still land: not repaired)
                }
            }
            if ok < k {
                continue; // unreadable now; maybe a donor in grace comes back
            }
            let spare = (ok - k) as i32;
            let mut need = lost;
            if spare == 0 {
                need.extend(waiting.iter().copied()); // one more loss would make it unreadable
            }
            if !need.is_empty() {
                let fix = if n_live - ok >= need.len() { Fix::Shards(need) } else { Fix::Reencode };
                plan.push((spare, pno, p.gn, fix));
            } else if upgrades && waiting.is_empty() && (want.1, want.0) > (m, k) && shards.iter().all(|s| s.st == St::Stored) {
                plan.push((100 + spare, pno, p.gn, Fix::Reencode));
            }
        }
        plan.sort_unstable_by_key(|e| (e.0, e.1));
        plan
    }

    // ---- status for the page and /api/status ----

    pub fn status(&self) -> Status {
        let g = self.inner.lock().unwrap();
        let now = Instant::now();
        let mut s = Status { device_size: self.cfg.device_size, ..Default::default() };
        for p in g.pages.values() {
            let Body::Coded { k, shards, .. } = &p.body else {
                s.pages_filled += !matches!(p.body, Body::Fill(0)) as u64;
                continue;
            };
            s.pages_coded += 1;
            *s.shapes.entry(format!("{k}+{}", shards.len() - *k as usize)).or_default() += 1;
            let (mut live, mut wait) = (0, 0);
            for sh in shards.iter().filter(|sh| sh.st != St::Missing) {
                s.stored_bytes += sh.slot.size as u64;
                match g.donors.get(&sh.donor) {
                    Some(d) if d.link.is_some() => live += 1,
                    Some(_) => wait += 1,
                    None => {}
                }
            }
            s.pages_pending += shards.iter().any(|sh| sh.st == St::Pending) as u64;
            let k = *k as usize;
            if live < k {
                if live + wait >= k { s.waiting_pages += 1 } else { s.unreadable += 1 }
            } else if live < shards.len() {
                s.degraded += 1;
            }
        }
        s.logical_bytes = (s.pages_coded + s.pages_filled) * PAGE as u64;
        for (&id, d) in &g.donors {
            if let Some(l) = &d.link {
                s.read_retries += l.retries.load(Relaxed);
                s.canceled += l.canceled.load(Relaxed);
            }
            s.donors.push(DonorStatus {
                id,
                label: d.label.clone(),
                cap: d.cap,
                used: d.alloc.used,
                state: if d.link.is_some() { "live" } else { "grace" },
                grace_left: d.down_since.map(|t| self.cfg.grace.saturating_sub(now - t).as_secs()),
            });
        }
        let c = &self.c;
        s.repair_backlog = self.repair_backlog.load(Relaxed);
        s.repaired_shards = c.repaired_shards.load(Relaxed);
        s.reencoded = c.reencoded.load(Relaxed);
        s.reads = c.reads.load(Relaxed);
        s.writes = c.writes.load(Relaxed);
        s.read_err = c.read_err.load(Relaxed);
        s.write_err = c.write_err.load(Relaxed);
        s.fence_rejects = c.fence_rejects.load(Relaxed);
        s.hedged = c.hedged.load(Relaxed);
        s.stale = c.stale.load(Relaxed);
        s
    }
}

#[derive(Serialize)]
pub struct DonorStatus {
    pub id: u32,
    label: String,
    cap: u64,
    pub used: u64,
    pub state: &'static str,
    grace_left: Option<u64>,
}

#[derive(Serialize, Default)]
pub struct Status {
    device_size: u64,
    pub donors: Vec<DonorStatus>,
    pub pages_coded: u64,
    pub pages_filled: u64,
    pub pages_pending: u64,
    logical_bytes: u64,
    stored_bytes: u64,
    pub shapes: BTreeMap<String, u64>,
    pub degraded: u64,
    pub waiting_pages: u64,
    pub unreadable: u64,
    repair_backlog: u64,
    pub repaired_shards: u64,
    pub reencoded: u64,
    reads: u64,
    writes: u64,
    pub read_err: u64,
    pub write_err: u64,
    pub fence_rejects: u64,
    hedged: u64,
    read_retries: u64,
    pub canceled: u64,
    pub stale: u64,
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
