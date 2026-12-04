//! Coordinator state: donors (browser memory), the page table and the read/write/repair paths.
//!
//! - Donors are dumb byte arrays; the coordinator owns their allocation (slot offsets).
//! - Fixed Reed-Solomon code: K=4 data + 4 parity shards (indices 0..8), each on a different donor.
//!   A write places as many indices as there are live donors (at least 4, at most 8); repair later
//!   adds the missing indices of the same code. Pages are never re-encoded.
//! - Every page write is a new generation in fresh slots. Each stored shard starts with its generation
//!   (8-byte fence); a read accepts a shard only if the fence matches, so a late write landing in a
//!   reused slot can cost a shard but never return wrong data.
//! - A write commits after K + ceil(parity/2) ACKs (on a shortage: once all answered, with >= K).
//!   Writes still running keep going after the commit: shard Pending → Stored (late ACK) or Missing.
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
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::{Duration, Instant};

pub const EIO: u32 = 5;

/// Data shards; the code has K parity shards too.
pub const K: usize = 4;
pub const N: usize = 2 * K;
const CLASS: u32 = 256; // slot size granularity
const FENCE: usize = 8;
const OP_READ: u8 = 1;
const OP_WRITE: u8 = 2;
/// Requests queued or in flight per donor; beyond that callers wait and placement avoids the donor.
const INFLIGHT: usize = 256;
/// Lossy reads ask at most this many bytes per message, so a reply fits one SCTP packet.
const READ_CHUNK: usize = 1024;
/// First lossy-read retry after this, then doubling.
const RETRY: Duration = Duration::from_millis(100);
const REPAIR_CONCURRENCY: usize = 4;

pub struct Config {
    pub device_size: u64,
    /// How long a disconnected donor keeps its shards (it may come back with its memory intact).
    pub grace: Duration,
    pub op_timeout: Duration,
}

// ---- donor link ------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Chan {
    /// reliable DataChannel: writes
    Rel,
    /// unordered, maxRetransmits 0: reads
    Lossy,
}

/// Traffic classes, sent in this order: reads, NBD writes, background (repair).
#[derive(Clone, Copy, PartialEq, Debug)]
enum Class {
    Read = 0,
    Write = 1,
    Bg = 2,
}

struct Out {
    chan: Chan,
    frame: Vec<u8>,
    cancel: Option<Arc<AtomicBool>>,
}

/// One live donor peer. Frames: op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload.
/// A caller takes an in-flight permit (backpressure), then queues the frame; the transport takes frames
/// with `next_out` and hands replies to `on_reply`.
pub struct Link {
    q: [mpsc::Sender<Out>; 3],
    rx: tokio::sync::Mutex<[mpsc::Receiver<Out>; 3]>,
    permits: Semaphore,
    pending: Mutex<HashMap<u32, oneshot::Sender<Vec<u8>>>>,
    next: AtomicU32,
    pub retries: AtomicU64,
    pub canceled: AtomicU64,
}

impl Link {
    pub fn new() -> Self {
        let [(t0, r0), (t1, r1), (t2, r2)] = [(); 3].map(|_| mpsc::channel(INFLIGHT));
        Link {
            q: [t0, t1, t2],
            rx: tokio::sync::Mutex::new([r0, r1, r2]),
            permits: Semaphore::new(INFLIGHT),
            pending: Mutex::default(),
            next: AtomicU32::new(1),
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
            if o.cancel.as_ref().is_some_and(|c| c.load(Relaxed)) {
                self.canceled.fetch_add(1, Relaxed);
                self.pending
                    .lock()
                    .unwrap()
                    .remove(&u32::from_be_bytes(o.frame[4..8].try_into().unwrap()));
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

    fn saturated(&self) -> bool {
        self.permits.available_permits() == 0
    }

    /// Writes go once on the reliable channel; reads go on the lossy one and are retried after
    /// RETRY, 2×RETRY, … until `t`.
    async fn call(
        &self,
        class: Class,
        op: u8,
        off: u32,
        payload: &[u8],
        len: u32,
        cancel: Option<&Arc<AtomicBool>>,
        t: Duration,
    ) -> Option<Vec<u8>> {
        let chan = if op == OP_READ {
            Chan::Lossy
        } else {
            Chan::Rel
        };
        tokio::time::timeout(t, async {
            let _permit = self.permits.acquire().await.ok()?;
            for attempt in 0..16 {
                if attempt > 0 {
                    self.retries.fetch_add(1, Relaxed);
                }
                let id = self.next.fetch_add(1, Relaxed);
                let (tx, rx) = oneshot::channel();
                self.pending.lock().unwrap().insert(id, tx);
                let mut frame = Vec::with_capacity(16 + payload.len());
                frame.extend_from_slice(&[op, 0, 0, 0]);
                for v in [id, off, len] {
                    frame.extend_from_slice(&v.to_be_bytes());
                }
                frame.extend_from_slice(payload);
                // never blocks: each queue holds as many frames as there are permits
                self.q[class as usize]
                    .send(Out {
                        chan,
                        frame,
                        cancel: cancel.cloned(),
                    })
                    .await
                    .ok()?;
                let after = if chan == Chan::Lossy {
                    RETRY * (1 << attempt)
                } else {
                    t
                };
                let r = tokio::time::timeout(after, rx).await;
                self.pending.lock().unwrap().remove(&id);
                match r {
                    Ok(r) => return r.ok(),             // reply, or error/canceled/link failed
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
    fn alloc(&mut self, len: usize) -> Option<Slot> {
        let size = (len as u32).div_ceil(CLASS).max(1) * CLASS;
        let slot = if let Some(off) = self.free.get_mut(&size).and_then(|v| v.pop()) {
            Slot { off, size }
        } else if self.bump as u64 + size as u64 <= self.cap as u64 {
            self.bump += size;
            Slot {
                off: self.bump - size,
                size,
            }
        } else {
            // take a bigger free slot whole (wastes the rest until it is freed)
            let (&s, v) = self.free.range_mut(size..).find(|(_, v)| !v.is_empty())?;
            Slot {
                off: v.pop()?,
                size: s,
            }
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

/// Shard index i of the 4+4 code; None = never placed.
type Shards = [Option<Shard>; N];

enum Body {
    Fill(u8),
    Coded {
        comp: bool,
        clen: u16,
        shards: Shards,
    },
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

    /// Up to `n` live donors except `skip`, unsaturated and emptiest first, each with a fresh slot.
    fn targets(&mut self, n: usize, len: usize, skip: &[u32]) -> Vec<(u32, Slot, Arc<Link>)> {
        let mut c: Vec<(bool, u64, u32)> = self
            .donors
            .iter()
            .filter(|(id, _)| !skip.contains(id))
            .filter_map(|(&id, d)| Some((d.link.as_ref()?.saturated(), d.alloc.used, id)))
            .collect();
        c.sort();
        c.into_iter()
            .filter_map(|(_, _, id)| {
                let d = self.donors.get_mut(&id)?;
                Some((id, d.alloc.alloc(len)?, d.link.clone()?))
            })
            .take(n)
            .collect()
    }

    /// Shard indices to repair (failed, or on a lost donor) and the donors holding the others.
    fn damage(&self, shards: &Shards) -> (Vec<usize>, Vec<u32>) {
        let (mut need, mut holders) = (vec![], vec![]);
        for (i, s) in shards.iter().enumerate() {
            match s {
                Some(s) if s.st != St::Missing && self.donors.contains_key(&s.donor) => {
                    holders.push(s.donor)
                }
                _ => need.push(i),
            }
        }
        (need, holders)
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
    stale: AtomicU64,
}

pub struct Store {
    pub cfg: Config,
    inner: Mutex<Inner>,
    next_gen: AtomicU64,
    c: Counters,
    repair_backlog: AtomicU64,
}

fn fenced(gn: u64, shard: &[u8]) -> Vec<u8> {
    [&gn.to_be_bytes()[..], shard].concat()
}

impl Store {
    pub fn new(cfg: Config) -> Arc<Self> {
        Arc::new(Store {
            cfg,
            inner: Mutex::default(),
            next_gen: AtomicU64::new(1),
            c: Counters::default(),
            repair_backlog: AtomicU64::new(0),
        })
    }

    // ---- donors ----

    /// Attaches a peer. Same token as a known donor = reconnect with memory intact (resume).
    pub fn attach(&self, token: &str, cap: u64, label: &str, link: Arc<Link>) -> (u32, bool) {
        let mut g = self.inner.lock().unwrap();
        if let Some((&id, d)) = g
            .donors
            .iter_mut()
            .find(|(_, d)| d.token == token && d.cap == cap)
        {
            if let Some(old) = d.link.replace(link) {
                old.fail_all();
            }
            d.down_since = None;
            info!("donor {id} resumed");
            return (id, true);
        }
        g.next_donor += 1;
        let id = g.next_donor;
        let alloc = Alloc {
            cap: cap as u32,
            bump: 0,
            free: BTreeMap::new(),
            used: 0,
        };
        g.donors.insert(
            id,
            Donor {
                token: token.into(),
                label: label.into(),
                cap,
                link: Some(link),
                down_since: None,
                alloc,
            },
        );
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
    }

    /// Forgets donors whose grace ran out.
    fn expire(&self) {
        let mut g = self.inner.lock().unwrap();
        let grace = self.cfg.grace;
        g.donors.retain(|id, d| {
            let keep = d.down_since.is_none_or(|t| t.elapsed() <= grace);
            if !keep {
                warn!("donor {id} lost (grace expired)");
            }
            keep
        });
    }

    // ---- write ----

    /// Switches the page to generation `gn` if newer. Marks the old generation obsolete (dropping its
    /// queued writes) and frees its settled slots; Pending ones are freed when their write resolves.
    fn commit(&self, pno: u64, gn: u64, body: Body, obsolete: Arc<AtomicBool>) -> bool {
        let mut g = self.inner.lock().unwrap();
        if g.pages.get(&pno).is_some_and(|p| p.gn > gn) {
            self.c.stale.fetch_add(1, Relaxed);
            return false;
        }
        if let Some(old) = g.pages.insert(pno, Page { gn, body, obsolete }) {
            old.obsolete.store(true, Relaxed);
            if let Body::Coded { shards, .. } = old.body {
                for s in shards.iter().flatten().filter(|s| s.st != St::Pending) {
                    g.release(s.donor, s.slot);
                }
            }
        }
        true
    }

    /// A shard write that was still running at commit time finished.
    fn resolved(&self, pno: u64, gn: u64, i: usize, donor: u32, slot: Slot, ok: bool) {
        let mut g = self.inner.lock().unwrap();
        if let Some(Page {
            gn: cur,
            body: Body::Coded { shards, .. },
            ..
        }) = g.pages.get_mut(&pno)
        {
            if let Some(s) = shards[i]
                .as_mut()
                .filter(|s| *cur == gn && s.donor == donor && s.slot == slot)
            {
                s.st = if ok { St::Stored } else { St::Missing };
                return;
            }
        }
        g.release(donor, slot); // superseded or never committed: nothing references the slot any more
    }

    /// Writes one whole page as a new generation on up to N live donors (at least K).
    async fn write_page(self: &Arc<Self>, pno: u64, data: &[u8]) -> Result<(), u32> {
        let gn = self.next_gen.fetch_add(1, Relaxed);
        let obsolete = Arc::new(AtomicBool::new(false));
        if let Some(b) = codec::same_filled(data) {
            self.commit(pno, gn, Body::Fill(b), obsolete);
            return Ok(());
        }
        let (comp, c) = codec::compress(data);
        let coded = codec::split(&c, K, N - K);
        let len = FENCE + codec::shard_len(c.len(), K);
        for _attempt in 0..2 {
            let targets = self.inner.lock().unwrap().targets(N, len, &[]);
            if targets.len() < K {
                let mut g = self.inner.lock().unwrap();
                targets.iter().for_each(|&(d, s, _)| g.release(d, s));
                return Err(EIO);
            }
            let t = self.cfg.op_timeout;
            let mut running: FuturesUnordered<_> = targets
                .iter()
                .enumerate()
                .map(|(i, (_, s, l))| {
                    let (l, off, ob, payload) =
                        (l.clone(), s.off, obsolete.clone(), fenced(gn, &coded[i]));
                    async move {
                        (
                            i,
                            l.call(
                                Class::Write,
                                OP_WRITE,
                                off,
                                &payload,
                                payload.len() as u32,
                                Some(&ob),
                                t,
                            )
                            .await
                            .is_some(),
                        )
                    }
                })
                .collect();
            let target = K + (targets.len() - K).div_ceil(2);
            let mut shards: Shards = [None; N];
            for (i, &(donor, slot, _)) in targets.iter().enumerate() {
                shards[i] = Some(Shard {
                    donor,
                    slot,
                    st: St::Pending,
                });
            }
            let mut acks = 0;
            while acks < target {
                let Some((i, ok)) = running.next().await else {
                    break;
                };
                shards[i].as_mut().unwrap().st = if ok { St::Stored } else { St::Missing };
                acks += ok as usize;
            }
            let committed = acks >= K
                && self.commit(
                    pno,
                    gn,
                    Body::Coded {
                        comp,
                        clen: c.len() as u16,
                        shards,
                    },
                    obsolete.clone(),
                );
            if !committed {
                obsolete.store(true, Relaxed);
                let mut g = self.inner.lock().unwrap();
                for s in shards.iter().flatten().filter(|s| s.st != St::Pending) {
                    g.release(s.donor, s.slot);
                }
            }
            // writes still running keep going; the outcome updates the page (late ACK) or frees the slot
            let s = self.clone();
            tokio::spawn(async move {
                while let Some((i, ok)) = running.next().await {
                    let sh = shards[i].unwrap();
                    s.resolved(pno, gn, i, sh.donor, sh.slot, ok);
                }
            });
            if acks >= K {
                return Ok(()); // committed, or superseded by a newer generation
            }
            warn!("page {pno}: {acks}/{} ACKs, retrying", targets.len());
        }
        Err(EIO)
    }

    // ---- read ----

    /// The page bytes and generation: asks every live shard at once, the first K with the right fence win.
    async fn read_page(&self, pno: u64, class: Class) -> Result<(Vec<u8>, u64), u32> {
        let (gn, comp, clen, cands) = {
            let g = self.inner.lock().unwrap();
            let Some(p) = g.pages.get(&pno) else {
                return Ok((vec![0; PAGE], 0));
            };
            let (comp, clen, shards) = match &p.body {
                Body::Fill(b) => return Ok((vec![*b; PAGE], p.gn)),
                Body::Coded { comp, clen, shards } => (*comp, *clen as usize, shards),
            };
            let cands: Vec<_> = shards
                .iter()
                .enumerate()
                .filter_map(|(i, s)| {
                    s.filter(|s| s.st != St::Missing)
                        .and_then(|s| Some((i, s.slot, g.live(s.donor)?)))
                })
                .collect();
            (p.gn, comp, clen, cands)
        };
        if cands.len() < K {
            return Err(EIO);
        }
        let n = FENCE + codec::shard_len(clen, K);
        let t = self.cfg.op_timeout;
        let mut running: FuturesUnordered<_> = cands
            .into_iter()
            .map(|(i, s, l)| async move {
                let parts = (0..n).step_by(READ_CHUNK).map(|o| {
                    l.call(
                        class,
                        OP_READ,
                        s.off + o as u32,
                        &[],
                        READ_CHUNK.min(n - o) as u32,
                        None,
                        t,
                    )
                });
                (
                    i,
                    futures::future::join_all(parts)
                        .await
                        .into_iter()
                        .collect::<Option<Vec<_>>>()
                        .map(|p| p.concat()),
                )
            })
            .collect();
        let mut got: Vec<Option<Vec<u8>>> = vec![None; N];
        let mut ok = 0;
        while ok < K {
            match running.next().await {
                None => return Err(EIO),
                Some((i, Some(b))) if b.len() == n && b[..FENCE] == gn.to_be_bytes() => {
                    got[i] = Some(b[FENCE..].to_vec());
                    ok += 1;
                }
                Some((_, Some(_))) => {
                    self.c.fence_rejects.fetch_add(1, Relaxed);
                }
                Some((_, None)) => {}
            }
        }
        let c = codec::join(got, K, N - K, clen).ok_or(EIO)?;
        Ok((codec::decompress(comp, &c).ok_or(EIO)?, gn))
    }

    // ---- NBD-facing: whole pages only ----

    pub async fn read(&self, first: u64, count: u64) -> Result<Vec<u8>, u32> {
        self.c.reads.fetch_add(1, Relaxed);
        let pages = futures::future::join_all(
            (first..first + count).map(|p| self.read_page(p, Class::Read)),
        )
        .await;
        let r = pages
            .into_iter()
            .map(|p| p.map(|p| p.0))
            .collect::<Result<Vec<_>, u32>>()
            .map(|v| v.concat());
        if r.is_err() {
            self.c.read_err.fetch_add(1, Relaxed);
        }
        r
    }

    /// data = None writes zeroes (TRIM / WRITE_ZEROES).
    pub async fn write(
        self: &Arc<Self>,
        first: u64,
        count: u64,
        data: Option<&[u8]>,
    ) -> Result<(), u32> {
        self.c.writes.fetch_add(1, Relaxed);
        let zero = [0u8; PAGE];
        let r = futures::future::join_all((0..count).map(|i| {
            let page = data.map_or(&zero[..], |d| &d[i as usize * PAGE..][..PAGE]);
            self.write_page(first + i, page)
        }))
        .await;
        let r = r.into_iter().collect::<Result<(), u32>>();
        if r.is_err() {
            self.c.write_err.fetch_add(1, Relaxed);
        }
        r
    }

    // ---- maintenance: grace expiry and repair ----

    /// Runs forever: grace expiry once a second, and (independently) repair passes.
    pub async fn maintain(self: Arc<Self>) {
        let s = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                s.expire();
            }
        });
        loop {
            self.repair_pass().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Repairs every damaged page that has somewhere to go, fewest surviving shards first,
    /// REPAIR_CONCURRENCY pages at a time, as background traffic.
    async fn repair_pass(self: &Arc<Self>) {
        let plan = self.plan();
        self.repair_backlog.store(plan.len() as u64, Relaxed);
        futures::stream::iter(plan)
            .for_each_concurrent(REPAIR_CONCURRENCY, |(_, pno, gn)| async move {
                let _ = self.repair_page(pno, gn).await;
            })
            .await;
    }

    /// Damaged readable pages for which a live donor without a shard of the page exists.
    fn plan(&self) -> Vec<(usize, u64, u64)> {
        let g = self.inner.lock().unwrap();
        let live: Vec<u32> = g
            .donors
            .iter()
            .filter(|(_, d)| d.link.is_some())
            .map(|(&id, _)| id)
            .collect();
        let mut plan = vec![];
        for (&pno, p) in &g.pages {
            let Body::Coded { shards, .. } = &p.body else {
                continue;
            };
            let (need, holders) = g.damage(shards);
            if !need.is_empty() && holders.len() >= K && live.iter().any(|d| !holders.contains(d)) {
                plan.push((holders.len(), pno, p.gn));
            }
        }
        plan.sort_unstable();
        plan
    }

    /// Writes the missing shard indices of generation `gn` (same bytes: LZ4 and RS are deterministic)
    /// to donors holding no shard of the page, and adds them if the page is still at `gn`.
    async fn repair_page(self: &Arc<Self>, pno: u64, gn: u64) -> Result<(), u32> {
        let (data, g) = self.read_page(pno, Class::Bg).await?;
        if g != gn {
            return Ok(());
        }
        let (comp, c) = codec::compress(&data);
        let len = FENCE + codec::shard_len(c.len(), K);
        let (jobs, obsolete) = {
            let mut g = self.inner.lock().unwrap();
            let Some(Page {
                gn: cur,
                body: Body::Coded { shards, .. },
                obsolete,
            }) = g.pages.get(&pno)
            else {
                return Ok(());
            };
            if *cur != gn {
                return Ok(());
            }
            let ((need, holders), obsolete) = (g.damage(shards), obsolete.clone());
            let targets = g.targets(need.len(), len, &holders);
            (need.into_iter().zip(targets).collect::<Vec<_>>(), obsolete)
        };
        let coded = codec::split(&c, K, N - K);
        let t = self.cfg.op_timeout;
        let results =
            futures::future::join_all(jobs.into_iter().map(|(i, (donor, slot, link))| {
                let payload = fenced(gn, &coded[i]);
                let ob = obsolete.clone();
                async move {
                    (
                        i,
                        donor,
                        slot,
                        link.call(
                            Class::Bg,
                            OP_WRITE,
                            slot.off,
                            &payload,
                            payload.len() as u32,
                            Some(&ob),
                            t,
                        )
                        .await
                        .is_some(),
                    )
                }
            }))
            .await;
        let mut g = self.inner.lock().unwrap();
        for (i, donor, slot, ok) in results {
            let swap = match g.pages.get_mut(&pno) {
                Some(Page {
                    gn: cur,
                    body:
                        Body::Coded {
                            comp: pc, shards, ..
                        },
                    ..
                }) if ok && *cur == gn && *pc == comp => {
                    shards[i].is_none_or(|s| s.st != St::Pending).then(|| {
                        shards[i].replace(Shard {
                            donor,
                            slot,
                            st: St::Stored,
                        })
                    })
                }
                _ => None,
            };
            match swap {
                Some(old) => {
                    if let Some(o) = old {
                        g.release(o.donor, o.slot);
                    }
                    self.c.repaired_shards.fetch_add(1, Relaxed);
                }
                None => g.release(donor, slot),
            }
        }
        Ok(())
    }

    // ---- status snapshot (pushed to the control server) ----

    pub fn status(&self) -> Status {
        let g = self.inner.lock().unwrap();
        let mut s = Status {
            device_size: self.cfg.device_size,
            ..Default::default()
        };
        for p in g.pages.values() {
            let Body::Coded { shards, .. } = &p.body else {
                s.pages_filled += !matches!(p.body, Body::Fill(0)) as u64;
                continue;
            };
            s.pages_coded += 1;
            let live = shards
                .iter()
                .flatten()
                .filter(|sh| sh.st != St::Missing && g.live(sh.donor).is_some())
                .count();
            *s.live_shards.entry(live as u8).or_default() += 1;
            s.stored_bytes += shards
                .iter()
                .flatten()
                .map(|sh| sh.slot.size as u64)
                .sum::<u64>();
            s.pages_pending += shards.iter().flatten().any(|sh| sh.st == St::Pending) as u64;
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
                grace_left: d
                    .down_since
                    .map(|t| self.cfg.grace.saturating_sub(t.elapsed()).as_secs()),
            });
        }
        let c = &self.c;
        s.repair_backlog = self.repair_backlog.load(Relaxed);
        s.repaired_shards = c.repaired_shards.load(Relaxed);
        s.reads = c.reads.load(Relaxed);
        s.writes = c.writes.load(Relaxed);
        s.read_err = c.read_err.load(Relaxed);
        s.write_err = c.write_err.load(Relaxed);
        s.fence_rejects = c.fence_rejects.load(Relaxed);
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
    /// coded pages by number of shards on live donors (fewer than 4 = unreadable now)
    pub live_shards: BTreeMap<u8, u64>,
    repair_backlog: u64,
    pub repaired_shards: u64,
    reads: u64,
    writes: u64,
    pub read_err: u64,
    pub write_err: u64,
    pub fence_rejects: u64,
    read_retries: u64,
    pub canceled: u64,
    pub stale: u64,
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
