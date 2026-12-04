//! Deterministic coordinator tests: in-memory fake donors behind the real `Link`, Tokio paused time.

use super::*;
use std::sync::atomic::AtomicUsize;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const CAP: u64 = 1 << 20;
const MS: Duration = Duration::from_millis(1);

/// A fake browser: a byte array served through a real Link, with knobs for delays and faults.
struct Fake {
    mem: Mutex<Vec<u8>>,
    /// reply (and, for writes, land) after this long
    rdelay: Mutex<Duration>,
    wdelay: Mutex<Duration>,
    /// silently drop this many upcoming read frames (lossy channel)
    drop_reads: AtomicUsize,
    fail_writes: AtomicBool,
    /// false = the transport stops taking frames (queue fills up)
    run: watch::Sender<bool>,
}

struct Peer {
    fake: Arc<Fake>,
    link: Arc<Link>,
    id: u32,
    task: JoinHandle<()>,
}

struct T {
    store: Arc<Store>,
    peers: Vec<Peer>,
}

fn cfg() -> Config {
    Config {
        device_size: 64 << 20,
        grace: Duration::from_secs(10),
        op_timeout: Duration::from_secs(2),
        write_timeout: Duration::from_secs(2),
        hedge: 300 * MS,
        reserve: 0.1,
        inflight: 16,
        repair_pages_per_sec: 1000,
        retry: Retry { min: 50 * MS, max: 500 * MS },
    }
}

fn serve(fake: Arc<Fake>, link: Arc<Link>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut run = fake.run.subscribe();
        loop {
            let _ = run.wait_for(|r| *r).await;
            let Some((chan, f)) = link.next_out().await else {
                return;
            };
            let (op, off, len) = (
                f[0],
                u32::from_be_bytes(f[8..12].try_into().unwrap()) as usize,
                u32::from_be_bytes(f[12..16].try_into().unwrap()) as usize,
            );
            assert_eq!(chan, if op == OP_READ { Chan::Lossy } else { Chan::Rel });
            if op == OP_READ && fake.drop_reads.load(Relaxed) > 0 {
                fake.drop_reads.fetch_sub(1, Relaxed);
                continue;
            }
            let delay = *if op == OP_READ { &fake.rdelay } else { &fake.wdelay }.lock().unwrap();
            let (fake, link) = (fake.clone(), link.clone());
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let mut r = f[..16].to_vec();
                r[0] |= 0x80;
                if op == OP_READ {
                    r.extend_from_slice(&fake.mem.lock().unwrap()[off..off + len]);
                } else if fake.fail_writes.load(Relaxed) {
                    r[1] = 22;
                } else {
                    fake.mem.lock().unwrap()[off..off + len].copy_from_slice(&f[16..]);
                }
                link.on_reply(&r);
            });
        }
    })
}

impl T {
    fn new(n: usize) -> Self {
        let mut t = T { store: Store::new(cfg()), peers: vec![] };
        for _ in 0..n {
            t.add();
        }
        t
    }

    fn add(&mut self) -> usize {
        let fake = Arc::new(Fake {
            mem: Mutex::new(vec![0; CAP as usize]),
            rdelay: Mutex::new(MS),
            wdelay: Mutex::new(MS),
            drop_reads: AtomicUsize::new(0),
            fail_writes: AtomicBool::new(false),
            run: watch::channel(true).0,
        });
        let i = self.peers.len();
        let link = Arc::new(Link::new(self.store.cfg.retry, self.store.cfg.inflight));
        let (id, resumed) = self.store.attach(&format!("token-{i}"), CAP, "fake", link.clone());
        assert!(!resumed);
        let task = serve(fake.clone(), link.clone());
        self.peers.push(Peer { fake, link, id, task });
        i
    }

    /// Connection lost (memory kept, grace starts).
    fn disconnect(&mut self, i: usize) {
        let p = &self.peers[i];
        p.task.abort();
        self.store.detach(p.id, &p.link, false);
    }

    /// Same page reconnects: same token, new link, memory intact.
    fn reconnect(&mut self, i: usize) {
        let p = &mut self.peers[i];
        p.link = Arc::new(Link::new(self.store.cfg.retry, self.store.cfg.inflight));
        assert_eq!(self.store.attach(&format!("token-{i}"), CAP, "fake", p.link.clone()), (p.id, true));
        p.task = serve(p.fake.clone(), p.link.clone());
    }

    fn by_id(&self, id: u32) -> &Fake {
        &self.peers.iter().find(|p| p.id == id).unwrap().fake
    }

    fn shards(&self, pno: u64) -> Vec<Shard> {
        match &self.store.inner.lock().unwrap().pages[&pno].body {
            Body::Coded { shards, .. } => shards.clone(),
            Body::Fill(_) => vec![],
        }
    }

    /// No leaked or double-freed slots: donor usage equals what the page table references.
    fn check_alloc(&self) {
        let g = self.store.inner.lock().unwrap();
        let mut want: HashMap<u32, u64> = HashMap::new();
        for p in g.pages.values() {
            if let Body::Coded { shards, .. } = &p.body {
                for s in shards {
                    *want.entry(s.donor).or_default() += s.slot.size as u64;
                }
            }
        }
        for (id, d) in &g.donors {
            assert_eq!(d.alloc.used, want.get(id).copied().unwrap_or(0), "donor {id} usage");
        }
    }
}

/// Page i of seed s: random, text, same-filled, or 1 KiB random + zeros (like scripts/check.py).
fn page(s: u64, i: u64) -> Vec<u8> {
    let mut x = s.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ i.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1;
    let mut rnd = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x as u8
    };
    match i % 4 {
        0 => (0..PAGE).map(|_| rnd()).collect(),
        1 => format!("page {i} seed {s} ").into_bytes().into_iter().cycle().take(PAGE).collect(),
        2 => vec![(s + i) as u8; PAGE],
        _ => (0..PAGE).map(|j| if j < 1024 { rnd() } else { 0 }).collect(),
    }
}

async fn write_pages(t: &T, s: u64, pages: std::ops::Range<u64>) {
    let n = pages.end - pages.start;
    let data: Vec<u8> = pages.clone().flat_map(|i| page(s, i)).collect();
    t.store.write(pages.start * PAGE as u64, n as usize * PAGE, Some(&data)).await.unwrap();
}

async fn verify(t: &T, s: u64, pages: std::ops::Range<u64>) {
    for i in pages {
        assert_eq!(t.store.read(i * PAGE as u64, PAGE).await.unwrap(), page(s, i), "page {i}");
    }
}

/// Lets every outstanding fake reply and tail task finish.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(5)).await;
}

#[tokio::test(start_paused = true)]
async fn read_write_single_and_full_cluster() {
    for (n, shape) in [(1, "1+0"), (8, "4+4")] {
        let t = T::new(n);
        assert_eq!(t.store.read(0, 100).await.unwrap(), vec![0; 100]); // never written
        write_pages(&t, 1, 0..64).await;
        // unaligned partial write (read-modify-write) and a trim
        let junk = vec![0xAB; 5000];
        t.store.write(10 * PAGE as u64 + 100, junk.len(), Some(&junk)).await.unwrap();
        t.store.write(20 * PAGE as u64, PAGE, None).await.unwrap();
        let mut want: Vec<u8> = (0..64).flat_map(|i| page(1, i)).collect();
        want[10 * PAGE + 100..10 * PAGE + 5100].fill(0xAB);
        want[20 * PAGE..21 * PAGE].fill(0);
        assert_eq!(t.store.read(0, want.len()).await.unwrap(), want);
        settle().await;
        let s = t.store.status();
        assert_eq!(s.shapes.keys().collect::<Vec<_>>(), [shape]);
        assert_eq!((s.pages_pending, s.degraded, s.write_err, s.read_err, s.fence_rejects), (0, 0, 0, 0, 0));
        t.check_alloc();
    }
}

#[tokio::test(start_paused = true)]
async fn commit_at_target_then_late_ack_without_repair() {
    let t = T::new(8);
    for i in [0, 1] {
        *t.peers[i].fake.wdelay.lock().unwrap() = Duration::from_secs(1);
    }
    let t0 = Instant::now();
    t.store.write(0, PAGE, Some(&page(1, 0))).await.unwrap();
    assert!(t0.elapsed() < 100 * MS, "commits at 6 of 8 ACKs, not waiting for slow donors");
    let st: Vec<St> = t.shards(0).iter().map(|s| s.st).collect();
    assert_eq!(st.iter().filter(|&&s| s == St::Pending).count(), 2);
    assert!(t.store.plan().is_empty(), "pending shards are not repaired");
    verify(&t, 1, 0..1).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(t.shards(0).iter().all(|s| s.st == St::Stored), "late ACKs land in the committed generation");
    // fewer fast donors than the target: it waits for slow ones rather than committing at k
    for i in 0..4 {
        *t.peers[i].fake.wdelay.lock().unwrap() = Duration::from_secs(1);
    }
    let t0 = Instant::now();
    t.store.write(PAGE as u64, PAGE, Some(&page(1, 4))).await.unwrap();
    assert!(t0.elapsed() >= Duration::from_secs(1));
    tokio::time::sleep(10 * MS).await;
    assert!(t.shards(1).iter().all(|s| s.st == St::Stored));
    t.check_alloc();
}

#[tokio::test(start_paused = true)]
async fn failed_shards_are_repaired_in_place() {
    let t = T::new(8);
    t.peers[0].fake.fail_writes.store(true, Relaxed);
    write_pages(&t, 2, 0..32).await;
    settle().await;
    let missing = |t: &T| (0..32).flat_map(|p| t.shards(p)).filter(|s| s.st == St::Missing).count();
    let m = missing(&t);
    assert!(m > 0);
    t.peers[0].fake.fail_writes.store(false, Relaxed);
    t.store.repair_round().await;
    let s = t.store.status();
    assert_eq!((missing(&t), s.repaired_shards as usize, s.reencoded), (0, m, 0));
    assert!(t.store.plan().is_empty());
    verify(&t, 2, 0..32).await;
    t.check_alloc();
}

#[tokio::test(start_paused = true)]
async fn dropped_donor_resume_and_loss() {
    let mut t = T::new(9);
    write_pages(&t, 3, 0..32).await;
    settle().await;
    // back within grace: nothing to repair
    t.disconnect(0);
    verify(&t, 3, 0..32).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    t.reconnect(0);
    t.store.repair_round().await;
    assert_eq!((t.store.status().repaired_shards, t.store.status().reencoded), (0, 0));
    // gone for good: its shards are rebuilt on the spare donor, same generation and shape
    t.disconnect(0);
    tokio::time::sleep(Duration::from_secs(11)).await;
    t.store.repair_round().await;
    let s = t.store.status();
    assert!(s.repaired_shards > 0);
    assert_eq!((s.reencoded, s.degraded, s.shapes.keys().collect::<Vec<_>>()), (0, 0, vec![&"4+4".to_string()]));
    verify(&t, 3, 0..32).await;
    t.check_alloc();
    // everything gone: EIO, never wrong data
    for i in 1..9 {
        t.disconnect(i);
    }
    assert_eq!(t.store.read(0, PAGE).await, Err(EIO));
}

#[tokio::test(start_paused = true)]
async fn growing_cluster_reencodes_to_wider_shape() {
    let mut t = T::new(1);
    write_pages(&t, 4, 0..16).await;
    // donors join one by one: 1+0 → 1+1 → 1+2 → 2+2 → 2+3 → 3+3 → 3+4 → 4+4 (same parity, larger k counts too)
    for n in 2..=8 {
        t.add();
        tokio::time::sleep(10 * MS).await; // late ACKs of the last round land (pages with Pending shards wait)
        t.store.repair_round().await;
        let s = t.store.status();
        let (k, m) = codec::shape(n);
        assert_eq!(s.shapes.keys().collect::<Vec<_>>(), [&format!("{k}+{m}")]);
    }
    assert_eq!(t.store.status().reencoded, 7 * 12); // 4 of 16 pages are same-filled
    settle().await;
    verify(&t, 4, 0..16).await;
    t.check_alloc();
}

#[tokio::test(start_paused = true)]
async fn saturated_donor_is_avoided_and_reads_go_first() {
    let t = T::new(9);
    t.peers[0].fake.run.send_replace(false); // transport stalls: its queue fills up
    for b in 0..8 {
        write_pages(&t, 5, b * 8..b * 8 + 8).await; // small bursts: the others keep up
    }
    assert!(t.peers[0].link.saturated(Class::Write));
    let on0 = (0..64).filter(|&p| t.shards(p).iter().any(|s| s.donor == t.peers[0].id)).count();
    assert_eq!(on0, cfg().inflight, "once saturated, new pages avoid the donor");
    verify(&t, 5, 0..64).await;
    t.peers[0].fake.run.send_replace(true);
    settle().await;
    t.check_alloc();

    // class priority on one link: queued background and write frames wait behind a read
    let l = Arc::new(Link::new(cfg().retry, 4));
    for (class, op) in [(Class::Bg, OP_WRITE), (Class::Write, OP_WRITE), (Class::Read, OP_READ)] {
        let l = l.clone();
        tokio::spawn(async move { l.call(class, op, 0, &[], 0, &vec![], Duration::from_secs(1)).await });
    }
    tokio::task::yield_now().await;
    let ops: Vec<Chan> = [(); 3].map(|_| futures::FutureExt::now_or_never(l.next_out()).flatten().unwrap().0).into();
    assert_eq!(ops, [Chan::Lossy, Chan::Rel, Chan::Rel]);
}

#[tokio::test(start_paused = true)]
async fn superseded_generation_cancels_queued_writes() {
    let t = T::new(9);
    t.peers[0].fake.run.send_replace(false);
    write_pages(&t, 6, 0..8).await; // commits without donor 0; its shards stay queued
    write_pages(&t, 7, 0..8).await; // new generation: the queued ones are obsolete
    t.peers[0].fake.run.send_replace(true);
    settle().await;
    let canceled = t.peers[0].link.canceled.load(Relaxed);
    assert!(canceled > 0);
    assert_eq!(t.store.status().canceled, canceled);
    verify(&t, 7, 0..8).await;
    t.check_alloc();
}

#[tokio::test(start_paused = true)]
async fn late_write_into_reused_slot_is_fenced() {
    let t = T::new(8);
    let slow = &t.peers[0];
    *slow.fake.wdelay.lock().unwrap() = Duration::from_secs(3); // longer than write_timeout
    // page 0: donor 0's write times out (Missing, slot freed) but is still on its way
    t.store.write(0, PAGE, Some(&page(8, 0))).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let s0 = t.shards(0).into_iter().find(|s| s.donor == slow.id).unwrap();
    assert_eq!(s0.st, St::Missing);
    // trimming page 0 frees the slot (the write is still on its way); page 1 (same shard size)
    // reuses it, then the old write lands on top of it
    t.store.write(0, PAGE, None).await.unwrap();
    *slow.fake.wdelay.lock().unwrap() = MS;
    t.store.write(PAGE as u64, PAGE, Some(&page(9, 0))).await.unwrap();
    let s1 = t.shards(1).into_iter().find(|s| s.donor == slow.id).unwrap();
    assert_eq!((s1.slot, s1.st), (s0.slot, St::Stored));
    tokio::time::sleep(Duration::from_secs(2)).await;
    // force the read to need donor 0's shard: 3 other holders drop reads
    for s in t.shards(1).iter().filter(|s| s.donor != slow.id).take(3) {
        t.by_id(s.donor).drop_reads.store(1000, Relaxed);
    }
    assert_eq!(t.store.read(PAGE as u64, PAGE).await.unwrap(), page(9, 0));
    assert!(t.store.status().fence_rejects >= 1);
    // with one more holder silent: not enough correct shards → EIO, not the stale bytes
    let s = t.shards(1).into_iter().find(|s| s.donor != slow.id && t.by_id(s.donor).drop_reads.load(Relaxed) == 0).unwrap();
    t.by_id(s.donor).drop_reads.store(1000, Relaxed);
    assert_eq!(t.store.read(PAGE as u64, PAGE).await, Err(EIO));
}

#[tokio::test(start_paused = true)]
async fn racing_writes_newest_generation_wins() {
    let t = T::new(8);
    for p in &t.peers {
        *p.fake.wdelay.lock().unwrap() = Duration::from_secs(1);
    }
    let (s, a) = (t.store.clone(), page(10, 0));
    let older = tokio::spawn(async move { s.write(0, PAGE, Some(&a)).await });
    tokio::task::yield_now().await; // older write's frames are in flight with the 1 s delay
    for p in &t.peers {
        *p.fake.wdelay.lock().unwrap() = MS;
    }
    t.store.write(0, PAGE, Some(&page(11, 0))).await.unwrap();
    older.await.unwrap().unwrap(); // superseded, not an error
    assert_eq!(t.store.status().stale, 1);
    verify(&t, 11, 0..1).await;
    // a re-encode that loses the race to an NBD write does not commit
    let gn = t.store.inner.lock().unwrap().pages[&0].gn;
    t.store.write(0, PAGE, Some(&page(12, 0))).await.unwrap();
    t.store.reencode(0, gn).await.unwrap();
    assert_eq!(t.store.status().reencoded, 0);
    verify(&t, 12, 0..1).await;
    settle().await;
    t.check_alloc();
}

#[tokio::test(start_paused = true)]
async fn stalled_donors_do_not_hold_up_repair_or_flood_retries() {
    let mut t = T::new(8);
    write_pages(&t, 13, 0..64).await;
    settle().await;
    // reads first set a short RTT estimate; then a donor stops answering reads entirely
    verify(&t, 13, 0..64).await;
    let l = t.peers[1].link.clone();
    t.peers[1].fake.drop_reads.store(usize::MAX, Relaxed);
    let before = l.retries.load(Relaxed);
    assert_eq!(l.call(Class::Read, OP_READ, 0, &[], 8, &vec![], Duration::from_secs(2)).await, None);
    assert!(l.retries.load(Relaxed) - before <= 6, "retries back off exponentially");
    // 4 donors stall and 1 is lost: no page is readable, every repair hits the read timeout,
    // yet a round ends in about 2 s + one timeout, so grace expiry and re-planning keep running
    for i in 1..5 {
        t.peers[i].fake.run.send_replace(false);
    }
    t.disconnect(0);
    tokio::time::sleep(Duration::from_secs(11)).await;
    let t0 = Instant::now();
    t.store.repair_round().await;
    assert!(t0.elapsed() < Duration::from_secs(5), "round took {:?}", t0.elapsed());
}
