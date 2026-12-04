# BIG MEMORY 2

Pool memory from browser tabs over WebRTC and expose it as an NBD block device (mainly for Linux swap).

Browsers (**donors**) open a page and lend a `Uint8Array` (64–512 MiB). This Rust binary (**coordinator**) erasure-codes 4 KiB pages across them and serves the result over NBD. Volatile, no persistence, no checksums or auth.

```text
+------------+   NBD    +-------------+  WebRTC (rel/lossy)  +-------------+
| /dev/nbd0  |<========>|   bigmem2   |<====================>| Donor tab 1 |
| (swap etc) |          | coordinator |<====================>| Donor tab 2 |
+------------+          |   (Rust)    |         ...          |     ...     |
                        +-------------+                      +-------------+
                               ^                                    |
                               +---------- HTTP (/, /offer) --------+
```

## Quick start

Start the coordinator (options: `cargo run --release -- --help`):

```sh
cargo run --release
```

Open `http://<host>:8793/` in **at least 4 browser tabs** and click **Start**.

Attach it via NBD (e.g. as swap on Linux):

```sh
sudo modprobe nbd
sudo nbd-client -b 4096 -t 30 127.0.0.1 10810 /dev/nbd0
sudo mkswap /dev/nbd0 && sudo swapon /dev/nbd0

# detach
sudo swapoff /dev/nbd0 && sudo nbd-client -d /dev/nbd0
```

## How it works

- **Pages & compression:** 4 KiB pages. Uniform-byte pages are metadata-only; everything else is LZ4-compressed (or stored raw if it barely shrinks).
- **Erasure coding (RS 4+4):** Each page is split into 4 data + 4 parity shards across 4–8 distinct donors; any 4 shards reconstruct it. Writes return `EIO` with fewer than 4 live donors. Missing shards are repaired in the background, starting with the most degraded pages.
- **Writes:** Every write allocates a fresh generation and fresh slots. An 8-byte generation fence at the start of each shard prevents stale data from ever being returned. Commits after `4 + ⌈(placed - 4) / 2⌉` ACKs; stragglers finish in the background.
- **Reads:** Sent to all live shards concurrently over an unreliable DataChannel (`lossy`, with app-level retries); the first 4 valid shards win.
- **Disconnects:** Dropped donors stay in a grace period and resume if the same tab reconnects. Clicking **Stop** or closing the tab drops them immediately.

## Interfaces

- **HTTP** (default `0.0.0.0:8793`, no auth: trusted networks only) — `GET /` donor page, `POST /offer` WebRTC signaling, `GET /status` cluster status JSON.
- **NBD** (default `127.0.0.1:10810`) — 4 KiB-aligned `READ`, `WRITE`, `FLUSH`, `TRIM`, `WRITE_ZEROES`.

Donors need UDP reachability to the coordinator; behind NAT, see `--rtc-public-ip` and `--ice-servers`.

## Tests

```sh
cargo test --release # deterministic unit tests (< 1 s)
```
