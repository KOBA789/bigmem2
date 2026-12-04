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
                               +------ HTTP (/bigmem2/, offer) -----+
```

## Quick start

Build and start the coordinator:

```sh
cargo build --release
BIGMEM2_HTTP=0.0.0.0:8793 target/release/bigmem2
```

Open `http://<host>:8793/bigmem2/` in **at least 4 browser tabs** and click **Start**.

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

## Configuration

| Env var | Default | Description |
|---|---|---|
| `BIGMEM2_HTTP` | `127.0.0.1:8793` | HTTP listen address (donor UI, signaling, status API) |
| `BIGMEM2_NBD` | `127.0.0.1:10810` | NBD listen address (keep on loopback) |
| `BIGMEM2_DEVICE_MIB` | `1024` | Virtual device size in MiB (thin-provisioned) |
| `BIGMEM2_GRACE_SECS` | `60` | Grace period (seconds) before dropping a disconnected donor |
| `BIGMEM2_OP_TIMEOUT_MS` | `10000` | Per-operation timeout (ms) |
| `BIGMEM2_RTC_UDP` | `0.0.0.0:0` | WebRTC UDP bind address (`IP:PORT` or `IP:LO-HI`, comma-separated) |
| `BIGMEM2_RTC_PUBLIC_IP` | *(none)* | Public IP to advertise as host candidate (1:1 NAT / port forward) |
| `BIGMEM2_ICE_SERVERS` | `[]` | JSON array of `RTCIceServer` (STUN/TURN), also passed to the donor page |
| `RUST_LOG` | `info` | Log level |

Donors need UDP reachability to the coordinator; set STUN/TURN in `BIGMEM2_ICE_SERVERS` when behind NAT.

## Interfaces

- **HTTP** (`BIGMEM2_HTTP`)
  - `GET /bigmem2/` — Donor page
  - `POST /bigmem2/offer` — Non-trickle SDP exchange (`{token, mib, label, offer}` → answer; same `token` resumes a donor in grace)
  - `GET /bigmem2/api/status` — Cluster status JSON
- **WebRTC** — Each donor opens two unordered DataChannels: `rel` (reliable: writes + JSON control) and `lossy` (`maxRetransmits: 0`: reads). Binary frame (big-endian): `op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload` (`READ=1`, `WRITE=2`, reply `op|0x80`).
- **NBD** (`BIGMEM2_NBD`) — Fixed newstyle, default export, simple replies, pipelined on one connection. Supports `READ`, `WRITE`, `FLUSH`, `TRIM`, `WRITE_ZEROES` on 4 KiB-aligned whole pages.

## Tests

```sh
cargo test --release                                 # deterministic unit tests (< 1 s)
cargo build --release && node scripts/smoke-test.mjs # headless Chrome + libnbd smoke test (~12 s)
```

The smoke test needs `google-chrome`, Node 22+, `python3`, and Python `nbd` bindings (`libnbd`). It launches the coordinator and 5 tabs on dedicated ports (`28793` / `28810`), writes and verifies 4 MiB, drops a tab, and checks that missing shards repair onto a newly joined tab.
