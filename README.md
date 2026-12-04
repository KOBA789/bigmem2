# BIG MEMORY 2

Pool memory from browser tabs over WebRTC and expose it as an NBD block device (mainly for Linux swap).

Browsers (**donors**) open a static page and lend a `Uint8Array` (64–512 MiB). The **storage server** (`bigmem2`) erasure-codes 4 KiB pages across them and serves the result over NBD. A thin **control server** (`bigmem2-control`) relays WebRTC offers and the latest status between them, so the storage server needs no HTTP ingress. Volatile, no persistence, no checksums or auth.

```text
+------------+  NBD   +-------------+  WebRTC (rel/lossy)  +-------------+  static files  +-----------+
| /dev/nbd0  |<======>|   bigmem2   |<====================>| Donor tabs  |<---------------| frontend/ |
| (swap etc) |        |  (storage)  |                      |             |                +-----------+
+------------+        +-------------+                      +-------------+
                             | WebSocket                          | HTTP
                             | (offers, status)                   | (/offer, /status)
                             |      +-----------------+           |
                             +----->| bigmem2-control |<----------+
                                    +-----------------+
```

## Quick start

Start each component (options: `cargo run --release -p <bin> -- --help`):

```sh
cargo run --release -p bigmem2-control    # control server, 0.0.0.0:8793
cargo run --release -p bigmem2            # storage server, dials ws://127.0.0.1:8793/storage
python3 -m http.server -d frontend 8000   # donor page (any static file server)
```

Open `http://<host>:8000/` in **at least 4 browser tabs** and click **Start**. The page finds the control server at port 8793 of its own host; edit `frontend/config.js` to change that or to add STUN/TURN servers.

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
- **Control plane:** The storage server dials the control server and pushes a status snapshot every second; if the control server goes away, NBD and connected donors keep working and the storage server reconnects.
- **Disconnects:** Dropped donors stay in a grace period and resume if the same tab reconnects. Clicking **Stop** or closing the tab drops them immediately.

## Interfaces

- **Control server** (default `0.0.0.0:8793`, no auth: trusted networks only) — `POST /offer`, `GET /status` for donor pages (CORS open), WebSocket `/storage` for the storage server.
- **NBD** (default `127.0.0.1:10810`) — 4 KiB-aligned `READ`, `WRITE`, `FLUSH`, `TRIM`, `WRITE_ZEROES`.

Donors need UDP reachability to the storage server; behind NAT, see its `--rtc-public-ip` and `--ice-servers`. Message formats: [PROTOCOL.md](PROTOCOL.md).

## Tests

```sh
cargo test --release # deterministic unit tests (< 1 s)
```
