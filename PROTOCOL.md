# BIG MEMORY 2 protocols

Contracts between the three components. All JSON is UTF-8 text. Configuration lives in each binary's `--help` and in `ICE_SERVERS` of `frontend/index.html`.

## Donor page → control server (HTTP)

Same origin: the page is served at `/` and requests `/api/offer` and `/api/status` by root path, so the deployment routes them to the control server (e.g. via a reverse proxy). No authentication.

- `POST /api/offer` — body: the page's non-trickle `RTCSessionDescription` (`{"type":"offer","sdp":"..."}`). Response `200`: the storage server's answer, same shape. Errors (plain text): `503` no storage server connected or too many offers pending, `502` storage rejected the offer or disconnected, `504` no answer within `--offer-timeout-secs`.
- `GET /api/status` — the latest snapshot the storage server pushed; the control server never asks for it.

  ```json
  {"connected": true, "received_at": 1796404393686, "age_ms": 505, "stale": false, "status": {...}}
  ```

  `received_at` is Unix ms of receipt, `stale` is true when storage is disconnected or `age_ms` exceeds `--stale-secs`. `status` (`null` until the first push) has `device_size`, `donors[]` (`id`, `label`, `cap`, `used`, `state` = `live`|`grace`, `grace_left`), page, shard, repair and request counters.

## Storage server → control server (WebSocket)

The storage server dials `--control-url` (e.g. `ws://host:8793/api/storage`) and redials every 2 s while down. The control server keeps one connection; a new one replaces the old. Pending offers fail when the connection drops. One JSON object per text message:

| Direction | Message |
|---|---|
| control → storage | `{"type":"offer","id":N,"sdp":{...}}` |
| storage → control | `{"type":"answer","id":N,"sdp":{...}}` or `{"type":"error","id":N,"error":"..."}` |
| storage → control | `{"type":"status","status":{...}}` once per second (skipped, not queued, when the socket is slow) |

`id` correlates an answer with its offer. Signaling carries only SDP; donor identity is sent over WebRTC.

## Donor page ↔ storage server (WebRTC DataChannels)

The page creates two unordered channels: `rel` (reliable) and `lossy` (`maxRetransmits: 0`).

1. When both are open, the page sends on `rel`: `{"type":"hello","token":"<16–64 chars>","capacity":<bytes>,"label":"..."}`. `capacity` is 64, 128, 256 or 512 MiB. `token` is random per page load; the same token from a new connection resumes a donor still in its grace period, with its memory.
2. The storage server answers `{"type":"welcome","id":N,"resumed":bool}` and only then sends requests. Channels are unordered, so a request may arrive before the welcome; the page serves requests as soon as it holds memory. A missing or invalid hello within 10 s closes the connection.
3. Other JSON on `rel`: page → storage `{"type":"bye"}` (drop me now; memory is gone) and `{"type":"path",...}` (selected ICE pair, logged only).

Binary frames (big-endian, 16-byte header):

```text
op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload
```

`op` is `READ = 1` (no payload) or `WRITE = 2` (`len` payload bytes) at byte `offset` of the donor's memory. The reply has `op | 0x80`, the same `id`, `offset`, `len`, `status` 0 or `EINVAL = 22`, and for a successful read `len` payload bytes. Writes go on `rel`, reads on `lossy` (the storage server retries lost ones); a reply goes back on the channel of its request.
