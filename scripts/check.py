#!/usr/bin/env python3
"""libnbd workload for BIG MEMORY 2: deterministic pages, pipelined 128 KiB requests.

  check.py URI write  SEED FIRST_PAGE COUNT    # write pages, print JSON timing
  check.py URI verify SEED FIRST_PAGE COUNT    # read back and compare, print JSON (mismatch/errors)

Page i (kind = i % 4): 0 random, 1 text (LZ4-compressible), 2 same-filled byte, 3 1 KiB random + zeroes.
"""
import json, random, sys, time
import nbd

PAGE, BATCH, DEPTH = 4096, 32, 16  # 32 pages = 128 KiB per request, 16 requests in flight


def page(seed, i):
    k = i % 4
    if k == 0:
        return random.Random(f"{seed}:{i}").randbytes(PAGE)
    if k == 1:
        return (f"BIG MEMORY 2 page {i} seed {seed}. " * 200).encode()[:PAGE]
    if k == 2:
        return bytes([(i * 7 + seed) % 256]) * PAGE
    return random.Random(f"{seed}:{i}").randbytes(1024) + bytes(PAGE - 1024)


def run(uri, mode, seed, first, count):
    h = nbd.NBD()
    h.connect_uri(uri)
    inflight = []  # (cookie, buf, page index of first page, n pages)
    stats = {"mode": mode, "pages": count, "mismatch": 0, "errors": 0, "first_error": None}

    def reap(block):
        while inflight and (block or len(inflight) >= DEPTH):
            c, buf, p0, n = inflight[0]
            try:
                if not h.aio_command_completed(c):
                    h.poll(-1)
                    continue
                inflight.pop(0)
            except nbd.Error as e:
                inflight.pop(0)
                stats["errors"] += 1
                stats["first_error"] = stats["first_error"] or str(e)
                continue
            if mode == "verify":
                got = buf.to_bytearray()
                for j in range(n):
                    if got[j * PAGE:(j + 1) * PAGE] != page(seed, p0 + j):
                        stats["mismatch"] += 1

    t0 = time.time()
    p = first
    while p < first + count:
        n = min(BATCH, first + count - p)
        try:
            if mode == "write":
                data = b"".join(page(seed, p + j) for j in range(n))
                c = h.aio_pwrite(data, p * PAGE)
                inflight.append((c, None, p, n))
            else:
                buf = nbd.Buffer(n * PAGE)
                c = h.aio_pread(buf, p * PAGE)
                inflight.append((c, buf, p, n))
        except nbd.Error as e:
            stats["errors"] += 1
            stats["first_error"] = stats["first_error"] or str(e)
        p += n
        reap(False)
    reap(True)
    dt = time.time() - t0
    stats["seconds"] = round(dt, 3)
    stats["MiB_per_s"] = round(count * PAGE / dt / 2**20, 2)
    h.shutdown()
    print(json.dumps(stats), flush=True)
    return stats


if __name__ == "__main__":
    uri, mode, seed, first, count = sys.argv[1], sys.argv[2], *map(int, sys.argv[3:6])
    s = run(uri, mode, seed, first, count)
    sys.exit(0 if s["errors"] == 0 and s["mismatch"] == 0 else 1)
