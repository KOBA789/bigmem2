// BIG MEMORY 2 experiment: real coordinator binary + headless Chrome tabs as donors + libnbd workload.
// Usage: (cd bigmem2 && cargo build --release) && node bigmem2/scripts/run.mjs
// Uses its own loopback ports (HTTP 28793, NBD 28810) with auth off; does not touch the deployed service.
// "drop" = the page's peer connection goes away for good without bye (network gone): grace, then repair.
// "close" = the tab is closed (pagehide sends bye): the memory is gone, repair starts at once.
// LOSS=5 re-runs everything inside an unprivileged user+network namespace whose loopback drops 5 % of all
// packets (tc netem), so the lossy read channel really loses messages. The host network is not touched.
// Env: CHROME, DONORS (8), MIB (64), PAGES (16384 = 64 MiB), GRACE (8 s), LOSS (0)
// Smoke test (tiny data, under a minute): DONORS=4 PAGES=256 GRACE=3 node scripts/run.mjs
import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, existsSync, rmSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const LOSS = process.env.LOSS ?? "0";
if (LOSS !== "0" && !process.env.IN_NETNS) {
  const cmd = `ip link set lo up && tc qdisc add dev lo root netem loss ${LOSS}% && exec node ${fileURLToPath(import.meta.url)}`;
  try { execFileSync("unshare", ["-rn", "sh", "-c", cmd], { stdio: "inherit", env: { ...process.env, IN_NETNS: "1" } }); }
  catch { process.exitCode = 1; }
  process.exit();
}
const BIN = process.env.BIN ?? join(HERE, "../target/release/bigmem2");
const HTTP = "127.0.0.1:28793", NBDURI = "nbd://127.0.0.1:28810";
const URL = `http://${HTTP}/bigmem2/`;
const DONORS = +(process.env.DONORS ?? 8), MIB = process.env.MIB ?? "64";
const PAGES = +(process.env.PAGES ?? 16384), GRACE = +(process.env.GRACE ?? 8), SMALL = Math.min(2048, PAGES);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const LOG = join(HERE, "../logs", new Date().toISOString().replace(/[:.]/g, "-"));
mkdirSync(LOG, { recursive: true });
const results = [];
const log = (...a) => { const s = a.join(" "); console.log(s); results.push(s); };
let failed = false;
const expect = (ok, what) => { log((ok ? "PASS " : "FAIL ") + what); if (!ok) failed = true; };

const server = spawn(BIN, [], {
  stdio: ["ignore", "inherit", "inherit"],
  env: { ...process.env, RUST_LOG: "info", BIGMEM2_NOAUTH: "1", BIGMEM2_HTTP: HTTP, BIGMEM2_NBD: "127.0.0.1:28810",
    BIGMEM2_GRACE_SECS: String(GRACE), BIGMEM2_DEVICE_MIB: "1024",
    BIGMEM2_RTC_UDP: "127.0.0.1:0" },
});
const profile = mkdtempSync(join(tmpdir(), "bigmem2-"));
const chrome = spawn(process.env.CHROME ?? "google-chrome", [
  "--headless=new", "--no-first-run", "--no-default-browser-check", "--disable-background-networking",
  "--disable-component-update", "--disable-sync", "--disable-default-apps",
  "--disable-background-timer-throttling", "--disable-renderer-backgrounding", "--disable-backgrounding-occluded-windows",
  // let WebRTC offer a plain 127.0.0.1 host candidate (no mDNS-hidden addresses)
  "--allow-loopback-in-peer-connection", "--disable-features=WebRtcHideLocalIpsWithMdns",
  ...(process.env.IN_NETNS ? ["--no-sandbox"] : []),
  "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "about:blank",
], { stdio: "ignore" });

async function cdpPort() {
  const f = join(profile, "DevToolsActivePort");
  while (!existsSync(f)) await sleep(100);
  await sleep(100);
  return readFileSync(f, "utf8").split("\n")[0];
}

async function openTab(port) {
  const { id: targetId, webSocketDebuggerUrl } = await (await fetch(`http://127.0.0.1:${port}/json/new?${URL}`, { method: "PUT" })).json();
  const ws = new WebSocket(webSocketDebuggerUrl);
  await new Promise(r => ws.addEventListener("open", r, { once: true }));
  let id = 0;
  const pending = new Map();
  ws.addEventListener("message", ({ data }) => { const m = JSON.parse(data); pending.get(m.id)?.(m); pending.delete(m.id); });
  const ev = async expr => (await new Promise(r => { pending.set(++id, r); ws.send(JSON.stringify({ id, method: "Runtime.evaluate", params: { expression: expr, returnByValue: true, awaitPromise: true } })); })).result.result?.value;
  for (let i = 0; i < 100 && !(await ev(`document.readyState === "complete" && !!document.getElementById("start")`)); i++) await sleep(100);
  return {
    ev,
    drop: () => ev("running = false; lost(peer.pc)"),
    close: () => { ws.close(); return fetch(`http://127.0.0.1:${port}/json/close/${targetId}`); },
  };
}

async function startDonor(port) {
  const t = await openTab(port);
  await t.ev(`document.getElementById("mib").value = "${MIB}"; document.getElementById("start").click()`);
  for (let i = 0; i < 100 && !(await t.ev("myId")); i++) await sleep(100);
  return t;
}

const status = async () => (await fetch(`${URL}api/status`)).json();
const count = (s, st) => s.donors.filter(d => d.state === st).length;
const brief = s => `donors live=${count(s, "live")} grace=${count(s, "grace")} ` +
  `shapes=${JSON.stringify(s.shapes)} coded=${s.pages_coded} filled=${s.pages_filled} stored=${(s.stored_bytes / 2 ** 20).toFixed(1)}MiB ` +
  `logical=${(s.logical_bytes / 2 ** 20).toFixed(1)}MiB degraded=${s.degraded} waiting=${s.waiting_pages} unreadable=${s.unreadable} ` +
  `backlog=${s.repair_backlog} repaired=${s.repaired_shards} reencoded=${s.reencoded} pending=${s.pages_pending} fence=${s.fence_rejects} canceled=${s.canceled} hedged=${s.hedged} retries=${s.read_retries} rerr=${s.read_err} werr=${s.write_err}`;
async function waitStatus(pred, what, ms = 120000) {
  const t0 = Date.now();
  for (;;) {
    const s = await status();
    if (pred(s)) { log(`  ${what} after ${((Date.now() - t0) / 1000).toFixed(1)} s: ${brief(s)}`); return s; }
    if (Date.now() - t0 > ms) { expect(false, `timeout: ${what}: ${brief(s)}`); return s; }
    await sleep(250);
  }
}

function check(mode, seed, first, n) {
  let out;
  try {
    out = execFileSync("python3", [join(HERE, "check.py"), NBDURI, mode, seed, first, n].map(String), { encoding: "utf8" });
  } catch (e) {
    out = String(e.stdout);
  }
  const r = JSON.parse(out.trim().split("\n").pop() || "{}");
  log(`  ${mode} ${n} pages: ${r.seconds} s, ${r.MiB_per_s} MiB/s, mismatch ${r.mismatch}, errors ${r.errors}${r.first_error ? ` (${r.first_error})` : ""}`);
  return r;
}
const ok = r => r.errors === 0 && r.mismatch === 0;

try {
  const port = await cdpPort();
  for (let i = 0; i < 50; i++) { try { await fetch(URL); break; } catch { await sleep(100); } }
  log(`# BIG MEMORY 2 run ${new Date().toISOString()} donors=${DONORS}x${MIB}MiB pages=${PAGES} grace=${GRACE}s loss=${LOSS}%`);

  log("\n## 1. single browser: 1+0, mixed pages");
  const tabs = [await startDonor(port)];
  await waitStatus(s => s.donors.length === 1, "1 donor");
  expect(ok(check("write", 1, 0, SMALL)), `write ${SMALL / 256} MiB to 1 donor`);
  expect(ok(check("verify", 1, 0, SMALL)), `read back ${SMALL / 256} MiB from 1 donor`);
  let s = await status();
  log(`  ${brief(s)}`);
  expect(s.shapes["1+0"] > 0, "single-browser pages are 1+0");
  for (let i = 0; i < 30 && !(await tabs[0].ev("path")); i++) await sleep(200);
  log(`  WebRTC path: ${await tabs[0].ev("path")}`);

  log(`\n## 2. ${DONORS - 1} more browsers join: background re-encode to the wider shape`);
  for (let i = 1; i < DONORS; i++) tabs.push(await startDonor(port));
  const want = DONORS >= 8 ? "4+4" : null;
  await waitStatus(s => s.donors.length === DONORS && s.repair_backlog === 0 && Object.keys(s.shapes).length === 1 && (!want || s.shapes[want]), "re-encode done");
  expect(ok(check("verify", 1, 0, SMALL)), "still correct after re-encode");

  log(`\n## 3. bulk: ${PAGES} pages (${PAGES / 256} MiB) mixed write/read with ${DONORS} donors`);
  expect(ok(check("write", 2, 4096, PAGES)), "bulk write");
  expect(ok(check("verify", 2, 4096, PAGES)), "bulk read back");
  s = await status();
  log(`  ${brief(s)}`);
  log(`  stored/logical = ${(s.stored_bytes / s.logical_bytes).toFixed(2)} (coded pages only: ${(s.stored_bytes / (s.pages_coded * 4096)).toFixed(2)})`);

  log("\n## 4. peer connection lost, same page reconnects: resume with memory intact, no repair");
  const fixes = s => s.repaired_shards + s.reencoded, before = fixes(await status());
  await tabs[0].ev("lost(peer.pc)");
  await waitStatus(s => count(s, "live") === DONORS, "resumed", 20000);
  let resumed = false;
  for (let i = 0; i < 100 && !resumed; i++, await sleep(200)) resumed = await tabs[0].ev(`document.getElementById("detail").textContent.includes("再接続")`);
  expect(resumed, "page reports resumed");
  expect(ok(check("verify", 2, 4096, PAGES)), "read back after resume");
  expect(fixes(await status()) === before, "no repair needed after resume");

  log("\n## 5. one tab drops off the network (grace), one tab is closed (bye): degraded reads, repair");
  await tabs.pop().drop();
  await tabs.pop().close();
  await waitStatus(s => count(s, "grace") === 1 && s.donors.length === DONORS - 1, "1 in grace, 1 gone", 20000);
  expect(ok(check("verify", 2, 4096, PAGES)), "read back while 2 donors are missing");
  const t0 = Date.now();
  s = await waitStatus(s => s.donors.length === DONORS - 2 && s.degraded === 0 && s.repair_backlog === 0, "grace expired + repaired", 600000);
  log(`  repair finished ${((Date.now() - t0) / 1000).toFixed(1)} s after the loss (grace ${GRACE} s)`);
  expect(ok(check("verify", 2, 4096, PAGES)), "read back after repair");
  expect(ok(check("verify", 1, 0, SMALL)), "first pages still correct");

  const n6 = Math.floor((DONORS - 2) / 2);
  log(`\n## 6. ${n6} more drop at once (= m of the current shape) and read immediately`);
  for (let i = 0; i < n6; i++) await tabs.pop().drop();
  await waitStatus(s => count(s, "grace") === n6, `${n6} donors in grace`, 20000);
  expect(ok(check("verify", 2, 4096, PAGES)), `read back with ${n6} donors missing`);
  await waitStatus(s => s.donors.length === DONORS - 2 - n6 && s.degraded === 0 && s.repair_backlog === 0, "repaired again", 600000);
  expect(ok(check("verify", 2, 4096, PAGES)), "read back after second repair");

  log("\n## 7. all but one drop at once: pages are 1+2 now (3 copies), the survivor serves everything");
  while (tabs.length > 1) await tabs.pop().drop();
  await waitStatus(s => count(s, "live") === 1, "1 live donor", 20000);
  expect(ok(check("verify", 2, 4096, PAGES)), "read back from the 1 remaining donor");
  expect(ok(check("write", 3, 200000, 256)) && ok(check("verify", 3, 200000, 256)), "new writes work on the 1 remaining donor (1+0)");

  log("\n## 8. the last donor drops too: EIO, never wrong data (no durability guarantee)");
  await tabs.pop().drop();
  await waitStatus(s => count(s, "live") === 0, "0 live donors", 20000);
  const r8 = check("verify", 2, 4096, Math.min(1024, PAGES));
  expect(r8.errors > 0 && r8.mismatch === 0, "reads fail with EIO");
  const w8 = check("write", 4, 210000, 32);
  expect(w8.errors > 0, "writes fail (no donor)");
} catch (e) {
  log("FAIL " + e.stack);
  failed = true;
} finally {
  try { writeFileSync(join(LOG, "final-status.json"), JSON.stringify(await status(), null, 1)); } catch {}
  chrome.kill();
  server.kill("SIGINT");
  await sleep(500);
  rmSync(profile, { recursive: true, force: true });
  log(failed ? "\nRUN FAILED" : "\nRUN OK");
  writeFileSync(join(LOG, "result.txt"), results.join("\n") + "\n");
  console.log(`log: ${LOG}`);
  process.exitCode = failed ? 1 : 0;
}
