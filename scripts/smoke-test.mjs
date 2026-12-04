// BIG MEMORY 2 smoke test: real coordinator + headless Chrome tabs as donors (WebRTC over loopback) + libnbd.
// 5 donors write/read 4 MiB; one drops off the network; reads go on; a new tab joins and gets the missing
// shards. Own ports (HTTP 28793, NBD 28810); does not touch any deployed instance.
// Usage: cargo build --release && node scripts/smoke-test.mjs        Env: CHROME, PAGES (1024)
import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, existsSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const HTTP = "127.0.0.1:28793", NBDURI = "nbd://127.0.0.1:28810", URL = `http://${HTTP}/bigmem2/`;
const PAGES = +(process.env.PAGES ?? 1024);
const sleep = ms => new Promise(r => setTimeout(r, ms));
let failed = false;
const expect = (ok, what) => { console.log((ok ? "PASS " : "FAIL ") + what); failed ||= !ok; };

const server = spawn(join(HERE, "../target/release/bigmem2"), [], {
  stdio: ["ignore", "inherit", "inherit"],
  env: { ...process.env, RUST_LOG: "warn", BIGMEM2_HTTP: HTTP, BIGMEM2_NBD: "127.0.0.1:28810", BIGMEM2_GRACE_SECS: "3", BIGMEM2_RTC_UDP: "127.0.0.1:0" },
});
const profile = mkdtempSync(join(tmpdir(), "bigmem2-"));
const chrome = spawn(process.env.CHROME ?? "google-chrome", [
  "--headless=new", "--no-first-run", "--no-default-browser-check", "--disable-background-networking", "--disable-sync",
  "--disable-background-timer-throttling", "--disable-renderer-backgrounding", "--disable-backgrounding-occluded-windows",
  // let WebRTC offer a plain 127.0.0.1 host candidate (no mDNS-hidden addresses)
  "--allow-loopback-in-peer-connection", "--disable-features=WebRtcHideLocalIpsWithMdns",
  "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "about:blank",
], { stdio: "ignore" });

async function donor(port) {
  const { webSocketDebuggerUrl } = await (await fetch(`http://127.0.0.1:${port}/json/new?${URL}`, { method: "PUT" })).json();
  const ws = new WebSocket(webSocketDebuggerUrl);
  await new Promise(r => ws.addEventListener("open", r, { once: true }));
  let id = 0;
  const pending = new Map();
  ws.addEventListener("message", ({ data }) => { const m = JSON.parse(data); pending.get(m.id)?.(m); pending.delete(m.id); });
  const ev = async expr => (await new Promise(r => { pending.set(++id, r); ws.send(JSON.stringify({ id, method: "Runtime.evaluate", params: { expression: expr, returnByValue: true, awaitPromise: true } })); })).result.result?.value;
  for (let i = 0; i < 100 && !(await ev(`!!document.getElementById("start")`)); i++) await sleep(100);
  await ev(`document.getElementById("mib").value = "64"; document.getElementById("start").click()`);
  for (let i = 0; i < 100 && !(await ev("myId")); i++) await sleep(100);
  return { ev, drop: () => ev("running = false; lost(peer.pc)") }; // network gone, no bye
}

const status = async () => (await fetch(`${URL}api/status`)).json();
async function waitFor(pred, what) {
  for (let t0 = Date.now(); Date.now() - t0 < 60000; await sleep(250)) {
    const s = await status();
    if (pred(s)) return console.log(`  ${what}: live shards per page ${JSON.stringify(s.live_shards)}`);
  }
  expect(false, `timeout: ${what}`);
}
function check(mode, seed) {
  let out;
  try { out = execFileSync("python3", [join(HERE, "check.py"), NBDURI, mode, seed, 0, PAGES].map(String), { encoding: "utf8" }); }
  catch (e) { out = String(e.stdout); }
  const r = JSON.parse(out.trim().split("\n").pop() || "{}");
  console.log(`  ${mode} ${PAGES} pages: ${r.seconds} s, mismatch ${r.mismatch}, errors ${r.errors}`);
  return r.errors === 0 && r.mismatch === 0;
}

const t0 = Date.now();
try {
  for (let i = 0; i < 50; i++) { try { await fetch(URL); break; } catch { await sleep(100); } }
  const f = join(profile, "DevToolsActivePort");
  while (!existsSync(f)) await sleep(100);
  await sleep(100);
  const port = readFileSync(f, "utf8").split("\n")[0];
  const tabs = [];
  for (let i = 0; i < 5; i++) tabs.push(await donor(port));
  await waitFor(s => s.donors.length === 5, "5 donors");
  expect(check("write", 1), "write with 5 donors (4 data + 1 parity shard per page)");
  expect(check("verify", 1), "read back");
  await tabs.pop().drop();
  await waitFor(s => s.donors.some(d => d.state === "grace"), "1 donor dropped");
  expect(check("verify", 1), "read back with 4 of 5 donors");
  tabs.push(await donor(port));
  await waitFor(s => s.donors.length === 5 && s.repair_backlog === 0 && Object.keys(s.live_shards).every(n => n >= 5), "grace expired, new donor repaired");
  expect(check("verify", 1), "read back after repair");
} catch (e) {
  expect(false, e.stack);
} finally {
  chrome.kill();
  server.kill("SIGINT");
  await sleep(300);
  rmSync(profile, { recursive: true, force: true });
  console.log(`${failed ? "SMOKE FAILED" : "SMOKE OK"} in ${((Date.now() - t0) / 1000).toFixed(1)} s`);
  process.exitCode = failed ? 1 : 0;
}
