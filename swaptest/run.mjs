// Controlled swap test: throwaway KVM guest (no disk) runs the bigmem2 coordinator, nbd-client and swap.
// Host side: only headless Chrome tabs (donors) reaching the guest through loopback hostfwds
// (TCP 38793 for the page and the offer, UDP 38800-38815 for WebRTC).
// The host never attaches NBD and never enables swap. Usage: swaptest/build-initrd.sh && node swaptest/run.mjs
// Env: DONORS (8), MIB (128), GUEST_ARGS ("exp.dev=512 exp.memmax=64M exp.alloc=192")
import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, existsSync, rmSync, mkdirSync, writeFileSync, createWriteStream } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));
const WORK = process.env.WORK ?? "/tmp/bigmem2-swap";
const DONORS = +(process.env.DONORS ?? 8), MIB = process.env.MIB ?? "128";
const GUEST_ARGS = process.env.GUEST_ARGS ?? "exp.dev=512 exp.memmax=64M exp.alloc=192";
const URL = "http://127.0.0.1:38793/bigmem2/";
const sleep = ms => new Promise(r => setTimeout(r, ms));
const LOGS = join(HERE, "logs", new Date().toISOString().replace(/[:.]/g, "-"));
mkdirSync(LOGS, { recursive: true });
const sh = (c, a) => { try { return execFileSync(c, a, { encoding: "utf8" }); } catch (e) { return String(e.stdout ?? ""); } };
const hostState = () => sh("swapon", ["--show"]) + sh("lsblk", ["-d", "-o", "NAME,SIZE,TYPE"]);
const before = hostState();

const profile = mkdtempSync(join(tmpdir(), "bigmem2-swap-"));
const chrome = spawn("google-chrome", [
  "--headless=new", "--no-first-run", "--disable-background-networking", "--disable-component-update", "--disable-sync",
  "--disable-background-timer-throttling", "--disable-renderer-backgrounding", "--disable-backgrounding-occluded-windows",
  "--allow-loopback-in-peer-connection", "--disable-features=WebRtcHideLocalIpsWithMdns",
  "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "about:blank",
], { stdio: "ignore" });
async function cdpPort() {
  const f = join(profile, "DevToolsActivePort");
  while (!existsSync(f)) await sleep(100);
  await sleep(100);
  return readFileSync(f, "utf8").split("\n")[0];
}
async function startDonor(port) {
  const { webSocketDebuggerUrl } = await (await fetch(`http://127.0.0.1:${port}/json/new?${URL}`, { method: "PUT" })).json();
  const ws = new WebSocket(webSocketDebuggerUrl);
  await new Promise(r => ws.addEventListener("open", r, { once: true }));
  let id = 0;
  const pending = new Map();
  ws.addEventListener("message", ({ data }) => { const m = JSON.parse(data); pending.get(m.id)?.(m); pending.delete(m.id); });
  const ev = async e => (await new Promise(r => { pending.set(++id, r); ws.send(JSON.stringify({ id, method: "Runtime.evaluate", params: { expression: e, returnByValue: true, awaitPromise: true } })); })).result.result?.value;
  for (let i = 0; i < 100 && !(await ev(`!!document.getElementById("start")`)); i++) await sleep(100);
  await ev(`document.getElementById("mib").value = "${MIB}"; document.getElementById("start").click()`);
  return { ev, drop: () => ev("running = false; lost(peer.pc)") };
}

const qemu = ["-n", "timeout", "900", "qemu-system-x86_64",
  "-accel", "kvm", "-cpu", "host", "-m", "1G", "-smp", "2", "-runas", process.env.USER,
  "-nographic", "-monitor", "none", "-no-reboot", "-nodefaults", "-serial", "stdio",
  "-kernel", join(WORK, "vmlinuz"), "-initrd", join(WORK, "initrd.img"),
  "-append", `console=ttyS0 rdinit=/exp/init panic=-1 loglevel=4 exp.donors=${DONORS} ${GUEST_ARGS}`,
  "-netdev", "user,id=n0,restrict=on,net=10.0.2.0/24,hostfwd=tcp:127.0.0.1:38793-:8793," +
    Array.from({ length: 16 }, (_, i) => `hostfwd=udp:127.0.0.1:${38800 + i}-:${38800 + i}`).join(","),
  "-device", "virtio-net-pci,netdev=n0"];
writeFileSync(join(LOGS, "qemu-cmd.txt"), "sudo " + qemu.join(" ") + "\n");
const serial = createWriteStream(join(LOGS, "guest-serial.log"));
let failed = false;
const port = await cdpPort();
const tabs = [];
const t0 = Date.now();
const vm = spawn("sudo", qemu, { stdio: ["ignore", "pipe", "pipe"] });
let buf = "";
vm.stderr.on("data", d => serial.write(d));
vm.stdout.on("data", async d => {
  serial.write(d);
  buf += d;
  let i;
  while ((i = buf.indexOf("\n")) >= 0) {
    const line = buf.slice(0, i).replace(/\r$/, "");
    buf = buf.slice(i + 1);
    if (!line.startsWith("EXP:")) continue;
    console.log(`[${((Date.now() - t0) / 1000).toFixed(1)}s] ${line}`);
    if (line.startsWith("EXP: WANT donors")) for (let n = 0; n < DONORS; n++) tabs.push(await startDonor(port));
    if (line.startsWith("EXP: WANT drop")) await tabs.pop().drop();
  }
});
const code = await new Promise(r => vm.on("exit", r));
serial.end();
const log = readFileSync(join(LOGS, "guest-serial.log"), "utf8");
if (code !== 0 || !log.includes("EXP: RESULT OK")) failed = true;
chrome.kill();
await sleep(300);
rmSync(profile, { recursive: true, force: true });
const after = hostState();
console.log(`guest exit ${code} after ${((Date.now() - t0) / 1000).toFixed(1)} s; host swap/devices unchanged: ${before === after}`);
if (before !== after) failed = true;
console.log(failed ? "SWAP TEST FAILED" : "SWAP TEST OK", "log:", LOGS);
process.exitCode = failed ? 1 : 0;
