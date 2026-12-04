// One donor: lends a TypedArray to the storage server over WebRTC.
// Lifecycle: start() → offer/answer via the control server → both DataChannels open → hello on "rel"
// → welcome. Frames are served whenever memory is held: on unordered channels a request may overtake
// the welcome. A lost connection reconnects with the same token, so the storage server resumes this
// donor (with its data) within its grace time; stop() says bye and gives the memory back.
import { READ, WRITE, REPLY, EINVAL, decode, encode } from "./protocol.js";

export class Donor {
  id = 0; // assigned by welcome
  path = ""; // selected ICE candidate pair, for display
  ops = { r: 0, w: 0, rb: 0, wb: 0 };
  #mem = null; #peer = null; #retry = 0;
  // random per Donor (i.e. per page load): a reconnect resumes; a reload is a new donor
  #token = Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, "0")).join("");

  // onState(state, detail) reports progress for display.
  constructor({ controlUrl, iceServers, onState }) {
    Object.assign(this, { controlUrl, iceServers, onState });
  }

  get running() { return this.#mem !== null; }

  // Throws if the memory cannot be allocated.
  start(bytes) {
    this.#mem = new Uint8Array(bytes);
    this.#connect();
  }

  stop() {
    this.bye();
    const p = this.#peer;
    this.#peer = null; this.#mem = null; this.id = 0; this.path = "";
    setTimeout(() => p?.pc.close(), 200);
  }

  bye() {
    if (this.#peer?.rel.readyState === "open") this.#peer.rel.send(JSON.stringify({ type: "bye" }));
  }

  async #connect() {
    this.onState("接続中…");
    const pc = new RTCPeerConnection({ iceServers: this.iceServers });
    const rel = pc.createDataChannel("rel", { ordered: false }); // reliable; unordered avoids head-of-line blocking
    const lossy = pc.createDataChannel("lossy", { ordered: false, maxRetransmits: 0 });
    let open = 0;
    for (const dc of [rel, lossy]) {
      dc.binaryType = "arraybuffer";
      dc.onmessage = e => typeof e.data === "string" ? this.#text(e.data) : this.#frame(dc, e.data);
      dc.onopen = () => ++open === 2 && this.#hello(pc, rel);
    }
    pc.onconnectionstatechange = () => ["failed", "disconnected", "closed"].includes(pc.connectionState) && this.#lost(pc);
    this.#peer = { pc, rel };
    try {
      await pc.setLocalDescription(await pc.createOffer());
      await gathered(pc);
      const r = await fetch(`${this.controlUrl}/offer`, { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify(pc.localDescription) });
      if (!r.ok) throw new Error(`offer: HTTP ${r.status} ${await r.text()}`);
      await pc.setRemoteDescription(await r.json());
    } catch (e) { this.onState("接続失敗", String(e)); this.#lost(pc); }
  }

  #hello(pc, rel) {
    if (this.#peer?.pc !== pc) return;
    rel.send(JSON.stringify({ type: "hello", token: this.#token, capacity: this.#mem.length, label: label() }));
    setTimeout(() => this.#reportPath(pc, rel), 1000);
  }

  #text(t) {
    const m = JSON.parse(t);
    if (m.type !== "welcome") return;
    this.id = m.id; this.#retry = 0;
    this.onState("提供中", `ドナー #${m.id}${m.resumed ? "（再接続：データ保持）" : ""}`);
  }

  #frame(dc, buf) {
    const mem = this.#mem;
    if (!mem) return;
    const f = decode(buf);
    const ok = f.offset + f.len <= mem.length && (f.op === READ || (f.op === WRITE && f.payload.length === f.len));
    let payload;
    if (ok && f.op === READ) { payload = mem.subarray(f.offset, f.offset + f.len); this.ops.r++; this.ops.rb += f.len; }
    if (ok && f.op === WRITE) { mem.set(f.payload, f.offset); this.ops.w++; this.ops.wb += f.len; }
    if (dc.readyState === "open") dc.send(encode({ ...f, op: f.op | REPLY, status: ok ? 0 : EINVAL }, payload));
  }

  // Peer gone: reconnect with the same token while running.
  #lost(pc) {
    if (this.#peer?.pc !== pc) return;
    pc.close(); this.#peer = null; this.path = "";
    if (!this.running) return;
    this.#retry = Math.min(this.#retry + 1, 5);
    this.onState("切断 — 再接続待ち", `${this.#retry} 秒後に再試行（猶予時間内であればデータは保持されます）`);
    setTimeout(() => this.running && !this.#peer && this.#connect(), this.#retry * 1000);
  }

  async #reportPath(pc, rel) {
    const st = await pc.getStats();
    let pair;
    st.forEach(s => { if (s.type === "transport" && s.selectedCandidatePairId) pair = st.get(s.selectedCandidatePairId); });
    st.forEach(s => { if (!pair && s.type === "candidate-pair" && s.nominated && s.state === "succeeded") pair = s; });
    if (!pair) return;
    const l = st.get(pair.localCandidateId), r = st.get(pair.remoteCandidateId);
    this.path = `${l?.candidateType}/${l?.protocol} ↔ ${r?.candidateType}, RTT ${Math.round((pair.currentRoundTripTime ?? 0) * 1000)} ms`;
    if (rel.readyState === "open") rel.send(JSON.stringify({ type: "path", path: this.path, local: l?.candidateType, remote: r?.candidateType, relay: l?.relayProtocol ?? null }));
  }
}

// Non-trickle: wait for ICE gathering (at most 5 s) so the offer carries all candidates.
const gathered = pc => new Promise(r => {
  if (pc.iceGatheringState === "complete") return r();
  pc.addEventListener("icegatheringstatechange", () => pc.iceGatheringState === "complete" && r());
  setTimeout(r, 5000);
});

function label() {
  const ua = navigator.userAgent;
  const os = /iPhone|iPad/.test(ua) ? "iOS" : /Android/.test(ua) ? "Android" : /Mac/.test(ua) ? "Mac" : /Windows/.test(ua) ? "Windows" : /Linux/.test(ua) ? "Linux" : "?";
  const br = /Edg\//.test(ua) ? "Edge" : /Chrome\//.test(ua) ? "Chrome" : /Firefox\//.test(ua) ? "Firefox" : /Safari\//.test(ua) ? "Safari" : "?";
  return (/Headless/.test(ua) ? "headless " : "") + br + " / " + os;
}
