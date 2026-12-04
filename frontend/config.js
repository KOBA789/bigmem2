// Connection settings for this page. Edit in place (no build step); the storage server is unaffected.
// Control server base URL (POST /offer, GET /status). Default: same host as this page, port 8793.
export const CONTROL_URL = `${location.protocol}//${location.hostname}:8793`;
// RTCIceServer list for the browser side, e.g. [{ urls: ["stun:stun.example.org:3478"] }].
export const ICE_SERVERS = [];
