// DataChannel binary frame (big-endian, 16-byte header):
//   op u8 | status u8 | 0 u16 | id u32 | offset u32 | len u32 | payload
// Requests: READ (len bytes wanted, no payload), WRITE (payload = len bytes). Reply: op | REPLY.
export const READ = 1, WRITE = 2, REPLY = 0x80, EINVAL = 22, HEADER = 16;

export function decode(buf) {
  const h = new DataView(buf);
  return { op: h.getUint8(0), status: h.getUint8(1), id: h.getUint32(4), offset: h.getUint32(8), len: h.getUint32(12),
    payload: new Uint8Array(buf, HEADER) };
}

export function encode({ op, status = 0, id, offset, len }, payload) {
  const out = new Uint8Array(HEADER + (payload?.length ?? 0));
  const h = new DataView(out.buffer);
  h.setUint8(0, op); h.setUint8(1, status); h.setUint32(4, id); h.setUint32(8, offset); h.setUint32(12, len);
  if (payload) out.set(payload, HEADER);
  return out;
}
