// Webhook-style request signature:
//   <header>: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>." + hex SHA-256(idempotency key) + "." + <body bytes as sent>)>
// The signed bytes are the request body exactly as it goes over the wire (gzip bytes when HTTP_COMPRESS=gzip), so a
// receiver checks the signature BEFORE decompressing anything from an unknown sender. The idempotency key is bound by its
// SHA-256 (always 64 hex characters, empty key included), so the signed text splits only one way: a captured request
// cannot be replayed under a different key, even when keys contain dots (topic names often do). Receivers reject old `t`.
import { createHash, createHmac, timingSafeEqual } from "node:crypto";

function mac(secret, t, key, body) {
  const k = createHash("sha256").update(key || "").digest("hex");
  return createHmac("sha256", secret).update(`${t}.${k}.`).update(body).digest("hex");
}

export function sign(secret, body, key = "", now = Date.now()) {
  const t = Math.floor(now / 1000);
  return `t=${t},v1=${mac(secret, t, key, body)}`;
}

// Reference verifier for receivers (also used by the tests and the quickstart receiver).
// `body` = the raw request bytes (Buffer or string), `key` = the idempotency header the request carried ("" when absent).
export function verify(secret, body, header, { key = "", toleranceS = 300, now = Date.now() } = {}) {
  if (typeof header !== "string" || !header) return false;
  const parts = {};
  for (const p of header.split(",")) {
    const i = p.indexOf("=");
    if (i > 0) parts[p.slice(0, i).trim()] = p.slice(i + 1).trim();
  }
  if (!/^[0-9]{1,12}$/.test(parts.t || "") || !/^[0-9a-f]{64}$/.test(parts.v1 || "")) return false;
  const t = Number(parts.t);
  if (Math.abs(Math.floor(now / 1000) - t) > toleranceS) return false;
  return timingSafeEqual(Buffer.from(mac(secret, t, key, body)), Buffer.from(parts.v1));
}
