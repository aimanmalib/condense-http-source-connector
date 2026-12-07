// Who may send records: a bearer token, the sink's HMAC signature, or both. Everything that can be checked without the
// body is checked before a byte of it is read (`beforeBody`): the token, and the signature header's presence, format and
// age. Only the HMAC itself needs the body (`afterBody`). The caller answers the same 401 for every failure; the reason
// is returned for the log and never contains the token or the signature.
import { createHash, timingSafeEqual } from "node:crypto";
import { verify } from "./sign.js";

const digest = (s) => createHash("sha256").update(s).digest();

// Constant time whatever the lengths: both sides are hashed to 32 bytes first.
export const sameSecret = (given, expected) => timingSafeEqual(digest(given), digest(expected));

// The bearer token of an Authorization header, or null.
function bearer(header) {
  const m = /^Bearer[ ]+(\S+)[ ]*$/i.exec(header || "");
  return m ? m[1] : null;
}

export function checkToken(cfg, headers) {
  const given = bearer(headers.authorization);
  const ok = sameSecret(given ?? "", cfg.token);
  if (given === null) return "no bearer token";
  return ok ? null : "wrong bearer token";
}

// The signature header before the body arrives: present, well formed, and `t` within SIGNATURE_MAX_AGE_S.
export function checkSignatureHeader(cfg, headers, now) {
  const header = headers[cfg.signatureHeader];
  if (typeof header !== "string" || !header) return "no signature";
  // Parsed the way the sink's `verify` parses it: comma-separated name=value pairs.
  const parts = {};
  for (const p of header.split(",")) {
    const i = p.indexOf("=");
    if (i > 0) parts[p.slice(0, i).trim()] = p.slice(i + 1).trim();
  }
  if (!/^[0-9]{1,12}$/.test(parts.t || "") || !/^[0-9a-f]{64}$/.test(parts.v1 || "")) return "malformed signature header";
  if (Math.abs(Math.floor(now / 1000) - Number(parts.t)) > cfg.signatureMaxAgeS) return "signature too old (or from the future)";
  return null;
}

// null when the request may go on to send its body, else the reason.
export function beforeBody(cfg, headers, now = Date.now()) {
  if (cfg.token) {
    const reason = checkToken(cfg, headers);
    if (reason) return reason;
  }
  return cfg.hmacSecret ? checkSignatureHeader(cfg, headers, now) : null;
}

// After the body: the HMAC over the bytes as received (before gunzip), with `verify` from the sink. `key` = the
// idempotency key the request carried ("" when none), bound into the signature by the sink.
export function afterBody(cfg, headers, raw, key, now = Date.now()) {
  if (!cfg.hmacSecret) return null;
  return verify(cfg.hmacSecret, raw, headers[cfg.signatureHeader], { key, toleranceS: cfg.signatureMaxAgeS, now }) ? null : "signature does not match";
}
