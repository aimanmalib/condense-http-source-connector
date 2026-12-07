// Who may send records: a bearer token, the sink's HMAC signature, or both. Every check runs on every request (no early
// return between them), so a wrong token and a wrong signature cost the same time; the caller answers the same 401 for
// both. The reason is returned for the log; it never contains the token or the signature.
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

export function checkSignature(cfg, headers, raw, key, now) {
  const header = headers[cfg.signatureHeader];
  const ok = verify(cfg.hmacSecret, raw, typeof header === "string" ? header : "", { key, toleranceS: cfg.signatureMaxAgeS, now });
  if (ok) return null;
  if (typeof header !== "string" || !header) return "no signature";
  const t = /(?:^|,)\s*t=([0-9]{1,12})\s*(?:,|$)/.exec(header);
  if (t && Math.abs(Math.floor(now / 1000) - Number(t[1])) > cfg.signatureMaxAgeS) return "signature too old (or from the future)";
  return "signature does not match";
}

// null when the request may pass, else the reason. `raw` = the body bytes as received (before gunzip); `key` = the
// idempotency key the request carried ("" when none), bound into the signature by the sink.
export function authenticate(cfg, headers, raw, key, now = Date.now()) {
  const reasons = [];
  if (cfg.token) reasons.push(checkToken(cfg, headers));
  if (cfg.hmacSecret) reasons.push(checkSignature(cfg, headers, raw, key, now));
  const failed = reasons.filter(Boolean);
  return failed.length ? failed.join("; ") : null;
}
