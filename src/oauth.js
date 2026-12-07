// OAuth 2.0 client-credentials tokens for polling (copied from condense-http-sink-connector). A token is fetched on first
// use, cached until shortly before it expires, and fetched again when the API answers 401 with that token (see poll.js).
// The secret and the token are never logged; the token endpoint's own error text is logged escaped.

export class TokenError extends Error {
  name = "TokenError";
}

export class TokenSource {
  constructor(cfg, fetchImpl = globalThis.fetch, { timeoutMs = 10000, stopSignal, now = () => Date.now() } = {}) {
    this.cfg = cfg;
    this.fetch = fetchImpl;
    this.timeoutMs = timeoutMs;
    this.stopSignal = stopSignal;
    this.now = now;
    this.token = null;
    this.expires = 0;
    this.pending = null;
  }

  // `failed` = the token the API just refused. A refresh happens only if that is still the cached token.
  async get({ failed } = {}) {
    const stale = failed !== undefined && failed === this.token;
    if (!stale && this.token && this.now() < this.expires) return this.token;
    // One request at a time, on its own timeout.
    this.pending ??= this.#fetch().finally(() => (this.pending = null));
    return this.pending;
  }

  async #fetch() {
    const { tokenUrl, clientId, clientSecret, scope, audience, authMethod } = this.cfg;
    const form = new URLSearchParams({ grant_type: "client_credentials" });
    if (scope) form.set("scope", scope);
    if (audience) form.set("audience", audience);
    const headers = { "content-type": "application/x-www-form-urlencoded", accept: "application/json" };
    if (authMethod === "basic") {
      const enc = (v) => encodeURIComponent(v); // RFC 6749 §2.3.1: form-encode before base64
      headers.authorization = `Basic ${Buffer.from(`${enc(clientId)}:${enc(clientSecret)}`).toString("base64")}`;
    } else {
      form.set("client_id", clientId);
      form.set("client_secret", clientSecret);
    }
    const signals = [AbortSignal.timeout(this.timeoutMs)];
    if (this.stopSignal) signals.push(this.stopSignal);
    let res;
    try {
      res = await this.fetch(tokenUrl, { method: "POST", headers, body: form, redirect: "manual", signal: AbortSignal.any(signals) });
    } catch (err) {
      throw new TokenError(`token endpoint did not answer (${err.cause?.code || err.name})`);
    }
    const body = await res.json().catch(() => ({}));
    if (!res.ok || typeof body.access_token !== "string") {
      throw new TokenError(`token endpoint answered HTTP ${res.status}${typeof body.error === "string" ? ` (${JSON.stringify(body.error.slice(0, 60))})` : ""}`);
    }
    // fetch would refuse such a token and quote it in its error message, which would end up in the log.
    if (!/^[\x21-\x7e]+$/.test(body.access_token)) throw new TokenError("token endpoint answered an access token that is not a valid header value");
    const ttl = Number(body.expires_in) > 0 ? Number(body.expires_in) * 1000 : 300000;
    this.token = body.access_token;
    // Refresh a little early: 60 s before expiry, or half the lifetime for short-lived tokens.
    this.expires = this.now() + ttl - Math.min(60000, ttl / 2);
    return this.token;
  }
}
