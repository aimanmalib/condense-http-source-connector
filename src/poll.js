// MODE=poll: calls POLL_URL every POLL_INTERVAL and publishes what it returns. A record is remembered as published, and
// the response's ETag kept, only after the broker stored it; a batch whose publish failed is held and published first
// on the next tick, so an API that hands each record out once loses nothing. Ticks never overlap. fetch, the clock,
// the sleep and the publisher are injected, so test/poll.test.js drives it without a network.
import { isUtf8 } from "node:buffer";
import { arrayElements, locate, fieldText } from "./records.js";
import { Memory, pollDedupId } from "./dedup.js";
import { record, PublishError } from "./publish.js";
import { TokenSource, TokenError } from "./oauth.js";

const MAX_RETRY_AFTER_MS = 24 * 3600 * 1000; // a Retry-After beyond a day is taken as a day

// Retry-After is either seconds or an HTTP date.
export function retryAfterMs(value, now = Date.now()) {
  if (!value) return 0;
  const s = Number(value);
  if (Number.isFinite(s) && s >= 0) return Math.min(MAX_RETRY_AFTER_MS, Math.round(s * 1000));
  const at = Date.parse(value);
  return Number.isNaN(at) ? 0 : Math.min(MAX_RETRY_AFTER_MS, Math.max(0, at - now));
}

// A header value that NATS and Kafka both carry safely: printable ASCII as it is, anything else percent-encoded.
const headerSafe = (v) => (/^[\x20-\x7e]*$/.test(v) ? v : encodeURIComponent(v));

class PollError extends Error {
  constructor(message, { status = 0, retryAfter = 0 } = {}) {
    super(message);
    this.status = status;
    this.retryAfter = retryAfter;
  }
}

async function readLimited(res, max) {
  if (Number(res.headers.get("content-length")) > max) {
    await res.body?.cancel().catch(() => undefined);
    throw new PollError(`response larger than POLL_MAX_BYTES (${max})`);
  }
  const chunks = [];
  let size = 0;
  if (!res.body) return Buffer.alloc(0);
  const reader = res.body.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return Buffer.concat(chunks, size);
    size += value.length;
    if (size > max) {
      await reader.cancel().catch(() => undefined);
      throw new PollError(`response larger than POLL_MAX_BYTES (${max})`);
    }
    chunks.push(value);
  }
}

// The record texts of one response body, or a PollError.
export function responseRecords(body, recordsPath) {
  if (!isUtf8(body)) throw new PollError("response is not UTF-8 JSON");
  const text = body.toString("utf8");
  try {
    JSON.parse(text);
  } catch {
    throw new PollError("response is not JSON");
  }
  if (!recordsPath) return arrayElements(text) ?? [text];
  const at = locate(text, recordsPath);
  const parts = at && arrayElements(text.slice(at[0], at[1]));
  if (!parts) throw new PollError(`response has no array at RECORDS_PATH (${recordsPath.join(".")})`);
  return parts;
}

const abortableSleep = (ms, signal) =>
  new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const onAbort = () => (clearTimeout(timer), resolve());
    const timer = setTimeout(() => (signal.removeEventListener("abort", onAbort), resolve()), ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });

export class Poller {
  constructor({ cfg, keyField = null, publish, log, metrics, fetch = globalThis.fetch, now = () => Date.now(), sleep = abortableSleep }) {
    this.cfg = cfg;
    this.keyField = keyField;
    this.publish = publish;
    this.log = log;
    this.metrics = metrics;
    this.fetch = fetch;
    this.now = now;
    this.sleep = sleep;
    this.memory = new Memory(cfg.remember);
    this.etag = null;
    this.pending = null; // {items, etag}: fetched, not yet stored
    this.backoffMs = 0; // 0 = not backing off
    this.tokens = cfg.oauth2 ? new TokenSource(cfg.oauth2, fetch, { timeoutMs: cfg.timeoutMs, now }) : null;
  }

  async #request(signal, failedToken) {
    const { cfg } = this;
    const headers = { accept: "application/json", ...cfg.headers, "user-agent": cfg.userAgent };
    if (this.etag) headers["if-none-match"] = this.etag;
    if (cfg.method === "POST" && !("content-type" in headers)) headers["content-type"] = "application/json";
    let token;
    if (this.tokens) {
      token = await this.tokens.get({ failed: failedToken });
      headers.authorization = `Bearer ${token}`;
    }
    const res = await this.fetch(cfg.url, {
      method: cfg.method,
      headers,
      ...(cfg.method === "POST" ? { body: cfg.body } : {}),
      // A redirect is an answer to look at, not to follow: fetch would turn it into a GET elsewhere, credentials included.
      redirect: "manual",
      signal: AbortSignal.any([AbortSignal.timeout(cfg.timeoutMs), signal]),
    });
    return { res, token };
  }

  // Fetches once; resolves to null (304) or the record texts plus the ETag, or throws PollError.
  async #fetch(signal) {
    let res;
    try {
      let token;
      ({ res, token } = await this.#request(signal));
      if (this.tokens && res.status === 401) {
        await res.body?.cancel().catch(() => undefined);
        ({ res } = await this.#request(signal, token)); // an expired or revoked token: one fresh one, then judge
      }
    } catch (err) {
      if (err instanceof TokenError) throw new PollError(`${err.message} (check OAUTH2_*)`);
      throw new PollError(`no answer from ${this.cfg.safeUrl} (${err.cause?.code || err.name})`);
    }
    if (res.status === 304) {
      await res.body?.cancel().catch(() => undefined);
      return null;
    }
    if (res.status < 200 || res.status > 299) {
      await res.body?.cancel().catch(() => undefined);
      const hint = res.status === 401 || res.status === 403 ? "; fix the credentials (POLL_HEADERS or OAUTH2_*), polling goes on" : "";
      throw new PollError(`HTTP ${res.status} from ${this.cfg.safeUrl}${hint}`, { status: res.status, retryAfter: retryAfterMs(res.headers.get("retry-after"), this.now()) });
    }
    let body;
    try {
      body = await readLimited(res, this.cfg.maxBytes);
    } catch (err) {
      if (err instanceof PollError) throw err;
      throw new PollError(`response from ${this.cfg.safeUrl} broke off (${err.cause?.code || err.name})`);
    }
    return { texts: responseRecords(body, this.cfg.recordsPath), etag: res.headers.get("etag") };
  }

  // The records of one response that are to be published. With ID_FIELD and POLL_EMIT=changed: one per id (its last
  // occurrence in the response), and only when its content differs from what was last published for that id. With
  // POLL_EMIT=all: every record, its dedup id tied to this poll (time and place) so each poll is stored.
  #select(texts, receivedAt) {
    const { cfg } = this;
    const base = [["Http-Source", "poll"], ["Http-Received-At", new Date(receivedAt).toISOString()], ["Http-Url", headerSafe(cfg.recordUrl)]];
    const ids = texts.map((text) => (cfg.idField ? fieldText(text, cfg.idField) : null));
    const last = new Map();
    ids.forEach((id, i) => id !== null && last.set(id, i));
    const items = [];
    texts.forEach((text, i) => {
      const id = ids[i];
      let dedupId = null;
      if (id !== null && cfg.emit === "changed") {
        if (last.get(id) !== i) return;
        dedupId = pollDedupId(id, text);
        if (this.memory.get(id) === dedupId) return;
      } else if (id !== null) dedupId = pollDedupId(id, text, { at: receivedAt, index: i });
      const headers = id === null ? base : [...base, ["Http-Record-Id", headerSafe(id)]];
      items.push({ id, dedupId, record: record(Buffer.from(text, "utf8"), { key: fieldText(text, this.keyField), headers, dedupId }) });
    });
    return items;
  }

  #remember(items) {
    if (this.cfg.emit !== "changed") return;
    for (const { id, dedupId } of items) if (id !== null) this.memory.set(id, dedupId);
  }

  // Publishes `batch.items` in slices of POLL_SLICE_RECORDS, each its own publish (own deadline and retries) and
  // remembered as soon as it is stored. Resolves true when every item was stored or dropped (too large for the broker),
  // false when the broker failed: `batch.items` then holds exactly the items not yet stored, in order. A dropped item is
  // remembered too (POLL_EMIT=changed), so the same content is not refused every poll. Each item is looked at a bounded
  // number of times: a slice that holds refused records is sent again without them, never rebuilt from the whole list.
  async #deliver(batch, signal) {
    const items = batch.items;
    let i = 0; // items[0..i) are stored or dropped
    let part = null; // the slice in hand: items not yet stored, in order
    while (i < items.length || part?.length) {
      if (!part?.length) {
        part = items.slice(i, Math.min(items.length, i + this.cfg.sliceRecords));
        i += part.length;
      }
      try {
        await this.publish(part.map((x) => x.record), "poll", signal);
        this.#remember(part);
        part = null;
      } catch (err) {
        if (!(err instanceof PublishError)) throw err;
        const bad = new Set(err.tooLarge ? err.rejected : []);
        this.#remember(part.slice(0, err.stored));
        for (const k of bad) {
          const item = part[k];
          this.#remember([item]);
          this.metrics.dropped("too_large");
          this.log(`dropped a polled record larger than the broker accepts${item.id === null ? "" : ` (id ${JSON.stringify(item.id.slice(0, 64))})`}`);
        }
        part = part.filter((_, k) => k >= err.stored && !bad.has(k));
        // A failure, or a refusal that names no record: what is not stored is held for the next tick.
        if (!bad.size) {
          batch.items = part.concat(items.slice(i));
          return false;
        }
      }
    }
    batch.items = [];
    return true;
  }

  // Records fetched and not yet stored (held for the next tick).
  held() {
    return this.pending?.items.length ?? 0;
  }

  #failed(err) {
    const base = this.cfg.intervalMs;
    this.backoffMs = Math.min(this.cfg.maxBackoffMs, (this.backoffMs || base) * 2);
    const delayMs = Math.max(this.backoffMs, err.retryAfter || 0);
    this.metrics.poll("failed");
    this.log(`poll failed: ${err.message}; next poll in ${Math.round(delayMs / 1000)} s`);
    return { outcome: "failed", delayMs };
  }

  // One poll. Resolves to {outcome, delayMs, published}.
  async tick(signal = new AbortController().signal) {
    const interval = this.cfg.intervalMs;
    if (this.pending) {
      const n = this.held();
      if (!(await this.#deliver(this.pending, signal))) {
        this.metrics.poll("failed");
        return { outcome: "failed", delayMs: interval, published: 0 };
      }
      this.etag = this.pending.etag;
      this.pending = null;
      this.log(`published ${n} record(s) held from an earlier poll`);
    }
    const receivedAt = this.now();
    let got;
    try {
      got = await this.#fetch(signal);
    } catch (err) {
      if (!(err instanceof PollError)) throw err;
      return this.#failed(err);
    }
    this.backoffMs = 0;
    if (!got) {
      this.metrics.poll("not_modified");
      return { outcome: "not_modified", delayMs: interval, published: 0 };
    }
    const batch = { items: this.#select(got.texts, receivedAt), etag: got.etag ?? null };
    const n = batch.items.length;
    if (n && !(await this.#deliver(batch, signal))) {
      this.pending = batch;
      this.metrics.poll("failed");
      this.log(`holding ${batch.items.length} record(s) until the broker takes them`);
      return { outcome: "failed", delayMs: interval, published: 0 };
    }
    this.etag = batch.etag; // kept only once the response's records are stored
    this.metrics.poll("ok");
    return { outcome: "ok", delayMs: interval, published: n };
  }

  // Polls until `stopping` fires; the tick in progress finishes (its fetch and publish are cut when `hard` fires).
  async run(stopping, hard) {
    while (!stopping.aborted) {
      const { delayMs } = await this.tick(hard);
      await this.sleep(delayMs, stopping);
    }
  }
}
