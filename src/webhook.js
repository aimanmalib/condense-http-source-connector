// MODE=webhook: the public HTTP listener. A request is answered 200 only after the broker stored every one of its
// records; anything else (broker down, a publish that failed or timed out, shutting down) is 503 and promises nothing.
// Limits are enforced while the body arrives, never after it was buffered. Everything that can be checked from the
// headers (route, method, encoding, size, token, signature header) is checked before a byte of the body is read.
// Bodies being read are bounded by MAX_READING, requests publishing by MAX_IN_FLIGHT. Network-free apart from node:http; the
// publisher, the clock and the readiness check are injected, so test/webhook.test.js drives it without a broker.
import http from "node:http";
import { setMaxListeners } from "node:events";
import { gunzip } from "node:zlib";
import { beforeBody, afterBody } from "./auth.js";
import { BodyError, toRecords, fieldText } from "./records.js";
import { webhookDedupId } from "./dedup.js";
import { record, PublishError } from "./publish.js";
import { FIELD_VALUE } from "./config.js";

const KEY_VALUE = /^[\x21-\x7e](?:[\x20-\x7e]{0,254}[\x21-\x7e])?$/;

// The body as received, refused with 413 as soon as it passes `max` bytes and with 408 when it has not all arrived
// within `timeoutMs`. Rejects with a plain Error when the client went away (nobody to answer).
function readBody(req, max, timeoutMs) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    const finish = (fn, arg) => {
      clearTimeout(timer);
      req.removeListener("data", onData);
      req.removeListener("end", onEnd);
      req.removeListener("error", onGone);
      req.removeListener("aborted", onGone);
      fn(arg);
    };
    const onData = (chunk) => {
      size += chunk.length;
      if (size > max) finish(reject, new BodyError(413, `body larger than MAX_BODY_BYTES (${max})`));
      else chunks.push(chunk);
    };
    const onEnd = () => finish(resolve, Buffer.concat(chunks, size));
    const onGone = () => finish(reject, new Error("client went away"));
    const timer = setTimeout(() => finish(reject, new BodyError(408, `body did not arrive within REQUEST_TIMEOUT_MS (${timeoutMs})`)), timeoutMs);
    req.on("data", onData);
    req.on("end", onEnd);
    req.on("error", onGone);
    req.on("aborted", onGone);
  });
}

// gunzip with the output limited while inflating: a small body that inflates to gigabytes is stopped at `max`.
function inflate(raw, max) {
  return new Promise((resolve, reject) => {
    gunzip(raw, { maxOutputLength: max }, (err, out) => {
      if (!err) return resolve(out);
      if (err.code === "ERR_BUFFER_TOO_LARGE") reject(new BodyError(413, `inflated body larger than MAX_BODY_BYTES (${max})`));
      else reject(new BodyError(400, "body is not valid gzip"));
    });
  });
}

const one = (v) => (Array.isArray(v) ? v.join(", ") : v);

// Broker records of one request. `received` = Date of arrival.
export function buildRecords(cfg, keyField, req, bodies, key, received) {
  const contentType = req.headers["content-type"];
  const base = [["Http-Source", "webhook"], ["Http-Received-At", received.toISOString()]];
  if (contentType !== undefined) base.push(["Http-Content-Type", contentType]);
  for (const name of cfg.forwardHeaders) {
    const v = one(req.headers[name]);
    if (v !== undefined) base.push([name, v]);
  }
  return bodies.map((value, i) => {
    const headers = key ? [...base, ["Idempotency-Key", key], ["Http-Record-Index", String(i)]] : base;
    return record(value, { key: fieldText(value, keyField), headers, dedupId: key ? webhookDedupId(key, i, value) : null });
  });
}

// `publish(records, mode, signal)` resolves after the broker stored them all or throws PublishError.
export function webhookHandler({ cfg, keyField = null, publish, metrics, log, isReady, now = () => Date.now() }) {
  let active = 0; // requests past the header checks: reading, parsing or publishing (shutdown waits for them)
  let reading = 0; // requests whose body is being read (MAX_READING)
  let publishing = 0; // requests whose records are being published (MAX_IN_FLIGHT)
  let stopping = false;
  const health = healthHandler(isReady);
  const hardStop = new AbortController(); // fired when the shutdown grace is over: pending publishes are answered 503
  setMaxListeners(0, hardStop.signal); // one listener per request publishing, removed when it is answered
  const idle = [];
  const release = () => {
    active--;
    if (active === 0) idle.splice(0).forEach((wake) => wake());
  };

  function answer(res, status, body, extra = {}) {
    metrics.request(status);
    if (res.headersSent || res.destroyed) return;
    const text = JSON.stringify(body);
    res.writeHead(status, { "content-type": "application/json", "cache-control": "no-store", "content-length": Buffer.byteLength(text), ...extra });
    res.end(text);
  }

  // An answer sent before the body was read: the connection closes after it, and what is left of the body is read and
  // discarded (not kept) so the client sees the answer instead of a reset, for at most 5 s.
  function refuse(req, res, status, body, extra = {}) {
    answer(res, status, body, { connection: "close", ...extra });
    req.resume();
    setTimeout(() => req.socket.destroy(), 5000).unref();
  }

  // At most one log line per second for refused requests, so a flood of bad requests cannot flood the log.
  let lastLog = 0;
  let suppressed = 0;
  const unauthorized = (req, res, reason) => {
    const t = now();
    if (t - lastLog >= 1000) {
      log(`401 for ${req.socket.remoteAddress}: ${reason}${suppressed ? ` (and ${suppressed} more 401s since the last line)` : ""}`);
      lastLog = t;
      suppressed = 0;
    } else suppressed++;
    refuse(req, res, 401, { error: "unauthorized" });
  };

  async function handle(req, res) {
    const path = (req.url || "").split("?")[0];
    if (path === "/healthz" || path === "/readyz") return health.handle(req, res);
    if (path !== cfg.path) return refuse(req, res, 404, { error: "not found" });
    if (req.method !== "POST") return refuse(req, res, 405, { error: "method not allowed" }, { allow: "POST" });
    if (stopping) return refuse(req, res, 503, { error: "shutting down" }, { "retry-after": "5" });
    const encoding = (req.headers["content-encoding"] || "identity").trim().toLowerCase();
    if (encoding !== "identity" && encoding !== "gzip") return refuse(req, res, 415, { error: "unsupported content-encoding (gzip or none)" });
    if (Number(req.headers["content-length"]) > cfg.maxBodyBytes) return refuse(req, res, 413, { error: "body too large" });
    const early = beforeBody(cfg, req.headers, now());
    if (early) return unauthorized(req, res, early);
    // Cheap early refusal while every publishing slot is taken; the slot itself is taken after parsing.
    if (publishing >= cfg.maxInFlight) return refuse(req, res, 429, { error: "too many requests in flight" }, { "retry-after": "1" });
    if (reading >= cfg.maxReading) return refuse(req, res, 503, { error: "too many bodies being read" }, { "retry-after": "1" });
    // Only now may an `Expect: 100-continue` client send its body (the server hands such requests to this handler
    // without answering 100 itself).
    if (/100-continue/i.test(req.headers.expect || "")) res.writeContinue();

    active++;
    try {
      const received = new Date(now());
      let raw;
      reading++;
      try {
        raw = await readBody(req, cfg.maxBodyBytes, cfg.requestTimeoutMs);
      } catch (err) {
        if (err instanceof BodyError) refuse(req, res, err.status, { error: err.message });
        return;
      } finally {
        reading--;
      }
      const keyHeader = cfg.idempotencyHeader ? one(req.headers[cfg.idempotencyHeader]) : undefined;
      const reason = afterBody(cfg, req.headers, raw, keyHeader || "", now());
      if (reason) return unauthorized(req, res, reason);
      if (keyHeader !== undefined && !KEY_VALUE.test(keyHeader)) {
        return answer(res, 400, { error: `${cfg.idempotencyHeader} must be 1 to 256 visible ASCII characters` });
      }
      if (req.headers["content-type"] !== undefined && !FIELD_VALUE.test(req.headers["content-type"])) {
        return answer(res, 400, { error: "invalid content-type" });
      }

      let records;
      try {
        const body = encoding === "gzip" ? await inflate(raw, cfg.maxBodyBytes) : raw;
        records = buildRecords(cfg, keyField, req, toRecords(body, req.headers["content-type"], cfg.bodyFormat, cfg.maxRecords), keyHeader, received);
      } catch (err) {
        if (!(err instanceof BodyError)) throw err;
        return answer(res, err.status, { error: err.message });
      }

      if (publishing >= cfg.maxInFlight) return answer(res, 429, { error: "too many requests in flight" }, { "retry-after": "1" });
      publishing++;
      let onStop;
      try {
        const stopped = new Promise((resolve) => hardStop.signal.addEventListener("abort", (onStop = () => resolve("stopped")), { once: true }));
        const outcome = await Promise.race([publish(records, "webhook", hardStop.signal).then(() => "stored", (err) => err), stopped]);
        if (outcome === "stored") return answer(res, 200, { accepted: records.length });
        // The broker will never take this record (larger than it accepts): 422, which a sender treats as a bad record,
        // not 413 or 503, which it would retry for ever.
        if (outcome instanceof PublishError && outcome.tooLarge) {
          const which = outcome.rejected.join(", ");
          return answer(res, 422, { error: `record ${which} (counted from 0) is larger than the broker accepts`, records: outcome.rejected });
        }
        if (outcome !== "stopped" && !(outcome instanceof PublishError)) throw outcome;
        return answer(res, 503, { error: "records not stored; retry later" }, { "retry-after": "5" });
      } finally {
        publishing--;
        hardStop.signal.removeEventListener("abort", onStop);
      }
    } catch (err) {
      // Never a stack trace to the client; the log gets the message, escaped.
      log(`request failed: ${JSON.stringify(String(err?.message || err))}`);
      answer(res, 500, { error: "internal error" });
    } finally {
      release();
    }
  }

  return {
    handle,
    inFlight: () => publishing,
    reading: () => reading,
    active: () => active,
    // New requests get 503 from now on.
    stop() {
      stopping = true;
      health.stop();
    },
    // Resolves when no request is being read, parsed or published, or after `ms`; then whatever is still publishing is answered 503.
    async drain(ms) {
      if (active > 0) {
        await new Promise((resolve) => {
          const timer = setTimeout(resolve, ms);
          idle.push(() => (clearTimeout(timer), resolve()));
        });
      }
      hardStop.abort();
    },
  };
}

// MODE=poll has no data route; the same health checks are served on PORT.
export function healthHandler(isReady) {
  let stopping = false;
  return {
    handle(req, res) {
      const path = (req.url || "").split("?")[0];
      if (path !== "/healthz" && path !== "/readyz") return void res.writeHead(404).end();
      if (req.method !== "GET" && req.method !== "HEAD") return void res.writeHead(405, { allow: "GET" }).end();
      const ok = path === "/healthz" || (isReady() && !stopping);
      res.writeHead(ok ? 200 : 503, { "content-type": "application/json", "cache-control": "no-store" }).end(JSON.stringify({ ok }));
    },
    stop() {
      stopping = true;
    },
  };
}

export function createWebhookServer(handler, requestTimeoutMs = 10000, maxConnections = 0) {
  const server = http.createServer(
    {
      requestTimeout: 0, // the body has its own limit (REQUEST_TIMEOUT_MS); publishing may take longer than that
      headersTimeout: Math.min(60000, requestTimeoutMs),
      connectionsCheckingInterval: 1000,
      keepAliveTimeout: 5000,
    },
    (req, res) => handler.handle(req, res),
  );
  // `Expect: 100-continue` requests go to the handler too, which sends 100 only after the checks that need no body.
  server.on("checkContinue", (req, res) => handler.handle(req, res));
  // Node closes a connection beyond the cap as soon as it is accepted. Off by default: idle connections count too.
  if (maxConnections > 0) server.maxConnections = maxConnections;
  return server;
}
