// NATS JetStream as the output. Every record is published with a request that waits for the stream's PubAck, so a
// record counts as stored only when the stream said so. The stream belongs to someone else: it is looked up, never
// created or changed. `covers` and `connectOptions` are those of condense-http-sink-connector (src/nats.js).
import { readFileSync } from "node:fs";
import { SendError } from "./publish.js";
import { subjectToken } from "./records.js";
import { untilReady } from "./startup.js";

// Publishes in flight at once within one request. They leave in order on one connection and the stream stores them in
// that order; the window only saves round trips.
const WINDOW = 128;

// Does a stream subject (may hold wildcards) capture everything `wanted` (may hold wildcards too) can match?
export function covers(streamSubject, wanted) {
  const s = streamSubject.split(".");
  const w = wanted.split(".");
  for (let i = 0; i < s.length; i++) {
    if (s[i] === ">") return i < w.length; // ">" needs at least one more token
    if (i >= w.length) return false;
    if (s[i] === "*") {
      if (w[i] === ">") return false;
      continue;
    }
    if (s[i] !== w[i]) return false;
  }
  return s.length === w.length;
}

// The subjects the connector publishes to: NATS_SUBJECT, and one token below it when KEY_FIELD is set.
export const wantedSubjects = (subject, keyField) => (keyField ? [subject, `${subject}.*`] : [subject]);

export const subjectOf = (subject, key) => (key === null ? subject : `${subject}.${subjectToken(key)}`);

// Connection options for @nats-io/transport-node from the validated settings.
export function connectOptions(nats, authenticators) {
  const { auth } = nats;
  const seed = (s) => new TextEncoder().encode(s);
  let authenticator;
  if (auth.mechanism === "JWT_NKEY_FILE") {
    authenticator = authenticators.credsAuthenticator(auth.credsFile ? readFileSync(auth.credsFile) : seed(auth.creds));
  } else if (auth.mechanism === "JWT_NKEY") {
    authenticator = authenticators.jwtAuthenticator(auth.jwt, seed(auth.nkey));
  } else if (auth.mechanism === "NKEY") {
    authenticator = authenticators.nkeyAuthenticator(seed(auth.seed));
  } else if (auth.mechanism === "TOKEN") {
    authenticator = authenticators.tokenAuthenticator(auth.token);
  } else if (auth.mechanism === "USERNAME_PASSWORD") {
    authenticator = authenticators.usernamePasswordAuthenticator(auth.username, auth.password);
  }
  const tls = nats.tls
    ? { ...(nats.tls.ca ? { ca: nats.tls.ca } : {}), ...(nats.tls.cert ? { cert: nats.tls.cert, key: nats.tls.key } : {}) }
    : undefined;
  return {
    servers: nats.servers,
    name: nats.name,
    ...(authenticator ? { authenticator } : {}),
    ...(tls ? { tls } : {}),
    maxReconnectAttempts: -1, // a broker restart is waited out; requests meanwhile are answered 503
    reconnectTimeWait: 2000,
  };
}

// The headers one record is published with: its own, plus the stream it must land in (Nats-Expected-Stream) and its
// dedup id (Nats-Msg-Id), so that their encoded size is what goes on the wire.
function message(headers, r, nats) {
  const h = headers();
  for (const [name, value] of r.headers) h.append(name, value);
  h.set("Nats-Expected-Stream", nats.stream);
  if (r.dedupId) h.set("Nats-Msg-Id", r.dedupId);
  return h;
}

const TOO_LARGE = (err) => /max_payload/i.test(err?.message || "") || err?.code === 10054 || /message size exceeds/i.test(err?.message || "");

// Publishes records in windows of WINDOW and waits for every PubAck. Before anything is published, every record's
// encoded size (payload + headers) is checked against the server's max_payload and the stream's max_msg_size: a record
// the broker would refuse makes the whole request fail with nothing stored, instead of leaving its neighbours stored.
// `deadline` (ms since epoch) bounds the whole call (PUBLISH_TIMEOUT_MS for the request, not per window). On a failure,
// SendError.stored = the records before the first one that failed, all of which the stream confirmed. `headers` = the
// client's header factory; `limits` = {maxPayload, maxMsgSize} (<= 0: no limit).
export async function publishRecords(js, headers, records, nats, { deadline = Infinity, limits = {}, signal } = {}) {
  const messages = records.map((r) => message(headers, r, nats));
  const sizes = messages.map((h, i) => h.encode().length + records[i].value.length);
  const overPayload = (n) => limits.maxPayload > 0 && n > limits.maxPayload;
  const rejected = sizes.flatMap((n, i) => (overPayload(n) || (limits.maxMsgSize > 0 && n > limits.maxMsgSize) ? [i] : []));
  if (rejected.length) {
    const err = new SendError(`NATS: record(s) ${rejected.join(", ")} larger than max_payload ${limits.maxPayload} or the stream's max_msg_size ${limits.maxMsgSize}`, 0, { tooLarge: true, rejected });
    // Refused only because of the stream's limit, which an operator may have just raised: worth reading it again.
    err.byStream = !rejected.some((i) => overPayload(sizes[i]));
    throw err;
  }
  let duplicates = 0;
  for (let i = 0; i < records.length; i += WINDOW) {
    if (signal?.aborted) throw new SendError("stopping", i);
    const left = deadline - Date.now();
    if (left <= 0) throw new SendError(`NATS: no PubAck within PUBLISH_TIMEOUT_MS for the request`, i);
    let onAbort;
    const stopped = new Promise((resolve) => signal?.addEventListener("abort", (onAbort = () => resolve(null)), { once: true }));
    const window = Promise.allSettled(
      records.slice(i, i + WINDOW).map((r, j) =>
        js.publish(subjectOf(nats.subject, r.key), r.value, {
          headers: messages[i + j],
          expect: { streamName: nats.stream },
          ...(r.dedupId ? { msgID: r.dedupId } : {}),
          ...(Number.isFinite(left) ? { timeout: Math.max(1, left) } : {}),
        }),
      ),
    );
    // Shutdown does not wait for a window in flight; what it stores is not counted.
    const results = await Promise.race([window, stopped]);
    if (onAbort) signal.removeEventListener("abort", onAbort);
    if (!results) throw new SendError("stopping", i);
    const bad = results.findIndex((r) => r.status === "rejected");
    duplicates += results.filter((r) => r.status === "fulfilled" && r.value.duplicate).length;
    if (bad !== -1) {
      // Larger than the server's max_payload (refused by the client), or than the stream's max_msg_size (JetStream API
      // error 10054, "message size exceeds maximum allowed", measured against nats:2 in the sandbox): only when the
      // limits changed after they were read, since sizes were checked above.
      const err = results[bad].reason;
      const tooLarge = TOO_LARGE(err);
      throw new SendError(`NATS: ${err?.message || err}`, i + bad, { tooLarge, rejected: tooLarge ? [i + bad] : [] });
    }
  }
  return { duplicates };
}

// The driver's send: while the connection is down the client would buffer a publish and send it after a reconnect,
// possibly long after the request was answered 503; refusing at once avoids adding to that. `timeoutMs` is the deadline
// of the whole call; `signal` (shutdown) stops it between windows and during one.
// A 422 tells a sender never to send the record again, so a refusal that rests only on the stream's max_msg_size is
// answered 422 only after the stream was read again, by a read that STARTED after this request was refused: an operator
// may have just raised the limit. `refresh()` resolves true when it read the stream. Reads are shared between the
// requests waiting for one and start at most once a second, so senders cannot make the connector call the JetStream API
// per request. A request whose deadline comes before such a read finished fails as "not stored" (503), never as 422.
export function natsSender(js, headers, nats, isUp, limits = () => ({}), timeoutMs = Infinity, refresh = null) {
  let lastStart = -Infinity; // when the newest read started
  let confirmed = -Infinity; // start time of the newest read that succeeded
  let inflight = null;
  const reread = () => {
    inflight ??= new Promise((resolve) => setTimeout(resolve, Math.max(0, lastStart + 1000 - Date.now())))
      .then(() => {
        const started = (lastStart = Date.now());
        return Promise.resolve(refresh()).then((ok) => {
          if (ok) confirmed = started;
        });
      })
      .catch(() => undefined)
      .finally(() => (inflight = null));
    return inflight;
  };
  return async function send(records, signal) {
    if (!isUp()) throw new SendError("NATS connection is down", 0);
    const deadline = Date.now() + timeoutMs;
    try {
      return await publishRecords(js, headers, records, nats, { deadline, limits: limits(), signal });
    } catch (err) {
      if (!err.byStream || !refresh) throw err;
      const refused = Date.now();
      while (confirmed < refused) {
        const left = deadline - Date.now();
        if (left <= 0 || signal?.aborted) throw new SendError("NATS: the stream's max_msg_size could not be read again before PUBLISH_TIMEOUT_MS; nothing was published", 0);
        let timer;
        const late = Number.isFinite(left) ? new Promise((resolve) => (timer = setTimeout(resolve, left))) : new Promise(() => {});
        await Promise.race([reread(), late]);
        clearTimeout(timer);
      }
      return publishRecords(js, headers, records, nats, { deadline, limits: limits(), signal });
    }
  };
}

// Errors that waiting will not fix: they need a person (credentials, permissions).
const permanent = (err) => /authorization|authentication|permission|invalid (jwt|nkey|credentials)|user authentication/i.test(`${err?.name} ${err?.message}`);

export async function natsDriver({ cfg, log, metrics, signal }) {
  const { connect, credsAuthenticator, jwtAuthenticator, nkeyAuthenticator, tokenAuthenticator, usernamePasswordAuthenticator, headers } =
    await import("@nats-io/transport-node");
  const { jetstream, jetstreamManager } = await import("@nats-io/jetstream");
  const { nats, publish } = cfg;
  const ready = { startupTimeoutMs: cfg.startupTimeoutMs, signal, log, hint: "fix NATS_AUTH_MECHANISM, its credentials or the user's permissions", isPermanent: permanent };

  const options = connectOptions(nats, { credsAuthenticator, jwtAuthenticator, nkeyAuthenticator, tokenAuthenticator, usernamePasswordAuthenticator });
  const nc = await untilReady(`NATS at ${nats.servers.join(", ")}`, () => connect(options), ready);
  const jsm = await untilReady("JetStream", () => jetstreamManager(nc), ready);
  const stream = await untilReady(`stream ${nats.stream}`, () => jsm.streams.info(nats.stream), ready);
  const subjects = stream.config.subjects || [];
  const missing = wantedSubjects(nats.subject, cfg.keyField).filter((w) => !subjects.some((s) => covers(s, w)));
  if (missing.length) {
    await nc.close();
    throw new Error(`stream ${nats.stream} (subjects ${subjects.join(", ") || "none"}) does not capture ${missing.join(" and ")}: fix NATS_SUBJECT, KEY_FIELD or the stream`);
  }
  const js = jetstream(nc, { timeout: publish.timeoutMs });
  let up = true;
  metrics.up = true;
  log(`publishing to ${nats.subject}${cfg.keyField ? ".<key>" : ""} on stream ${nats.stream} at ${nats.servers.join(", ")} (duplicate window ${Number(stream.config.duplicate_window) / 1e9} s)`);

  // The limits a record must fit: the server's max_payload (from the server's INFO, current after a reconnect) and the
  // stream's max_msg_size (read at start and again after every reconnect).
  let maxMsgSize = stream.config.max_msg_size ?? -1;
  const limits = () => ({ maxPayload: nc.info?.max_payload ?? 0, maxMsgSize });
  // Resolves true when the stream was read (natsSender answers 422 on the stream's limit only after such a read).
  const refresh = () => jsm.streams.info(nats.stream).then((info) => ((maxMsgSize = info.config.max_msg_size ?? -1), true), () => false);

  (async () => {
    for await (const s of nc.status()) {
      if (s.type === "disconnect") {
        up = metrics.up = false;
        log("NATS connection lost; requests are answered 503 until it is back");
      } else if (s.type === "reconnect") {
        up = metrics.up = true;
        log("NATS connection is back");
        refresh();
      }
    }
  })().catch(() => undefined);
  nc.closed().then(() => (up = metrics.up = false));

  const send = natsSender(js, headers, nats, () => up, limits, publish.timeoutMs, refresh);

  return {
    send,
    isUp: () => up,
    // Flush what is on its way and close the connection; a drain that does not finish within `ms` (the server is gone)
    // gives way to a plain close, so shutdown never hangs on a broker that is down.
    async close(ms) {
      let timer;
      const late = new Promise((resolve) => (timer = setTimeout(resolve, ms)));
      await Promise.race([nc.drain().catch(() => undefined), late]);
      clearTimeout(timer);
      if (!nc.isClosed()) await nc.close().catch(() => undefined);
    },
  };
}
