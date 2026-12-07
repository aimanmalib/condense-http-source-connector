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

// Publishes records in windows of WINDOW and waits for every PubAck. Each message names the stream it must land in
// (Nats-Expected-Stream) and carries its dedup id as Nats-Msg-Id. On a failure, SendError.stored = the records before
// the first one that failed, all of which the stream confirmed. `headers` = the client's header factory.
export async function publishRecords(js, headers, records, nats) {
  let duplicates = 0;
  for (let i = 0; i < records.length; i += WINDOW) {
    const window = records.slice(i, i + WINDOW);
    const results = await Promise.allSettled(
      window.map((r) => {
        const h = headers();
        for (const [name, value] of r.headers) h.append(name, value);
        return js.publish(subjectOf(nats.subject, r.key), r.value, {
          headers: h,
          expect: { streamName: nats.stream },
          ...(r.dedupId ? { msgID: r.dedupId } : {}),
        });
      }),
    );
    const bad = results.findIndex((r) => r.status === "rejected");
    duplicates += results.filter((r) => r.status === "fulfilled" && r.value.duplicate).length;
    if (bad !== -1) {
      const err = results[bad].reason;
      // Larger than the server's max_payload (refused by the client), or than the stream's max_msg_size (JetStream API
      // error 10054, "message size exceeds maximum allowed", measured against nats:2 in the sandbox).
      const tooLarge = /max_payload/i.test(err?.message || "") || err?.code === 10054 || /message size exceeds/i.test(err?.message || "");
      throw Object.assign(new SendError(`NATS: ${err?.message || err}`, i + bad), { tooLarge });
    }
  }
  return { duplicates };
}

// The driver's send: while the connection is down the client would buffer a publish and send it after a reconnect,
// possibly long after the request was answered 503; refusing at once avoids adding to that.
export const natsSender = (js, headers, nats, isUp) => async (records) => {
  if (!isUp()) throw new SendError("NATS connection is down", 0);
  return publishRecords(js, headers, records, nats);
};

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

  (async () => {
    for await (const s of nc.status()) {
      if (s.type === "disconnect") {
        up = metrics.up = false;
        log("NATS connection lost; requests are answered 503 until it is back");
      } else if (s.type === "reconnect") {
        up = metrics.up = true;
        log("NATS connection is back");
      }
    }
  })().catch(() => undefined);
  nc.closed().then(() => (up = metrics.up = false));

  const send = natsSender(js, headers, nats, () => up);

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
