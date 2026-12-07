// Reads and validates the connector settings from environment variables.
// Every value that an operator may want to change lives here, so the other modules never read process.env. The parser
// helpers and the NATS validation are those of condense-http-sink-connector, so one set of NATS settings works for both.

export class ConfigError extends Error {}

function list(raw) {
  return (raw || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function int(env, name, fallback, min, max = Number.MAX_SAFE_INTEGER) {
  const raw = env[name];
  if (raw === undefined || raw === "") return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new ConfigError(`${name} must be an integer ${max < Number.MAX_SAFE_INTEGER ? `from ${min} to ${max}` : `>= ${min}`}, got "${raw}"`);
  }
  return n;
}

function oneOf(env, name, allowed, fallback) {
  const v = (env[name] || fallback).trim().toLowerCase();
  if (!allowed.includes(v)) throw new ConfigError(`${name} must be one of ${allowed.join(", ")}, got "${env[name]}"`);
  return v;
}

// Upper bound of every time setting: Node's timers overflow (and fire at once) beyond 2^31 - 1 ms, about 24.8 days.
const HOUR_MS = 3600000;
const DAY_MS = 24 * HOUR_MS;

// Go-style durations, as the Condense NATS connectors take them: 500ms, 2s, 1m, 1h. A bare number is seconds.
function duration(env, name, fallbackMs, minMs = 0, maxMs = HOUR_MS) {
  const raw = (env[name] ?? "").trim();
  if (!raw) return fallbackMs;
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)?$/.exec(raw);
  if (!m) throw new ConfigError(`${name} must be a duration such as 500ms, 2s or 1m, got "${raw}"`);
  const ms = Math.round(Number(m[1]) * { ms: 1, s: 1000, m: 60000, h: 3600000 }[m[2] || "s"]);
  if (ms < minMs) throw new ConfigError(`${name} must be at least ${minMs} ms, got "${raw}"`);
  if (ms > maxMs) throw new ConfigError(`${name} must be at most ${maxMs >= HOUR_MS ? `${maxMs / HOUR_MS} h` : `${maxMs / 60000} min`}, got "${raw}"`);
  return ms;
}

function bool(env, name, fallback = false) {
  const raw = (env[name] ?? "").trim().toLowerCase();
  if (!raw) return fallback;
  if (["true", "1", "t", "yes"].includes(raw)) return true;
  if (["false", "0", "f", "no"].includes(raw)) return false;
  throw new ConfigError(`${name} must be true or false, got "${env[name]}"`);
}

// Inline PEM, possibly with escaped line breaks (a value pasted into a one-line settings field).
const pem = (raw) => (raw || "").replace(/\\n/g, "\n").trim();

// A dot path into a JSON record: `vehicleId`, `vehicle.id`. Empty = not set.
function dotPath(env, name) {
  const raw = (env[name] || "").trim();
  if (!raw) return null;
  const parts = raw.split(".");
  if (parts.some((p) => !p)) throw new ConfigError(`${name} must be a dot path such as "id" or "vehicle.id", got "${raw}"`);
  return parts;
}

const NATS_AUTH = ["NONE", "JWT_NKEY_FILE", "JWT_NKEY", "NKEY", "TOKEN", "USERNAME_PASSWORD"];

// NATS JetStream as the output. The variable names and values are the ones the Condense NATS connectors use
// (github.com/condense-io/nats-kafka-source-connector), so one set of settings works for both.
function nats(env, servers) {
  // The client library ignores a user name, password or token inside the URL, and a URL in a log line would show it.
  // The message does not repeat the value.
  if (servers.some((u) => u.includes("@"))) {
    throw new ConfigError("NATS_URL cannot carry a user name, password or token; use NATS_AUTH_MECHANISM with NATS_USERNAME and NATS_PASSWORD, or NATS_TOKEN");
  }
  const missing = ["STREAM_NAME", "NATS_SUBJECT"].filter((n) => !(env[n] || "").trim());
  if (missing.length) throw new ConfigError(`missing required variable(s): ${missing.join(", ")}`);
  const subject = env.NATS_SUBJECT.trim();
  // A literal subject: records are published to it (or to one token below it), so wildcards make no sense.
  if (subject.split(".").some((t) => !t || /[\s*>]/.test(t))) {
    throw new ConfigError(`NATS_SUBJECT must be a literal subject such as "fleet.events" (no wildcards, spaces or empty tokens), got "${subject}"`);
  }
  const mechanism = (env.NATS_AUTH_MECHANISM || "NONE").trim();
  if (!NATS_AUTH.includes(mechanism)) throw new ConfigError(`NATS_AUTH_MECHANISM must be one of ${NATS_AUTH.join(", ")}, got "${env.NATS_AUTH_MECHANISM}"`);
  const need = {
    JWT_NKEY: ["NATS_JWT", "NATS_NKEY"],
    NKEY: ["NATS_USER_SEED"],
    TOKEN: ["NATS_TOKEN"],
    USERNAME_PASSWORD: ["NATS_USERNAME", "NATS_PASSWORD"],
  }[mechanism] || [];
  const unset = need.filter((n) => !env[n]);
  if (unset.length) throw new ConfigError(`NATS_AUTH_MECHANISM=${mechanism} needs ${unset.join(" and ")}`);
  if (mechanism === "JWT_NKEY_FILE" && !env.NATS_CREDS_FILE && !env.NATS_CREDS) {
    throw new ConfigError("NATS_AUTH_MECHANISM=JWT_NKEY_FILE needs NATS_CREDS_FILE or NATS_CREDS");
  }
  if (env.NATS_CREDS_FILE && mechanism !== "JWT_NKEY_FILE") throw new ConfigError("NATS_CREDS_FILE is set but NATS_AUTH_MECHANISM is not JWT_NKEY_FILE");

  const tlsEnabled = bool(env, "NATS_TLS_ENABLED");
  const tlsMode = (env.NATS_TLS_MODE || "").trim();
  if (tlsMode && !["ONE_WAY_TLS", "MUTUAL_TLS"].includes(tlsMode)) throw new ConfigError(`NATS_TLS_MODE must be ONE_WAY_TLS or MUTUAL_TLS, got "${env.NATS_TLS_MODE}"`);
  if (!tlsEnabled && (tlsMode || env.NATS_TLS_CA || env.NATS_TLS_CERT || env.NATS_TLS_KEY)) {
    throw new ConfigError("NATS_TLS_* is set but NATS_TLS_ENABLED is not true: the connection would not use TLS");
  }
  if (tlsMode === "MUTUAL_TLS" && !(env.NATS_TLS_CERT && env.NATS_TLS_KEY)) throw new ConfigError("NATS_TLS_MODE=MUTUAL_TLS needs NATS_TLS_CERT and NATS_TLS_KEY");
  if (bool(env, "NATS_TLS_INSECURE_SKIP_VERIFY")) {
    throw new ConfigError("NATS_TLS_INSECURE_SKIP_VERIFY is not supported: give the server's CA in NATS_TLS_CA instead");
  }
  return {
    servers,
    name: (env.NATS_CLIENT_NAME || "").trim() || "condense-http-source",
    stream: env.STREAM_NAME.trim(),
    subject,
    auth: {
      mechanism,
      credsFile: (env.NATS_CREDS_FILE || "").trim(),
      creds: env.NATS_CREDS || "",
      jwt: (env.NATS_JWT || "").trim(),
      nkey: (env.NATS_NKEY || "").trim(),
      seed: (env.NATS_USER_SEED || "").trim(),
      token: env.NATS_TOKEN || "",
      username: env.NATS_USERNAME || "",
      password: env.NATS_PASSWORD || "",
    },
    tls: tlsEnabled
      ? { ca: pem(env.NATS_TLS_CA), cert: tlsMode === "MUTUAL_TLS" ? pem(env.NATS_TLS_CERT) : "", key: tlsMode === "MUTUAL_TLS" ? pem(env.NATS_TLS_KEY) : "" }
      : null,
  };
}

// Two names for one setting (the second is the name other connectors use), compared as trimmed comma-separated lists.
// Both set to different values is refused.
function alias(env, name, other) {
  const a = list(env[name]).join(",");
  const b = list(env[other]).join(",");
  if (a && b && a !== b) throw new ConfigError(`${name} and ${other} are two names for one setting and are set to different values; set one`);
  return a || b;
}

function kafka(env, brokers) {
  const topic = alias(env, "OUTPUT_TOPIC", "KAFKA_TOPIC").trim();
  if (!topic) throw new ConfigError("missing required variable(s): OUTPUT_TOPIC (or KAFKA_TOPIC)");
  const username = env.KAFKA_USERNAME || "";
  const password = env.KAFKA_PASSWORD || "";
  if (Boolean(username) !== Boolean(password)) throw new ConfigError("set both KAFKA_USERNAME and KAFKA_PASSWORD, or neither");
  return {
    brokers,
    topic,
    clientId: (env.KAFKA_CLIENT_ID || "").trim() || "condense-http-source",
    username,
    password,
    saslMechanism: oneOf(env, "KAFKA_SASL_MECHANISM", ["scram-sha-512", "scram-sha-256", "plain"], "scram-sha-512"),
    ssl: bool(env, "KAFKA_SSL"),
    // Most estimated bytes in one produce request; below the broker's message.max.bytes (1048588 by default).
    batchBytes: int(env, "KAFKA_BATCH_BYTES", 900000, 1024, 67108864),
  };
}

// RFC 9110 field value: visible ASCII, Latin-1 (obs-text), space and tab.
export const FIELD_VALUE = /^[\t\x20-\x7e\x80-\xff]*$/;
const trimHttp = (v) => v.replace(/^[\t\n\r ]+|[\t\n\r ]+$/g, "");

function validName(v) {
  try {
    new Headers({ [v]: "x" });
    return true;
  } catch {
    return false;
  }
}

// A request header the connector reads (signature, idempotency key). "none" turns it off.
function headerName(env, name, fallback) {
  const v = (env[name] ?? fallback).trim().toLowerCase();
  if (v === "none" || v === "") return "";
  if (!validName(v)) throw new ConfigError(`${name} is not a valid header name: "${env[name]}"`);
  return v;
}

// Headers the connector puts on every record; a forwarded request header of the same name would be ambiguous.
const OWN_RECORD_HEADERS = ["http-source", "http-received-at", "http-content-type", "idempotency-key", "http-record-index", "http-dedup-id", "http-url", "http-record-id"];
// Never copied onto records: they carry credentials, and NATS acts on "Nats-*" headers when a message is stored.
const SECRET_HEADERS = ["authorization", "proxy-authorization", "cookie"];

function forwardHeaders(raw, signatureHeader, idempotencyHeader) {
  const out = list(raw).map((s) => s.toLowerCase());
  for (const h of out) {
    if (!validName(h)) throw new ConfigError(`FORWARD_HEADERS has an invalid header name: "${h}"`);
    if (SECRET_HEADERS.includes(h) || h === signatureHeader) throw new ConfigError(`FORWARD_HEADERS cannot copy "${h}": it carries a credential`);
    if (h.startsWith("nats-")) throw new ConfigError(`FORWARD_HEADERS cannot copy "${h}": NATS acts on Nats-* headers`);
    if (OWN_RECORD_HEADERS.includes(h) || h === idempotencyHeader) throw new ConfigError(`FORWARD_HEADERS cannot copy "${h}": the connector sets it`);
  }
  if (new Set(out).size !== out.length) throw new ConfigError("FORWARD_HEADERS names a header twice");
  return out;
}

// POLL_HEADERS: sent on every poll. Same checks as the sink's HTTP_HEADERS.
const RESERVED_POLL_HEADERS = ["content-length", "content-encoding", "user-agent", "host", "transfer-encoding", "connection", "if-none-match"];
function pollHeaders(raw) {
  if (!raw) return {};
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new ConfigError('POLL_HEADERS must be a JSON object, e.g. {"Authorization":"Bearer ..."}');
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new ConfigError("POLL_HEADERS must be a JSON object");
  const out = {};
  for (const [k, v] of Object.entries(parsed)) {
    const name = k.toLowerCase();
    if (typeof v !== "string") throw new ConfigError(`POLL_HEADERS value for "${k}" must be a string`);
    if (!validName(name) || !FIELD_VALUE.test(trimHttp(v))) throw new ConfigError(`POLL_HEADERS has an invalid header name or value for "${k}"`);
    if (RESERVED_POLL_HEADERS.includes(name)) throw new ConfigError(`POLL_HEADERS cannot set "${k}"${name === "user-agent" ? " (use HTTP_USER_AGENT)" : ""}`);
    if (name in out) throw new ConfigError(`POLL_HEADERS sets "${k}" twice`);
    out[name] = v;
  }
  return out;
}

function httpUrl(env, name) {
  const raw = (env[name] || "").trim();
  let parsed;
  try {
    parsed = new URL(raw);
  } catch {
    throw new ConfigError(`${name} is not a valid URL`);
  }
  if (!["http:", "https:"].includes(parsed.protocol)) throw new ConfigError(`${name} must start with http:// or https://`);
  if (parsed.username || parsed.password) throw new ConfigError(`${name} cannot carry a user name or password; use POLL_HEADERS or OAUTH2_*`);
  return parsed;
}

// OAuth 2.0 client credentials (RFC 6749 §4.4) for polling. Off unless OAUTH2_TOKEN_URL is set.
function oauth2(env) {
  if (!(env.OAUTH2_TOKEN_URL || "").trim()) return null;
  const parsed = httpUrl(env, "OAUTH2_TOKEN_URL");
  const clientId = env.OAUTH2_CLIENT_ID || "";
  const clientSecret = env.OAUTH2_CLIENT_SECRET || "";
  if (!clientId || !clientSecret) throw new ConfigError("OAUTH2_TOKEN_URL needs OAUTH2_CLIENT_ID and OAUTH2_CLIENT_SECRET");
  return {
    tokenUrl: parsed.href,
    clientId,
    clientSecret,
    scope: (env.OAUTH2_SCOPE || "").trim(),
    audience: (env.OAUTH2_AUDIENCE || "").trim(),
    authMethod: oneOf(env, "OAUTH2_AUTH_METHOD", ["basic", "post"], "basic"),
  };
}

const WEBHOOK_ONLY = ["WEBHOOK_PATH", "WEBHOOK_TOKEN", "HMAC_SECRET", "SIGNATURE_HEADER", "SIGNATURE_MAX_AGE_S", "ALLOW_UNAUTHENTICATED", "BODY_FORMAT", "MAX_BODY_BYTES", "MAX_RECORDS_PER_REQUEST", "MAX_IN_FLIGHT", "MAX_READING", "MAX_CONNECTIONS", "REQUEST_TIMEOUT_MS", "IDEMPOTENCY_HEADER", "FORWARD_HEADERS"];
const POLL_ONLY = ["POLL_URL", "POLL_INTERVAL", "POLL_METHOD", "POLL_BODY", "POLL_HEADERS", "HTTP_TIMEOUT_MS", "HTTP_USER_AGENT", "RECORDS_PATH", "ID_FIELD", "POLL_EMIT", "POLL_REMEMBER", "POLL_MAX_BACKOFF", "POLL_MAX_BYTES", "POLL_SLICE_RECORDS", "OAUTH2_TOKEN_URL", "OAUTH2_CLIENT_ID", "OAUTH2_CLIENT_SECRET", "OAUTH2_SCOPE", "OAUTH2_AUDIENCE", "OAUTH2_AUTH_METHOD"];

function webhook(env) {
  const path = (env.WEBHOOK_PATH || "/").trim();
  if (!/^\/[\x21-\x7e]*$/.test(path) || /[?#]/.test(path)) throw new ConfigError(`WEBHOOK_PATH must be a path starting with "/" (no query string), got "${path}"`);
  if (["/healthz", "/readyz"].includes(path)) throw new ConfigError(`WEBHOOK_PATH cannot be ${path}: that is the health check`);
  const signatureHeader = headerName(env, "SIGNATURE_HEADER", "x-signature");
  const idempotencyHeader = headerName(env, "IDEMPOTENCY_HEADER", "idempotency-key");
  const token = env.WEBHOOK_TOKEN || "";
  const hmacSecret = env.HMAC_SECRET || "";
  if (token && !/^[\x21-\x7e]+$/.test(token)) throw new ConfigError("WEBHOOK_TOKEN must be visible ASCII without spaces (it is sent in a header)");
  if (hmacSecret && !signatureHeader) throw new ConfigError("HMAC_SECRET is set but SIGNATURE_HEADER is none: there is no header to read the signature from");
  const allowUnauthenticated = bool(env, "ALLOW_UNAUTHENTICATED");
  if (!token && !hmacSecret && !allowUnauthenticated) {
    throw new ConfigError("set WEBHOOK_TOKEN or HMAC_SECRET (or both); a listener without authentication needs ALLOW_UNAUTHENTICATED=true");
  }
  return {
    path,
    token,
    hmacSecret,
    signatureHeader,
    signatureMaxAgeS: int(env, "SIGNATURE_MAX_AGE_S", 300, 1, 86400),
    idempotencyHeader,
    forwardHeaders: forwardHeaders(env.FORWARD_HEADERS, signatureHeader, idempotencyHeader),
    bodyFormat: oneOf(env, "BODY_FORMAT", ["auto", "ndjson", "json-array", "single"], "auto"),
    // Capped well below what a Buffer can hold; a body beyond 256 MiB is not a webhook.
    maxBodyBytes: int(env, "MAX_BODY_BYTES", 1048576, 1, 268435456),
    maxRecords: int(env, "MAX_RECORDS_PER_REQUEST", 10000, 1, 1000000),
    // Requests past authentication and parsing that are being published at once.
    maxInFlight: int(env, "MAX_IN_FLIGHT", 32, 1, 100000),
    // Requests sending their body after passing the checks that need no body (token, signature header): the bound on
    // memory held for bodies (MAX_READING x MAX_BODY_BYTES). More get 503.
    maxReading: int(env, "MAX_READING", 64, 1, 100000),
    // Open connections (server.maxConnections); 0 = no cap set by the connector. A cap counts idle connections too, so
    // a flood of idle sockets would lock every sender out: that is a job for the load balancer or proxy in front.
    maxConnections: int(env, "MAX_CONNECTIONS", 0, 0, 1000000),
    requestTimeoutMs: int(env, "REQUEST_TIMEOUT_MS", 10000, 100, HOUR_MS),
  };
}

function poll(env, version) {
  if (!(env.POLL_URL || "").trim()) throw new ConfigError("MODE=poll needs POLL_URL");
  const url = httpUrl(env, "POLL_URL");
  const method = oneOf(env, "POLL_METHOD", ["get", "post"], "get").toUpperCase();
  if (env.POLL_BODY && method !== "POST") throw new ConfigError("POLL_BODY is set but POLL_METHOD is not POST");
  const idField = dotPath(env, "ID_FIELD");
  if ((env.POLL_EMIT || "").trim() && !idField) throw new ConfigError("POLL_EMIT needs ID_FIELD: without an id every record of every poll is published");
  // Up to a day (a timer still holds that). The wait after failures never exceeds the larger of the two, so a long
  // POLL_INTERVAL is not cut short by the default POLL_MAX_BACKOFF.
  const intervalMs = duration(env, "POLL_INTERVAL", 30000, 1000, DAY_MS);
  const maxBackoffMs = Math.max(intervalMs, duration(env, "POLL_MAX_BACKOFF", 300000, 1000, DAY_MS));
  const headers = pollHeaders(env.POLL_HEADERS);
  const userAgent = (env.HTTP_USER_AGENT || "").trim() || `condense-http-source/${version}`;
  if (!FIELD_VALUE.test(userAgent)) throw new ConfigError("HTTP_USER_AGENT is not a valid header value");
  const auth = oauth2(env);
  if (auth && "authorization" in headers) throw new ConfigError("POLL_HEADERS cannot set Authorization when OAUTH2_TOKEN_URL is set");
  return {
    url: url.href,
    // Logs show the origin; record headers show origin + path. A query string can carry a key.
    safeUrl: url.origin,
    recordUrl: url.origin + url.pathname,
    method,
    body: method === "POST" ? env.POLL_BODY || "" : null,
    headers,
    userAgent,
    timeoutMs: int(env, "HTTP_TIMEOUT_MS", 10000, 100, HOUR_MS),
    oauth2: auth,
    intervalMs,
    maxBackoffMs,
    recordsPath: dotPath(env, "RECORDS_PATH"),
    idField,
    emit: idField ? oneOf(env, "POLL_EMIT", ["changed", "all"], "changed") : "all",
    remember: int(env, "POLL_REMEMBER", 100000, 1, 10000000),
    maxBytes: int(env, "POLL_MAX_BYTES", 10485760, 1, 1073741824),
    // Records published per publish call: each slice has its own deadline and retries, and is remembered once stored.
    sliceRecords: int(env, "POLL_SLICE_RECORDS", 1000, 1, 1000000),
  };
}

// Every setting of one broker. Without TARGET_BROKER a setting of the broker that is not used is refused (it would be
// silently unused); with TARGET_BROKER the environment is expected to hold both sets, and it is ignored with a warning.
const NATS_VARS = ["NATS_URL", "STREAM_NAME", "NATS_SUBJECT", "NATS_CLIENT_NAME", "NATS_AUTH_MECHANISM", "NATS_CREDS_FILE", "NATS_CREDS", "NATS_JWT", "NATS_NKEY", "NATS_USER_SEED", "NATS_TOKEN", "NATS_USERNAME", "NATS_PASSWORD", "NATS_TLS_ENABLED", "NATS_TLS_CA", "NATS_TLS_MODE", "NATS_TLS_CERT", "NATS_TLS_KEY", "NATS_TLS_INSECURE_SKIP_VERIFY"];
const KAFKA_VARS = ["KAFKA_BROKERS", "KAFKA_BOOTSTRAP_SERVERS", "OUTPUT_TOPIC", "KAFKA_TOPIC", "KAFKA_USERNAME", "KAFKA_PASSWORD", "KAFKA_SASL_MECHANISM", "KAFKA_SSL", "KAFKA_CLIENT_ID", "KAFKA_BATCH_BYTES"];

export function loadConfig(env, version = "0.0.0") {
  const natsServers = list(env.NATS_URL);
  // The alias pair is checked only when Kafka is the output; an unused broker's settings are refused or warned below.
  let brokers = list(env.KAFKA_BROKERS || env.KAFKA_BOOTSTRAP_SERVERS);
  // A platform may set the variables of both brokers for every connector: TARGET_BROKER then says which one this
  // connector writes to (the same rule as SOURCE_BROKER in condense-http-sink-connector).
  const chosen = (env.TARGET_BROKER || "").trim().toLowerCase();
  if (chosen && !["kafka", "nats"].includes(chosen)) throw new ConfigError(`TARGET_BROKER must be kafka or nats, got "${env.TARGET_BROKER}"`);
  if (!chosen && natsServers.length && brokers.length) {
    throw new ConfigError("both NATS_URL and KAFKA_BROKERS are set: set TARGET_BROKER=nats or TARGET_BROKER=kafka to say which one this connector writes to");
  }
  if (!natsServers.length && !brokers.length) throw new ConfigError("set NATS_URL (NATS JetStream) or KAFKA_BROKERS (Apache Kafka; alias KAFKA_BOOTSTRAP_SERVERS)");
  if (chosen === "nats" && !natsServers.length) throw new ConfigError("TARGET_BROKER=nats needs NATS_URL");
  if (chosen === "kafka" && !brokers.length) throw new ConfigError("TARGET_BROKER=kafka needs KAFKA_BROKERS");
  const output = chosen || (natsServers.length ? "nats" : "kafka");
  if (output === "kafka") brokers = list(alias(env, "KAFKA_BROKERS", "KAFKA_BOOTSTRAP_SERVERS"));
  const warnings = [];
  const unused = output === "nats" ? KAFKA_VARS : NATS_VARS;
  for (const name of unused) {
    if (!(env[name] || "").trim()) continue;
    const message = `${name} is a ${output === "nats" ? "Kafka" : "NATS"} setting, but the output is ${output === "nats" ? "NATS" : "Kafka"}`;
    if (!chosen) throw new ConfigError(message);
    warnings.push(`${message} (ignored: TARGET_BROKER=${chosen})`);
  }

  const mode = oneOf(env, "MODE", ["webhook", "poll"], "webhook");
  for (const name of mode === "webhook" ? POLL_ONLY : WEBHOOK_ONLY) {
    if ((env[name] || "").trim()) throw new ConfigError(`${name} is a ${mode === "webhook" ? "poll" : "webhook"} setting, but MODE=${mode}`);
  }

  const port = int(env, "PORT", 8080, 1, 65535);
  const metricsPort = int(env, "METRICS_PORT", 0, 0, 65535);
  if (metricsPort && metricsPort === port) throw new ConfigError("METRICS_PORT must differ from PORT: metrics are never served on the webhook port");
  const cfg = {
    mode,
    output,
    warnings,
    nats: output === "nats" ? nats(env, natsServers) : null,
    kafka: output === "kafka" ? kafka(env, brokers) : null,
    keyField: dotPath(env, "KEY_FIELD"),
    publish: {
      // Worst-case answer time for a request whose broker does not answer: (PUBLISH_RETRIES + 1) x PUBLISH_TIMEOUT_MS
      // plus the backoffs; with these defaults 2 x 4000 + 500 = 8.5 s, under the sink's 10 s HTTP timeout.
      retries: int(env, "PUBLISH_RETRIES", 1, 0, 100),
      backoffMs: int(env, "PUBLISH_BACKOFF_MS", 500, 0, HOUR_MS),
      timeoutMs: int(env, "PUBLISH_TIMEOUT_MS", 4000, 1000, HOUR_MS),
    },
    port,
    webhook: mode === "webhook" ? webhook(env) : null,
    poll: mode === "poll" ? poll(env, version) : null,
    // How long start-up waits for the broker and the stream or topic before exiting with code 1; 0 = wait for ever.
    // Only compared with elapsed time, never handed to a timer: up to 7 days.
    startupTimeoutMs: int(env, "STARTUP_TIMEOUT_S", 600, 0, 604800) * 1000,
    shutdownGraceMs: int(env, "SHUTDOWN_GRACE_MS", 10000, 0, HOUR_MS),
    metrics: { port: metricsPort, host: (env.METRICS_HOST || "0.0.0.0").trim() },
  };
  // The longest wait between retries is PUBLISH_BACKOFF_MS x 2^(PUBLISH_RETRIES - 1); it must fit a timer too.
  if (cfg.publish.retries && cfg.publish.backoffMs * 2 ** (cfg.publish.retries - 1) > HOUR_MS) {
    throw new ConfigError("PUBLISH_BACKOFF_MS x 2^(PUBLISH_RETRIES - 1), the longest wait between retries, must be at most 60 min");
  }
  return cfg;
}
