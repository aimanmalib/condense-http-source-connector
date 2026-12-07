import { test } from "node:test";
import assert from "node:assert/strict";
import { loadConfig, ConfigError } from "../src/config.js";

const TOKEN = ["tok", "en"].join("");
const nats = { NATS_URL: "nats://n1:4222, nats://n2:4222", STREAM_NAME: "FLEET", NATS_SUBJECT: "fleet.in", WEBHOOK_TOKEN: TOKEN };
const kafka = { KAFKA_BROKERS: "b1:9092", OUTPUT_TOPIC: "fleet-in", WEBHOOK_TOKEN: TOKEN };
const poll = { NATS_URL: "nats://n1:4222", STREAM_NAME: "FLEET", NATS_SUBJECT: "fleet.in", MODE: "poll", POLL_URL: "https://api.example.com/v1/vehicles?key=abc" };
const refused = (env, re) => assert.throws(() => loadConfig(env), (err) => err instanceof ConfigError && re.test(err.message), JSON.stringify(env));

test("defaults: webhook on NATS", () => {
  const c = loadConfig(nats, "1.2.3");
  assert.equal(c.mode, "webhook");
  assert.equal(c.output, "nats");
  assert.deepEqual(c.nats.servers, ["nats://n1:4222", "nats://n2:4222"]);
  assert.deepEqual(c.warnings, []);
  assert.equal(c.nats.name, "condense-http-source");
  assert.equal(c.nats.auth.mechanism, "NONE");
  assert.equal(c.port, 8080);
  assert.deepEqual(c.publish, { retries: 1, backoffMs: 500, timeoutMs: 4000 });
  assert.equal(c.startupTimeoutMs, 600000);
  assert.equal(c.shutdownGraceMs, 10000);
  assert.equal(c.metrics.port, 0);
  const w = c.webhook;
  assert.equal(w.maxConnections, 0, "no connection cap by default: idle sockets would lock senders out");
  assert.equal(w.maxReading, 64);
  assert.deepEqual(
    [w.path, w.bodyFormat, w.maxBodyBytes, w.maxRecords, w.maxInFlight, w.requestTimeoutMs, w.signatureHeader, w.signatureMaxAgeS, w.idempotencyHeader],
    ["/", "auto", 1048576, 10000, 32, 10000, "x-signature", 300, "idempotency-key"],
  );
  assert.equal(c.keyField, null);
});

test("defaults: Kafka, with the aliases", () => {
  const c = loadConfig(kafka);
  assert.equal(c.output, "kafka");
  assert.equal(c.kafka.topic, "fleet-in");
  assert.equal(c.kafka.saslMechanism, "scram-sha-512");
  assert.equal(c.kafka.ssl, false);
  assert.equal(c.kafka.clientId, "condense-http-source");
  const alias = loadConfig({ KAFKA_BOOTSTRAP_SERVERS: "b9:9092", KAFKA_TOPIC: "t2", WEBHOOK_TOKEN: TOKEN, KAFKA_SSL: "true" });
  assert.deepEqual([alias.kafka.brokers, alias.kafka.topic, alias.kafka.ssl], [["b9:9092"], "t2", true]);
});

test("defaults: poll", () => {
  const c = loadConfig(poll, "0.1.0");
  const p = c.poll;
  assert.equal(c.webhook, null);
  assert.equal(p.method, "GET");
  assert.equal(p.intervalMs, 30000);
  assert.equal(p.maxBackoffMs, 300000);
  assert.equal(p.timeoutMs, 10000);
  assert.equal(p.userAgent, "condense-http-source/0.1.0");
  assert.equal(p.safeUrl, "https://api.example.com");
  assert.equal(p.recordUrl, "https://api.example.com/v1/vehicles", "the query string can carry a key");
  assert.equal(p.emit, "all", "without ID_FIELD every record is published");
  assert.equal(loadConfig({ ...poll, ID_FIELD: "id" }).poll.emit, "changed");
  assert.equal(p.remember, 100000);
  assert.equal(loadConfig({ ...poll, POLL_INTERVAL: "1500ms" }).poll.intervalMs, 1500);
});

test("exactly one broker; TARGET_BROKER when both are set; every setting of the unused broker refused", () => {
  refused({ WEBHOOK_TOKEN: TOKEN }, /NATS_URL.*KAFKA_BROKERS/);
  refused({ ...nats, KAFKA_BROKERS: "b:9092" }, /TARGET_BROKER/);
  refused({ ...nats, KAFKA_BOOTSTRAP_SERVERS: "b:9092" }, /TARGET_BROKER/);
  refused({ ...nats, TARGET_BROKER: "redis" }, /TARGET_BROKER must be kafka or nats/);
  refused({ ...nats, TARGET_BROKER: "kafka" }, /TARGET_BROKER=kafka needs KAFKA_BROKERS/);
  refused({ ...kafka, TARGET_BROKER: "nats" }, /TARGET_BROKER=nats needs NATS_URL/);
  const kafkaVars = { OUTPUT_TOPIC: "x", KAFKA_TOPIC: "x", KAFKA_USERNAME: "u", KAFKA_PASSWORD: "p", KAFKA_SASL_MECHANISM: "plain", KAFKA_SSL: "true", KAFKA_CLIENT_ID: "c" };
  for (const [name, value] of Object.entries(kafkaVars)) refused({ ...nats, [name]: value }, new RegExp(`${name} is a Kafka setting, but the output is NATS`));
  const natsVars = { STREAM_NAME: "S", NATS_SUBJECT: "s", NATS_CLIENT_NAME: "n", NATS_AUTH_MECHANISM: "NONE", NATS_CREDS_FILE: "/c", NATS_CREDS: "c", NATS_JWT: "j", NATS_NKEY: "k", NATS_USER_SEED: "s", NATS_TOKEN: "t", NATS_USERNAME: "u", NATS_PASSWORD: "p", NATS_TLS_ENABLED: "true", NATS_TLS_CA: "c", NATS_TLS_MODE: "ONE_WAY_TLS", NATS_TLS_CERT: "c", NATS_TLS_KEY: "k", NATS_TLS_INSECURE_SKIP_VERIFY: "true" };
  for (const [name, value] of Object.entries(natsVars)) refused({ ...kafka, [name]: value }, new RegExp(`${name} is a NATS setting, but the output is Kafka`));
  refused({ KAFKA_BROKERS: "b:9092", WEBHOOK_TOKEN: TOKEN }, /OUTPUT_TOPIC/);
  // With TARGET_BROKER both sets may be present: the unused one is ignored, one warning per variable.
  const both = loadConfig({ ...nats, ...kafka, ...kafkaVars, TARGET_BROKER: "nats" });
  assert.equal(both.output, "nats");
  assert.equal(both.warnings.length, Object.keys(kafkaVars).length + 1);
  assert.ok(both.warnings.every((w) => /is a Kafka setting, but the output is NATS \(ignored: TARGET_BROKER=nats\)/.test(w)));
  const k = loadConfig({ ...kafka, NATS_URL: "nats://n:4222", STREAM_NAME: "S", TARGET_BROKER: "KAFKA" });
  assert.equal(k.output, "kafka");
  assert.deepEqual(k.warnings.map((w) => w.split(" ")[0]), ["NATS_URL", "STREAM_NAME"]);
  // The warning names the variable that was set, alias included.
  const alias = loadConfig({ ...nats, KAFKA_BOOTSTRAP_SERVERS: "b:9092", KAFKA_TOPIC: "t", TARGET_BROKER: "nats" });
  assert.deepEqual(alias.warnings.map((w) => w.split(" ")[0]), ["KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC"]);
});

test("two names for one setting with different values are refused", () => {
  refused({ ...kafka, KAFKA_BOOTSTRAP_SERVERS: "other:9092" }, /KAFKA_BROKERS and KAFKA_BOOTSTRAP_SERVERS .* different values/);
  refused({ ...kafka, KAFKA_TOPIC: "other" }, /OUTPUT_TOPIC and KAFKA_TOPIC .* different values/);
  assert.equal(loadConfig({ ...kafka, KAFKA_BOOTSTRAP_SERVERS: "b1:9092", KAFKA_TOPIC: "fleet-in" }).kafka.topic, "fleet-in");
});

test("alias pairs are compared as trimmed lists; under TARGET_BROKER the unused broker's conflicting aliases only warn", () => {
  const same = loadConfig({ KAFKA_BROKERS: "a:9092,b:9092", KAFKA_BOOTSTRAP_SERVERS: " a:9092, b:9092 ", OUTPUT_TOPIC: "t", KAFKA_TOPIC: " t ", WEBHOOK_TOKEN: TOKEN });
  assert.deepEqual(same.kafka.brokers, ["a:9092", "b:9092"]);
  const ignored = loadConfig({ ...nats, KAFKA_BROKERS: "a:9092", KAFKA_BOOTSTRAP_SERVERS: "b:9092", OUTPUT_TOPIC: "t", KAFKA_TOPIC: "u", TARGET_BROKER: "nats" });
  assert.equal(ignored.output, "nats");
  assert.equal(ignored.warnings.length, 4);
});

test("time and size settings have upper bounds, so no timer can overflow", () => {
  for (const [name, value] of [["PUBLISH_TIMEOUT_MS", "3600001"], ["REQUEST_TIMEOUT_MS", "3000000000"], ["SHUTDOWN_GRACE_MS", "3600001"], ["PUBLISH_BACKOFF_MS", "3600001"], ["STARTUP_TIMEOUT_S", "604801"], ["SIGNATURE_MAX_AGE_S", "86401"], ["MAX_RECORDS_PER_REQUEST", "1000001"]]) {
    refused({ ...nats, [name]: value }, new RegExp(name));
  }
  refused({ ...nats, PUBLISH_RETRIES: "40" }, /longest wait between retries/);
  refused({ ...nats, PUBLISH_RETRIES: "14", PUBLISH_BACKOFF_MS: "500" }, /longest wait between retries/);
  assert.equal(loadConfig({ ...nats, PUBLISH_RETRIES: "13", PUBLISH_BACKOFF_MS: "500" }).publish.retries, 13);
  refused({ ...poll, POLL_INTERVAL: "25h" }, /POLL_INTERVAL must be at most 24 h/);
  refused({ ...poll, POLL_MAX_BACKOFF: "25h" }, /POLL_MAX_BACKOFF must be at most 24 h/);
  assert.equal(loadConfig({ ...poll, POLL_INTERVAL: "6h" }).poll.intervalMs, 21600000, "POLL_INTERVAL=6h alone is refused");
  assert.equal(loadConfig({ ...poll, POLL_INTERVAL: "6h" }).poll.maxBackoffMs, 21600000, "the effective maximum backoff is the larger of the two");
  refused({ ...poll, HTTP_TIMEOUT_MS: "3600001" }, /HTTP_TIMEOUT_MS/);
  refused({ ...poll, POLL_SLICE_RECORDS: "0" }, /POLL_SLICE_RECORDS/);
  refused({ ...kafka, KAFKA_BATCH_BYTES: "100" }, /KAFKA_BATCH_BYTES/);
  assert.equal(loadConfig(kafka).kafka.batchBytes, 900000);
  assert.equal(loadConfig(poll).poll.sliceRecords, 1000);
});

test("NATS_URL with credentials is refused without repeating the value", () => {
  assert.throws(() => loadConfig({ ...nats, NATS_URL: "nats://alice:hunter2@n1:4222" }), (err) => /cannot carry a user name/.test(err.message) && !err.message.includes("hunter2"));
});

test("NATS settings", () => {
  refused({ ...nats, STREAM_NAME: "" }, /STREAM_NAME/);
  refused({ ...nats, NATS_SUBJECT: "" }, /NATS_SUBJECT/);
  for (const s of ["fleet.*", "fleet.>", "fleet..in", "fleet in", ".fleet"]) refused({ ...nats, NATS_SUBJECT: s }, /literal subject/);
  refused({ ...nats, NATS_AUTH_MECHANISM: "token" }, /NATS_AUTH_MECHANISM must be one of/); // case-sensitive
  refused({ ...nats, NATS_AUTH_MECHANISM: "TOKEN" }, /needs NATS_TOKEN/);
  refused({ ...nats, NATS_AUTH_MECHANISM: "USERNAME_PASSWORD", NATS_USERNAME: "u" }, /NATS_PASSWORD/);
  refused({ ...nats, NATS_AUTH_MECHANISM: "JWT_NKEY_FILE" }, /NATS_CREDS_FILE or NATS_CREDS/);
  refused({ ...nats, NATS_CREDS_FILE: "/x" }, /not JWT_NKEY_FILE/);
  refused({ ...nats, NATS_TLS_CA: "x" }, /NATS_TLS_ENABLED/);
  refused({ ...nats, NATS_TLS_ENABLED: "true", NATS_TLS_MODE: "MUTUAL_TLS" }, /NATS_TLS_CERT and NATS_TLS_KEY/);
  refused({ ...nats, NATS_TLS_ENABLED: "true", NATS_TLS_INSECURE_SKIP_VERIFY: "true" }, /not supported/);
  const tls = loadConfig({ ...nats, NATS_TLS_ENABLED: "true", NATS_TLS_CA: "-----BEGIN-----\\nabc" });
  assert.equal(tls.nats.tls.ca, "-----BEGIN-----\nabc");
  const up = loadConfig({ ...nats, NATS_AUTH_MECHANISM: "USERNAME_PASSWORD", NATS_USERNAME: "u", NATS_PASSWORD: "p" });
  assert.deepEqual([up.nats.auth.username, up.nats.auth.password], ["u", "p"]);
});

test("Kafka settings", () => {
  refused({ ...kafka, KAFKA_USERNAME: "u" }, /both/);
  refused({ ...kafka, KAFKA_SASL_MECHANISM: "gssapi" }, /KAFKA_SASL_MECHANISM/);
  refused({ ...kafka, KAFKA_SSL: "maybe" }, /KAFKA_SSL/);
});

test("webhook authentication: one of token or signature, or an explicit opt-out", () => {
  refused({ ...nats, WEBHOOK_TOKEN: "" }, /WEBHOOK_TOKEN or HMAC_SECRET.*ALLOW_UNAUTHENTICATED=true/);
  assert.equal(loadConfig({ ...nats, WEBHOOK_TOKEN: "", ALLOW_UNAUTHENTICATED: "true" }).webhook.token, "");
  assert.equal(loadConfig({ ...nats, WEBHOOK_TOKEN: "", HMAC_SECRET: "s" }).webhook.hmacSecret, "s");
  refused({ ...nats, WEBHOOK_TOKEN: "has space" }, /WEBHOOK_TOKEN/);
  refused({ ...nats, HMAC_SECRET: "s", SIGNATURE_HEADER: "none" }, /SIGNATURE_HEADER is none/);
  refused({ ...nats, SIGNATURE_HEADER: "bad header" }, /SIGNATURE_HEADER/);
  assert.equal(loadConfig({ ...nats, IDEMPOTENCY_HEADER: "none" }).webhook.idempotencyHeader, "");
});

test("webhook limits and formats", () => {
  for (const [name, value] of [["MAX_BODY_BYTES", "0"], ["MAX_BODY_BYTES", String(2 ** 53 - 1)], ["MAX_CONNECTIONS", "-1"], ["MAX_READING", "0"], ["PUBLISH_TIMEOUT_MS", "999"], ["MAX_RECORDS_PER_REQUEST", "x"], ["MAX_IN_FLIGHT", "0"], ["REQUEST_TIMEOUT_MS", "5"], ["SIGNATURE_MAX_AGE_S", "0"], ["BODY_FORMAT", "xml"], ["PORT", "70000"]]) {
    refused({ ...nats, [name]: value }, new RegExp(name));
  }
  refused({ ...nats, WEBHOOK_PATH: "in" }, /WEBHOOK_PATH/);
  refused({ ...nats, WEBHOOK_PATH: "/in?x=1" }, /WEBHOOK_PATH/);
  refused({ ...nats, WEBHOOK_PATH: "/healthz" }, /health check/);
  refused({ ...nats, METRICS_PORT: "8080" }, /METRICS_PORT must differ from PORT/);
  refused({ ...nats, METRICS_PORT: "9000", PORT: "9000" }, /METRICS_PORT/);
  assert.equal(loadConfig({ ...nats, BODY_FORMAT: "JSON-ARRAY" }).webhook.bodyFormat, "json-array");
});

test("FORWARD_HEADERS: credentials, Nats-* and the connector's own headers are refused", () => {
  assert.deepEqual(loadConfig({ ...nats, FORWARD_HEADERS: "X-GitHub-Event, x-request-id" }).webhook.forwardHeaders, ["x-github-event", "x-request-id"]);
  for (const h of ["authorization", "Cookie", "proxy-authorization", "x-signature", "nats-msg-id", "Nats-Expected-Stream", "http-source", "idempotency-key", "bad header"]) {
    refused({ ...nats, FORWARD_HEADERS: h }, /FORWARD_HEADERS/);
  }
  refused({ ...nats, FORWARD_HEADERS: "x-a,X-A" }, /twice/);
});

test("KEY_FIELD and dot paths", () => {
  assert.deepEqual(loadConfig({ ...nats, KEY_FIELD: "vehicle.id" }).keyField, ["vehicle", "id"]);
  refused({ ...nats, KEY_FIELD: "vehicle..id" }, /KEY_FIELD/);
  refused({ ...poll, ID_FIELD: ".id" }, /ID_FIELD/);
  refused({ ...poll, RECORDS_PATH: "data." }, /RECORDS_PATH/);
});

test("settings of the other mode are refused, so a typo in MODE does not go unnoticed", () => {
  refused({ ...nats, POLL_URL: "https://x" }, /POLL_URL is a poll setting, but MODE=webhook/);
  refused({ ...poll, WEBHOOK_TOKEN: TOKEN }, /WEBHOOK_TOKEN is a webhook setting, but MODE=poll/);
  refused({ ...nats, MODE: "pull" }, /MODE/);
});

test("poll settings", () => {
  refused({ ...poll, POLL_URL: "" }, /POLL_URL/);
  refused({ ...poll, POLL_URL: "ftp://x" }, /POLL_URL/);
  refused({ ...poll, POLL_URL: "https://u:p@x" }, /user name or password/);
  refused({ ...poll, POLL_INTERVAL: "500ms" }, /POLL_INTERVAL must be at least 1000/);
  refused({ ...poll, POLL_INTERVAL: "fast" }, /POLL_INTERVAL/);
  refused({ ...poll, POLL_BODY: "{}" }, /POLL_BODY.*not POST/);
  assert.equal(loadConfig({ ...poll, POLL_METHOD: "post", POLL_BODY: "{}" }).poll.body, "{}");
  refused({ ...poll, POLL_METHOD: "PUT" }, /POLL_METHOD/);
  refused({ ...poll, POLL_EMIT: "changed" }, /POLL_EMIT needs ID_FIELD/);
  refused({ ...poll, ID_FIELD: "id", POLL_EMIT: "some" }, /POLL_EMIT/);
  refused({ ...poll, POLL_REMEMBER: "0" }, /POLL_REMEMBER/);
  refused({ ...poll, POLL_HEADERS: "Bearer x" }, /JSON object/);
  refused({ ...poll, POLL_HEADERS: '{"user-agent":"x"}' }, /HTTP_USER_AGENT/);
  refused({ ...poll, POLL_HEADERS: '{"x":"a\\nb"}' }, /invalid header/);
  refused({ ...poll, POLL_HEADERS: '{"x":1}' }, /must be a string/);
  assert.deepEqual(loadConfig({ ...poll, POLL_HEADERS: '{"X-Api-Key":"k"}' }).poll.headers, { "x-api-key": "k" });
  refused({ ...poll, OAUTH2_TOKEN_URL: "https://auth/token" }, /OAUTH2_CLIENT_ID and OAUTH2_CLIENT_SECRET/);
  refused({ ...poll, OAUTH2_TOKEN_URL: "https://auth/token", OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s", POLL_HEADERS: '{"Authorization":"x"}' }, /Authorization/);
  const o = loadConfig({ ...poll, OAUTH2_TOKEN_URL: "https://auth/token", OAUTH2_CLIENT_ID: "i", OAUTH2_CLIENT_SECRET: "s", OAUTH2_AUTH_METHOD: "post" }).poll.oauth2;
  assert.equal(o.authMethod, "post");
});

test("publish and start-up settings", () => {
  assert.equal(loadConfig({ ...nats, PUBLISH_RETRIES: "0" }).publish.retries, 0);
  refused({ ...nats, PUBLISH_RETRIES: "-1" }, /PUBLISH_RETRIES/);
  refused({ ...nats, PUBLISH_TIMEOUT_MS: "10" }, /PUBLISH_TIMEOUT_MS/);
  assert.equal(loadConfig({ ...nats, STARTUP_TIMEOUT_S: "0" }).startupTimeoutMs, 0);
  refused({ ...nats, SHUTDOWN_GRACE_MS: "-5" }, /SHUTDOWN_GRACE_MS/);
});
