import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import net from "node:net";
import { gzipSync } from "node:zlib";
import { loadConfig } from "../src/config.js";
import { webhookHandler, createWebhookServer } from "../src/webhook.js";
import { PublishError } from "../src/publish.js";
import { Metrics } from "../src/metrics.js";
import { sign } from "../src/sign.js";
import { webhookDedupId } from "../src/dedup.js";

// Test secrets are built at run time so a secret scanner does not take them for real ones.
const TOKEN = ["tok", "en", "-for", "-tests"].join("");
const SECRET = ["hm", "ac", "-for", "-tests"].join("");
const base = { NATS_URL: "nats://x:4222", STREAM_NAME: "S", NATS_SUBJECT: "in" };
const NOW = 1_800_000_000_000;

// A webhook on a random port with a fake publisher. `publish` decides what the broker does with each call.
// `now` defaults to a fixed time; tests about the log pass a clock that moves.
async function start(env = {}, { publish, ready = () => true, keyField, now = () => NOW } = {}) {
  const cfg = loadConfig({ ...base, WEBHOOK_TOKEN: TOKEN, ...env });
  const calls = [];
  const logs = [];
  const metrics = new Metrics("t");
  const fake = async (records, mode, signal) => {
    calls.push({ records, mode });
    if (publish) return publish(records, signal);
  };
  const handler = webhookHandler({ cfg: cfg.webhook, keyField: keyField ?? cfg.keyField, publish: fake, metrics, log: (m) => logs.push(m), isReady: ready, now });
  const server = createWebhookServer(handler, cfg.webhook.requestTimeoutMs, cfg.webhook.maxConnections);
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const port = server.address().port;
  const send = (body, headers = {}, { method = "POST", path = cfg.webhook.path } = {}) =>
    new Promise((resolve, reject) => {
      const req = http.request({ host: "127.0.0.1", port, path, method, headers: { authorization: `Bearer ${TOKEN}`, ...headers } }, (res) => {
        const parts = [];
        res.on("data", (c) => parts.push(c));
        res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(parts).toString() }));
      });
      req.on("error", reject);
      if (body !== undefined) req.end(body);
      else req.end();
    });
  const close = () => new Promise((r) => (server.closeAllConnections(), server.close(r)));
  return { cfg, calls, logs, metrics, handler, server, port, send, close };
}

const json = { "content-type": "application/json" };

test("200 {accepted:n} only after the publish resolved; the records are the array elements", async (t) => {
  let release;
  const gate = new Promise((r) => (release = r));
  const w = await start({}, { publish: () => gate });
  t.after(w.close);
  let answered = false;
  const pending = w.send('[{"a":1},{"b":2}]', json).then((r) => ((answered = true), r));
  await new Promise((r) => setTimeout(r, 150));
  assert.equal(w.calls.length, 1);
  assert.equal(answered, false, "answered before the broker confirmed");
  release();
  const r = await pending;
  assert.equal(r.status, 200);
  assert.deepEqual(JSON.parse(r.body), { accepted: 2 });
  assert.deepEqual(w.calls[0].records.map((x) => x.value.toString()), ['{"a":1}', '{"b":2}']);
  assert.equal(w.calls[0].mode, "webhook");
});

test("publish failure or timeout: 503 with Retry-After 5, nothing promised", async (t) => {
  const w = await start({}, { publish: async () => { throw new PublishError("down"); } });
  t.after(w.close);
  const r = await w.send('{"a":1}', json);
  assert.equal(r.status, 503);
  assert.equal(r.headers["retry-after"], "5");
  assert.ok(!r.body.includes("down"), "the broker's error reached the client");
});

test("a record larger than the broker accepts: 422, not 413 or 503 (a sender retries those for ever)", async (t) => {
  const w = await start({}, { publish: async () => { throw Object.assign(new PublishError("max_payload"), { tooLarge: true }); } });
  t.after(w.close);
  assert.equal((await w.send('{"a":1}', json)).status, 422);
});

test("an unexpected error is a plain 500 without a stack trace", async (t) => {
  const w = await start({}, { publish: async () => { throw new TypeError("secret internals at line 3"); } });
  t.after(w.close);
  const r = await w.send('{"a":1}', json);
  assert.equal(r.status, 500);
  assert.equal(r.body, '{"error":"internal error"}');
});

// A clock that moves 1.5 s per reading, so every refused request gets its own log line.
const moving = () => {
  let n = 0;
  return () => NOW + 1500 * n++;
};

test("bearer token: missing or wrong is 401 with the same body; nothing published; the token never logged", async (t) => {
  const w = await start({}, { now: moving() });
  t.after(w.close);
  const none = await w.send("x", { authorization: "" });
  const wrong = await w.send("x", { authorization: `Bearer ${TOKEN}x` });
  const basic = await w.send("x", { authorization: `Basic ${TOKEN}` });
  for (const r of [none, wrong, basic]) {
    assert.equal(r.status, 401);
    assert.equal(r.body, '{"error":"unauthorized"}');
  }
  assert.equal(w.calls.length, 0);
  assert.equal((await w.send("x", { authorization: `bearer ${TOKEN}` })).status, 200, "the scheme is case-insensitive");
  assert.ok(w.logs.some((l) => /wrong bearer token/.test(l)));
  assert.ok(!w.logs.join("\n").includes(TOKEN));
});

test("HMAC signature: valid passes; wrong, missing, old, other key and other body are 401 with the same body", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", HMAC_SECRET: SECRET }, { now: moving() });
  t.after(w.close);
  const body = '{"a":1}';
  const ok = await w.send(body, { ...json, authorization: "", "x-signature": sign(SECRET, body, "k1", NOW), "idempotency-key": "k1" });
  assert.equal(ok.status, 200);
  const cases = {
    wrongSecret: { "x-signature": sign("other", body, "k1", NOW), "idempotency-key": "k1" },
    missing: { "idempotency-key": "k1" },
    old: { "x-signature": sign(SECRET, body, "k1", NOW - 301000), "idempotency-key": "k1" },
    otherKey: { "x-signature": sign(SECRET, body, "k1", NOW), "idempotency-key": "k2" },
    noKey: { "x-signature": sign(SECRET, body, "k1", NOW) },
  };
  for (const [name, h] of Object.entries(cases)) {
    const r = await w.send(body, { ...json, authorization: "", ...h });
    assert.equal(r.status, 401, name);
    assert.equal(r.body, '{"error":"unauthorized"}', name);
  }
  const otherBody = await w.send('{"a":2}', { ...json, authorization: "", "x-signature": sign(SECRET, body, "", NOW) });
  assert.equal(otherBody.status, 401);
  assert.equal(w.calls.length, 1);
  assert.ok(w.logs.some((l) => /too old/.test(l)));
  assert.ok(w.logs.some((l) => /no signature/.test(l)));
  const sig = sign("other", body, "k1", NOW);
  assert.ok(!w.logs.join("\n").includes(sig.split("v1=")[1]), "a signature reached the log");
});

// Headers sent, body never finished: resolves with the status line if the server answers anyway, within `ms`.
function headersOnly(port, headers, ms = 1500) {
  return new Promise((resolve) => {
    const s = net.connect(port, "127.0.0.1");
    let got = "";
    s.on("data", (d) => (got += d));
    s.on("error", () => {});
    s.on("close", () => resolve({ answer: got.split("\r\n")[0], socket: s }));
    setTimeout(() => resolve({ answer: got.split("\r\n")[0], socket: s }), ms);
    const lines = Object.entries({ host: "x", "content-length": "1000", ...headers }).map(([k, v]) => `${k}: ${v}`);
    s.write(`POST / HTTP/1.1\r\n${lines.join("\r\n")}\r\n\r\n{`);
  });
}

test("authentication from the headers is checked before the body is read", async (t) => {
  const w = await start({ HMAC_SECRET: SECRET }, { now: () => Date.now() });
  t.after(w.close);
  const good = sign(SECRET, "x", "", Date.now());
  const forged = `t=${Math.floor(Date.now() / 1000)},v1=${"0".repeat(64)}`;
  const cases = {
    "no token": { "x-signature": good },
    "wrong token": { authorization: `Bearer ${TOKEN}x`, "x-signature": good },
    "no signature": { authorization: `Bearer ${TOKEN}` },
    "malformed signature": { authorization: `Bearer ${TOKEN}`, "x-signature": "t=1,v1=zz" },
    "stale signature": { authorization: `Bearer ${TOKEN}`, "x-signature": sign(SECRET, "x", "", Date.now() - 600000) },
  };
  for (const [name, h] of Object.entries(cases)) {
    const { answer, socket } = await headersOnly(w.port, h);
    socket.destroy();
    assert.equal(answer, "HTTP/1.1 401 Unauthorized", `${name}: not refused before the body`);
  }
  // A well-formed, fresh signature with the right token gets to send its body: no answer while it is incomplete.
  const { answer, socket } = await headersOnly(w.port, { authorization: `Bearer ${TOKEN}`, "x-signature": forged }, 300);
  socket.destroy();
  assert.equal(answer, "");
});

test("unauthenticated slow bodies take no publishing slot: a signed request still gets 200 (MAX_IN_FLIGHT counts publishing only)", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", HMAC_SECRET: SECRET, MAX_IN_FLIGHT: "2" }, { now: () => Date.now() });
  t.after(w.close);
  const forged = `t=${Math.floor(Date.now() / 1000)},v1=${"0".repeat(64)}`; // passes the header check, not the HMAC
  const slow = await Promise.all(Array.from({ length: 4 }, () => headersOnly(w.port, { "x-signature": forged }, 200)));
  assert.ok(slow.every((x) => x.answer === ""), "a slow body was answered");
  assert.equal(w.handler.active(), 4);
  assert.equal(w.handler.inFlight(), 0);
  const body = '{"a":1}';
  const r = await w.send(body, { ...json, authorization: "", "x-signature": sign(SECRET, body, "", Date.now()) });
  slow.forEach((x) => x.socket.destroy());
  assert.equal(r.status, 200, `a signed request answered ${r.status} while 4 unauthenticated bodies were open`);
});

test("MAX_CONNECTIONS caps open connections", async (t) => {
  const w = await start({ MAX_CONNECTIONS: "2" });
  t.after(w.close);
  assert.equal(w.server.maxConnections, 2);
  const open = await Promise.all([1, 2].map(() => headersOnly(w.port, { authorization: `Bearer ${TOKEN}` }, 200)));
  const third = await headersOnly(w.port, { authorization: `Bearer ${TOKEN}` }, 1000);
  open.forEach((x) => x.socket.destroy());
  assert.equal(third.answer, "");
  assert.ok(third.socket.destroyed, "the connection beyond MAX_CONNECTIONS stayed open");
});

test("401 log lines: at most one per second, with the count of those left out", async (t) => {
  let clock = NOW;
  const w = await start({}, { now: () => clock });
  t.after(w.close);
  for (let i = 0; i < 5; i++) await w.send("x", { authorization: "Bearer nope" });
  assert.equal(w.logs.filter((l) => l.startsWith("401")).length, 1);
  clock += 1000;
  await w.send("x", { authorization: "" });
  const lines = w.logs.filter((l) => l.startsWith("401"));
  assert.equal(lines.length, 2);
  assert.match(lines[1], /no bearer token \(and 4 more 401s since the last line\)/);
});

test("the signature is checked over the gzip bytes on the wire, then the body is inflated", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", HMAC_SECRET: SECRET });
  t.after(w.close);
  const gz = gzipSync('{"a":1}\n{"a":2}\n');
  const r = await w.send(gz, { "content-type": "application/x-ndjson", "content-encoding": "gzip", authorization: "", "x-signature": sign(SECRET, gz, "", NOW) });
  assert.equal(r.status, 200);
  assert.deepEqual(w.calls[0].records.map((x) => x.value.toString()), ['{"a":1}', '{"a":2}']);
  const overPlain = await w.send(gz, { "content-type": "application/x-ndjson", "content-encoding": "gzip", authorization: "", "x-signature": sign(SECRET, '{"a":1}\n{"a":2}\n', "", NOW) });
  assert.equal(overPlain.status, 401);
});

test("token and signature both set: both must pass", async (t) => {
  const w = await start({ HMAC_SECRET: SECRET });
  t.after(w.close);
  const body = "x";
  assert.equal((await w.send(body, { "x-signature": sign(SECRET, body, "", NOW) })).status, 200);
  assert.equal((await w.send(body, { "x-signature": sign("other", body, "", NOW) })).status, 401, "token right, signature wrong");
  assert.equal((await w.send(body, { authorization: "Bearer nope", "x-signature": sign(SECRET, body, "", NOW) })).status, 401, "signature right, token wrong");
  assert.equal(w.calls.length, 1);
});

test("unauthenticated listener only with ALLOW_UNAUTHENTICATED=true", async (t) => {
  const w = await start({ WEBHOOK_TOKEN: "", ALLOW_UNAUTHENTICATED: "true" });
  t.after(w.close);
  assert.equal((await w.send("x", { authorization: "" })).status, 200);
});

test("limits: 413 body (declared and streamed), 413 records, 413 zip bomb, 415, 400 empty / bad JSON / zero records", async (t) => {
  const w = await start({ MAX_BODY_BYTES: "1000", MAX_RECORDS_PER_REQUEST: "3" });
  t.after(w.close);
  assert.equal((await w.send("x".repeat(1001))).status, 413);
  const streamed = await new Promise((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port: w.port, path: "/", method: "POST", headers: { authorization: `Bearer ${TOKEN}`, "transfer-encoding": "chunked" } }, (res) => {
      res.resume();
      resolve(res.statusCode);
    });
    req.on("error", reject);
    req.write("y".repeat(800));
    setTimeout(() => req.end("y".repeat(800)), 50);
  });
  assert.equal(streamed, 413, "a chunked body over the limit was not refused");
  assert.equal((await w.send("[1,2,3,4]", json)).status, 413);
  const bomb = gzipSync(Buffer.alloc(50 * 1024 * 1024)); // 50 MiB of zeros, about 50 KiB compressed
  assert.ok(bomb.length < 1000 * 1000);
  const w2 = await start({ MAX_BODY_BYTES: "100000" });
  t.after(w2.close);
  const t0 = performance.now();
  const r = await w2.send(bomb, { "content-encoding": "gzip" });
  assert.equal(r.status, 413);
  assert.ok(performance.now() - t0 < 2000, "the bomb was inflated in full before it was refused");
  assert.equal((await w.send("x", { "content-encoding": "br" })).status, 415);
  assert.equal((await w.send("x", { "content-encoding": "gzip" })).status, 400, "not gzip");
  assert.equal((await w.send("")).status, 400);
  assert.equal((await w.send("{oops", json)).status, 400);
  assert.equal((await w.send("[]", json)).status, 400);
  assert.equal((await w.send("\n\n", { "content-type": "application/x-ndjson" })).status, 400);
  assert.equal(w.calls.length + w2.calls.length, 0);
});

test("408 when the body does not arrive within REQUEST_TIMEOUT_MS", async (t) => {
  const w = await start({ REQUEST_TIMEOUT_MS: "200" });
  t.after(w.close);
  const status = await new Promise((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port: w.port, path: "/", method: "POST", headers: { authorization: `Bearer ${TOKEN}`, "content-length": "100" } }, (res) => {
      res.resume();
      resolve(res.statusCode);
    });
    req.on("error", reject);
    req.write("only part of it");
  });
  assert.equal(status, 408);
  assert.equal(w.calls.length, 0);
});

test("429 with Retry-After 1 when MAX_IN_FLIGHT requests are publishing", async (t) => {
  let release;
  const gate = new Promise((r) => (release = r));
  const w = await start({ MAX_IN_FLIGHT: "2" }, { publish: () => gate });
  t.after(w.close);
  const first = [w.send("a"), w.send("b")];
  await new Promise((r) => setTimeout(r, 150));
  const third = await w.send("c");
  assert.equal(third.status, 429);
  assert.equal(third.headers["retry-after"], "1");
  release();
  assert.deepEqual((await Promise.all(first)).map((r) => r.status), [200, 200]);
  assert.equal((await w.send("d")).status, 200, "the slots were not released");
});

test("routes: 405 with Allow on the data path, 404 elsewhere, health checks without auth", async (t) => {
  let ready = false;
  const w = await start({ WEBHOOK_PATH: "/in" }, { ready: () => ready });
  t.after(w.close);
  const get = await w.send(undefined, {}, { method: "GET", path: "/in" });
  assert.equal(get.status, 405);
  assert.equal(get.headers.allow, "POST");
  assert.equal((await w.send("x", {}, { path: "/" })).status, 404);
  assert.equal((await w.send("x", {}, { path: "/in?x=1" })).status, 200, "a query string is not part of the path");
  assert.equal((await w.send(undefined, { authorization: "" }, { method: "GET", path: "/healthz" })).status, 200);
  const notReady = await w.send(undefined, { authorization: "" }, { method: "GET", path: "/readyz" });
  assert.equal(notReady.status, 503);
  ready = true;
  const readyNow = await w.send(undefined, { authorization: "" }, { method: "GET", path: "/readyz" });
  assert.equal(readyNow.status, 200);
  assert.ok(!readyNow.body.includes("nats"), "readyz reveals settings");
});

test("record headers: source, time, content type, idempotency key, index, dedup id, forwarded headers; key from KEY_FIELD", async (t) => {
  const w = await start({ FORWARD_HEADERS: "x-github-event,x-absent", KEY_FIELD: "v.id" });
  t.after(w.close);
  const r = await w.send('{"v":{"id":"A1"},"n":1}\n{"n":2}\n', { "content-type": "application/x-ndjson; charset=utf-8", "idempotency-key": "req-7", "x-github-event": "push", "x-other": "no" });
  assert.equal(r.status, 200);
  const [a, b] = w.calls[0].records;
  const h = Object.fromEntries(a.headers);
  assert.equal(h["Http-Source"], "webhook");
  assert.equal(h["Http-Received-At"], new Date(NOW).toISOString());
  assert.equal(h["Http-Content-Type"], "application/x-ndjson; charset=utf-8");
  assert.equal(h["Idempotency-Key"], "req-7");
  assert.equal(h["Http-Record-Index"], "0");
  assert.equal(Object.fromEntries(b.headers)["Http-Record-Index"], "1");
  assert.equal(h["Http-Dedup-Id"], webhookDedupId("req-7", 0, Buffer.from('{"v":{"id":"A1"},"n":1}')));
  assert.equal(a.dedupId, webhookDedupId("req-7", 0, Buffer.from('{"v":{"id":"A1"},"n":1}')));
  assert.equal(h["x-github-event"], "push");
  assert.ok(!("x-other" in h) && !("x-absent" in h) && !("authorization" in h));
  assert.equal(a.key, "A1");
  assert.equal(b.key, null);
  // Without an idempotency key: no index, no dedup id.
  await w.send("[1]", json);
  const c = w.calls[1].records[0];
  assert.equal(c.dedupId, null);
  assert.ok(!c.headers.some(([n]) => ["Http-Record-Index", "Idempotency-Key", "Http-Dedup-Id"].includes(n)));
});

test("an idempotency key that is not 1-256 visible ASCII characters is 400", async (t) => {
  const w = await start();
  t.after(w.close);
  assert.equal((await w.send("x", { "idempotency-key": "k".repeat(257) })).status, 400);
  assert.equal((await w.send("x", { "idempotency-key": "k".repeat(256) })).status, 200);
});

test("shutdown: new requests get 503, an in-flight one is still answered 200 within the grace", async (t) => {
  let release;
  const gate = new Promise((r) => (release = r));
  const w = await start({}, { publish: () => gate });
  t.after(w.close);
  const inflight = w.send("a");
  await new Promise((r) => setTimeout(r, 100));
  w.handler.stop();
  const later = await w.send("b");
  assert.equal(later.status, 503);
  const drained = w.handler.drain(5000);
  setTimeout(release, 100);
  assert.equal((await inflight).status, 200);
  await drained;
});

test("shutdown: a publish still running when the grace ends is answered 503", async (t) => {
  const w = await start({}, { publish: () => new Promise(() => {}) });
  t.after(w.close);
  const inflight = w.send("a");
  await new Promise((r) => setTimeout(r, 100));
  w.handler.stop();
  await w.handler.drain(200);
  assert.equal((await inflight).status, 503);
  assert.equal(w.handler.inFlight(), 0);
});

test("metrics count webhook answers by status", async (t) => {
  const w = await start();
  t.after(w.close);
  await w.send("x");
  await w.send("x", { authorization: "" });
  assert.match(w.metrics.render(), /condense_http_source_requests_total\{status="200"\} 1/);
  assert.match(w.metrics.render(), /condense_http_source_requests_total\{status="401"\} 1/);
});
