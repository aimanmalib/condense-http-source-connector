// End-to-end check against a real NATS server and a real Kafka broker (not part of `npm test`; SPEC §6 points 1-8):
//   docker run -d --name nats-e2e -p 4222:4222 nats:2 -js --user e2e --pass e2e-pass
//   Kafka with a PLAINTEXT listener on 9092 and a SASL/PLAIN one on 9094 (user e2e): see CONTRIBUTING.md
//   SINK_DIR=<checkout of condense-http-sink-connector with node_modules> node test/e2e.mjs
// Steps 2, 6 and 12 stop and start the NATS container (NATS_CONTAINER, default nats-e2e), step 14 the Kafka one
// (KAFKA_CONTAINER, default kafka-e2e); step 15 needs E2E_IPTABLES=1 and passwordless sudo iptables. Steps 9-15 are in
// test/e2e-more.mjs, 16-24 in test/e2e-limits.mjs. E2E_STEPS=1,2 runs some steps.
// Every step prints one "N ok: ..." line with what it measured; any deviation exits non-zero.
import assert from "node:assert/strict";
import http from "node:http";
import { spawn } from "node:child_process";
import { gzipSync } from "node:zlib";
import { connect, usernamePasswordAuthenticator } from "@nats-io/transport-node";
import { jetstreamManager } from "@nats-io/jetstream";
import { Kafka, logLevel } from "kafkajs";
import { sign } from "../src/sign.js";
import { webhookDedupId, pollDedupId } from "../src/dedup.js";
import { connector, post, slowPost, headersOnly, until, sleep, docker, status, streamMessages, streamCount, topicMessages, kafkaHeader, freePort } from "./e2e-lib.mjs";
import { moreSteps } from "./e2e-more.mjs";
import { limitSteps } from "./e2e-limits.mjs";

const natsUrl = process.env.NATS_URL || "nats://127.0.0.1:4222";
const user = "e2e";
const pass = process.env.NATS_E2E_PASS || "e2e-pass";
const container = process.env.NATS_CONTAINER || "nats-e2e";
const brokers = process.env.KAFKA_BROKERS || "127.0.0.1:9092";
const saslBrokers = process.env.KAFKA_SASL_BROKERS || "127.0.0.1:9094";
const steps = (process.env.E2E_STEPS || Array.from({ length: 24 }, (_, i) => i + 1).join(",")).split(",").map(Number);
const run = Date.now();
const TOKEN = ["e2e", "tok", String(run)].join("-"); // built at run time: not a secret, and not mistaken for one
const SECRET = ["e2e", "hmac", String(run)].join("-");

const nc = await connect({ servers: natsUrl, authenticator: usernamePasswordAuthenticator(user, pass), maxReconnectAttempts: -1, reconnectTimeWait: 500 });
const jsm = await jetstreamManager(nc);
const kafka = new Kafka({ clientId: "e2e", brokers: [brokers], logLevel: logLevel.NOTHING });
const admin = kafka.admin();
await admin.connect();
const natsBase = { NATS_URL: natsUrl, NATS_AUTH_MECHANISM: "USERNAME_PASSWORD", NATS_USERNAME: user, NATS_PASSWORD: pass };

// Streams keep the server's default duplicate window; steps whose "once" depends on it print it and their duration.
async function stream(step, extraSubjects = [], extra = {}) {
  const name = `E2E_${step}_${run}`;
  const subject = `e2e${run}.${step}`;
  const info = await jsm.streams.add({ name, subjects: [subject, ...extraSubjects.map((s) => `${subject}${s}`)], ...extra });
  return { name, subject, windowS: info.config.duplicate_window / 1e9, t0: Date.now() };
}
const within = (s) => `(duplicate window ${s.windowS} s; step took ${Math.round((Date.now() - s.t0) / 1000)} s)`;
async function topic(step, partitions = 1, configEntries = []) {
  const name = `e2e-${run}-${step}`;
  await admin.createTopics({ topics: [{ topic: name, numPartitions: partitions, configEntries }], waitForLeaders: true });
  return name;
}
const auth = { authorization: `Bearer ${TOKEN}` };
const ndjson = (lines) => lines.join("\n") + "\n";
const rec = (step, i, extra = "") => `{"step":${step},"seq":${i},"vehicleId":"V${i % 5}","odo":12345678901234567890${i},"fuel":1.10${extra}}`;
const natsDown = async (c) => {
  docker("stop", "-t", "2", container);
  await until("the connector to see NATS down", async () => (await status(`${c.url}/readyz`)) === 503, 30000);
};
const natsUp = async (c) => {
  docker("start", container);
  return until("the connector to reconnect", async () => (await status(`${c.url}/readyz`)) === 200, 60000);
};

// 1. Webhook → NATS, mixed formats, in order per request, exactly the bytes sent.
let step1 = null;
if (steps.includes(1) || steps.includes(3)) {
  const s = await stream(1, [".*"]);
  const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN, KEY_FIELD: "vehicleId" });
  await c.ready();
  const r1 = Array.from({ length: 200 }, (_, i) => rec(1, i));
  const r2 = Array.from({ length: 200 }, (_, i) => rec(1, 1000 + i).replace(",", ",\n  "));
  const r3 = Array.from({ length: 98 }, (_, i) => rec(1, 2000 + i));
  const single = '{\n  "step": 1, "seq": 3000, "odo": 98765432109876543210, "fuel": 2.50\n}';
  const binary = Buffer.from(Array.from({ length: 256 }, (_, i) => i));
  const requests = [
    { key: "k1-ndjson", body: ndjson(r1), headers: { "content-type": "application/x-ndjson" }, expect: r1 },
    { key: "k1-array", body: `[\n ${r2.join(" ,\n ")}\n]`, headers: { "content-type": "application/json" }, expect: r2 },
    { key: "k1-gzip", body: gzipSync(ndjson(r3)), headers: { "content-type": "application/x-ndjson", "content-encoding": "gzip" }, expect: r3 },
    { key: "k1-single", body: single, headers: { "content-type": "application/json" }, expect: [single] },
    { key: "k1-binary", body: binary, headers: { "content-type": "application/octet-stream" }, expect: [binary] },
  ];
  const t0 = performance.now();
  const answers = await Promise.all(requests.map((r) => post(`${c.url}/`, r.body, { ...auth, ...r.headers, "idempotency-key": r.key })));
  const ms = Math.round(performance.now() - t0);
  answers.forEach((a, i) => assert.equal(a.status, 200, `1: request ${requests[i].key} answered ${a.status} ${a.body}`));
  assert.deepEqual(answers.map((a) => JSON.parse(a.body).accepted), [200, 200, 98, 1, 1]);
  const msgs = await streamMessages(jsm, s.name);
  assert.equal(msgs.length, 500, `1: the stream holds ${msgs.length} messages, not 500`);
  for (const r of requests) {
    const mine = msgs.filter((m) => m.header("Idempotency-Key") === r.key);
    assert.deepEqual(mine.map((m) => Number(m.header("Http-Record-Index"))), r.expect.map((_, i) => i), `1: ${r.key} out of order or incomplete`);
    mine.forEach((m, i) => {
      assert.ok(m.data.equals(Buffer.from(r.expect[i])), `1: ${r.key}[${i}] bytes differ: ${m.data.toString().slice(0, 80)}`);
      assert.equal(m.header("Nats-Msg-Id"), webhookDedupId(r.key, i, Buffer.from(r.expect[i])));
      assert.equal(m.header("Http-Dedup-Id"), webhookDedupId(r.key, i, Buffer.from(r.expect[i])));
      assert.equal(m.header("Http-Source"), "webhook");
      assert.match(m.header("Http-Received-At"), /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/);
      const vid = /"vehicleId":"(V\d)"/.exec(m.data.toString())?.[1];
      assert.equal(m.subject, vid ? `${s.subject}.${vid}` : s.subject, `1: wrong subject ${m.subject}`);
    });
  }
  step1 = { c, s, requests };
  console.log(`1 ok: 500/500 records from 5 concurrent requests (ndjson, JSON array, gzip ndjson, single JSON, binary) stored once each, in order per request, bytes identical (big integers and 1.10 intact), subject <subject>.<vehicleId>; ${ms} ms for all 5`);
}

// 2. Broker down → 503; back → the same requests → 200; each record once.
if (steps.includes(2)) {
  const s = await stream(2);
  const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN, PUBLISH_RETRIES: "1", PUBLISH_TIMEOUT_MS: "2000" });
  await c.ready();
  const reqs = Array.from({ length: 10 }, (_, k) => ({ key: `k2-${k}`, body: ndjson(Array.from({ length: 20 }, (_, i) => rec(2, k * 100 + i))) }));
  const send = (r) => post(`${c.url}/`, r.body, { ...auth, "content-type": "application/x-ndjson", "idempotency-key": r.key });
  assert.equal((await send(reqs[0])).status, 200, "2: the first request before the outage was not stored");
  await natsDown(c);
  const down = await Promise.all(reqs.map(send));
  down.forEach((a, i) => assert.equal(a.status, 503, `2: request ${i} answered ${a.status} while NATS was down`));
  assert.ok(down.every((a) => a.headers["retry-after"] === "5"));
  const worst = Math.round(Math.max(...down.map((a) => a.ms)));
  const back = await natsUp(c);
  const again = await Promise.all(reqs.map(send));
  again.forEach((a, i) => assert.equal(a.status, 200, `2: request ${i} answered ${a.status} after NATS came back: ${a.body}`));
  const msgs = await streamMessages(jsm, s.name);
  const ids = msgs.map((m) => `${m.header("Idempotency-Key")}/${m.header("Http-Record-Index")}`);
  assert.equal(new Set(ids).size, ids.length, `2: ${ids.length - new Set(ids).size} record(s) stored twice`);
  assert.equal(msgs.length, 200, `2: the stream holds ${msgs.length} records, not 200`);
  await c.stop();
  console.log(`2 ok: NATS down → 10/10 requests answered 503 + Retry-After 5 (slowest ${worst} ms); reconnected in ${back} ms; the same 10 requests → 200; 200/200 records once each (the request stored before the outage was absorbed by Nats-Msg-Id) ${within(s)}`);
}

// 3. A retried request after a 200: nothing added on NATS; marked copies on Kafka.
if (steps.includes(3)) {
  const { c, s, requests } = step1;
  const before = await streamCount(jsm, s.name);
  const r = requests[0];
  const again = await post(`${c.url}/`, r.body, { ...auth, ...r.headers, "idempotency-key": r.key });
  assert.equal(again.status, 200);
  assert.equal(await streamCount(jsm, s.name), before, "3: a retried request added records on NATS");
  await c.stop();
  const t = await topic(3);
  const k = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN });
  await k.ready();
  const lines3 = Array.from({ length: 10 }, (_, i) => rec(3, i));
  const body = ndjson(lines3);
  for (let i = 0; i < 2; i++) assert.equal((await post(`${k.url}/`, body, { ...auth, "content-type": "application/x-ndjson", "idempotency-key": "k3" })).status, 200);
  await k.stop();
  const got = await topicMessages(kafka, t, 20);
  assert.equal(got.length, 20, `3: Kafka holds ${got.length} records, not 2 x 10`);
  for (let i = 0; i < 10; i++) {
    const copies = got.filter((m) => kafkaHeader(m, "Http-Dedup-Id") === webhookDedupId("k3", i, Buffer.from(lines3[i])));
    assert.equal(copies.length, 2, `3: record ${i} does not have exactly two marked copies`);
    assert.ok(copies.every((m) => kafkaHeader(m, "Idempotency-Key") === "k3" && kafkaHeader(m, "Http-Record-Index") === String(i)));
  }
  console.log(`3 ok: the same request sent again after a 200 → NATS still ${before} records (deduplicated ${within(s)}); Kafka 20 records = 10 pairs sharing Http-Dedup-Id and Idempotency-Key`);
}

// 4. Webhook → Kafka with KEY_FIELD; an unknown topic and bad credentials stop the start.
if (steps.includes(4)) {
  const t = await topic(4, 3);
  const k = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, KEY_FIELD: "vehicleId", FORWARD_HEADERS: "x-request-id" });
  await k.ready();
  const lines = [...Array.from({ length: 40 }, (_, i) => rec(4, i)), '{"step":4,"nokey":true}'];
  const a = await post(`${k.url}/`, ndjson(lines), { ...auth, "content-type": "application/x-ndjson", "x-request-id": "req-4" });
  assert.equal(a.status, 200);
  await k.stop();
  const got = await topicMessages(kafka, t, 41);
  assert.equal(got.length, 41);
  for (const m of got) {
    const v = m.value.toString();
    const vid = /"vehicleId":"(V\d)"/.exec(v)?.[1];
    assert.equal(m.key === null ? null : m.key.toString(), vid ?? null, `4: wrong key for ${v}`);
    assert.equal(kafkaHeader(m, "Http-Source"), "webhook");
    assert.equal(kafkaHeader(m, "Http-Content-Type"), "application/x-ndjson");
    assert.equal(kafkaHeader(m, "x-request-id"), "req-4");
    assert.match(kafkaHeader(m, "Http-Received-At"), /^\d{4}-\d\d-\d\dT/);
    assert.equal(kafkaHeader(m, "Http-Dedup-Id"), undefined, "4: a dedup id without an idempotency key");
  }
  const missing = `e2e-${run}-missing`;
  const u = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: missing, WEBHOOK_TOKEN: TOKEN, STARTUP_TIMEOUT_S: "3" });
  const t0 = Date.now();
  assert.equal(await u.exited, 1, `4: an unknown topic did not stop the start:\n${u.log()}`);
  const unknownMs = Date.now() - t0;
  assert.match(u.log(), new RegExp(`topic ${missing}: still failing after 3 s`));
  assert.ok(!(await admin.listTopics()).includes(missing), "4: the connector created the missing topic");
  const sasl = { KAFKA_BROKERS: saslBrokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, KAFKA_SASL_MECHANISM: "plain", KAFKA_USERNAME: user };
  const good = connector({ ...sasl, KAFKA_PASSWORD: pass });
  await good.ready(30000);
  await good.stop();
  const wrong = `${pass}-wrong`;
  const bad = connector({ ...sasl, KAFKA_PASSWORD: wrong });
  const t1 = Date.now();
  const code = await Promise.race([bad.exited, sleep(20000).then(() => "still running")]);
  if (code === "still running") await bad.kill();
  assert.equal(code, 1, `4: bad credentials did not stop the start:\n${bad.log()}`);
  assert.match(bad.log(), /fix KAFKA_USERNAME, KAFKA_PASSWORD, KAFKA_SASL_MECHANISM or the ACLs/);
  assert.ok(!bad.log().includes(wrong), "4: the password is in the log");
  console.log(`4 ok: 41/41 records on Kafka (3 partitions), key = vehicleId (null without it), Http-* and forwarded x-request-id headers; unknown topic → exit 1 after ${unknownMs} ms (STARTUP_TIMEOUT_S=3), topic not created; SASL user accepted with the right password, wrong password → exit 1 in ${Date.now() - t1} ms naming the settings`);
}

// 5. Bridge: sink (Kafka, HMAC, gzip) → this connector (webhook, same secret) → NATS, with the source down 10 s.
if (steps.includes(5)) {
  const sinkDir = process.env.SINK_DIR;
  assert.ok(sinkDir, "5: SINK_DIR (a checkout of condense-http-sink-connector with node_modules) is not set");
  const t = await topic(5, 2);
  const s = await stream(5);
  const port = String(freePort());
  const srcEnv = { ...natsBase, PORT: port, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, HMAC_SECRET: SECRET };
  let src = connector(srcEnv);
  await src.ready();
  const sink = spawn(process.execPath, ["index.js"], {
    cwd: sinkDir,
    env: { PATH: process.env.PATH, KAFKA_BROKERS: brokers, INPUT_TOPICS: t, KAFKA_GROUP_ID: `bridge-${run}`, START_FROM: "earliest", HTTP_URL: `http://127.0.0.1:${port}/`, HMAC_SECRET: SECRET, HTTP_COMPRESS: "gzip", BATCH_SIZE: "50", RETRIES: "1000", RETRY_BACKOFF_MS: "200" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let sinkLog = "";
  sink.stdout.on("data", (d) => (sinkLog += d));
  sink.stderr.on("data", (d) => (sinkLog += d));
  const producer = kafka.producer();
  await producer.connect();
  const total = 1000;
  let produced = 0;
  const producing = (async () => {
    while (produced < total) {
      const batch = Array.from({ length: 50 }, (_, i) => ({ key: `V${(produced + i) % 7}`, value: rec(5, produced + i) }));
      await producer.send({ topic: t, messages: batch });
      produced += 50;
      await sleep(150);
    }
  })();
  await until("200 records through the bridge", async () => (await streamCount(jsm, s.name)) >= 200, 60000);
  const stopped = await src.stop();
  assert.equal(stopped.code, 0);
  const atStop = await streamCount(jsm, s.name);
  await sleep(10000);
  src = connector(srcEnv);
  await src.ready();
  await producing;
  await producer.disconnect();
  const took = await until(`${total} records in the stream`, async () => (await streamCount(jsm, s.name)) >= total, 120000);
  await sleep(3000); // a late duplicate would show now
  sink.kill("SIGTERM");
  await src.stop();
  const msgs = await streamMessages(jsm, s.name);
  const seqs = msgs.map((m) => JSON.parse(m.data.toString()).seq);
  const missing = Array.from({ length: total }, (_, i) => i).filter((i) => !seqs.includes(i));
  assert.deepEqual(missing, [], `5: ${missing.length} record(s) lost:\n${sinkLog.slice(-2000)}`);
  assert.equal(seqs.length, total, `5: ${seqs.length - total} record(s) doubled`);
  const keys = new Set(msgs.map((m) => m.header("Idempotency-Key")));
  console.log(`5 ok: ${total}/${total} Kafka records in the stream once each via sink (HMAC + gzip) → source; the source was stopped 10 s with ${atStop} stored, the rest arrived ${took} ms after it was back; ${keys.size} sink requests ${within(s)}`);
}

// 6. Poll: only changed records, backoff on API failure, a broker outage loses nothing, a restart is absorbed.
if (steps.includes(6)) {
  const s = await stream(6);
  const state = { A: { id: "A", p: 1 }, B: { id: "B", p: 1 }, C: { id: "C", p: 1 } };
  let failing = false;
  const calls = [];
  const api = http.createServer((req, res) => {
    calls.push(Date.now());
    if (failing) return void res.writeHead(503).end();
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ data: Object.values(state) }));
  });
  await new Promise((r) => api.listen(0, "127.0.0.1", r));
  const apiPort = api.address().port;
  const metricsPort = String(freePort());
  const env = { ...natsBase, MODE: "poll", STREAM_NAME: s.name, NATS_SUBJECT: s.subject, POLL_URL: `http://127.0.0.1:${apiPort}/cars?key=abc`, POLL_INTERVAL: "1s", POLL_MAX_BACKOFF: "4s", ID_FIELD: "id", RECORDS_PATH: "data", PUBLISH_RETRIES: "0", PUBLISH_TIMEOUT_MS: "1000", METRICS_PORT: metricsPort };
  let c = connector(env);
  await c.ready();
  const count = () => streamCount(jsm, s.name);
  await until("3 records", async () => (await count()) >= 3);
  await sleep(3000);
  assert.equal(await count(), 3, "6: unchanged records were published again");
  state.B = { id: "B", p: 2 };
  await until("B changed", async () => (await count()) >= 4);
  await sleep(2500);
  assert.equal(await count(), 4, "6: more than the changed record was published");
  failing = true;
  const from = calls.length;
  await until("4 failed polls", () => calls.length >= from + 4, 30000);
  const gaps = calls.slice(from).map((t, i, a) => (i ? t - a[i - 1] : 0)).slice(1);
  assert.ok(gaps[0] >= 1800 && gaps[1] >= 3600 && gaps[2] >= 3600 && gaps[2] < 5500, `6: no backoff to POLL_MAX_BACKOFF: gaps ${gaps}`);
  failing = false;
  state.C = { id: "C", p: 2 };
  await until("recovery", async () => (await count()) >= 5, 15000);
  const after = calls.length;
  await sleep(3200);
  assert.ok(calls.length - after >= 2, `6: the interval did not return to POLL_INTERVAL (${calls.length - after} polls in 3.2 s)`);
  await natsDown(c);
  state.A = { id: "A", p: 2 };
  await sleep(4000); // polls while the broker is down: the change is fetched and held
  await natsUp(c);
  await until("A changed during the outage", async () => (await count()) >= 6, 30000);
  await sleep(2500);
  assert.equal(await count(), 6);
  const stopped = await c.stop();
  assert.equal(stopped.code, 0);
  c = connector(env);
  await c.ready();
  await until("the first poll after the restart", async () => /records_published_total\{mode="poll"\} 3/.test(await (await fetch(`http://127.0.0.1:${metricsPort}/metrics`)).text()), 15000);
  await sleep(1000);
  assert.equal(await count(), 6, "6: the restart's republished records were not absorbed by Nats-Msg-Id");
  await c.stop();
  api.close();
  const msgs = await streamMessages(jsm, s.name);
  assert.deepEqual(msgs.map((m) => m.data.toString()), ['{"id":"A","p":1}', '{"id":"B","p":1}', '{"id":"C","p":1}', '{"id":"B","p":2}', '{"id":"C","p":2}', '{"id":"A","p":2}']);
  assert.equal(msgs[5].header("Nats-Msg-Id"), pollDedupId("A", '{"id":"A","p":2}'));
  assert.equal(msgs[0].header("Http-Url"), `http://127.0.0.1:${apiPort}/cars`);
  console.log(`6 ok: 6 records in the stream = the 6 distinct contents the API served over ${calls.length} polls (unchanged ones not repeated); API 503 → gaps ${gaps.map((g) => (g / 1000).toFixed(1)).join(", ")} s then back to 1 s; the change fetched while NATS was down stored once after it came back; restart republished 3, stream still 6 ${within(s)}`);
}

// 7. Authentication: no token, wrong token, stale signature, wrong signature → 401, same body, nothing published; what
// can be judged from the headers is refused before the body is sent.
if (steps.includes(7)) {
  const s = await stream(7);
  const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN, HMAC_SECRET: SECRET });
  await c.ready();
  const body = rec(7, 1);
  const now = Date.now();
  const wrongSig = sign(`${SECRET}x`, body, "", now);
  const cases = {
    "no token": { "x-signature": sign(SECRET, body, "", now) },
    "wrong token": { authorization: `Bearer ${TOKEN}x`, "x-signature": sign(SECRET, body, "", now) },
    "stale signature": { ...auth, "x-signature": sign(SECRET, body, "", now - 600000) },
    "wrong signature": { ...auth, "x-signature": wrongSig },
  };
  const bodies = new Set();
  for (const [name, h] of Object.entries(cases)) {
    for (let i = 0; i < 20; i++) {
      const a = await post(`${c.url}/`, body, { "content-type": "application/json", ...h });
      assert.equal(a.status, 401, `7: ${name} answered ${a.status}`);
      bodies.add(a.body);
    }
  }
  assert.equal(bodies.size, 1, "7: the 401 bodies differ");
  const early = [];
  for (const name of ["no token", "wrong token", "stale signature"]) {
    const { answer, socket } = await headersOnly(c.url, { "content-type": "application/json", ...cases[name] });
    socket.destroy();
    assert.equal(answer, "HTTP/1.1 401 Unauthorized", `7: ${name} was not refused before its body`);
    early.push(name);
  }
  assert.equal(await streamCount(jsm, s.name), 0, "7: a refused request was published");
  const ok = await post(`${c.url}/`, body, { "content-type": "application/json", ...auth, "x-signature": sign(SECRET, body, "", Date.now()) });
  assert.equal(ok.status, 200, "7: the control request with token and signature was refused");
  assert.equal(await streamCount(jsm, s.name), 1);
  await c.stop();
  assert.ok(!c.log().includes(TOKEN) && !c.log().includes(wrongSig.split("v1=")[1]), "7: a token or signature reached the log");
  const lines401 = c.log().split("\n").filter((l) => l.includes("] 401 for ")).length;
  assert.ok(lines401 >= 1 && lines401 < 20, `7: ${lines401} log lines for 83 refused requests (limit: one per second)`);
  console.log(`7 ok: 80/80 refused with the same 401 body (no token, wrong token, stale signature, wrong signature), 0 records published; ${early.join(", ")} refused before the body was sent; ${lines401} log line(s) for the 83 refusals; the control request with both → 200`);
}

// 8. SIGTERM during traffic: in-flight requests are answered, later ones get 503, exit code 0.
if (steps.includes(8)) {
  const s = await stream(8);
  const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN });
  await c.ready();
  const h = { ...auth, "content-type": "application/x-ndjson" };
  const slow = Array.from({ length: 3 }, (_, k) => slowPost(`${c.url}/`, ndjson(Array.from({ length: 100 }, (_, i) => rec(8, k * 1000 + i))), h));
  await sleep(300); // the slow requests are in flight now: their bodies are half sent
  const busy = Array.from({ length: 8 }, (_, k) => post(`${c.url}/`, ndjson(Array.from({ length: 5000 }, (_, i) => rec(8, 100000 + k * 5000 + i))), h).then((a) => ({ ...a, at: Date.now() })));
  await sleep(30);
  const t0 = Date.now();
  c.term();
  await sleep(300);
  const later = await Promise.all(Array.from({ length: 5 }, () => post(`${c.url}/`, ndjson([rec(8, 99999)]), h)));
  later.forEach((a) => assert.equal(a.status, 503, `8: a request after SIGTERM answered ${a.status}`));
  assert.equal(await status(`${c.url}/readyz`), 503, "8: /readyz is not 503 while stopping");
  slow.forEach((x) => x.finish());
  const slowAnswers = await Promise.all(slow.map((x) => x.answer));
  slowAnswers.forEach((a) => assert.equal(a.status, 200, `8: an in-flight request answered ${a.status}`));
  const busyAnswers = await Promise.all(busy);
  // Sent 30 ms before SIGTERM: one that reached the handler first is answered 200, one that raced it 503; never a reset.
  busyAnswers.forEach((a) => assert.ok([200, 503].includes(a.status), `8: a request sent before SIGTERM answered ${a.status} ${a.error?.code || ""}`));
  const busyOk = busyAnswers.filter((a) => a.status === 200).length;
  const code = await c.exited;
  assert.equal(code, 0, `8: exit code ${code}:\n${c.log()}`);
  const exitMs = Date.now() - t0;
  const stored = await streamCount(jsm, s.name);
  assert.equal(stored, 3 * 100 + busyOk * 5000, `8: ${stored} records stored for ${3 + busyOk} requests answered 200`);
  const busyAfter = busyAnswers.filter((a) => a.at >= t0).length;
  console.log(`8 ok: SIGTERM with 3 slow-body requests in flight and ${busyAfter} of 8 large requests unanswered → the 3 answered 200 after it, large ones ${busyOk}x 200 / ${8 - busyOk}x 503, stored = exactly the records of the 200s (${stored}); 5 later requests → 503, /readyz 503, exit code 0 ${exitMs} ms after SIGTERM`);
}

const ctx = { steps, run, jsm, kafka, natsBase, brokers, natsContainer: container, TOKEN, SECRET, auth, stream, topic, within, rec, ndjson, natsDown };
await moreSteps(ctx);
await limitSteps(ctx);

await admin.disconnect();
await nc.close();
console.log("e2e ok");
process.exit(0);
