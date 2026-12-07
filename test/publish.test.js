import { test } from "node:test";
import assert from "node:assert/strict";
import { publisher, record, SendError, PublishError } from "../src/publish.js";
import { covers, wantedSubjects, subjectOf, connectOptions, publishRecords, natsSender } from "../src/publish-nats.js";
import { kafkaMessage, permanentKafkaError, kafkaSender, chunks, estimateBytes } from "../src/publish-kafka.js";
import { createRequire } from "node:module";
import { Metrics } from "../src/metrics.js";
import { loadConfig } from "../src/config.js";

const noSleep = async () => {};
const recs = (n) => Array.from({ length: n }, (_, i) => record(Buffer.from(String(i))));

test("a failed send is retried PUBLISH_RETRIES times from the first record not stored, then fails as a whole", async () => {
  const sent = [];
  let calls = 0;
  const driver = {
    async send(records) {
      sent.push(records.map((r) => r.value.toString()));
      calls++;
      if (calls === 1) throw new SendError("timeout", 2); // 0 and 1 stored
      if (calls === 2) throw new SendError("timeout", 0);
      return { duplicates: 1 };
    },
  };
  const metrics = new Metrics("t");
  const waits = [];
  const publish = publisher(driver, { retries: 3, backoffMs: 100 }, { metrics, sleep: async (ms) => waits.push(ms) });
  assert.deepEqual(await publish(recs(4), "webhook"), { duplicates: 1 });
  assert.deepEqual(sent, [["0", "1", "2", "3"], ["2", "3"], ["2", "3"]]);
  assert.deepEqual(waits, [100, 200]);
  assert.match(metrics.render(), /records_published_total\{mode="webhook"\} 4/);
  assert.ok(metrics.lastPublish > 0);

  const logs = [];
  const failing = publisher({ send: async () => { throw new SendError("down", 0); } }, { retries: 2, backoffMs: 1 }, { metrics, log: (m) => logs.push(m), sleep: noSleep });
  await assert.rejects(failing(recs(1), "poll"), PublishError);
  assert.match(logs[0], /after 3 attempt\(s\): down/);
  assert.match(metrics.render(), /publish_failures_total 1/);
});

test("a record too large for the broker is not retried; the error names it and the true count stored", async () => {
  let calls = 0;
  const logs = [];
  const publish = publisher({ send: async () => { calls++; throw new SendError("max_payload", 0, { tooLarge: true, rejected: [1] }); } }, { retries: 5, backoffMs: 1 }, { sleep: noSleep, log: (m) => logs.push(m) });
  await assert.rejects(publish(recs(3), "webhook"), (err) => err instanceof PublishError && err.tooLarge && err.stored === 0 && err.rejected.join() === "1");
  assert.equal(calls, 1);
  assert.match(logs[0], /record\(s\) 1 larger than the broker accepts \(0 of 3 records stored\)/);
  // Kafka: the others are stored (storedAll); after an earlier partial attempt the indexes are those of the whole list.
  let n = 0;
  const kafkaLike = publisher({ send: async () => { if (n++ === 0) throw new SendError("timeout", 2); throw new SendError("too big", 0, { tooLarge: true, rejected: [0], storedAll: true }); } }, { retries: 3, backoffMs: 1 }, { sleep: noSleep, log: (m) => logs.push(m) });
  await assert.rejects(kafkaLike(recs(4), "webhook"), (err) => err.rejected.join() === "2" && err.stored === 3 && err.storedAll);
  assert.match(logs[1], /\(3 of 4 records stored\)/);
});

test("shutdown stops the retries", async () => {
  const stop = new AbortController();
  let calls = 0;
  const publish = publisher({ send: async () => { calls++; stop.abort(); throw new SendError("down", 0); } }, { retries: 5, backoffMs: 1 }, { sleep: noSleep });
  await assert.rejects(publish(recs(1), "webhook", stop.signal), PublishError);
  assert.equal(calls, 1);
});

test("an error that is not a SendError is not swallowed", async () => {
  const publish = publisher({ send: async () => { throw new TypeError("bug"); } }, { retries: 3, backoffMs: 1 }, { sleep: noSleep });
  await assert.rejects(publish(recs(1), "webhook"), TypeError);
});

test("record(): the dedup id travels as Http-Dedup-Id on both brokers", () => {
  const r = record(Buffer.from("x"), { key: "k", headers: [["Http-Source", "webhook"]], dedupId: "abc-0" });
  assert.deepEqual(r.headers, [["Http-Source", "webhook"], ["Http-Dedup-Id", "abc-0"]]);
  assert.deepEqual(record(Buffer.from("x")).headers, []);
});

test("NATS: the stream must capture the subject, and <subject>.* with KEY_FIELD", () => {
  assert.deepEqual(wantedSubjects("fleet.in", null), ["fleet.in"]);
  assert.deepEqual(wantedSubjects("fleet.in", ["id"]), ["fleet.in", "fleet.in.*"]);
  assert.ok(covers("fleet.in", "fleet.in"));
  assert.ok(covers("fleet.>", "fleet.in"));
  assert.ok(covers("fleet.>", "fleet.in.*"));
  assert.ok(covers("fleet.in.*", "fleet.in.*"));
  assert.ok(covers(">", "fleet.in.*"));
  assert.ok(!covers("fleet.in", "fleet.in.*"));
  assert.ok(!covers("fleet.in.*", "fleet.in"));
  assert.ok(!covers("fleet.*", "fleet.in.*"));
  assert.ok(!covers("fleet.in.>", "fleet.in"));
});

test("NATS: subject per record", () => {
  assert.equal(subjectOf("fleet.in", null), "fleet.in");
  assert.equal(subjectOf("fleet.in", "V1"), "fleet.in.V1");
  assert.match(subjectOf("fleet.in", "a.b"), /^fleet\.in\.[0-9a-f]{16}$/);
});

// A stand-in for the JetStream client: records what was published, fails the publishes whose index is in `fail`.
function fakeJs(fail = []) {
  const calls = [];
  return {
    calls,
    publish: async (subject, data, opts) => {
      const i = calls.push({ subject, data: data.toString(), opts }) - 1;
      await new Promise((r) => setTimeout(r, fail.includes(i) ? 1 : 5 - (i % 5))); // answers out of order
      if (fail.includes(i)) throw new Error("timeout");
      return { stream: "S", seq: i + 1, duplicate: i === 0 };
    },
  };
}
// The NATS header object's shape: append, set, encode ("NATS/1.0" + "\r\nName: value" per header + "\r\n\r\n").
const fakeHeaders = () => {
  const list = [];
  return {
    list,
    append: (k, v) => list.push([k, v]),
    set: (k, v) => {
      const i = list.findIndex(([n]) => n === k);
      if (i >= 0) list.splice(i, 1);
      list.push([k, v]);
    },
    encode: () => Buffer.from(`NATS/1.0${list.map(([k, v]) => `\r\n${k}: ${v}`).join("")}\r\n\r\n`),
  };
};
const S = { subject: "in", stream: "S" };

test("NATS: every record waits for its PubAck, names the stream, carries its dedup id as Nats-Msg-Id", async () => {
  const js = fakeJs();
  const records = [record(Buffer.from("a"), { key: "V1", headers: [["Http-Source", "webhook"]], dedupId: "d-0" }), record(Buffer.from("b"))];
  assert.deepEqual(await publishRecords(js, fakeHeaders, records, S), { duplicates: 1 });
  assert.deepEqual(js.calls.map((c) => [c.subject, c.data]), [["in.V1", "a"], ["in", "b"]]);
  assert.equal(js.calls[0].opts.msgID, "d-0");
  assert.deepEqual(js.calls[0].opts.expect, { streamName: "S" });
  assert.deepEqual(js.calls[0].opts.headers.list, [["Http-Source", "webhook"], ["Http-Dedup-Id", "d-0"], ["Nats-Expected-Stream", "S"], ["Nats-Msg-Id", "d-0"]]);
  assert.equal("msgID" in js.calls[1].opts, false, "a record without a dedup id got one");
});

test("NATS: a failure reports how many records from the start are stored, even when later ones succeeded", async () => {
  const js = fakeJs([140]);
  await assert.rejects(publishRecords(js, fakeHeaders, recs(300), S), (err) => err instanceof SendError && err.stored === 140 && !err.tooLarge);
  assert.equal(js.calls.length, 256, "the window after the failure was published");
});

test("NATS: a record over max_payload or the stream's max_msg_size (payload + headers) fails the request before anything is published", async () => {
  const js = fakeJs();
  const records = [record(Buffer.from("small")), record(Buffer.from("x".repeat(40))), record(Buffer.from("ok"))];
  const size = (r) => fakeHeaders().encode().length + "\r\nNats-Expected-Stream: S".length + r.value.length;
  const limit = size(records[1]) - 1; // record 1 is one byte over, counting its headers
  for (const limits of [{ maxPayload: limit }, { maxMsgSize: limit }]) {
    await assert.rejects(publishRecords(js, fakeHeaders, records, S, { limits }), (err) => err instanceof SendError && err.tooLarge && err.rejected.join() === "1" && err.stored === 0);
  }
  assert.equal(js.calls.length, 0, "a neighbour of the too-large record was published");
  await publishRecords(js, fakeHeaders, records, S, { limits: { maxPayload: limit + 1, maxMsgSize: -1 } });
  assert.equal(js.calls.length, 3);
});

test("NATS: a refusal by the stream's max_msg_size reads the stream again first; a raised limit lets the record through", async () => {
  const js = fakeJs();
  let maxMsgSize = 50;
  let reads = 0;
  const refresh = async () => { reads++; maxMsgSize = 100000; }; // the operator raised the limit since it was read
  const send = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize }), 1000, refresh);
  await send([record(Buffer.from("x".repeat(500)))]);
  assert.equal(reads, 1);
  assert.equal(js.calls.length, 1);
  // Still too large after reading it again: refused, nothing published. Over max_payload: no read at all.
  const strict = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize: 50 }), 1000, async () => reads++);
  await assert.rejects(strict([record(Buffer.from("x".repeat(500)))]), (err) => err.tooLarge && err.stored === 0);
  assert.equal(reads, 2);
  const payload = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 100, maxMsgSize: -1 }), 1000, async () => reads++);
  await assert.rejects(payload([record(Buffer.from("x".repeat(500)))]), (err) => err.tooLarge);
  assert.equal(reads, 2, "a max_payload refusal read the stream");
  assert.equal(js.calls.length, 1);
});

test("NATS: PUBLISH_TIMEOUT_MS is the deadline of the whole request, not of each window", async () => {
  const js = { calls: 0, publish: async (s, d, o) => { js.calls++; await new Promise((r) => setTimeout(r, 30)); return { stream: "S", duplicate: false, timeout: o.timeout }; } };
  const t0 = Date.now();
  await assert.rejects(publishRecords(js, fakeHeaders, recs(1000), S, { deadline: Date.now() + 70 }), (err) => /PUBLISH_TIMEOUT_MS/.test(err.message) && err.stored > 0 && err.stored < 1000);
  assert.ok(Date.now() - t0 < 200, "the deadline was applied per window");
});

test("NATS: while the connection is down a send is refused at once; nothing reaches the client", async () => {
  const js = fakeJs();
  let up = false;
  const send = natsSender(js, fakeHeaders, S, () => up);
  await assert.rejects(send([record(Buffer.from("a"))]), (err) => err instanceof SendError && err.stored === 0 && /down/.test(err.message));
  assert.equal(js.calls.length, 0, "a publish was handed to the client while the connection was down");
  up = true;
  assert.deepEqual(await send([record(Buffer.from("a"))]), { duplicates: 1 });
});

test("NATS: a stream that already has a record (duplicate PubAck) counts as stored, and the duplicates are counted", async () => {
  const seen = new Set();
  const js = { publish: async (s, d, o) => ({ stream: "S", seq: 1, duplicate: seen.has(o.msgID) || !seen.add(o.msgID) }) };
  const recs2 = [record(Buffer.from("a"), { dedupId: "x-0" }), record(Buffer.from("b"), { dedupId: "x-1" })];
  assert.deepEqual(await publishRecords(js, fakeHeaders, recs2, S), { duplicates: 0 });
  assert.deepEqual(await publishRecords(js, fakeHeaders, recs2, S), { duplicates: 2 });
});

test("NATS: a max_msg_size refusal from the stream itself (JetStream error 10054) is too large, not a failure to retry", async () => {
  const js = { publish: async () => { throw Object.assign(new Error("message size exceeds maximum allowed"), { code: 10054 }); } };
  await assert.rejects(publishRecords(js, fakeHeaders, [record(Buffer.from("x"))], S), (err) => err.tooLarge === true && err.rejected.join() === "0");
});

test("NATS: connection options carry the configured authenticator and TLS", () => {
  const cfg = loadConfig({ NATS_URL: "nats://n:4222", STREAM_NAME: "S", NATS_SUBJECT: "in", WEBHOOK_TOKEN: "t", NATS_AUTH_MECHANISM: "USERNAME_PASSWORD", NATS_USERNAME: "u", NATS_PASSWORD: "p", NATS_TLS_ENABLED: "true", NATS_TLS_CA: "CA" });
  const o = connectOptions(cfg.nats, { usernamePasswordAuthenticator: (u, p) => ({ u, p }) });
  assert.deepEqual(o.authenticator, { u: "u", p: "p" });
  assert.deepEqual(o.tls, { ca: "CA" });
  assert.equal(o.maxReconnectAttempts, -1);
  assert.equal(o.name, "condense-http-source");
});

test("Kafka: message shape, repeated header names, permanent errors", () => {
  const m = kafkaMessage(record(Buffer.from("v"), { key: "k", headers: [["a", "1"], ["a", "2"], ["b", "3"]], dedupId: "d" }));
  assert.deepEqual(m, { key: "k", value: Buffer.from("v"), headers: { a: ["1", "2"], b: "3", "Http-Dedup-Id": "d" } });
  assert.ok(permanentKafkaError({ type: "TOPIC_AUTHORIZATION_FAILED" }));
  assert.ok(permanentKafkaError({ name: "KafkaJSSASLAuthenticationError" }));
  assert.ok(!permanentKafkaError({ type: "UNKNOWN_TOPIC_OR_PARTITION" }));
});

test("NATS: while the connection is down a send is refused at once; nothing reaches the client", async () => {
  const js = fakeJs();
  let up = false;
  const send = natsSender(js, fakeHeaders, { subject: "in", stream: "S" }, () => up);
  await assert.rejects(send([record(Buffer.from("a"))]), (err) => err instanceof SendError && err.stored === 0 && /down/.test(err.message));
  assert.equal(js.calls.length, 0, "a publish was handed to the client while the connection was down");
  up = true;
  assert.deepEqual(await send([record(Buffer.from("a"))]), { duplicates: 1 });
});

test("NATS: a stream that already has a record (duplicate PubAck) counts as stored, and the duplicates are counted", async () => {
  const seen = new Set();
  const js = { publish: async (s, d, o) => ({ stream: "S", seq: 1, duplicate: seen.has(o.msgID) || !seen.add(o.msgID) }) };
  const recs2 = [record(Buffer.from("a"), { dedupId: "x-0" }), record(Buffer.from("b"), { dedupId: "x-1" })];
  assert.deepEqual(await publishRecords(js, fakeHeaders, recs2, { subject: "in", stream: "S" }), { duplicates: 0 });
  assert.deepEqual(await publishRecords(js, fakeHeaders, recs2, { subject: "in", stream: "S" }), { duplicates: 2 });
});

test("NATS: the stream's max_msg_size refusal (JetStream error 10054) is too large, not a failure to retry", async () => {
  const js = { publish: async () => { throw Object.assign(new Error("message size exceeds maximum allowed"), { code: 10054 }); } };
  await assert.rejects(publishRecords(js, fakeHeaders, [record(Buffer.from("x"))], { subject: "in", stream: "S" }), (err) => err.tooLarge === true);
});

const tick = (ms = 0) => new Promise((r) => setTimeout(r, ms));
const big = (n, bytes) => Array.from({ length: n }, (_, i) => record(Buffer.alloc(bytes, 97 + (i % 26))));
const TL = () => Object.assign(new Error("too big"), { type: "MESSAGE_TOO_LARGE" });

test("Kafka: the size estimate is never below what kafkajs puts on the wire", async () => {
  const require = createRequire(import.meta.url);
  const { RecordBatch } = require("kafkajs/src/protocol/recordBatch/v0");
  const Record = require("kafkajs/src/protocol/recordBatch/record/v0");
  const hdrs = [["Http-Source", "webhook"], ["Http-Received-At", new Date().toISOString()], ["Http-Content-Type", "application/x-ndjson"], ["Idempotency-Key", "k-1-2"], ["Http-Record-Index", "123"]];
  for (const [n, size, headers, key] of [[1, 1, [], null], [1000, 1, [], null], [1000, 100, hdrs, "V1"], [2, 200000, hdrs, null], [5000, 2, hdrs, "abc"]]) {
    const recs = Array.from({ length: n }, () => record(Buffer.alloc(size, 120), { key, headers, dedupId: "0123456789abcdef".repeat(2) }));
    const wire = (await RecordBatch({ compression: 0, records: recs.map((r, i) => Record({ offsetDelta: i, timestampDelta: 0, ...kafkaMessage(r) })), firstTimestamp: Date.now(), maxTimestamp: Date.now(), producerId: -1, producerEpoch: 0, firstSequence: 0, partitionLeaderEpoch: 0, lastOffsetDelta: n - 1 })).buffer.length;
    const estimate = 100 + recs.reduce((t, r) => t + estimateBytes(r), 0);
    assert.ok(estimate >= wire, `${n} x ${size} B: estimate ${estimate} < wire ${wire}`);
  }
});

test("Kafka: a request is cut into consecutive chunks of at most KAFKA_BATCH_BYTES estimated bytes, sent in order", async () => {
  const recs = big(10, 300); // about 316 bytes each
  const parts = chunks(recs, 1000);
  assert.deepEqual(parts, [[0, 2], [2, 4], [4, 6], [6, 8], [8, 10]]);
  assert.deepEqual(chunks(big(3, 5000), 1000), [[0, 1], [1, 2], [2, 3]], "a record over the limit is a chunk of its own");
  const sent = [];
  const send = kafkaSender(async (r) => sent.push(r.map((x) => x.value[0])), { timeoutMs: 1000, batchBytes: 1000 });
  await send(recs);
  assert.deepEqual(sent.flat(), recs.map((r) => r.value[0]));
  assert.equal(sent.length, 5);
});

test("Kafka: a later chunk failing after earlier ones were stored → stored = those; the retry resumes there; nothing sent twice in one attempt", async () => {
  const sent = [];
  let n = 0;
  const send = kafkaSender(async (r) => { sent.push(r.map((x) => x.value[0])); if (++n === 3) throw new Error("NOT_ENOUGH_REPLICAS"); }, { timeoutMs: 1000, batchBytes: 1000 });
  const recs = big(10, 300);
  await assert.rejects(send(recs), (err) => err instanceof SendError && err.stored === 4 && !err.tooLarge);
  assert.equal(sent.length, 3, "a chunk after the failed one was sent");
  n = 0;
  const pub = publisher({ send: kafkaSender(async (r) => { sent.push(r.map((x) => x.value[0])); if (++n === 2) throw new Error("NOT_ENOUGH_REPLICAS"); }, { timeoutMs: 1000, batchBytes: 1000 }) }, { retries: 1, backoffMs: 1 }, { sleep: noSleep });
  sent.length = 0;
  await pub(recs, "webhook");
  // attempt 1: chunk 0 stored, chunk 1 fails; attempt 2 resumes at record 2.
  assert.deepEqual(sent.flat(), [...[0, 1], ...[2, 3], ...[2, 3, 4, 5, 6, 7, 8, 9]].map((i) => recs[i].value[0]));
});

test("Kafka: PUBLISH_TIMEOUT_MS reached mid-request → stored = the confirmed prefix; that attempt sends nothing more", async () => {
  const sent = [];
  const send = kafkaSender(async (r) => { sent.push(r.length); await tick(40); }, { timeoutMs: 100, batchBytes: 1000 });
  const t0 = Date.now();
  await assert.rejects(send(big(10, 300)), (err) => err instanceof SendError && err.stored === 4 && /PUBLISH_TIMEOUT_MS/.test(err.message));
  assert.ok(Date.now() - t0 < 1000, "the caller was not answered at the deadline");
  await tick(100);
  assert.equal(sent.length, 3, "a chunk was sent after the deadline");
});

test("Kafka: one record too large in the middle → too large with its index, the chunks before it stored, nothing after it sent", async () => {
  const recs = [...big(4, 300), record(Buffer.alloc(5000, 90)), ...big(4, 300)];
  const sent = [];
  const send = kafkaSender(async (r) => { sent.push(r.length); if (r.some((x) => x.value.length > 1000)) throw TL(); }, { timeoutMs: 1000, batchBytes: 1000 });
  await assert.rejects(send(recs), (err) => err.tooLarge && err.rejected.join() === "4" && err.stored === 4);
  assert.deepEqual(sent, [2, 2, 1]);
});

test("Kafka: a chunk of several records refused as too large is halved (broker limit below KAFKA_BATCH_BYTES), logged once", async () => {
  const logs = [];
  const sent = [];
  const send = kafkaSender(async (r) => { sent.push(r.length); if (r.length > 2) throw TL(); }, { timeoutMs: 1000, batchBytes: 100000, log: (m) => logs.push(m) });
  await send(big(8, 100));
  await send(big(8, 100));
  assert.deepEqual(sent.slice(0, 7), [8, 4, 2, 2, 4, 2, 2]);
  assert.equal(logs.length, 1);
  assert.match(logs[0], /KAFKA_BATCH_BYTES \(100000\) is above the broker's limit/);
});

test("Kafka: requests are independent: one slow request does not fail 31 others", async () => {
  let fails = 0;
  let oks = 0;
  const send = kafkaSender(async (r) => { if (r[0].value.toString() === "slow") await tick(300); }, { timeoutMs: 100, batchBytes: 1000, onFail: () => fails++, onOk: () => oks++ });
  const slow = send([record(Buffer.from("slow"))]);
  const others = await Promise.allSettled(Array.from({ length: 31 }, (_, i) => send([record(Buffer.from(`r${i}`))])));
  assert.equal(others.filter((x) => x.status === "fulfilled").length, 31);
  await assert.rejects(slow, /PUBLISH_TIMEOUT_MS/);
  assert.equal(fails, 1);
  assert.equal(oks, 31);
});

test("Kafka: broker errors become SendError; only MESSAGE_TOO_LARGE is too large", async () => {
  const send = kafkaSender(async () => { throw Object.assign(new Error("x"), { type: "RECORD_LIST_TOO_LARGE" }); }, { timeoutMs: 100, batchBytes: 1000 });
  await assert.rejects(send([record(Buffer.from("a"))]), (err) => err instanceof SendError && err.tooLarge === false);
});
