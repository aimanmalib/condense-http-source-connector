// The Kafka driver's send (chunks, deadlines, sizes, shutdown) against a fake producer.
import { test } from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { publisher, record, SendError } from "../src/publish.js";
import { kafkaMessage, permanentKafkaError, kafkaSender, chunks, estimateBytes } from "../src/publish-kafka.js";

const noSleep = async () => {};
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
  // No race with the clock of a busy machine: the first two chunks are stored at once, the third never answers.
  const sent = [];
  const send = kafkaSender(async (r) => { sent.push(r.length); if (sent.length === 3) await new Promise(() => {}); }, { timeoutMs: 300, batchBytes: 1000 });
  const t0 = Date.now();
  await assert.rejects(send(big(10, 300)), (err) => err instanceof SendError && err.stored === 4 && /PUBLISH_TIMEOUT_MS/.test(err.message));
  assert.ok(Date.now() - t0 < 5000, "the caller was not answered at the deadline");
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

test("Kafka: a refused multi-record chunk lowers the batch size for this and later requests, each lowering logged once", async () => {
  const logs = [];
  const sent = [];
  const send = kafkaSender(async (r) => { sent.push(r.length); if (r.length > 2) throw TL(); }, { timeoutMs: 1000, batchBytes: 100000, log: (m) => logs.push(m) });
  const recs8 = big(8, 100);
  await send(recs8);
  const first = sent.splice(0);
  assert.equal(first.filter((n) => n <= 2).reduce((t, n) => t + n, 0), 8, "a record was not stored, or stored twice, after the lowering");
  assert.ok(logs.length >= 1 && logs.every((l) => /broker's limit \(message\.max\.bytes\) is below KAFKA_BATCH_BYTES \(100000\); sending batches of at most \d+/.test(l)));
  const lowerings = logs.length;
  await send(big(8, 100));
  assert.ok(sent.every((n) => n <= 2), `a later request rediscovered the broker's limit: ${sent}`);
  assert.equal(sent.reduce((t, n) => t + n, 0), 8);
  assert.equal(logs.length, lowerings, "the same lowering was logged again");
});

test("Kafka: the batch size is never lowered below the largest record of the refused chunk", async () => {
  const sent = [];
  const recs = [record(Buffer.alloc(600, 97)), record(Buffer.alloc(10, 98)), record(Buffer.alloc(10, 99))];
  const send = kafkaSender(async (r) => { sent.push(r.map((x) => x.value.length)); if (r.length > 1 && r.some((x) => x.value.length > 500)) throw TL(); }, { timeoutMs: 1000, batchBytes: 100000 });
  await send(recs);
  // Lowered to the size of the 600-byte record (the floor), not below: it goes alone and is stored, no 422.
  assert.deepEqual(sent, [[600, 10, 10], [600], [10, 10]]);
});

test("Kafka: shutdown stops a request between chunks and during a chunk", async () => {
  const stop = new AbortController();
  const sent = [];
  const send = kafkaSender(async (r) => { sent.push(r.length); if (sent.length === 2) { stop.abort(); await tick(5000); } }, { timeoutMs: 10000, batchBytes: 1000 });
  const t0 = Date.now();
  await assert.rejects(send(big(10, 300), stop.signal), (err) => err instanceof SendError && err.stored === 2 && /stopping/.test(err.message));
  assert.ok(Date.now() - t0 < 1000, "the chunk in flight held the shutdown");
  assert.equal(sent.length, 2, "a chunk was sent after shutdown");
});

test("Kafka: a chunk that fails after the deadline neither crashes nor changes the answer", async () => {
  const unhandled = [];
  const onUnhandled = (e) => unhandled.push(e);
  process.on("unhandledRejection", onUnhandled);
  const send = kafkaSender(() => new Promise((_, reject) => setTimeout(() => reject(new Error("late boom")), 150)), { timeoutMs: 50, batchBytes: 1000 });
  await assert.rejects(send(big(1, 10)), /no answer within PUBLISH_TIMEOUT_MS/);
  await tick(250);
  process.off("unhandledRejection", onUnhandled);
  assert.deepEqual(unhandled, []);
});

test("Kafka: the broker's ack timeout is the time left to the deadline less 500 ms, at least 100", async () => {
  const acks = [];
  const send = kafkaSender(async (r, ack) => { acks.push(ack); await tick(300); }, { timeoutMs: 1000, batchBytes: 1000 });
  await assert.rejects(send(big(10, 300)));
  assert.ok(acks[0] <= 500 && acks[0] > 400, `first ${acks[0]}`);
  assert.ok(acks[1] <= 200 && acks[1] >= 100, `second ${acks[1]}`);
  assert.equal(acks[2] ?? 100, 100);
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

test("Kafka: message shape, repeated header names, permanent errors", () => {
  const m = kafkaMessage(record(Buffer.from("v"), { key: "k", headers: [["a", "1"], ["a", "2"], ["b", "3"]], dedupId: "d" }));
  assert.deepEqual(m, { key: "k", value: Buffer.from("v"), headers: { a: ["1", "2"], b: "3", "Http-Dedup-Id": "d" } });
  assert.ok(permanentKafkaError({ type: "TOPIC_AUTHORIZATION_FAILED" }));
  assert.ok(permanentKafkaError({ name: "KafkaJSSASLAuthenticationError" }));
  assert.ok(!permanentKafkaError({ type: "UNKNOWN_TOPIC_OR_PARTITION" }));
});
