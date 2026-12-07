import { test } from "node:test";
import assert from "node:assert/strict";
import { publisher, record, SendError, PublishError } from "../src/publish.js";
import { covers, wantedSubjects, subjectOf, connectOptions, publishRecords, natsSender } from "../src/publish-nats.js";
import { kafkaMessage, permanentKafkaError, sendQueue } from "../src/publish-kafka.js";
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

// A fake Kafka producer: each produce waits until released (or fails), and what each produce got is recorded.
function fakeProducer() {
  const sent = [];
  const pending = [];
  return {
    sent,
    pending,
    produce: (records) =>
      new Promise((resolve, reject) => {
        sent.push(records.map((r) => r.value.toString()).join());
        pending.push({ resolve, reject });
      }),
  };
}
const tick = (ms = 0) => new Promise((r) => setTimeout(r, ms));
const one = (v) => [record(Buffer.from(v))];

test("Kafka queue: group commit; requests that arrive during a send go out together in the next one", async () => {
  const p = fakeProducer();
  const send = sendQueue(p.produce, 1000);
  const a = send(one("a"));
  const b = send([record(Buffer.from("b1")), record(Buffer.from("b2"))]);
  const c = send(one("c"));
  await tick(5);
  assert.deepEqual(p.sent, ["a"]);
  p.pending[0].resolve();
  await a;
  await tick(5);
  assert.deepEqual(p.sent, ["a", "b1,b2,c"]);
  p.pending[1].resolve();
  assert.deepEqual(await Promise.all([b, c]), [{ duplicates: 0 }, { duplicates: 0 }]);
});

test("Kafka queue: 32 requests behind one slow produce all succeed (and take 2 produce calls)", async () => {
  let calls = 0;
  const send = sendQueue(async () => { calls++; await tick(330); }, 1000);
  const pub = publisher({ send }, { retries: 1, backoffMs: 10 }, { sleep: tick });
  const res = await Promise.allSettled(Array.from({ length: 32 }, () => pub(one("x"), "webhook")));
  assert.equal(res.filter((r) => r.status === "fulfilled").length, 32);
  assert.equal(calls, 2);
});

test("Kafka queue: a slow send that succeeds is not a failure for /readyz; a request's deadline answers it 503", async () => {
  let fails = 0;
  const p = fakeProducer();
  const send = sendQueue(p.produce, 50, () => fails++);
  const a = send(one("a"));
  await assert.rejects(a, /no answer within PUBLISH_TIMEOUT_MS/);
  p.pending[0].resolve();
  await tick(5);
  assert.equal(fails, 0);
  const b = send(one("b"));
  await tick(5);
  p.pending[1].reject(new Error("Connection error"));
  await assert.rejects(b, (err) => err instanceof SendError && !err.tooLarge);
  assert.equal(fails, 1);
});

test("Kafka queue: a request answered before its send started is skipped, never sent late", async () => {
  const p = fakeProducer();
  const send = sendQueue(p.produce, 50);
  const a = send(one("a"));
  const stop = new AbortController();
  const b = send(one("b"), stop.signal); // answered by shutdown while queued
  const c = send(one("c")); // answered by its deadline while a hangs
  stop.abort();
  await Promise.all([assert.rejects(b, /stopping before the send started/), assert.rejects(c, /no answer within/), assert.rejects(a, /no answer within/)]);
  p.pending[0].resolve();
  await tick(10);
  assert.deepEqual(p.sent, ["a"], "a send whose caller had its answer went out later");
  const d = send(one("d"));
  await tick(5);
  p.pending[1].resolve();
  await d;
  assert.deepEqual(p.sent, ["a", "d"]);
});

test("Kafka queue: a too-large send is split in halves; only the request with the refused record is answered too large", async () => {
  const sent = [];
  const produce = async (records) => {
    const values = records.map((r) => r.value.toString());
    sent.push(values.join());
    if (values.includes("BIG")) throw Object.assign(new Error("too big"), { type: "MESSAGE_TOO_LARGE" });
  };
  const p = fakeProducer();
  let first = true;
  const send = sendQueue(async (records) => (first ? ((first = false), p.produce(records)) : produce(records)), 1000);
  const hold = send(one("h"));
  const a = send([record(Buffer.from("a0")), record(Buffer.from("a1"))]);
  const b = send([record(Buffer.from("b0")), record(Buffer.from("BIG")), record(Buffer.from("b2"))]);
  const c = send(one("c"));
  await tick(5);
  p.pending[0].resolve();
  await hold;
  assert.deepEqual(await a, { duplicates: 0 });
  assert.deepEqual(await c, { duplicates: 0 });
  await assert.rejects(b, (err) => err.tooLarge && err.rejected.join() === "1" && err.storedAll === true);
  const stored = sent.filter((x) => !x.includes("BIG")).join().split(",");
  assert.deepEqual(stored.sort(), ["a0", "a1", "b0", "b2", "c"]);
});

test("Kafka queue: broker errors become SendError; only MESSAGE_TOO_LARGE is too large", async () => {
  const send = sendQueue(async () => { throw Object.assign(new Error("too big"), { type: "MESSAGE_TOO_LARGE" }); }, 100);
  await assert.rejects(send(one("a")), (err) => err instanceof SendError && err.tooLarge === true && err.rejected.join() === "0");
  const send2 = sendQueue(async () => { throw Object.assign(new Error("x"), { type: "RECORD_LIST_TOO_LARGE" }); }, 100);
  await assert.rejects(send2(one("a")), (err) => err instanceof SendError && err.tooLarge === false);
});
