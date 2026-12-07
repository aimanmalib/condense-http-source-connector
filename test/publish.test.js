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

test("a record too large for the broker is not retried", async () => {
  let calls = 0;
  const publish = publisher({ send: async () => { calls++; throw Object.assign(new SendError("max_payload", 0), { tooLarge: true }); } }, { retries: 5, backoffMs: 1 }, { sleep: noSleep });
  await assert.rejects(publish(recs(1), "webhook"), (err) => err instanceof PublishError && err.tooLarge === true);
  assert.equal(calls, 1);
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
      if (fail.includes(i)) throw new Error(i === 99 ? "max_payload size exceeded" : "timeout");
      return { stream: "S", seq: i + 1, duplicate: i === 0 };
    },
  };
}
const fakeHeaders = () => {
  const list = [];
  return { list, append: (k, v) => list.push([k, v]) };
};

test("NATS: every record waits for its PubAck, names the stream, carries its dedup id as Nats-Msg-Id", async () => {
  const js = fakeJs();
  const records = [record(Buffer.from("a"), { key: "V1", headers: [["Http-Source", "webhook"]], dedupId: "d-0" }), record(Buffer.from("b"))];
  assert.deepEqual(await publishRecords(js, fakeHeaders, records, { subject: "in", stream: "S" }), { duplicates: 1 });
  assert.deepEqual(js.calls.map((c) => [c.subject, c.data]), [["in.V1", "a"], ["in", "b"]]);
  assert.equal(js.calls[0].opts.msgID, "d-0");
  assert.deepEqual(js.calls[0].opts.expect, { streamName: "S" });
  assert.deepEqual(js.calls[0].opts.headers.list, [["Http-Source", "webhook"], ["Http-Dedup-Id", "d-0"]]);
  assert.equal("msgID" in js.calls[1].opts, false, "a record without a dedup id got one");
});

test("NATS: a failure reports how many records from the start are stored, even when later ones succeeded", async () => {
  const js = fakeJs([140]);
  const records = Array.from({ length: 300 }, (_, i) => record(Buffer.from(String(i))));
  await assert.rejects(publishRecords(js, fakeHeaders, records, { subject: "in", stream: "S" }), (err) => err instanceof SendError && err.stored === 140 && !err.tooLarge);
  assert.equal(js.calls.length, 256, "the window after the failure was published");
  await assert.rejects(publishRecords(fakeJs([99]), fakeHeaders, records, { subject: "in", stream: "S" }), (err) => err.tooLarge === true && err.stored === 99);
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

// A fake Kafka producer: each send waits until released (or fails), and the order of sends is recorded.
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

test("Kafka queue: one send at a time, in order; the timeout starts when a send starts, not when it is queued", async () => {
  const p = fakeProducer();
  const send = sendQueue(p.produce, 100);
  const a = send([record(Buffer.from("a"))]);
  const b = send([record(Buffer.from("b"))]);
  await tick(60);
  assert.deepEqual(p.sent, ["a"], "b started before a settled");
  p.pending[0].resolve();
  assert.deepEqual(await a, { duplicates: 0 });
  await tick(60); // b has waited 120 ms in all, 60 ms since its send started: within its timeout
  assert.deepEqual(p.sent, ["a", "b"]);
  p.pending[1].resolve();
  assert.deepEqual(await b, { duplicates: 0 });
});

test("Kafka queue: a send that hangs answers its caller at the timeout; the next send waits until it settled", async () => {
  const p = fakeProducer();
  const send = sendQueue(p.produce, 50);
  const a = send([record(Buffer.from("a"))]);
  await assert.rejects(a, (err) => err instanceof SendError && /no answer within PUBLISH_TIMEOUT_MS/.test(err.message));
  const b = send([record(Buffer.from("b"))]);
  await tick(20);
  assert.deepEqual(p.sent, ["a"], "b overtook a send that was still running");
  p.pending[0].resolve(); // a's late answer
  await tick(5);
  assert.deepEqual(p.sent, ["a", "b"]);
  p.pending[1].resolve();
  await b;
});

test("Kafka queue: a queued send whose caller was already answered is skipped, never sent late", async () => {
  const p = fakeProducer();
  const send = sendQueue(p.produce, 50);
  const a = send([record(Buffer.from("a"))]);
  const stop = new AbortController();
  const b = send([record(Buffer.from("b"))], stop.signal); // answered by shutdown while queued
  const c = send([record(Buffer.from("c"))]); // answered by its queue wait (50 ms) while a hangs
  stop.abort();
  await assert.rejects(b, /stopping before the send started/);
  await assert.rejects(c, /waited PUBLISH_TIMEOUT_MS/);
  await assert.rejects(a, /no answer/);
  p.pending[0].resolve();
  await tick(20);
  assert.deepEqual(p.sent, ["a"], "a send whose caller had its answer went out later");
  const d = send([record(Buffer.from("d"))]);
  await tick(5);
  p.pending[1].resolve();
  await d;
  assert.deepEqual(p.sent, ["a", "d"]);
});

test("Kafka queue: broker errors become SendError; a too-large record is marked", async () => {
  const send = sendQueue(async () => { throw Object.assign(new Error("too big"), { type: "MESSAGE_TOO_LARGE" }); }, 100);
  await assert.rejects(send([record(Buffer.from("a"))]), (err) => err instanceof SendError && err.tooLarge === true);
  const send2 = sendQueue(async () => { throw new Error("Connection error"); }, 100);
  await assert.rejects(send2([record(Buffer.from("a"))]), (err) => err instanceof SendError && err.tooLarge === false);
});

test("Kafka queue: a send that fails or times out reports it (for /readyz); one too large or never started does not", async () => {
  let fails = 0;
  const onFail = () => fails++;
  await assert.rejects(sendQueue(async () => { throw new Error("Connection error"); }, 100, onFail)([record(Buffer.from("a"))]));
  assert.equal(fails, 1);
  await assert.rejects(sendQueue(() => new Promise(() => {}), 20, onFail)([record(Buffer.from("a"))]));
  assert.equal(fails, 2);
  await assert.rejects(sendQueue(async () => { throw Object.assign(new Error("x"), { type: "MESSAGE_TOO_LARGE" }); }, 100, onFail)([record(Buffer.from("a"))]));
  const stop = new AbortController();
  stop.abort();
  await assert.rejects(sendQueue(async () => {}, 100, onFail)([record(Buffer.from("a"))], stop.signal));
  assert.equal(fails, 2);
});
