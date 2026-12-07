import { test } from "node:test";
import assert from "node:assert/strict";
import { publisher, record, SendError, PublishError } from "../src/publish.js";
import { covers, wantedSubjects, subjectOf, connectOptions, publishRecords } from "../src/publish-nats.js";
import { kafkaMessage, permanentKafkaError } from "../src/publish-kafka.js";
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
