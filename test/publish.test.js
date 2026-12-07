import { test } from "node:test";
import assert from "node:assert/strict";
import { publisher, record, SendError, PublishError } from "../src/publish.js";
import { covers, wantedSubjects, subjectOf, connectOptions, publishRecords, natsSender } from "../src/publish-nats.js";
import { Metrics } from "../src/metrics.js";
import { loadConfig } from "../src/config.js";

const noSleep = async () => {};
const tick = (ms = 0) => new Promise((r) => setTimeout(r, ms));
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
  // After an earlier partial attempt, indexes and the stored count are those of the whole list.
  let n = 0;
  const later = publisher({ send: async () => { if (n++ === 0) throw new SendError("timeout", 2); throw new SendError("too big", 1, { tooLarge: true, rejected: [1] }); } }, { retries: 3, backoffMs: 1 }, { sleep: noSleep, log: (m) => logs.push(m) });
  await assert.rejects(later(recs(5), "webhook"), (err) => err.rejected.join() === "3" && err.stored === 3);
  assert.match(logs[1], /record\(s\) 3 larger than the broker accepts \(3 of 5 records stored\)/);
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
  const refresh = async () => { reads++; maxMsgSize = 100000; return true; }; // the operator raised the limit since it was read
  const send = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize }), 1000, refresh);
  await send([record(Buffer.from("x".repeat(500)))]);
  assert.equal(reads, 1);
  assert.equal(js.calls.length, 1);
  // Still too large after reading it again: refused, nothing published. Over max_payload: no read at all.
  const strict = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize: 50 }), 1000, async () => (reads++, true));
  await assert.rejects(strict([record(Buffer.from("x".repeat(500)))]), (err) => err.tooLarge && err.stored === 0);
  assert.equal(reads, 2);
  const payload = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 100, maxMsgSize: -1 }), 1000, async () => (reads++, true));
  await assert.rejects(payload([record(Buffer.from("x".repeat(500)))]), (err) => err.tooLarge);
  assert.equal(reads, 2, "a max_payload refusal read the stream");
  assert.equal(js.calls.length, 1);
});

test("NATS: no request is answered \"too large\" on a stream limit read before it arrived", async () => {
  // Two requests at once, and one shortly after a read: each waits for a read that started after it was refused.
  const js = fakeJs();
  let maxMsgSize = 50;
  let raised = 50;
  let reads = 0;
  const refresh = async () => { reads++; await tick(20); maxMsgSize = raised; return true; };
  const send = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize }), 5000, refresh);
  const rec = () => [record(Buffer.from("x".repeat(500)))];
  raised = 100000; // the operator raises the limit; the connector still holds 50
  await Promise.all([send(rec()), send(rec())]);
  assert.equal(reads, 1, "two requests refused together share one read");
  assert.equal(js.calls.length, 2);
  // The stream is back at 50 and the connector has read that; then the limit is raised right after that read: a request
  // refused inside the same second must wait for the next read, not be answered on the one that came before it.
  maxMsgSize = raised = 50;
  await assert.rejects(send(rec()), (err) => err.tooLarge);
  assert.equal(reads, 2);
  raised = 100000;
  const t0 = Date.now();
  await send(rec());
  assert.ok(Date.now() - t0 < 3000, "the wait for the next read is about a second");
  assert.equal(reads, 3);
  assert.equal(js.calls.length, 3);
});

test("NATS: the stream re-read starts at most once a second, and a read that does not finish in time gives \"not stored\", not \"too large\"", async () => {
  const js = fakeJs();
  let reads = 0;
  const never = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize: 50 }), 200, async () => { reads++; await new Promise(() => {}); });
  const t0 = Date.now();
  await assert.rejects(never([record(Buffer.from("x".repeat(500)))]), (err) => err instanceof SendError && !err.tooLarge && err.stored === 0 && /could not be read again/.test(err.message));
  assert.ok(Date.now() - t0 < 2000, `the re-read held the request ${Date.now() - t0} ms`);
  // A read that fails confirms nothing either.
  const failing = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize: 50 }), 200, async () => false);
  await assert.rejects(failing([record(Buffer.from("x".repeat(500)))]), (err) => err instanceof SendError && !err.tooLarge);
  // Twenty refused requests inside one second: one read, shared.
  reads = 0;
  const send = natsSender(js, fakeHeaders, S, () => true, () => ({ maxPayload: 1048576, maxMsgSize: 50 }), 5000, async () => (reads++, true));
  await Promise.all(Array.from({ length: 20 }, () => assert.rejects(send([record(Buffer.from("x".repeat(500)))]), (err) => err.tooLarge)));
  assert.equal(reads, 1, "senders made the connector read the stream once per request");
  assert.equal(js.calls.length, 0);
});

test("NATS: shutdown stops a request between windows and during one", async () => {
  const stop = new AbortController();
  let calls = 0;
  const js = { publish: async () => { if (++calls === 200) stop.abort(); await tick(calls > 128 ? 5000 : 0); return { stream: "S", duplicate: false }; } };
  const t0 = Date.now();
  await assert.rejects(natsSender(js, fakeHeaders, S, () => true)(recs(1000), stop.signal), (err) => err instanceof SendError && err.stored === 128 && /stopping/.test(err.message));
  assert.ok(Date.now() - t0 < 1000);
  assert.equal(calls, 256, "a window was started after shutdown");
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
