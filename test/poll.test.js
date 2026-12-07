import { test } from "node:test";
import assert from "node:assert/strict";
import { loadConfig } from "../src/config.js";
import { Poller, retryAfterMs, responseRecords } from "../src/poll.js";
import { PublishError, publisher } from "../src/publish.js";
import { kafkaSender } from "../src/publish-kafka.js";
import { Metrics } from "../src/metrics.js";
import { pollDedupId } from "../src/dedup.js";

const base = { NATS_URL: "nats://x:4222", STREAM_NAME: "S", NATS_SUBJECT: "in", MODE: "poll", POLL_URL: "https://api.example.com/v1/cars?key=k1", POLL_INTERVAL: "10s", POLL_MAX_BACKOFF: "60s" };

// A poller with a scripted API: each call takes the next answer from `answers` (or repeats the last one).
function setup(env = {}, { answers = [], publish, now = () => 1_800_000_000_000 } = {}) {
  const cfg = loadConfig({ ...base, ...env }, "0.1.0");
  const requests = [];
  const published = [];
  const logs = [];
  const metrics = new Metrics("t");
  let i = 0;
  const fetch = async (url, init) => {
    requests.push({ url, ...init });
    const a = answers[Math.min(i++, answers.length - 1)];
    if (a instanceof Error) throw a;
    return new Response(a.body ?? null, { status: a.status ?? 200, headers: a.headers ?? {} });
  };
  const pub = async (records, mode) => {
    if (publish) await publish(records);
    published.push(...records);
    assert.equal(mode, "poll");
  };
  const poller = new Poller({ cfg: cfg.poll, keyField: cfg.keyField, publish: pub, log: (m) => logs.push(m), metrics, fetch, now });
  return { poller, requests, published, logs, metrics, cfg };
}
const values = (records) => records.map((r) => r.value.toString());

test("response → records: whole array, RECORDS_PATH, non-array single record, exact text slices", () => {
  assert.deepEqual(responseRecords(Buffer.from('[{"id":12345678901234567890,"v":1.10}, 2]'), null), ['{"id":12345678901234567890,"v":1.10}', "2"]);
  assert.deepEqual(responseRecords(Buffer.from('{"result":{"cars":[{"id":1}]}}'), ["result", "cars"]), ['{"id":1}']);
  assert.deepEqual(responseRecords(Buffer.from('{"a":1}'), null), ['{"a":1}']);
  assert.throws(() => responseRecords(Buffer.from('{"data":{}}'), ["data"]), /no array at RECORDS_PATH/);
  assert.throws(() => responseRecords(Buffer.from('{"x":[]}'), ["data"]), /no array at RECORDS_PATH/);
  assert.throws(() => responseRecords(Buffer.from("<html>"), null), /not JSON/);
});

test("POLL_EMIT=changed: only records whose content changed for their id are published", async () => {
  const s = setup({ ID_FIELD: "id" }, {
    answers: [
      { body: '[{"id":"A","p":1},{"id":"B","p":1}]' },
      { body: '[{"id":"A","p":1},{"id":"B","p":2},{"id":"C","p":1}]' },
      { body: '[{"id":"A","p":1},{"id":"B","p":2},{"id":"C","p":1}]' },
    ],
  });
  assert.equal((await s.poller.tick()).published, 2);
  assert.equal((await s.poller.tick()).published, 2);
  assert.equal((await s.poller.tick()).published, 0);
  assert.deepEqual(values(s.published), ['{"id":"A","p":1}', '{"id":"B","p":1}', '{"id":"B","p":2}', '{"id":"C","p":1}']);
  const h = Object.fromEntries(s.published[0].headers);
  assert.equal(h["Http-Source"], "poll");
  assert.equal(h["Http-Url"], "https://api.example.com/v1/cars", "the query string (it can carry a key) reached a header");
  assert.equal(h["Http-Record-Id"], "A");
  assert.equal(h["Http-Received-At"], new Date(1_800_000_000_000).toISOString());
  assert.equal(h["Http-Dedup-Id"], pollDedupId("A", '{"id":"A","p":1}'));
  assert.equal(s.published[0].dedupId, pollDedupId("A", '{"id":"A","p":1}'));
});

test("POLL_EMIT=all and no ID_FIELD: every record of every poll; no dedup id without ID_FIELD", async () => {
  const all = setup({ ID_FIELD: "id", POLL_EMIT: "all" }, { answers: [{ body: '[{"id":1}]' }] });
  await all.poller.tick();
  await all.poller.tick();
  assert.equal(all.published.length, 2);
  const none = setup({}, { answers: [{ body: '[{"id":1},{"id":1}]' }] });
  await none.poller.tick();
  await none.poller.tick();
  assert.equal(none.published.length, 4);
  assert.equal(none.published[0].dedupId, null);
  assert.ok(!none.published[0].headers.some(([n]) => n === "Http-Record-Id" || n === "Http-Dedup-Id"));
});

test("a record without the id is always published; an id twice in one response: its last occurrence, once", async () => {
  const s = setup({ ID_FIELD: "id" }, { answers: [{ body: '[{"x":1},{"id":7,"ev":"enter"},{"id":7,"ev":"leave"}]' }] });
  await s.poller.tick();
  await s.poller.tick();
  await s.poller.tick();
  assert.deepEqual(values(s.published), ['{"x":1}', '{"id":7,"ev":"leave"}', '{"x":1}', '{"x":1}']);
  assert.equal(s.poller.memory.get(7), undefined);
  assert.equal(s.poller.memory.get("7"), pollDedupId("7", '{"id":7,"ev":"leave"}'));
});

test("POLL_EMIT=all with ID_FIELD: every poll stored (dedup id per poll), repeats in one response kept", async () => {
  let t = 1_800_000_000_000;
  const s = setup({ ID_FIELD: "id", POLL_EMIT: "all" }, { answers: [{ body: '[{"id":1},{"id":1}]' }], now: () => (t += 30000) });
  await s.poller.tick();
  await s.poller.tick();
  assert.equal(s.published.length, 4);
  assert.equal(new Set(s.published.map((r) => r.dedupId)).size, 4, "two records got the same dedup id: the stream would drop one");
});

test("POLL_EMIT=all: a held batch keeps its dedup ids, so its retries collapse on NATS", async () => {
  let t = 1_800_000_000_000;
  let down = true;
  const tries = [];
  const s = setup({ ID_FIELD: "id", POLL_EMIT: "all" }, {
    answers: [{ body: '[{"id":1}]' }],
    now: () => (t += 30000),
    publish: async (records) => {
      tries.push(records.map((r) => r.dedupId).join());
      if (down) throw new PublishError("down");
    },
  });
  await s.poller.tick();
  await s.poller.tick();
  down = false;
  await s.poller.tick();
  assert.equal(tries[0], tries[1]);
  assert.equal(tries[1], tries[2]);
});

// A broker like NATS with the size check: refuses the whole publish, naming the too-large records, and stores nothing.
function natsLike(stored, limit = 20) {
  return async (records) => {
    const rejected = records.flatMap((r, i) => (r.value.length > limit ? [i] : []));
    if (rejected.length) throw new PublishError("too large", { tooLarge: true, rejected });
    stored.push(...records.map((r) => r.value.toString()));
  };
}

test("a record too large for the broker is dropped with a log line and a metric; the rest is published once; polling goes on", async () => {
  const stored = [];
  const s = setup({}, { answers: [{ body: '[{"a":0},{"a":1},{"a":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},{"a":3}]' }, { body: '[{"a":4}]' }] });
  s.poller.publish = natsLike(stored);
  assert.equal((await s.poller.tick()).outcome, "ok");
  assert.deepEqual(stored, ['{"a":0}', '{"a":1}', '{"a":3}'], "a record was stored twice in one tick, or lost");
  assert.match(s.metrics.render(), /records_dropped_total\{reason="too_large"\} 1/);
  assert.ok(s.logs.some((l) => /dropped a polled record larger than the broker accepts/.test(l)));
  assert.equal(s.poller.held(), 0);
  await s.poller.tick();
  assert.deepEqual(stored, ['{"a":0}', '{"a":1}', '{"a":3}', '{"a":4}'], "polling stopped after the drop");
});

test("Kafka-like refusal (the records before the too-large one stored): nothing is published twice in one tick", async () => {
  const stored = [];
  const calls = [];
  const s = setup({ ID_FIELD: "id" }, { answers: [{ body: '[{"id":"a"},{"id":"b","p":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},{"id":"c"}]' }] });
  s.poller.publish = async (records) => {
    calls.push(records.map((r) => JSON.parse(r.value).id).join());
    const bad = records.findIndex((r) => r.value.length > 20);
    const upTo = bad === -1 ? records.length : bad;
    stored.push(...records.slice(0, upTo).map((r) => r.value.toString()));
    if (bad !== -1) throw new PublishError("too large", { tooLarge: true, rejected: [bad], stored: bad });
  };
  assert.equal((await s.poller.tick()).outcome, "ok");
  assert.deepEqual(stored, ['{"id":"a"}', '{"id":"c"}']);
  assert.deepEqual(calls, ["a,b,c", "c"]);
});

test("many too-large records in a large response: the work stays linear", async () => {
  const n = 20000;
  const body = "[" + Array.from({ length: n }, (_, i) => (i % 10 === 0 ? `{"i":${i},"p":"${"x".repeat(30)}"}` : `{"i":${i}}`)).join(",") + "]";
  const s = setup({ POLL_SLICE_RECORDS: "1000000" }, { answers: [{ body }] });
  let stored = 0;
  s.poller.publish = natsLike({ push: (...r) => (stored += r.length) });
  const t0 = performance.now();
  assert.equal((await s.poller.tick()).outcome, "ok");
  const ms = performance.now() - t0;
  assert.equal(stored, n - n / 10);
  assert.ok(ms < 3000, `${Math.round(ms)} ms for ${n / 10} refused records`);
});

test("POLL_EMIT=changed: a dropped record is remembered, so the same content is not refused, split and logged every poll", async () => {
  const stored = [];
  let calls = 0;
  const s = setup({ ID_FIELD: "id" }, { answers: [{ body: '[{"id":"a"},{"id":"b","p":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"},{"id":"c"}]' }] });
  const inner = natsLike(stored);
  s.poller.publish = (records) => (calls++, inner(records));
  for (let i = 0; i < 3; i++) await s.poller.tick();
  assert.deepEqual(stored, ['{"id":"a"}', '{"id":"c"}']);
  assert.equal(calls, 2, `publish called ${calls} times over 3 identical polls`);
  assert.equal(s.logs.filter((l) => /dropped/.test(l)).length, 1);
});

test("memory is bounded by POLL_REMEMBER: a forgotten id is published again", async () => {
  const s = setup({ ID_FIELD: "id", POLL_REMEMBER: "2" }, { answers: [{ body: '[{"id":1},{"id":2},{"id":3}]' }] });
  await s.poller.tick();
  assert.equal(s.poller.memory.size, 2);
  await s.poller.tick(); // id 1 was forgotten when 3 arrived; 1 is then remembered again and 2 forgotten, and so on
  assert.ok(s.published.length > 3);
  assert.ok(s.poller.memory.size <= 2);
});

test("a record is remembered only after the publish succeeded; a failed batch is held and published first next tick", async () => {
  let down = true;
  const s = setup({ ID_FIELD: "id" }, {
    answers: [{ body: '[{"id":"A","p":1}]' }, { body: '[{"id":"A","p":1}]' }],
    publish: async () => {
      if (down) throw new PublishError("broker down");
    },
  });
  const first = await s.poller.tick();
  assert.equal(first.outcome, "failed");
  assert.equal(first.delayMs, 10000, "a broker failure is retried at the normal interval");
  assert.equal(s.poller.memory.size, 0, "remembered before the broker stored it");
  assert.equal((await s.poller.tick()).outcome, "failed");
  assert.equal(s.requests.length, 1, "the API was called again while a batch was held");
  down = false;
  await s.poller.tick();
  assert.deepEqual(values(s.published), ['{"id":"A","p":1}'], "the held record, once; the next poll's identical record is not repeated");
  assert.equal(s.poller.memory.get("A"), pollDedupId("A", '{"id":"A","p":1}'));
});

test("API failures back off: the interval doubles up to POLL_MAX_BACKOFF, Retry-After is honoured, success resets", async () => {
  const fail = { status: 503 };
  const s = setup({}, { answers: [fail, fail, fail, fail, { status: 429, headers: { "retry-after": "120" } }, new TypeError("fetch failed"), { body: "[1]" }] });
  const delays = [];
  for (let i = 0; i < 7; i++) delays.push((await s.poller.tick()).delayMs);
  assert.deepEqual(delays, [20000, 40000, 60000, 60000, 120000, 60000, 10000]);
  assert.match(s.metrics.render(), /polls_total\{outcome="failed"\} 6/);
  assert.match(s.metrics.render(), /polls_total\{outcome="ok"\} 1/);
});

test("401 and 403 are logged with a hint and retried at the backed-off pace", async () => {
  const s = setup({}, { answers: [{ status: 401 }, { status: 403 }] });
  assert.equal((await s.poller.tick()).delayMs, 20000);
  assert.equal((await s.poller.tick()).delayMs, 40000);
  assert.ok(s.logs.every((l) => /fix the credentials/.test(l)));
  assert.ok(!s.logs.join().includes("k1"), "the URL's query string reached the log");
});

test("not JSON, no array at RECORDS_PATH, redirects and oversized responses are failed polls; nothing published", async () => {
  for (const [env, answer] of [
    [{}, { body: "<html>" }],
    [{ RECORDS_PATH: "data" }, { body: '{"data":{}}' }],
    [{}, { status: 302, headers: { location: "https://elsewhere/" } }],
    [{ POLL_MAX_BYTES: "10" }, { body: '[{"id":1},{"id":2}]' }],
  ]) {
    const s = setup(env, { answers: [answer] });
    assert.equal((await s.poller.tick()).outcome, "failed", JSON.stringify(answer));
    assert.equal(s.published.length, 0);
  }
});

test("ETag: sent as If-None-Match; 304 publishes nothing; kept only after a stored publish", async () => {
  let down = false;
  const s = setup({}, {
    answers: [{ body: "[1]", headers: { etag: '"v1"' } }, { status: 304 }, { body: "[2]", headers: { etag: '"v2"' } }, { body: "[2]", headers: { etag: '"v2"' } }],
    publish: async () => {
      if (down) throw new PublishError("down");
    },
  });
  await s.poller.tick();
  assert.equal(s.requests[0].headers["if-none-match"], undefined);
  const nm = await s.poller.tick();
  assert.equal(nm.outcome, "not_modified");
  assert.equal(s.requests[1].headers["if-none-match"], '"v1"');
  down = true;
  await s.poller.tick(); // [2] fetched with ETag v2, not stored
  assert.equal(s.poller.etag, '"v1"', "the ETag moved on before its records were stored");
  down = false;
  await s.poller.tick();
  assert.equal(s.requests[3].headers["if-none-match"], '"v2"');
  assert.deepEqual(values(s.published), ["1", "2", "2"]);
});

test("request: method, body, headers, User-Agent, no redirects followed", async () => {
  const s = setup({ POLL_METHOD: "POST", POLL_BODY: '{"q":1}', POLL_HEADERS: '{"X-Api-Key":"abc"}' }, { answers: [{ body: "[]" }] });
  await s.poller.tick();
  const r = s.requests[0];
  assert.equal(r.method, "POST");
  assert.equal(r.body, '{"q":1}');
  assert.equal(r.redirect, "manual");
  assert.equal(r.headers["x-api-key"], "abc");
  assert.equal(r.headers["user-agent"], "condense-http-source/0.1.0");
  assert.equal(r.headers["content-type"], "application/json");
});

test("OAuth 2.0: the token is fetched, sent, and refreshed once on 401", async () => {
  const cfg = loadConfig({ ...base, OAUTH2_TOKEN_URL: "https://auth.example.com/token", OAUTH2_CLIENT_ID: "id", OAUTH2_CLIENT_SECRET: "sec" });
  let tokens = 0;
  const seen = [];
  const fetch = async (url, init) => {
    if (url.startsWith("https://auth.")) return Response.json({ access_token: `t${++tokens}`, expires_in: 3600 });
    seen.push(init.headers.authorization);
    return new Response("[1]", { status: seen.length === 1 ? 401 : 200 });
  };
  const published = [];
  const p = new Poller({ cfg: cfg.poll, publish: async (r) => published.push(...r), log: () => {}, metrics: new Metrics("t"), fetch });
  assert.equal((await p.tick()).outcome, "ok");
  assert.deepEqual(seen, ["Bearer t1", "Bearer t2"]);
  assert.equal(published.length, 1);
});

test("KEY_FIELD gives each record its key", async () => {
  const s = setup({ KEY_FIELD: "car.vin" }, { answers: [{ body: '[{"car":{"vin":"W0L1"}},{"x":1}]' }] });
  await s.poller.tick();
  assert.deepEqual(s.published.map((r) => r.key), ["W0L1", null]);
});

test("Retry-After: seconds or an HTTP date, capped at one day", () => {
  assert.equal(retryAfterMs("5"), 5000);
  assert.equal(retryAfterMs(new Date(10_000).toUTCString(), 4_000), 6000);
  assert.equal(retryAfterMs("999999999"), 86400000);
  assert.equal(retryAfterMs("soon"), 0);
});

test("ticks never overlap and the loop stops when asked", async () => {
  const s = setup({}, { answers: [{ body: "[1]" }] });
  let active = 0;
  let most = 0;
  const stop = new AbortController();
  s.poller.publish = async () => {
    active++;
    most = Math.max(most, active);
    await new Promise((r) => setTimeout(r, 20));
    active--;
  };
  let ticks = 0;
  s.poller.sleep = async () => {
    if (++ticks === 3) stop.abort();
  };
  await s.poller.run(stop.signal, new AbortController().signal);
  assert.equal(most, 1);
  assert.equal(ticks, 3);
});

test("a large response is published in slices: each stored once and remembered, the API called again afterwards", async () => {
  const n = 100000;
  const body = "[" + Array.from({ length: n }, (_, i) => `{"id":${i}}`).join(",") + "]";
  const s = setup({ ID_FIELD: "id", POLL_SLICE_RECORDS: "1000" }, { answers: [{ body }] });
  const seen = new Uint8Array(n);
  // A broker whose deadline allows 5000 records per publish call: a whole-response publish would never finish.
  s.poller.publish = async (records) => {
    if (records.length > 5000) {
      records.slice(0, 5000).forEach((r) => seen[JSON.parse(r.value).id]++);
      throw new PublishError("PUBLISH_TIMEOUT_MS reached", { stored: 5000 });
    }
    for (const r of records) seen[JSON.parse(r.value).id]++;
  };
  assert.equal((await s.poller.tick()).outcome, "ok");
  assert.ok(seen.every((c) => c === 1), "a record was stored twice or not at all");
  assert.equal(s.poller.memory.size, n);
  assert.equal((await s.poller.tick()).published, 0);
  assert.equal(s.requests.length, 2, "the API was not called again after the response was stored");
});

test("resuming after a failure in the middle of a large response is linear", async () => {
  const n = 160000;
  const body = "[" + Array.from({ length: n }, (_, i) => `{"i":${i}}`).join(",") + "]";
  const s = setup({ POLL_SLICE_RECORDS: "1000000" }, { answers: [{ body }] });
  let failedAt = 0;
  s.poller.publish = async () => {
    failedAt = performance.now();
    throw new PublishError("timeout", { stored: n / 2 });
  };
  assert.equal((await s.poller.tick()).outcome, "failed");
  const ms = performance.now() - failedAt;
  assert.equal(s.poller.held(), n / 2);
  assert.ok(ms < 100, `the bookkeeping after the failure took ${Math.round(ms)} ms`);
});

test("shutdown cuts a poll publish in the middle of a chunk: the loop ends at once, the rest is held", async () => {
  const body = "[" + Array.from({ length: 50 }, (_, i) => `{"i":${i}}`).join(",") + "]";
  const s = setup({}, { answers: [{ body }] });
  const hard = new AbortController();
  const stopping = new AbortController();
  let chunksSent = 0;
  const send = kafkaSender(async () => { if (++chunksSent === 2) { stopping.abort(); hard.abort(); } await new Promise((r) => setTimeout(r, chunksSent === 2 ? 10000 : 0)); }, { timeoutMs: 60000, batchBytes: 500 });
  s.poller.publish = publisher({ send }, { retries: 3, backoffMs: 1 }, {});
  const t0 = Date.now();
  await s.poller.run(stopping.signal, hard.signal);
  assert.ok(Date.now() - t0 < 1000, `the loop took ${Date.now() - t0} ms to stop`);
  assert.ok(s.poller.held() > 0 && s.poller.held() < 50);
});
