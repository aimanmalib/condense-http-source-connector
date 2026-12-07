// End-to-end steps 16-20 (see test/e2e.mjs for how to run them): records too large for the broker, connection floods
// and Kafka chunking and slicing. `ctx` carries the clients and helpers of e2e.mjs.
//   16 a 1 MiB ndjson body of small records to a 3-partition topic with default limits → 200, every record stored
//      (chunks of KAFKA_BATCH_BYTES)
//   17 NATS, one record over the stream's max_msg_size in the middle of a request → 422 naming it, nothing stored
//   18 bridge (sink → source → NATS) with one oversized record: the sink drops exactly that record, the rest arrive once
//   19 300 idle and 100 slow-header connections held open: 50 signed requests all → 200
//   20 200 concurrent one-record requests to Kafka → all 200
//   21 32 concurrent 1 MiB bodies to Kafka → all 200, every record there
//   22 poll of a 5 MB response (50,000 records) to Kafka in slices of 1000 → every record once, the API polled again
import assert from "node:assert/strict";
import net from "node:net";
import { spawn } from "node:child_process";
import { sign } from "../src/sign.js";
import { connector, post, until, sleep, streamMessages, streamCount, topicMessages, freePort } from "./e2e-lib.mjs";

const metric = async (port, name) => Number(new RegExp(`${name} (\\d+)`).exec(await (await fetch(`http://127.0.0.1:${port}/metrics`)).text())?.[1]);

export async function limitSteps(ctx) {
  const { steps, run, jsm, kafka, natsBase, brokers, TOKEN, SECRET, auth, stream, topic, within, ndjson } = ctx;
  const nd = { "content-type": "application/x-ndjson" };

  if (steps.includes(16)) {
    const t = await topic(16, 3);
    const metricsPort = String(freePort());
    const c = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, METRICS_PORT: metricsPort, KEY_FIELD: "vehicleId" });
    await c.ready();
    const line = (i) => `{"vehicleId":"V${i % 97}","seq":${i},"speed":42,"ts":1765000000000,"lat":3.1,"lon":101.6,"pad":"${"x".repeat(24)}"}`;
    const lines = [];
    for (let i = 0, size = 0; size + line(i).length + 1 <= 1048576; i++) {
      lines.push(line(i));
      size += line(i).length + 1;
    }
    const body = ndjson(lines);
    const a = await post(`${c.url}/`, body, { ...auth, ...nd, "idempotency-key": `big-${run}` });
    const sends = await metric(metricsPort, "condense_http_source_kafka_sends_total");
    await c.stop();
    assert.equal(a.status, 200, `16: a 1 MiB body answered ${a.status}: ${a.body}`);
    const got = await topicMessages(kafka, t, lines.length, { ms: 120000 });
    const seqs = new Set(got.map((m) => JSON.parse(m.value.toString()).seq));
    assert.ok(sends > 1, `16: ${sends} produce call(s): the body was not sent in chunks`);
    const partitions = new Set(got.map((m) => m.partition)).size;
    assert.ok(partitions >= 2, `16: the records reached ${partitions} partition(s) of 3`);
    assert.equal(seqs.size, lines.length, `16: ${lines.length - seqs.size} record(s) missing`);
    console.log(`16 ok: a ${body.length}-byte ndjson body (${lines.length} records) to Kafka with the default message.max.bytes → 200 in ${Math.round(a.ms)} ms; ${got.length} records in the topic, all ${lines.length} there, on ${partitions} partitions; ${sends} produce calls (chunks of KAFKA_BATCH_BYTES)`);
  }

  if (steps.includes(17)) {
    const s = await stream(17, [], { max_msg_size: 1000 });
    const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN });
    await c.ready();
    const lines = ['{"n":0}', '{"n":1}', JSON.stringify({ n: 2, pad: "x".repeat(2000) }), '{"n":3}', '{"n":4}'];
    const a = await post(`${c.url}/`, ndjson(lines), { ...auth, ...nd });
    await c.stop();
    assert.equal(a.status, 422, `17: answered ${a.status}`);
    assert.deepEqual(JSON.parse(a.body).records, [2]);
    assert.equal(await streamCount(jsm, s.name), 0, "17: a neighbour of the too-large record was stored");
    console.log(`17 ok: 5 records, record 2 over the stream's max_msg_size 1000 → 422 ${a.body}; the stream holds 0 records`);
  }

  if (steps.includes(18)) {
    const sinkDir = process.env.SINK_DIR;
    assert.ok(sinkDir, "18: SINK_DIR is not set");
    const t = await topic(18);
    const s = await stream(18, [], { max_msg_size: 1000 });
    const port = String(freePort());
    const srcMetrics = String(freePort());
    const src = connector({ ...natsBase, PORT: port, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, HMAC_SECRET: SECRET, METRICS_PORT: srcMetrics });
    await src.ready();
    const sink = spawn(process.execPath, ["index.js"], {
      cwd: sinkDir,
      env: { PATH: process.env.PATH, KAFKA_BROKERS: brokers, INPUT_TOPICS: t, KAFKA_GROUP_ID: `big-${run}`, START_FROM: "earliest", HTTP_URL: `http://127.0.0.1:${port}/`, HMAC_SECRET: SECRET, HTTP_COMPRESS: "gzip", BATCH_SIZE: "20", RETRY_BACKOFF_MS: "200" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let sinkLog = "";
    sink.stdout.on("data", (d) => (sinkLog += d));
    sink.stderr.on("data", (d) => (sinkLog += d));
    const producer = kafka.producer();
    await producer.connect();
    const values = Array.from({ length: 50 }, (_, i) => (i === 23 ? JSON.stringify({ seq: i, pad: "x".repeat(2000) }) : JSON.stringify({ seq: i })));
    await producer.send({ topic: t, messages: values.map((value) => ({ value })) });
    await producer.disconnect();
    await until("49 records in the stream", async () => (await streamCount(jsm, s.name)) >= 49, 60000);
    await sleep(5000); // time for a late copy, or for the oversized record, to show up
    const refused = await metric(srcMetrics, 'condense_http_source_requests_total\\{status="422"\\}');
    sink.kill("SIGTERM");
    await src.stop();
    assert.ok(refused >= 1, "18: the source never answered 422");
    const seqs = (await streamMessages(jsm, s.name)).map((m) => JSON.parse(m.data.toString()).seq);
    assert.deepEqual([...seqs].sort((a, b) => a - b), Array.from({ length: 50 }, (_, i) => i).filter((i) => i !== 23), `18: the stream holds ${JSON.stringify(seqs)}\n${sinkLog.slice(-1500)}`);
    console.log(`18 ok: 50 Kafka records, one of 2 KB, through sink → source → a stream with max_msg_size 1000: the source answered 422 (${refused} time(s)), the sink dropped exactly that record, the other 49 are in the stream once each ${within(s)}`);
  }

  if (steps.includes(19)) {
    const s = await stream(19);
    const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, HMAC_SECRET: SECRET });
    await c.ready();
    const port = Number(c.port);
    const held = [];
    const timers = [];
    for (let i = 0; i < 400; i++) {
      const sock = net.connect(port, "127.0.0.1");
      sock.on("error", () => {});
      if (i >= 300) {
        sock.write("POST / HTTP/1.1\r\n");
        timers.push(setInterval(() => sock.write("x"), 1000)); // a header byte a second, never finished
      }
      held.push(sock);
    }
    await sleep(1000);
    const answers = [];
    for (let i = 0; i < 50; i++) {
      const body = `{"step":19,"n":${i}}`;
      answers.push((await post(`${c.url}/`, body, { "content-type": "application/json", "x-signature": sign(SECRET, body, "", Date.now()) })).status);
      await sleep(100);
    }
    timers.forEach(clearInterval);
    held.forEach((x) => x.destroy());
    await c.stop();
    const counts = answers.reduce((m, st) => ((m[st] = (m[st] || 0) + 1), m), {});
    assert.deepEqual(counts, { 200: 50 }, `19: answers ${JSON.stringify(counts)} with 300 idle and 100 slow-header connections open`);
    assert.equal(await streamCount(jsm, s.name), 50);
    console.log("19 ok: 300 idle and 100 slow-header connections held open over 6 s; 50/50 signed requests → 200, 50 records stored");
  }

  if (steps.includes(20)) {
    const t = await topic(20);
    const metricsPort = String(freePort());
    const c = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, METRICS_PORT: metricsPort, MAX_IN_FLIGHT: "256" });
    await c.ready();
    const t0 = Date.now();
    const answers = await Promise.all(Array.from({ length: 200 }, (_, i) => post(`${c.url}/`, `{"step":20,"n":${i}}`, { ...auth, "content-type": "application/json" })));
    const ms = Date.now() - t0;
    const sends = await metric(metricsPort, "condense_http_source_kafka_sends_total");
    await c.stop();
    const bad = answers.filter((a) => a.status !== 200).map((a) => a.status);
    assert.deepEqual(bad, [], `20: answers other than 200: ${bad.join(", ")}`);
    const got = await topicMessages(kafka, t, 200);
    assert.equal(new Set(got.map((m) => JSON.parse(m.value.toString()).n)).size, 200);
    console.log(`20 ok: 200 concurrent one-record requests to Kafka → 200/200 in ${ms} ms with ${sends} produce calls; 200 records in the topic`);
  }

  if (steps.includes(21)) {
    const t = await topic(21, 3);
    const metricsPort = String(freePort());
    const c = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, METRICS_PORT: metricsPort, KEY_FIELD: "vehicleId" });
    await c.ready();
    const line = (k, i) => `{"vehicleId":"V${i % 7}","req":${k},"seq":${i},"speed":42,"lat":3.1,"lon":101.6,"pad":"${"x".repeat(30)}"}`;
    const bodies = Array.from({ length: 32 }, (_, k) => {
      const lines = [];
      for (let i = 0, size = 0; size + line(k, i).length + 1 <= 1048576; i++) {
        lines.push(line(k, i));
        size += line(k, i).length + 1;
      }
      return lines;
    });
    const t0 = Date.now();
    const answers = await Promise.all(bodies.map((lines, k) => post(`${c.url}/`, ndjson(lines), { ...auth, ...nd, "idempotency-key": `k21-${k}` })));
    const ms = Date.now() - t0;
    const sends = await metric(metricsPort, "condense_http_source_kafka_sends_total");
    await c.stop();
    const statuses = answers.reduce((m, a) => ((m[a.status] = (m[a.status] || 0) + 1), m), {});
    assert.deepEqual(statuses, { 200: 32 }, `21: answers ${JSON.stringify(statuses)} after ${ms} ms, ${sends} produce calls`);
    const total = bodies.reduce((n, l) => n + l.length, 0);
    const got = await topicMessages(kafka, t, total, { ms: 180000 });
    const seen = new Set(got.map((m) => m.value.toString()));
    const missing = bodies.flatMap((lines) => lines.filter((l) => !seen.has(l))).length;
    assert.equal(missing, 0, `21: ${missing} record(s) answered 200 are not in the topic`);
    console.log(`21 ok: 32 concurrent 1 MiB bodies (${total} records) to Kafka → 32 x 200 in ${ms} ms with ${sends} produce calls; all ${total} records in the topic (${got.length - total} extra copies)`);
  }

  if (steps.includes(22)) {
    const t = await topic(22, 3);
    const n = 50000;
    const body = JSON.stringify({ data: Array.from({ length: n }, (_, i) => ({ id: `v${i}`, lat: 3.1 + i / 1e6, lon: 101.6, speed: i % 120, pad: "x".repeat(30) })) });
    let calls = 0;
    const api = (await import("node:http")).createServer((req, res) => {
      calls++;
      res.writeHead(200, { "content-type": "application/json" }).end(body);
    });
    await new Promise((r) => api.listen(0, "127.0.0.1", r));
    const metricsPort = String(freePort());
    const c = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, MODE: "poll", POLL_URL: `http://127.0.0.1:${api.address().port}/cars`, POLL_INTERVAL: "2s", ID_FIELD: "id", RECORDS_PATH: "data", POLL_SLICE_RECORDS: "1000", PUBLISH_TIMEOUT_MS: "1000", METRICS_PORT: metricsPort });
    await c.ready();
    const t0 = Date.now();
    await until("the API polled again after the response was stored", () => calls >= 2, 120000, 250);
    const ms = Date.now() - t0;
    const failed = await metric(metricsPort, 'condense_http_source_polls_total\\{outcome="failed"\\}');
    await c.stop();
    api.close();
    const got = await topicMessages(kafka, t, n, { ms: 120000 });
    const ids = got.map((m) => JSON.parse(m.value.toString()).id);
    assert.equal(new Set(ids).size, n, `22: ${n - new Set(ids).size} record(s) missing`);
    assert.equal(ids.length, n, `22: ${ids.length - n} record(s) stored twice`);
    assert.ok(!(failed > 0), `22: ${failed} failed poll(s)`);
    console.log(`22 ok: a ${body.length}-byte response (${n} records) polled into Kafka in slices of 1000 with PUBLISH_TIMEOUT_MS=1000: every record once, no failed poll, the API polled again ${ms} ms after the first poll`);
  }
}
