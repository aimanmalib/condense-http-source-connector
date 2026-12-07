// End-to-end steps 9-15 (see test/e2e.mjs for how to run them). `ctx` carries the clients and helpers of e2e.mjs.
//   9  the same idempotency key with a different body is new records; with the same body, the same records
//   10 senders without the secret cannot take the publishing slots (MAX_IN_FLIGHT) of a signed sender
//   11 a record larger than the stream accepts → 422, not 413 or 503
//   12 SIGTERM while NATS is down → exit 0 within the grace + 2 s (the drain's time limit is a precaution: a hanging
//      drain was not reproduced, and this step also passes without the limit)
//   13 bridge (sink → source → NATS) with the source SIGKILLed mid-traffic: nothing lost, nothing doubled
//   14 Kafka broker down and up: 503 in bounded time, the same requests → 200, every record there, every copy marked
//   15 the broker's answers are dropped (iptables) while it keeps writing: every record answered 200 is in the topic,
//      and every copy of a record carries the same Http-Dedup-Id; copy counts are printed, not bounded. It does not
//      detect the kafkajs idempotence hazard (src/publish-kafka.js): with idempotence on, it passes too.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { webhookDedupId } from "../src/dedup.js";
import { sign } from "../src/sign.js";
import { connector, post, headersOnly, until, sleep, docker, streamMessages, streamCount, topicMessages, kafkaHeader, freePort } from "./e2e-lib.mjs";

const kafkaContainer = process.env.KAFKA_CONTAINER || "kafka-e2e";
const iptables = (...args) => execFileSync("sudo", ["-n", "iptables", ...args], { stdio: ["ignore", "pipe", "pipe"] });

export async function moreSteps(ctx) {
  const { steps, run, jsm, kafka, natsBase, brokers, natsContainer, TOKEN, SECRET, auth, stream, topic, within, rec, ndjson, natsDown } = ctx;
  const json = { "content-type": "application/json" };

  if (steps.includes(9)) {
    const s = await stream(9);
    const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN });
    await c.ready();
    const first = '{"order":1,"amount":10}';
    const other = '{"order":2,"amount":99}';
    const answers = [];
    for (const body of [first, other, first]) answers.push((await post(`${c.url}/`, body, { ...auth, ...json, "idempotency-key": "order-1" })).status);
    await c.stop();
    assert.deepEqual(answers, [200, 200, 200]);
    const msgs = (await streamMessages(jsm, s.name)).map((m) => m.data.toString());
    assert.deepEqual(msgs, [first, other], `9: the stream holds ${JSON.stringify(msgs)}`);
    console.log(`9 ok: key order-1 with body A, then body B, then A again → 200 x 3; the stream holds A and B once each ${within(s)}`);
  }

  if (steps.includes(10)) {
    const s = await stream(10);
    const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, HMAC_SECRET: SECRET, MAX_IN_FLIGHT: "2", MAX_CONNECTIONS: "20" });
    await c.ready();
    // A fresh, well-formed signature that is not the HMAC of anything: it passes the header check, so these senders
    // get to send a body, and they never finish it.
    const forged = `t=${Math.floor(Date.now() / 1000)},v1=${"0".repeat(64)}`;
    const slow = await Promise.all(Array.from({ length: 6 }, () => headersOnly(c.url + "/", { ...json, "x-signature": forged }, 300)));
    assert.ok(slow.every((x) => x.answer === ""), "10: a slow body was answered before it was sent");
    const unsigned = await Promise.all(Array.from({ length: 3 }, () => headersOnly(c.url + "/", json)));
    assert.ok(unsigned.every((x) => x.answer === "HTTP/1.1 401 Unauthorized"), "10: a request without a signature got to send its body");
    const body = rec(10, 1);
    const ok = await post(`${c.url}/`, body, { ...json, "x-signature": sign(SECRET, body, "", Date.now()) });
    [...slow, ...unsigned].forEach((x) => x.socket.destroy());
    assert.equal(ok.status, 200, `10: a signed request answered ${ok.status} while 6 unauthenticated bodies were open (MAX_IN_FLIGHT=2)`);
    assert.equal(await streamCount(jsm, s.name), 1);
    await c.stop();
    console.log("10 ok: 6 senders with a forged signature holding unfinished bodies, 3 without a signature refused 401 before their bodies; a signed request → 200 with MAX_IN_FLIGHT=2");
  }

  if (steps.includes(11)) {
    const s = await stream(11, [], { max_msg_size: 1000 });
    const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN });
    await c.ready();
    const big = await post(`${c.url}/`, JSON.stringify({ pad: "x".repeat(2000) }), { ...auth, ...json });
    const small = await post(`${c.url}/`, rec(11, 1), { ...auth, ...json });
    await c.stop();
    assert.equal(big.status, 422, `11: a record over max_msg_size answered ${big.status}: ${big.body}`);
    assert.equal(small.status, 200);
    assert.equal(await streamCount(jsm, s.name), 1);
    assert.match(c.log(), /publish refused: record\(s\) 0 larger than the broker accepts \(0 of 1 records stored\)/, `11: no refusal logged:\n${c.log()}`);
    assert.doesNotMatch(c.log(), /publish failed after/, "11: the too-large record was retried");
    console.log("11 ok: a 2 KB record on a stream with max_msg_size 1000 → 422, refused before publishing, not retried; a small one → 200");
  }

  if (steps.includes(12)) {
    const s = await stream(12);
    const c = connector({ ...natsBase, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, WEBHOOK_TOKEN: TOKEN, SHUTDOWN_GRACE_MS: "3000" });
    await c.ready();
    await natsDown(c);
    const during = await post(`${c.url}/`, rec(12, 1), { ...auth, ...json });
    const stopped = await c.stop();
    docker("start", natsContainer);
    await until("NATS back", () => jsm.streams.info(s.name).then(() => true, () => false), 60000, 500);
    assert.equal(during.status, 503);
    assert.equal(stopped.code, 0, `12: exit code ${stopped.code}:\n${c.log()}`);
    assert.ok(stopped.ms <= 5000, `12: exit took ${stopped.ms} ms with SHUTDOWN_GRACE_MS=3000`);
    console.log(`12 ok: SIGTERM while NATS was down → exit code 0 after ${stopped.ms} ms (SHUTDOWN_GRACE_MS=3000; the drain's time limit is a precaution, this also passes without it)`);
  }

  if (steps.includes(13)) {
    const sinkDir = process.env.SINK_DIR;
    assert.ok(sinkDir, "13: SINK_DIR is not set");
    const t = await topic(13, 2);
    const s = await stream(13);
    const port = String(freePort());
    const srcEnv = { ...natsBase, PORT: port, STREAM_NAME: s.name, NATS_SUBJECT: s.subject, HMAC_SECRET: SECRET };
    let src = connector(srcEnv);
    await src.ready();
    const sink = spawn(process.execPath, ["index.js"], {
      cwd: sinkDir,
      env: { PATH: process.env.PATH, KAFKA_BROKERS: brokers, INPUT_TOPICS: t, KAFKA_GROUP_ID: `kill-${run}`, START_FROM: "earliest", HTTP_URL: `http://127.0.0.1:${port}/`, HMAC_SECRET: SECRET, HTTP_COMPRESS: "gzip", BATCH_SIZE: "50", RETRIES: "1000", RETRY_BACKOFF_MS: "200" },
      stdio: ["ignore", "ignore", "ignore"],
    });
    const producer = kafka.producer();
    await producer.connect();
    const total = 1000;
    let produced = 0;
    const producing = (async () => {
      while (produced < total) {
        await producer.send({ topic: t, messages: Array.from({ length: 50 }, (_, i) => ({ key: `V${(produced + i) % 7}`, value: rec(13, produced + i) })) });
        produced += 50;
        await sleep(100);
      }
    })();
    await until("200 records before the kill", async () => (await streamCount(jsm, s.name)) >= 200, 60000);
    await src.kill();
    const atKill = await streamCount(jsm, s.name);
    await sleep(3000);
    src = connector(srcEnv);
    await src.ready();
    await producing;
    await producer.disconnect();
    await until(`${total} records`, async () => (await streamCount(jsm, s.name)) >= total, 120000);
    await sleep(3000);
    sink.kill("SIGTERM");
    await src.stop();
    const seqs = (await streamMessages(jsm, s.name)).map((m) => JSON.parse(m.data.toString()).seq);
    const missing = Array.from({ length: total }, (_, i) => i).filter((i) => !seqs.includes(i));
    assert.deepEqual(missing, [], `13: ${missing.length} record(s) lost`);
    assert.equal(seqs.length, total, `13: ${seqs.length - total} record(s) doubled`);
    console.log(`13 ok: source SIGKILLed with ${atKill} records stored, restarted 3 s later; ${total}/${total} records once each ${within(s)}`);
  }

  // Kafka outage steps run last: they stop and start the broker.
  if (steps.includes(14)) {
    const t = await topic(14);
    const c = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, PUBLISH_RETRIES: "1", PUBLISH_TIMEOUT_MS: "3000" });
    await c.ready();
    const reqs = Array.from({ length: 5 }, (_, k) => ({ key: `k14-${k}`, lines: Array.from({ length: 10 }, (_, i) => rec(14, k * 100 + i)) }));
    const send = (r) => post(`${c.url}/`, ndjson(r.lines), { ...auth, "content-type": "application/x-ndjson", "idempotency-key": r.key });
    assert.equal((await send(reqs[0])).status, 200);
    docker("stop", "-t", "5", kafkaContainer);
    const down = await Promise.all(reqs.map(send));
    down.forEach((a, i) => assert.equal(a.status, 503, `14: request ${i} answered ${a.status} while Kafka was down`));
    const worst = Math.round(Math.max(...down.map((a) => a.ms)));
    // /readyz turns 503 when a send has actually failed, which can be after the requests' own deadlines answered them.
    const toDown = await until("/readyz 503 after a failed send", async () => (await fetch(`${c.url}/readyz`).then((r) => r.status, () => 0)) === 503, 20000, 250);
    // (PUBLISH_RETRIES + 1) x PUBLISH_TIMEOUT_MS + PUBLISH_BACKOFF_MS = 2 x 3000 + 500 ms, plus scheduling slack.
    assert.ok(worst < 7500, `14: a request waited ${worst} ms`);
    docker("start", kafkaContainer);
    const started = Date.now();
    await until("Kafka back (/readyz)", async () => (await fetch(`${c.url}/readyz`).then((r) => r.status, () => 0)) === 200, 120000, 1000);
    const back = Date.now() - started;
    let again = [];
    await until("the same requests → 200", async () => {
      again = await Promise.all(reqs.map(send));
      return again.every((a) => a.status === 200);
    }, 60000, 2000);
    await c.stop();
    const expected = reqs.flatMap((r) => r.lines.map((line, i) => webhookDedupId(r.key, i, Buffer.from(line))));
    const got = await topicMessages(kafka, t, expected.length);
    const ids = got.map((m) => kafkaHeader(m, "Http-Dedup-Id"));
    const missing = expected.filter((id) => !ids.includes(id));
    assert.deepEqual(missing, [], `14: ${missing.length} record(s) answered 200 are not in the topic`);
    assert.ok(ids.every((id) => expected.includes(id)), "14: a copy without the expected Http-Dedup-Id");
    console.log(`14 ok: Kafka stopped → 5/5 requests 503 (slowest ${worst} ms); /readyz 200 again ${back} ms after start; the same requests → 200; all ${expected.length} records in the topic, ${got.length - expected.length} extra copies, every copy marked with its Http-Dedup-Id; /readyz turned 503 ${toDown} ms after the 503 answers`);
  }

  if (steps.includes(15)) {
    if (process.env.E2E_IPTABLES !== "1") {
      console.log("15 skipped: needs E2E_IPTABLES=1 and passwordless sudo iptables");
      return;
    }
    const t = await topic(15);
    const c = connector({ KAFKA_BROKERS: brokers, OUTPUT_TOPIC: t, WEBHOOK_TOKEN: TOKEN, PUBLISH_RETRIES: "0", PUBLISH_TIMEOUT_MS: "2000" });
    await c.ready();
    const one = (name) => post(`${c.url}/`, `{"step":15,"name":"${name}"}`, { ...auth, ...json, "idempotency-key": `k15-${name}` });
    const answers = { r1: (await one("r1")).status };
    // Broker answers are dropped: the broker receives and writes the batch, the connector never hears back.
    const rule = ["INPUT", "-p", "tcp", "--sport", "9092", "-j", "DROP"];
    iptables("-I", ...rule);
    try {
      answers.r2 = (await one("r2")).status;
      await sleep(12000); // the connection stays broken for a while; kafkajs's own retries are off
    } finally {
      iptables("-D", ...rule);
    }
    await sleep(2000);
    // Until the connection recovers, sends fail (503). Each try sends a new one-record request.
    let n = 0;
    await until("a send answered 200 after the answers came back", async () => (answers[`r3-${++n}`] = (await one(`r3-${n}`)).status) === 200, 90000, 1000);
    answers.r4 = (await one("r4")).status;
    await c.stop();
    assert.equal(answers.r1, 200);
    assert.equal(answers.r2, 503, "15: the send whose answer was lost was not answered 503");
    const accepted = Object.entries(answers).filter(([, st]) => st === 200).map(([n]) => n);
    const got = await topicMessages(kafka, t, accepted.length, { quietMs: 3000 });
    const names = got.map((m) => JSON.parse(m.value.toString()).name);
    const lost = accepted.filter((n) => !names.includes(n));
    assert.deepEqual(lost, [], `15: answered 200 but not in the topic: ${lost.join(", ")} (topic holds ${names.join(", ")})`);
    assert.ok(accepted.length >= 3, "15: fewer than three requests were answered 200");
    // A request answered 503 may have been stored, and a retry may add copies: every copy is marked the same way.
    const copies = Object.fromEntries(Object.keys(answers).map((n) => [n, names.filter((x) => x === n).length]));
    for (const m of got) {
      const name = JSON.parse(m.value.toString()).name;
      assert.equal(kafkaHeader(m, "Http-Dedup-Id"), webhookDedupId(`k15-${name}`, 0, Buffer.from(`{"step":15,"name":"${name}"}`)), `15: a copy of ${name} without its Http-Dedup-Id`);
    }
    console.log(`15 ok: answers ${JSON.stringify(answers)}; copies in the topic ${JSON.stringify(copies)}: every record answered 200 is there, every copy carries its record's Http-Dedup-Id (this step does not detect the idempotence hazard)`);
  }
}
