// Apache Kafka as the output: acks=-1 (every in-sync replica), records sent in batches whose answer is waited for.
// The producer is NOT idempotent. Reading kafkajs 2.2.4 (src/producer/sendMessages.js and the EOS manager) shows the
// idempotent producer moving its per-partition sequence numbers forward before a produce and back on any error, also
// after a timeout where the broker may already have written the batch; the next batch could then be acknowledged as a
// duplicate and never stored (a 200 for a lost record). That was NOT reproduced against Kafka 3.9.1 (e2e step 15 and
// mutation f stay green with idempotence on); turning it off is a precaution whose cost is copies: a retried send can
// store a record again. kafkajs's own retries are off (the connector's PUBLISH_RETRIES is the only retry), so a request
// answered 503 can leave at most PUBLISH_RETRIES + 1 copies of a record; every record carries the Http-* headers
// (Http-Dedup-Id when there is one) so a consumer can drop them.
import { SendError } from "./publish.js";
import { untilReady } from "./startup.js";

// Kafka errors that waiting will not fix: they need a person (credentials, ACLs). kafkajs reports protocol errors with a
// `type` (e.g. TOPIC_AUTHORIZATION_FAILED) and SASL failures by error name (KafkaJSSASLAuthenticationError).
const PERMANENT = /AUTHORIZATION_FAILED|SASL_AUTHENTICATION_FAILED|UNSUPPORTED_SASL_MECHANISM/;
export const permanentKafkaError = (err) => PERMANENT.test(err?.type || "") || /SASLAuthentication/.test(err?.name || "");
// What Kafka 3.9.1 answers (measured in the sandbox) for one record over message.max.bytes and for a batch over it:
// both KafkaJSProtocolError type MESSAGE_TOO_LARGE (code 10), not retriable.
const TOO_LARGE = /MESSAGE_TOO_LARGE/;

const sendError = (err) => {
  const why = err?.type || err?.message || String(err);
  return Object.assign(new SendError(`Kafka: ${why}`, 0), { tooLarge: TOO_LARGE.test(why) });
};

// Sends records for many callers (requests) through one `produce(records)` at a time, with group commit: requests that
// arrive while a send is in flight are merged into ONE next send, all their records in arrival order, and each request
// is answered when that send is. A send the broker refuses as too large is split in halves until the refused record is
// alone; the others are stored, and only the request holding that record is answered "too large" (with its index in
// that request). Each request has `timeoutMs` from when it is queued for its answer; a request answered before its
// send started (timeout, or `signal` aborted at shutdown) is left out of it, never sent late. Only a send that failed
// calls `onFail()` (for /readyz); a slow send that succeeds does not.
export function sendQueue(produce, timeoutMs, onFail = () => {}) {
  const waiting = [];
  let running = false;

  const answer = (c, fn, value) => {
    if (c.state === "answered") return;
    c.state = "answered";
    clearTimeout(c.timer);
    c.signal?.removeEventListener("abort", c.onAbort);
    fn(value);
  };

  // Delivers items ({record, caller, index}); fills acc.bad (refused as too large) and acc.failed (any other failure).
  async function deliver(items, acc) {
    if (acc.error) {
      items.forEach((i) => acc.failed.add(i));
      return;
    }
    try {
      await produce(items.map((i) => i.record));
    } catch (err) {
      const e = sendError(err);
      if (!e.tooLarge) {
        acc.error = e;
        onFail();
        items.forEach((i) => acc.failed.add(i));
      } else if (items.length === 1) acc.bad.add(items[0]);
      else {
        const half = items.length >> 1;
        await deliver(items.slice(0, half), acc);
        await deliver(items.slice(half), acc);
      }
    }
  }

  async function run() {
    if (running) return;
    const group = waiting.splice(0).filter((c) => c.state === "queued");
    if (!group.length) return;
    running = true;
    group.forEach((c) => (c.state = "running"));
    const items = group.flatMap((caller) => caller.records.map((record, index) => ({ record, caller, index })));
    const acc = { bad: new Set(), failed: new Set(), error: null };
    await deliver(items, acc);
    for (const c of group) {
      const mine = items.filter((i) => i.caller === c);
      if (mine.some((i) => acc.failed.has(i))) answer(c, c.reject, new SendError(acc.error.message, 0));
      else if (mine.some((i) => acc.bad.has(i))) {
        const rejected = mine.filter((i) => acc.bad.has(i)).map((i) => i.index);
        answer(c, c.reject, new SendError(`Kafka: record(s) ${rejected.join(", ")} larger than the broker accepts (MESSAGE_TOO_LARGE)`, 0, { tooLarge: true, rejected, storedAll: true }));
      } else answer(c, c.resolve, { duplicates: 0 });
    }
    running = false;
    run();
  }

  return function send(records, signal) {
    return new Promise((resolve, reject) => {
      const c = { records, resolve, reject, signal, state: "queued" };
      c.onAbort = () => c.state === "queued" && answer(c, reject, new SendError("stopping before the send started", 0));
      c.timer = setTimeout(() => answer(c, reject, new SendError(`Kafka: no answer within PUBLISH_TIMEOUT_MS (${timeoutMs} ms)`, 0)), timeoutMs);
      signal?.addEventListener("abort", c.onAbort, { once: true });
      if (signal?.aborted) return c.onAbort();
      waiting.push(c);
      run();
    });
  };
}

// kafkajs header values are strings or Buffers; several values of one name become an array.
export function kafkaMessage(r) {
  const headers = {};
  for (const [name, value] of r.headers) {
    if (name in headers) headers[name] = [].concat(headers[name], value);
    else headers[name] = value;
  }
  return { key: r.key, value: r.value, headers };
}

export async function kafkaDriver({ cfg, log, metrics, signal }) {
  const { Kafka, logLevel, Partitioners } = await import("kafkajs");
  const { kafka, publish } = cfg;
  const client = new Kafka({
    clientId: kafka.clientId,
    brokers: kafka.brokers,
    ssl: kafka.ssl,
    sasl: kafka.username ? { mechanism: kafka.saslMechanism, username: kafka.username, password: kafka.password } : undefined,
    connectionTimeout: 5000,
    requestTimeout: publish.timeoutMs,
    logLevel: logLevel.ERROR,
  });
  // Not idempotent and no kafkajs retries (see the top of this file). One request in flight per broker connection. The
  // topic must exist: a typo in OUTPUT_TOPIC must not create a new topic on brokers that allow auto-creation. The
  // default partitioner is the Java client's (murmur2), so a key lands on the partition other clients expect.
  const producer = client.producer({
    idempotent: false,
    maxInFlightRequests: 1,
    allowAutoTopicCreation: false,
    createPartitioner: Partitioners.DefaultPartitioner,
    retry: { retries: 0 },
  });
  const ready = { startupTimeoutMs: cfg.startupTimeoutMs, signal, log, hint: "fix KAFKA_USERNAME, KAFKA_PASSWORD, KAFKA_SASL_MECHANISM or the ACLs", isPermanent: permanentKafkaError };

  await untilReady(`Kafka at ${kafka.brokers.join(", ")}`, () => producer.connect(), ready);
  const admin = client.admin();
  await untilReady("Kafka (admin)", () => admin.connect(), ready);
  // fetchTopicMetadata (not listTopics, which hides topics this user may not see): a missing topic is
  // UNKNOWN_TOPIC_OR_PARTITION and is waited for; a forbidden one is TOPIC_AUTHORIZATION_FAILED and stops at once.
  try {
    await untilReady(`topic ${kafka.topic}`, () => admin.fetchTopicMetadata({ topics: [kafka.topic] }), ready);
  } catch (err) {
    await Promise.all([admin.disconnect(), producer.disconnect()]).catch(() => undefined);
    throw err;
  }
  let up = true;
  metrics.up = true;
  const setUp = (v) => (up = metrics.up = v);
  // kafkajs reports no lost broker connection while nothing is sent: /readyz turns 503 only after a send failed (a
  // slow send that succeeds does not count). While down, the topic's metadata is asked for every 5 s; an answer means
  // the brokers are back, and /readyz is 200 again.
  const probe = setInterval(() => {
    if (!up) admin.fetchTopicMetadata({ topics: [kafka.topic] }).then(() => setUp(true), () => undefined);
  }, 5000);
  probe.unref();
  log(`publishing to Kafka topic ${kafka.topic} at ${kafka.brokers.join(", ")}`);

  const send = sendQueue(
    async (records) => {
      metrics.kafkaSends++;
      // The broker's own ack timeout is shorter than the client's request timeout, so its reason arrives first.
      await producer.send({ topic: kafka.topic, acks: -1, timeout: publish.timeoutMs - 500, messages: records.map(kafkaMessage) });
      setUp(true);
    },
    publish.timeoutMs,
    () => setUp(false),
  );

  async function close(ms) {
    clearInterval(probe);
    let timer;
    const late = new Promise((resolve) => (timer = setTimeout(resolve, ms)));
    await Promise.race([Promise.all([producer.disconnect(), admin.disconnect()]).catch(() => undefined), late]);
    clearTimeout(timer);
  }

  return { send, isUp: () => up, close };
}
