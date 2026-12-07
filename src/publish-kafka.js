// Apache Kafka as the output, acks=-1. Each request sends its own records in consecutive chunks of at most
// KAFKA_BATCH_BYTES estimated bytes, in order; requests run side by side. PUBLISH_TIMEOUT_MS bounds one attempt of a
// whole request; at the deadline the caller learns which prefix is stored and the retry goes on from there.
// Not idempotent, as a precaution: kafkajs 2.2.4 (src/producer/sendMessages.js, EOS manager) moves an idempotent
// producer's sequence numbers back after any error, also a timeout after which the broker may have written the batch,
// so a later batch could be acked as a duplicate and lost. NOT reproduced against Kafka 3.9.1. kafkajs's own retries are
// off. The cost is copies: a chunk that failed or timed out may be stored (whole, or on some partitions) and is sent
// again by a retry; every copy carries the same Http-* headers (Http-Dedup-Id when there is one).
import { SendError } from "./publish.js";
import { untilReady } from "./startup.js";

// Kafka errors that waiting will not fix: they need a person (credentials, ACLs). kafkajs reports protocol errors with a
// `type` (e.g. TOPIC_AUTHORIZATION_FAILED) and SASL failures by error name (KafkaJSSASLAuthenticationError).
const PERMANENT = /AUTHORIZATION_FAILED|SASL_AUTHENTICATION_FAILED|UNSUPPORTED_SASL_MECHANISM/;
export const permanentKafkaError = (err) => PERMANENT.test(err?.type || "") || /SASLAuthentication/.test(err?.name || "");
// What Kafka 3.9.1 answers (measured in the sandbox) for one record over message.max.bytes and for a batch over it:
// both KafkaJSProtocolError type MESSAGE_TOO_LARGE (code 10), not retriable.
const TOO_LARGE = /MESSAGE_TOO_LARGE/;

// Estimated bytes of one record in a Kafka record batch: value, key, header names and values, plus per-record
// overhead. Measured with kafkajs's encoder (a unit test checks it): a record adds 8 to 10 bytes over its content without
// headers and about 2.3 more per header, a batch about 61; the estimate takes 16 + 4 per header and 100 per chunk.
export const RECORD_OVERHEAD = 16;
export const HEADER_OVERHEAD = 4;
export const CHUNK_OVERHEAD = 100;
export function estimateBytes(r) {
  let n = r.value.length + (r.key === null ? 0 : Buffer.byteLength(r.key)) + RECORD_OVERHEAD;
  for (const [name, value] of r.headers) n += Buffer.byteLength(name) + Buffer.byteLength(value) + HEADER_OVERHEAD;
  return n;
}

// Consecutive [start, end) ranges of `records`, each at most `maxBytes` estimated (a record larger than that alone).
export function chunks(records, maxBytes) {
  const out = [];
  let start = 0;
  let size = CHUNK_OVERHEAD;
  records.forEach((r, i) => {
    const n = estimateBytes(r);
    if (i > start && size + n > maxBytes) {
      out.push([start, i]);
      start = i;
      size = CHUNK_OVERHEAD;
    }
    size += n;
  });
  if (start < records.length) out.push([start, records.length]);
  return out;
}

const TIMEOUT = Symbol("timeout");
const STOPPED = Symbol("stopped");

// The driver's send for one request. `produce(records, ackTimeoutMs)` sends one chunk; the ack timeout is the time left
// to the request's deadline, less 500 ms so the broker's own reason arrives first.
// A chunk of several records refused as too large means the broker's limit is below the batch size in use: the size
// is halved (never below the largest record of that chunk) for this and every later request, logged with the new value,
// and the rest of the request is cut again. Kafka appends per partition, so such a refused chunk may already be stored
// on some partitions; its records are sent again (copies inside a plain 200). A chunk of one record refused as too large
// is the request's too-large record: 422 with its index; the chunks before it are stored, and records that shared its
// last refused chunk may be stored too. `onFail` / `onOk` report a chunk that failed or timed out / was stored (/readyz).
// `signal` (shutdown) stops the request between chunks and during one.
export function kafkaSender(produce, { timeoutMs, batchBytes, log = () => {}, onFail = () => {}, onOk = () => {} }) {
  let limit = batchBytes;
  return async function send(records, signal) {
    const deadline = Date.now() + timeoutMs;
    let todo = chunks(records, limit);
    let stored = 0;
    while (todo.length) {
      const [a, b] = todo.shift();
      if (signal?.aborted) throw new SendError("stopping", stored);
      const left = deadline - Date.now();
      if (left <= 0) throw new SendError(`Kafka: PUBLISH_TIMEOUT_MS (${timeoutMs} ms) reached with ${stored} of ${records.length} records stored`, stored);
      let timer;
      let onAbort;
      try {
        const late = new Promise((resolve) => (timer = setTimeout(() => resolve(TIMEOUT), left)));
        const stop = new Promise((resolve) => signal?.addEventListener("abort", (onAbort = () => resolve(STOPPED)), { once: true }));
        const sending = produce(records.slice(a, b), Math.max(100, left - 500));
        sending.catch(() => undefined); // a chunk answered after the deadline or shutdown changes nothing
        // A chunk still running at the deadline may yet be stored; the retry sends it again (a marked copy).
        const outcome = await Promise.race([sending, late, stop]);
        if (outcome === STOPPED) throw new SendError("stopping", stored);
        if (outcome === TIMEOUT) {
          onFail();
          throw new SendError(`Kafka: no answer within PUBLISH_TIMEOUT_MS (${timeoutMs} ms); ${stored} of ${records.length} records stored`, stored);
        }
      } catch (err) {
        if (err instanceof SendError) throw err;
        const why = err?.type || err?.message || String(err);
        if (!TOO_LARGE.test(why)) {
          onFail();
          throw new SendError(`Kafka: ${why}`, stored);
        }
        if (b - a === 1) throw new SendError(`Kafka: record ${a} larger than the broker accepts (MESSAGE_TOO_LARGE)`, stored, { tooLarge: true, rejected: [a] });
        const part = records.slice(a, b);
        const lowered = Math.max(Math.floor((CHUNK_OVERHEAD + part.reduce((t, r) => t + estimateBytes(r), 0)) / 2), CHUNK_OVERHEAD + Math.max(...part.map(estimateBytes)));
        if (lowered < limit) {
          limit = lowered;
          log(`Kafka refused a ${b - a}-record batch as too large: the broker's limit (message.max.bytes) is below KAFKA_BATCH_BYTES (${batchBytes}); sending batches of at most ${limit} estimated bytes from now on`);
        }
        todo = chunks(records.slice(a), limit).map(([x, y]) => [x + a, y + a]);
        continue;
      } finally {
        clearTimeout(timer);
        if (onAbort) signal.removeEventListener("abort", onAbort);
      }
      stored = b;
      onOk();
    }
    return { duplicates: 0 };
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
  // Not idempotent and no kafkajs retries (see the top of this file). The topic must exist: a typo in OUTPUT_TOPIC must not create a new topic on brokers that allow auto-creation. The
  // default partitioner is the Java client's (murmur2), so a key lands on the partition other clients expect.
  const producer = client.producer({
    idempotent: false,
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
  // kafkajs reports no lost broker connection while nothing is sent: /readyz turns 503 after a chunk send failed or ran
  // past its request's deadline, and 200 after the next chunk stored. While down, the topic's metadata is also asked for
  // every 5 s; an answer means the brokers are back.
  const probe = setInterval(() => {
    if (!up) admin.fetchTopicMetadata({ topics: [kafka.topic] }).then(() => setUp(true), () => undefined);
  }, 5000);
  probe.unref();
  log(`publishing to Kafka topic ${kafka.topic} at ${kafka.brokers.join(", ")}`);

  const send = kafkaSender(
    async (records, ackTimeoutMs) => {
      metrics.kafkaSends++;
      // The broker's own ack timeout is shorter than the time left, so its reason arrives first.
      await producer.send({ topic: kafka.topic, acks: -1, timeout: ackTimeoutMs, messages: records.map(kafkaMessage) });
    },
    { timeoutMs: publish.timeoutMs, batchBytes: kafka.batchBytes, log, onFail: () => setUp(false), onOk: () => setUp(true) },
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
