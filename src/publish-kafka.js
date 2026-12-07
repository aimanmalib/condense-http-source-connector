// Apache Kafka as the output: acks=-1 (every in-sync replica), one `send` per request with all its records, and its
// answer waited for. The producer is NOT idempotent: kafkajs keeps the idempotent producer's sequence numbers in the
// client and moves them back after any error, including a timeout after which the broker had already written the batch;
// the next batch on that partition can then be acknowledged as a duplicate and never stored (a 200 for a lost record).
// Without idempotence a retry can store a copy instead; every record carries the Http-* headers (Http-Dedup-Id when
// there is one) so a consumer can drop such copies.
import { SendError } from "./publish.js";
import { untilReady } from "./startup.js";

// Kafka errors that waiting will not fix: they need a person (credentials, ACLs). kafkajs reports protocol errors with a
// `type` (e.g. TOPIC_AUTHORIZATION_FAILED) and SASL failures by error name (KafkaJSSASLAuthenticationError).
const PERMANENT = /AUTHORIZATION_FAILED|SASL_AUTHENTICATION_FAILED|UNSUPPORTED_SASL_MECHANISM/;
export const permanentKafkaError = (err) => PERMANENT.test(err?.type || "") || /SASLAuthentication/.test(err?.name || "");
const TOO_LARGE = /MESSAGE_TOO_LARGE|RECORD_LIST_TOO_LARGE/;

const sendError = (err) => {
  const why = err?.type || err?.message || String(err);
  return Object.assign(new SendError(`Kafka: ${why}`, 0), { tooLarge: TOO_LARGE.test(why) });
};

// One send at a time, in arrival order. A caller waits at most `timeoutMs` for the sends before its own, and its own
// send then has `timeoutMs` from the moment it starts. A send whose caller was already answered (it waited too long, or
// the connector is stopping) is skipped, never sent late. When a caller stops waiting for a running send, the next send
// still starts only after that one settled. `produce(records)` does the actual send; `onFail()` is called when a send
// that started fails or times out (not when it was too large, or never started).
export function sendQueue(produce, timeoutMs, onFail = () => {}) {
  let tail = Promise.resolve();
  return function send(records, signal) {
    return new Promise((resolve, reject) => {
      let state = "queued"; // queued | running | answered
      let timer;
      const finish = (fn, value) => {
        if (state === "answered") return;
        state = "answered";
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        fn(value);
      };
      const onAbort = () => state === "queued" && finish(reject, new SendError("stopping before the send started", 0));
      signal?.addEventListener("abort", onAbort, { once: true });
      if (signal?.aborted) onAbort();
      timer = setTimeout(() => state === "queued" && finish(reject, new SendError(`waited PUBLISH_TIMEOUT_MS (${timeoutMs} ms) for earlier sends`, 0)), timeoutMs);
      tail = tail.then(async () => {
        if (state !== "queued") return;
        state = "running";
        clearTimeout(timer);
        timer = setTimeout(() => {
          if (state === "running") onFail();
          finish(reject, new SendError(`Kafka: no answer within PUBLISH_TIMEOUT_MS (${timeoutMs} ms)`, 0));
        }, timeoutMs);
        try {
          await produce(records);
          finish(resolve, { duplicates: 0 });
        } catch (err) {
          const e = sendError(err);
          if (!e.tooLarge && state === "running") onFail();
          finish(reject, e);
        }
      });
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
  // Not idempotent (see the top of this file). One request in flight per broker connection keeps kafkajs's own retries
  // from reordering a partition. The topic must exist: a typo in OUTPUT_TOPIC must not create a new topic on brokers
  // that allow auto-creation. The default partitioner is the Java client's (murmur2), so a key lands on the partition
  // other clients expect. kafkajs's internal retries are few and short: PUBLISH_RETRIES and PUBLISH_TIMEOUT_MS decide.
  const producer = client.producer({
    idempotent: false,
    maxInFlightRequests: 1,
    allowAutoTopicCreation: false,
    createPartitioner: Partitioners.DefaultPartitioner,
    retry: { retries: 2, initialRetryTime: 100, maxRetryTime: 1000 },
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
  // kafkajs reports no lost broker connection while nothing is sent: /readyz turns 503 only after a send failed or
  // timed out. While
  // down, the topic's metadata is asked for every 5 s; an answer means the brokers are back, and /readyz is 200 again.
  const probe = setInterval(() => {
    if (!up) admin.fetchTopicMetadata({ topics: [kafka.topic] }).then(() => setUp(true), () => undefined);
  }, 5000);
  probe.unref();
  log(`publishing to Kafka topic ${kafka.topic} at ${kafka.brokers.join(", ")}`);

  const send = sendQueue(
    async (records) => {
      await producer.send({ topic: kafka.topic, acks: -1, timeout: publish.timeoutMs, messages: records.map(kafkaMessage) });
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
