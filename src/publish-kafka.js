// Apache Kafka as the output: an idempotent producer with acks=-1 (every in-sync replica), one `send` per request with
// all its records, and its answer waited for. Kafka has no broker-side dedup across sends, so every record carries the
// Http-* headers (Http-Dedup-Id among them when there is one) and a consumer can drop the copies a retry made.
import { SendError } from "./publish.js";
import { untilReady } from "./startup.js";

// Kafka errors that waiting will not fix: they need a person (credentials, ACLs). kafkajs reports protocol errors with a
// `type` (e.g. TOPIC_AUTHORIZATION_FAILED) and SASL failures by error name (KafkaJSSASLAuthenticationError).
const PERMANENT = /AUTHORIZATION_FAILED|SASL_AUTHENTICATION_FAILED|UNSUPPORTED_SASL_MECHANISM/;
export const permanentKafkaError = (err) => PERMANENT.test(err?.type || "") || /SASLAuthentication/.test(err?.name || "");
const TOO_LARGE = /MESSAGE_TOO_LARGE|RECORD_LIST_TOO_LARGE/;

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
  // The idempotent producer keeps sequence numbers per partition, so a send that kafkajs retries internally is not
  // written twice. Its internal retries are few and short: the connector's own PUBLISH_RETRIES and PUBLISH_TIMEOUT_MS
  // decide how long a request waits.
  // The topic must exist: a typo in OUTPUT_TOPIC must not create a new topic on brokers that allow auto-creation.
  // The default partitioner is the Java client's (murmur2), so a key lands on the partition other clients expect.
  const producer = client.producer({
    idempotent: true,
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
  producer.on(producer.events.DISCONNECT, () => setUp(false));
  // kafkajs reconnects only when there is something to send, so /readyz would stay 503 after an outage until a request
  // got through, and a load balancer that waits for /readyz would never send one. While down, the topic's metadata is
  // asked for every 5 s; an answer means the brokers are back.
  const probe = setInterval(() => {
    if (!up) admin.fetchTopicMetadata({ topics: [kafka.topic] }).then(() => setUp(true), () => undefined);
  }, 5000);
  probe.unref();
  log(`publishing to Kafka topic ${kafka.topic} at ${kafka.brokers.join(", ")}`);

  // One send at a time: concurrent sends on one idempotent producer can reach a partition out of sequence. The next send
  // starts when the previous one settled, even when its caller stopped waiting for it (PUBLISH_TIMEOUT_MS).
  let queue = Promise.resolve();
  function send(records) {
    const sending = queue.then(() => producer.send({ topic: kafka.topic, acks: -1, timeout: publish.timeoutMs, messages: records.map(kafkaMessage) }));
    queue = sending.catch(() => undefined);
    let timer;
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`no answer within PUBLISH_TIMEOUT_MS (${publish.timeoutMs} ms)`)), publish.timeoutMs);
    });
    return Promise.race([sending, timeout]).then(
      () => {
        clearTimeout(timer);
        setUp(true);
        return { duplicates: 0 };
      },
      (err) => {
        clearTimeout(timer);
        const why = err.type || err.message;
        const tooLarge = TOO_LARGE.test(why);
        if (!tooLarge) setUp(false);
        throw Object.assign(new SendError(`Kafka: ${why}`, 0), { tooLarge });
      },
    );
  }

  async function close() {
    clearInterval(probe);
    await Promise.all([producer.disconnect(), admin.disconnect()]).catch(() => undefined);
  }

  return { send, isUp: () => up, close };
}
