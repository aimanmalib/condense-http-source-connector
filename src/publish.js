// Stores a list of records in the broker, or fails as a whole. Broker-neutral: src/publish-nats.js and
// src/publish-kafka.js are the drivers. A driver's `send(records)` resolves only after the broker confirmed every record
// (PubAck / acks=-1); when it fails it says how many records, from the start, are known to be stored, and the retry
// continues from there. Resolving is the one thing that lets a webhook answer 200 or a poll remember its records.

export class PublishError extends Error {
  name = "PublishError";
}

// Thrown by a driver: `stored` records from the start of the list are in the broker.
export class SendError extends Error {
  name = "SendError";
  constructor(message, stored = 0) {
    super(message);
    this.stored = stored;
  }
}

// A record as the drivers take it. `headers` = [name, value] pairs; `dedupId` = Nats-Msg-Id / Http-Dedup-Id or null.
export function record(value, { key = null, headers = [], dedupId = null } = {}) {
  return { value, key, headers: dedupId ? [...headers, ["Http-Dedup-Id", dedupId]] : headers, dedupId };
}

const abortable = (ms, signal) =>
  new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const onAbort = () => (clearTimeout(timer), resolve());
    const timer = setTimeout(() => (signal?.removeEventListener("abort", onAbort), resolve()), ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });

// `retries` more tries after the first, waiting backoffMs, 2 x backoffMs, ... between them. `signal` (shutdown) stops
// the retries. Resolves to {duplicates} (records the broker already had: NATS dedup), or throws PublishError.
export function publisher(driver, { retries, backoffMs }, { metrics, log, sleep = abortable } = {}) {
  return async function publish(records, mode, signal) {
    let done = 0;
    let duplicates = 0;
    let last = null;
    let attempts = 0;
    for (let attempt = 0; attempt <= retries; attempt++) {
      if (attempt > 0) {
        await sleep(backoffMs * 2 ** (attempt - 1), signal);
      }
      if (signal?.aborted) break;
      attempts++;
      try {
        const r = await driver.send(records.slice(done), signal);
        duplicates += r.duplicates || 0;
        metrics?.published(mode, records.length);
        return { duplicates };
      } catch (err) {
        if (!(err instanceof SendError)) throw err;
        done += err.stored;
        last = err;
        // Retrying cannot make a record smaller than the broker's limit.
        if (err.tooLarge) break;
      }
    }
    metrics?.publishFailed();
    log?.(`publish failed${last?.tooLarge ? " (a record is larger than the broker accepts)" : ""} after ${attempts} attempt(s): ${last?.message || "stopping"} (${done} of ${records.length} records stored)`);
    throw Object.assign(new PublishError(last?.message || "stopping"), { tooLarge: Boolean(last?.tooLarge) });
  };
}
