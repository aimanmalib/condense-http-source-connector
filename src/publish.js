// Stores a list of records in the broker, or fails as a whole. Broker-neutral: src/publish-nats.js and
// src/publish-kafka.js are the drivers. A driver's `send(records)` resolves only after the broker confirmed every record
// (PubAck / acks=-1); when it fails it says how many records, from the start, are known to be stored, and the retry
// continues from there. Resolving is the one thing that lets a webhook answer 200 or a poll remember its records.

// `stored`: how many records, from the start of the list, are known to be in the broker. With `tooLarge`, `rejected`
// lists the indexes of the records the broker will never take.
export class PublishError extends Error {
  name = "PublishError";
  constructor(message, { stored = 0, tooLarge = false, rejected = [] } = {}) {
    super(message);
    Object.assign(this, { stored, tooLarge, rejected });
  }
}

// Thrown by a driver: `stored` records from the start of the list are in the broker. A too-large refusal carries
// `tooLarge` and `rejected` (indexes in the list the driver was given).
export class SendError extends Error {
  name = "SendError";
  constructor(message, stored = 0, { tooLarge = false, rejected = [] } = {}) {
    super(message);
    Object.assign(this, { stored, tooLarge, rejected });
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
    let last = null;
    let attempts = 0;
    for (let attempt = 0; attempt <= retries; attempt++) {
      if (attempt > 0) await sleep(backoffMs * 2 ** (attempt - 1), signal);
      if (signal?.aborted) break;
      attempts++;
      try {
        const r = await driver.send(records.slice(done), signal);
        metrics?.published(mode, records.length);
        return { duplicates: r.duplicates || 0 };
      } catch (err) {
        if (!(err instanceof SendError)) throw err;
        last = err;
        if (err.tooLarge) {
          // Retrying cannot make a record smaller than the broker's limit.
          const rejected = err.rejected.map((i) => i + done);
          const stored = done + err.stored;
          if (stored) metrics?.published(mode, stored);
          metrics?.publishFailed();
          log?.(`publish refused: record(s) ${rejected.join(", ")} larger than the broker accepts (${stored} of ${records.length} records stored)`);
          throw new PublishError(err.message, { stored, tooLarge: true, rejected });
        }
        done += err.stored;
      }
    }
    metrics?.publishFailed();
    log?.(`publish failed after ${attempts} attempt(s): ${last?.message || "stopping"} (${done} of ${records.length} records stored)`);
    throw new PublishError(last?.message || "stopping", { stored: done });
  };
}
