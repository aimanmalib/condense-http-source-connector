// Ids that let a broker (NATS: Nats-Msg-Id) or a consumer (Kafka: Http-Dedup-Id) recognise a copy of a record that
// at-least-once delivery sent twice, and the bounded memory polling uses to publish only records that changed.
import { createHash } from "node:crypto";

// Webhook: the sender's idempotency key, the record's place in the request and its bytes. A retry of the same request
// (same key, same body: what the sink sends) produces the same ids, so the copies the first attempt already stored are
// recognised; a different body under a reused key is new records, never dropped as duplicates.
export const webhookDedupId = (key, index, bytes) => createHash("sha256").update(`${key}\n${index}\n`).update(bytes).digest("hex").slice(0, 32);

// Poll: the record's id and its exact content. The same content for the same id is the same record; a change is new.
// With POLL_EMIT=all every poll is stored: `poll` (the poll's time and the record's place in the response) makes the id
// differ between polls, while a held batch keeps it, so retries of that batch still collapse.
export const pollDedupId = (id, text, poll = null) =>
  createHash("sha256").update(poll ? `${id}\n${poll.at}\n${poll.index}\n${text}` : `${id}\n${text}`).digest("hex").slice(0, 32);

// Last published content (as its dedup id) per record id. At most `max` ids; the one updated longest ago goes first.
export class Memory {
  #map = new Map();

  constructor(max) {
    this.max = max;
  }

  get size() {
    return this.#map.size;
  }

  get(id) {
    return this.#map.get(id);
  }

  set(id, dedupId) {
    this.#map.delete(id); // re-inserted at the end: a Map iterates in insertion order
    this.#map.set(id, dedupId);
    if (this.#map.size > this.max) this.#map.delete(this.#map.keys().next().value);
  }
}
