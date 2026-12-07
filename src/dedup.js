// Ids that let a broker (NATS: Nats-Msg-Id) or a consumer (Kafka: Http-Dedup-Id) recognise a copy of a record that
// at-least-once delivery sent twice, and the bounded memory polling uses to publish only records that changed.
import { sha256hex } from "./records.js";

// Webhook: the sender's idempotency key and the record's place in the request. A retry of the same request (same key,
// same body) produces the same ids, so the copies the first attempt already stored are recognised.
export const webhookDedupId = (key, index) => `${sha256hex(key).slice(0, 32)}-${index}`;

// Poll: the record's id and its exact content. The same content for the same id is the same record; a change is new.
export const pollDedupId = (id, text) => sha256hex(`${id}\n${text}`).slice(0, 32);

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
