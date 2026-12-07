# Changelog

## 0.1.0

First release.

- `MODE=webhook`: `POST` records to one path; answered `200 {"accepted":n}` only after the broker stored all n, else
  `503` with `Retry-After: 5`, or `422` for a record larger than the broker accepts. Bearer token (`WEBHOOK_TOKEN`), the
  HMAC signature of `condense-http-sink-connector` (`HMAC_SECRET`, checked over the bytes on the wire), or both; the
  token and the signature header are checked before the body is read. No authentication only with
  `ALLOW_UNAUTHENTICATED=true`.
- Body formats: ndjson, JSON array (each element stored as its exact text), or the whole body as one record (binary too);
  gzip with the inflated size limited while inflating. Limits for body size, records per request (enforced while
  splitting), requests publishing at once (`MAX_IN_FLIGHT`), bodies being read (`MAX_READING`), and header and body
  arrival time; an optional connection cap (`MAX_CONNECTIONS`, off by default).
- `MODE=poll`: calls an HTTP API on an interval, with headers or OAuth 2.0 client credentials, `ETag`, a dot path to the
  records, and publishing only records whose content changed per `ID_FIELD` (or every record of every poll), in slices
  of `POLL_SLICE_RECORDS`. Backs off on failures and honours `Retry-After`. What the broker did not take is held in
  memory and published before the next call; a record the broker will never take is dropped and counted.
- Output to NATS JetStream (waits for each PubAck, `Nats-Expected-Stream`, `Nats-Msg-Id` for deduplication, optional
  subject per record key, record sizes checked before anything is published; the stream is checked, never created) or
  Kafka (`acks=-1`, not idempotent, no kafkajs retries; each request's records sent in consecutive chunks of at most
  the batch size in estimated bytes, requests side by side; the batch size starts at `KAFKA_BATCH_BYTES` and is lowered,
  and kept lower, when the broker refuses a chunk as too large; record key from `KEY_FIELD`, `Http-Dedup-Id` header).
  `TARGET_BROKER` chooses when both brokers' settings are present. `PUBLISH_TIMEOUT_MS` is the deadline of one attempt
  for a whole request; a retry goes on from the records confirmed so far. Shutdown cuts a publish in flight.
- `/healthz`, `/readyz`, Prometheus metrics on a separate port, graceful shutdown on `SIGTERM`.
