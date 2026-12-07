# Changelog

## 0.1.0

First release.

- `MODE=webhook`: `POST` records to one path; answered `200 {"accepted":n}` only after the broker stored all n, else
  `503` with `Retry-After: 5`. Bearer token (`WEBHOOK_TOKEN`), the HMAC signature of `condense-http-sink-connector`
  (`HMAC_SECRET`, checked over the bytes on the wire), or both; no authentication only with `ALLOW_UNAUTHENTICATED=true`.
- Body formats: ndjson, JSON array (each element stored as its exact text), or the whole body as one record (binary too);
  gzip with the inflated size limited while inflating. Limits for body size, records per request, requests in flight
  and body arrival time.
- `MODE=poll`: calls an HTTP API on an interval, with headers or OAuth 2.0 client credentials, `ETag`, a dot path to the
  records, and publishing only records whose content changed per `ID_FIELD`. Backs off on failures and honours
  `Retry-After`. A batch the broker did not take is held and published before the next call.
- Output to NATS JetStream (waits for each PubAck, `Nats-Expected-Stream`, `Nats-Msg-Id` for deduplication, optional
  subject per record key; the stream is checked, never created) or Kafka (idempotent producer, `acks=-1`, record key from
  `KEY_FIELD`, `Http-Dedup-Id` header).
- `/healthz`, `/readyz`, Prometheus metrics on a separate port, graceful shutdown on SIGTERM.
