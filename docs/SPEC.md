# Specification — condense-http-source-connector 0.1.0

HTTP → NATS JetStream or Apache Kafka. The counterpart of
[condense-http-sink-connector](https://github.com/aimanmalib/condense-http-sink-connector). This file is the contract the
code and the tests are written against; the README is written from it after the code passes.

One guarantee carries everything else: **a record is acknowledged to its sender only after the broker stored it.**
At-least-once, never "accepted and then lost".

## 1. Output: where records go

Exactly one broker per connector. `NATS_URL` set → NATS JetStream; `KAFKA_BROKERS` (alias `KAFKA_BOOTSTRAP_SERVERS`) set →
Kafka; both or neither → configuration error (exit code 2, message names the variables).

### NATS JetStream

Same names and values as the Condense NATS connectors (`condense-io/nats-kafka-source-connector`) and as the sink 0.6.0:
`NATS_URL`, `NATS_CLIENT_NAME`, `STREAM_NAME`, `NATS_AUTH_MECHANISM` (`NONE`, `JWT_NKEY_FILE`, `JWT_NKEY`, `NKEY`, `TOKEN`,
`USERNAME_PASSWORD`, compared case-sensitively) with `NATS_CREDS_FILE`/`NATS_CREDS`, `NATS_JWT`/`NATS_NKEY`,
`NATS_USER_SEED`, `NATS_TOKEN`, `NATS_USERNAME`/`NATS_PASSWORD`; `NATS_TLS_ENABLED`, `NATS_TLS_CA`, `NATS_TLS_MODE`
(`ONE_WAY_TLS` | `MUTUAL_TLS`), `NATS_TLS_CERT`, `NATS_TLS_KEY`. Reuse `connectOptions` and the settings parser of the sink
(`src/nats.js`, `src/config.js` on branch `nats-jetstream`).

- `NATS_SUBJECT` (required): the subject records are published to, a literal (no wildcards).
- `KEY_FIELD` (optional): a dot path into each JSON record (`vehicleId`, `vehicle.id`). When the record has a string or
  number there, the subject is `<NATS_SUBJECT>.<token>`: the value itself when it matches `[A-Za-z0-9_-]{1,64}`, else the
  first 16 hex digits of its SHA-256. Records without the field, or not JSON, go to `<NATS_SUBJECT>` itself.
- The stream is never created or changed. At start the connector looks `STREAM_NAME` up and checks that it captures
  `NATS_SUBJECT` and, when `KEY_FIELD` is set, `<NATS_SUBJECT>.*`; otherwise it exits with a message that names the
  stream's subjects and what is missing.
- Every publish waits for the stream's PubAck, sets `Nats-Expected-Stream`, and carries a `Nats-Msg-Id` (§4) so a retried
  request lands on the copies already stored (within the stream's duplicate window).
- A publish that fails is retried `PUBLISH_RETRIES` times (default 3) with backoff inside the request; then the request
  fails as a whole (§2 answers 503; §3 keeps the batch for the next poll).

### Kafka

`KAFKA_BROKERS` (alias `KAFKA_BOOTSTRAP_SERVERS`), `OUTPUT_TOPIC` (alias `KAFKA_TOPIC`; `OUTPUT_TOPIC` is the name the
Condense Scania connector uses), `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SASL_MECHANISM` (`scram-sha-512` default,
`scram-sha-256`, `plain`), `KAFKA_SSL`, `KAFKA_CLIENT_ID`. Producer: `acks=-1`, idempotent, one `send` per request with all
its records; the answer is waited for. The record key is the `KEY_FIELD` value (as text) or null. The topic must exist;
at start the connector waits for it (up to `STARTUP_TIMEOUT_S`, default 600) and stops at once on an authorization error.
Kafka has no stream-side dedup: each record carries the headers of §4 so a consumer can drop copies.

## 2. `MODE=webhook` (default)

An HTTP server on `PORT` (default 8080), all interfaces.

- `POST <WEBHOOK_PATH>` (default `/`) is the only route that takes data. Other methods on it → 405 with `Allow: POST`;
  other paths → 404. `GET /healthz` → 200 while the process runs; `GET /readyz` → 200 only while the broker connection is
  up, else 503. Neither needs authentication and neither reveals settings.
- **Authentication.** At least one of:
  - `WEBHOOK_TOKEN`: the request must carry `Authorization: Bearer <token>`; compared in constant time.
  - `HMAC_SECRET`: the request must carry the sink's signature (`SIGNATURE_HEADER`, default `x-signature`,
    `t=<unix seconds>,v1=<hex>` over `t + "." + sha256hex(idempotency key or "") + "." + body bytes as received`),
    not older than `SIGNATURE_MAX_AGE_S` (default 300). Use `verify` from the sink's `src/sign.js` unchanged, so
    sink → source works with one shared secret. The signature is checked over the bytes on the wire (before gunzip).
  - Both set → both must pass. Neither set → the connector refuses to start unless `ALLOW_UNAUTHENTICATED=true`.
  - A request that fails → 401, same body and same timing whether the token, the signature or the age was wrong; the
    reason goes to the log (never the token or the signature itself).
- **Body → records** (`BODY_FORMAT`, default `auto`):
  - `auto`: `Content-Type: application/x-ndjson` (or `application/jsonl`) → one record per non-empty line;
    `application/json` whose top level is an array → one record per element; anything else → the whole body is one
    record, bytes untouched (binary too).
  - `ndjson`, `json-array`, `single` force one reading whatever the content type. `json-array` and `ndjson` answer 400
    when the body is not that; in `auto` an `application/json` body that does not parse is 400 too.
  - JSON values are passed through as written (no re-serialisation: big integers and `1.10` survive). An array element
    is the exact text slice of that element.
  - `Content-Encoding: gzip` is accepted; the inflated size is limited by `MAX_BODY_BYTES` too (a zip bomb is refused
    with 413 while inflating, not after). Other encodings → 415.
- **Limits.** `MAX_BODY_BYTES` (default 1048576) → 413; `MAX_RECORDS_PER_REQUEST` (default 10000) → 413;
  `MAX_IN_FLIGHT` requests being published at once (default 32) → 429 with `Retry-After: 1`; a request whose body does
  not arrive within `REQUEST_TIMEOUT_MS` (default 30000) → 408. An empty body, or zero records → 400.
- **Answer.** 200 `{"accepted":<n>}` only after the broker stored all n records. Broker down, publish failed or timed
  out → 503 with `Retry-After: 5` and nothing promised (some records of the request may already be stored; the sender's
  retry with the same idempotency key lands on them, §4). Shutting down → 503.
- **Record headers** added by the connector: `Http-Source` (`webhook`), `Http-Received-At` (RFC 3339), `Http-Content-Type`
  (as received) and, when the request had one, `Idempotency-Key` plus `Http-Record-Index`. `FORWARD_HEADERS` (comma
  separated, e.g. `x-github-event,x-request-id`) copies those request headers onto every record.

## 3. `MODE=poll`

Calls `POLL_URL` every `POLL_INTERVAL` (Go-style duration, default `30s`, minimum `1s`) and publishes what it returns.

- Request: `POLL_METHOD` (`GET` default, or `POST` with `POLL_BODY`), `POLL_HEADERS` (JSON object), `HTTP_TIMEOUT_MS`
  (default 10000), `HTTP_USER_AGENT` (default `condense-http-source/<version>`), OAuth 2.0 client credentials with the
  sink's variables (`OAUTH2_TOKEN_URL`, `OAUTH2_CLIENT_ID`, `OAUTH2_CLIENT_SECRET`, `OAUTH2_SCOPE`, `OAUTH2_AUDIENCE`,
  `OAUTH2_AUTH_METHOD`) reusing the sink's `src/oauth.js`. Redirects are not followed. `ETag` → `If-None-Match` on the
  next call; 304 → nothing to publish.
- Response → records: `RECORDS_PATH` is a dot path to an array inside the JSON response (`data`, `result.vehicles`);
  empty means the response itself (an array → its elements; anything else → one record). A response that is not JSON,
  or has no array at the path, is logged and counted as a failed poll; nothing is published.
- `ID_FIELD` (dot path, e.g. `id`): with it, `POLL_EMIT=changed` (default) publishes a record only when its content
  differs from the last one published for that id (a parked vehicle is not repeated every 30 s); `POLL_EMIT=all`
  publishes every record of every poll. Without `ID_FIELD` every record of every poll is published. The memory of last
  contents holds at most `POLL_REMEMBER` ids (default 100000, oldest forgotten first) and is lost on restart: after a
  restart every record is published once more (at-least-once; on NATS the `Nats-Msg-Id` absorbs it inside the
  duplicate window).
- A record is remembered as published only after the broker stored it. A poll whose publish fails is retried on the
  next tick with the same records; ticks never overlap (a slow poll delays the next one, it does not run beside it).
- Failures of the API (no answer, 5xx, 429) back off: the interval doubles up to `POLL_MAX_BACKOFF` (default `5m`),
  honouring `Retry-After`, and returns to `POLL_INTERVAL` after the first success. 401/403 are logged with the hint to
  fix the credentials and keep being retried at the backed-off pace (a token may be rotated in place).
- Record headers: `Http-Source` (`poll`), `Http-Received-At`, `Http-Url` (origin + path, no query string: it can carry a
  key), and `Http-Record-Id` when `ID_FIELD` is set.

## 4. Idempotency

| Mode | `Nats-Msg-Id` (NATS) / `Http-Dedup-Id` header (both brokers) |
|---|---|
| webhook, request has an idempotency key (`IDEMPOTENCY_HEADER`, default `idempotency-key`) | `<sha256hex(key) first 32>-<record index>` |
| webhook, no key | none: every request is new records |
| poll with `ID_FIELD` | `<sha256hex(id + "\n" + record text) first 32>` |
| poll without `ID_FIELD` | none |

## 5. Operations

- Settings only from environment variables; `.env` loaded for local runs. Every invalid combination is refused at
  start with exit code 2 and a message that names the variable. Secrets never reach the log; URLs are logged as origin
  only.
- `METRICS_PORT` (off by default; never the webhook port) serves Prometheus text on `/metrics`:
  `condense_http_source_info{version}`, `_up`, `_records_published_total{mode}`, `_requests_total{status}` (webhook
  answers), `_polls_total{outcome}` (`ok`, `not_modified`, `failed`), `_publish_failures_total`,
  `_last_publish_timestamp_seconds`.
- SIGTERM/SIGINT: stop accepting (new requests get 503), let in-flight requests finish for up to
  `SHUTDOWN_GRACE_MS` (default 10000), flush and close the broker connection, exit 0.
- Start-up waits for the broker (and stream or topic) up to `STARTUP_TIMEOUT_S`; credentials or permissions that are
  refused stop it at once with a message that names the settings.
- Image: `node:22-alpine`, non-root, `EXPOSE 8080`.

## 6. Tests that must exist (each one red when its behaviour is removed)

Unit (no network): body → records for every format and content type, including text-slice fidelity of array elements
and big numbers; gzip and the inflate limit; token and signature checks (wrong, missing, old, both required); limits
(413, 429, 408, 400, 405, 404, 415); key → subject token; dedup ids; poll change detection, memory bound, backoff and
`Retry-After`, ETag; settings matrix.

End to end against a real NATS server and a real Kafka broker (run in the `berat` sandbox or CI, not on the host):

1. Webhook → NATS: 500 records in mixed formats arrive in order per request; the stream holds exactly them.
2. Broker down while requests arrive → 503; after it is back the same requests (same idempotency keys) → 200; the
   stream holds each record once.
3. A retried request (same key) after a 200 adds nothing on NATS (dedup), and adds marked copies on Kafka.
4. Webhook → Kafka with `KEY_FIELD`: keys and headers as specified; an unknown topic or bad credentials stop the start.
5. **Bridge:** `condense-http-sink-connector` (Kafka, HMAC on, gzip on) → this connector (webhook, same secret) → NATS:
   every record of the Kafka topic is in the stream once; with the source stopped for 10 s in the middle nothing is
   lost and nothing is doubled.
6. Poll: a local API whose records change between polls → only changed records are published; API failing → backoff,
   then recovery; restart → each record once more, absorbed by `Nats-Msg-Id` on NATS.
7. Authentication: no token, wrong token, stale signature → 401 and nothing published.
8. SIGTERM during traffic: in-flight requests are answered, later ones get 503, exit code 0.

## Deviations (0.1.0 as built)

What the code does where this contract is silent, contradictory or was changed, and why.

1. **Settings added**: `PUBLISH_BACKOFF_MS` (200), `PUBLISH_TIMEOUT_MS` (5000), `POLL_MAX_BYTES` (10 MiB; a poll
   response is otherwise unbounded memory), `METRICS_HOST`. A setting of the other mode, or of the other broker, is
   refused with exit code 2 instead of being ignored. `NATS_TLS_INSECURE_SKIP_VERIFY=true` is refused, as in the sink.
2. **`MAX_IN_FLIGHT` counts a request from the first byte of its body read**, not only while publishing. Otherwise
   bodies being read are unbounded memory (§5 "no unbounded memory"). Cost: slow senders take slots, for at most
   `REQUEST_TIMEOUT_MS`.
3. **Token-only authentication is checked before the body is read** (a request without the token costs no body read).
   With `HMAC_SECRET` set, both checks run after the body, every time, so §2 "same timing" holds between them.
4. **413 when a record is larger than the broker accepts** (NATS `max_payload`, Kafka `MESSAGE_TOO_LARGE`), without
   retries: a 503 would make the sender retry for ever. **400** for an idempotency key that is not 1–256 visible ASCII
   characters, and for a `Content-Type` with control characters (both end up in record headers).
5. **`MODE=poll` also serves `/healthz` and `/readyz` on `PORT`** (§2 defines them for the webhook only).
6. **Poll, broker failure**: the batch is held, published first on the next tick at `POLL_INTERVAL` (no backoff), and the
   API is not called while it is held. Backoff (§3) applies to API failures only. A poll response that is not JSON or
   has no array is a failed poll and backs off like an API failure.
7. **`Retry-After` is honoured up to one day** when it is longer than the current backoff (§3 sets no cap).
8. **Contradiction, `POLL_EMIT=all` with `ID_FIELD`**: §3 says every record of every poll is published; §4 gives such
   records a dedup id from id + content. Both are implemented: every record is published, and on NATS the stream drops an
   unchanged repeat within its duplicate window. The safer reading was kept (no duplicates after a restart).
9. **`auto` also takes `application/x-jsonlines` and `application/jsonlines`** as ndjson.
10. **`Http-Record-Id`** is percent-encoded when the id is not printable ASCII (a JSON string id can hold line breaks,
    which a NATS header cannot carry).
