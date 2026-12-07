# Specification: condense-http-source-connector 0.1.0

HTTP → NATS JetStream or Apache Kafka. The counterpart of
[condense-http-sink-connector](https://github.com/aimanmalib/condense-http-sink-connector). This file is the contract the
code and the tests are written against; the README is written from it after the code passes.

One guarantee carries everything else: **a record is acknowledged to its sender only after the broker stored it.**
At-least-once, never "accepted and then lost".

## 1. Output: where records go

Exactly one broker per connector. `NATS_URL` set → NATS JetStream; `KAFKA_BROKERS` (alias `KAFKA_BOOTSTRAP_SERVERS`) set →
Kafka; neither → configuration error (exit code 2, message names the variables). Both set → `TARGET_BROKER` (`nats` |
`kafka`) must say which one, and the other broker's settings are ignored with a warning each; without `TARGET_BROKER`,
both set, or any setting of the broker that is not used, is a configuration error (the sink 0.6.0's `SOURCE_BROKER`
rule). An alias pair set to two different values is a configuration error.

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
- Before anything of a request is published, every record's encoded size (payload + headers) is checked against the
  server's `max_payload` and the stream's `max_msg_size` (read at start, after every reconnect, and again before a
  refusal by it); when the check refuses a record, nothing of the request has been published (§2 answers 422). A limit
  lowered while running can still refuse a record in the middle of a request: 422 with the records before it stored.
- A publish that fails is retried `PUBLISH_RETRIES` times (default 1) with backoff (`PUBLISH_BACKOFF_MS`, default 500,
  doubling) inside the request; `PUBLISH_TIMEOUT_MS` (default 4000) is the deadline of one attempt for the whole request.
  Then the request fails as a whole (§2 answers 503; §3 keeps the batch for the next poll).

### Kafka

`KAFKA_BROKERS` (alias `KAFKA_BOOTSTRAP_SERVERS`), `OUTPUT_TOPIC` (alias `KAFKA_TOPIC`; `OUTPUT_TOPIC` is the name the
Condense Scania connector uses), `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SASL_MECHANISM` (`scram-sha-512` default,
`scram-sha-256`, `plain`), `KAFKA_SSL`, `KAFKA_CLIENT_ID`. Producer: `acks=-1`, not idempotent (Deviations 2), no
kafkajs retries. Each request sends its own records in consecutive chunks of at most `KAFKA_BATCH_BYTES` estimated bytes
(default 900000), one after another, in order; requests run side by side. A chunk of several records refused as too
large (`MESSAGE_TOO_LARGE`) lowers the batch size for this and later requests (halved, never below the chunk's largest
record; each new value logged once) and the rest of the request is cut again. A chunk of one record refused as too
large is the request's too-large record (§2: 422); the chunks before it are stored and nothing after it is sent. Kafka
appends per partition, so a chunk that failed, timed out or was refused may already be stored on some partitions and
its records are sent again: copies are possible after a 503, inside a 200 that needed a retry or a lowering, and, in
the 422 case, for records after the too-large one that shared its last refused chunk. The answer of every chunk is
waited for; its broker ack timeout is the time left to the request's deadline less 500 ms (at least 100 ms). The record key is the `KEY_FIELD` value (as text) or null. The topic must exist;
at start the connector waits for it (up to `STARTUP_TIMEOUT_S`, default 600) and stops at once on an authorization error.
Kafka has no stream-side dedup: each record carries the headers of §4 so a consumer can drop copies.

## 2. `MODE=webhook` (default)

An HTTP server on `PORT` (default 8080), all interfaces.

- `POST <WEBHOOK_PATH>` (default `/`) is the only route that takes data. Other methods on it → 405 with `Allow: POST`;
  other paths → 404. `GET /healthz` → 200 while the process runs; `GET /readyz` → 200 only while the broker connection is
  up, else 503; on Kafka "up" means the last chunk send succeeded or the topic's metadata was answered, since kafkajs
  reports no lost connection while nothing is sent. Neither needs authentication and neither reveals settings.
- **Authentication.** At least one of:
  - `WEBHOOK_TOKEN`: the request must carry `Authorization: Bearer <token>`; compared in constant time.
  - `HMAC_SECRET`: the request must carry the sink's signature (`SIGNATURE_HEADER`, default `x-signature`,
    `t=<unix seconds>,v1=<hex>` over `t + "." + sha256hex(idempotency key or "") + "." + body bytes as received`),
    not older than `SIGNATURE_MAX_AGE_S` (default 300). Use `verify` from the sink's `src/sign.js` unchanged, so
    sink → source works with one shared secret. The signature is checked over the bytes on the wire (before gunzip).
  - Both set → both must pass. Neither set → the connector refuses to start unless `ALLOW_UNAUTHENTICATED=true`.
  - A request that fails → 401, same body whether the token, the signature or the age was wrong; the reason goes to the
    log (never the token or the signature itself), at most one line per second. The token and the signature header's
    presence, format and age are checked before the body is read; the HMAC after it.
- **Body → records** (`BODY_FORMAT`, default `auto`):
  - `auto`: `Content-Type: application/x-ndjson` (or `application/jsonl`, `application/x-jsonlines`,
    `application/jsonlines`) → one record per line; only lines that are empty or hold spaces, tabs and CRs are skipped;
    `application/json` whose top level is an array → one record per element; anything else → the whole body is one
    record, bytes untouched (binary too).
  - `ndjson`, `json-array`, `single` force one reading whatever the content type. `json-array` and `ndjson` answer 400
    when the body is not that; in `auto` an `application/json` body that does not parse is 400 too.
  - JSON values are passed through as written (no re-serialisation: big integers and `1.10` survive). An array element
    is the exact text slice of that element.
  - `Content-Encoding: gzip` is accepted; the inflated size is limited by `MAX_BODY_BYTES` too (a zip bomb is refused
    with 413 while inflating, not after). Other encodings → 415.
- **Limits.** `MAX_BODY_BYTES` (default 1048576, at most 256 MiB) → 413; `MAX_RECORDS_PER_REQUEST` (default 10000,
  counted while splitting) → 413; `MAX_IN_FLIGHT` requests being published at once (default 32) → 429 with
  `Retry-After: 1`; `MAX_READING` requests whose body is being read after the pre-body checks (default 64) → 503 with
  `Retry-After: 1`; `MAX_CONNECTIONS` open connections (default 0 = no cap); headers and body that do not arrive within
  `REQUEST_TIMEOUT_MS` (default 10000) → 408. An empty body, or zero records → 400.
- **Answer.** 200 `{"accepted":<n>}` only after the broker stored all n records. A record the broker will never take
  (too large) → 422 naming its index (NATS: nothing of the request published when the size check refused it; Kafka:
  the chunks before it stored, and possibly records that shared its last refused chunk). Broker down,
  publish failed or timed out → 503 with `Retry-After: 5` and nothing promised (some records of the request may already
  be stored; the sender's retry with the same idempotency key lands on them on NATS, §4). Shutting down → 503.
- **Record headers** added by the connector: `Http-Source` (`webhook`), `Http-Received-At` (RFC 3339), `Http-Content-Type`
  (as received) and, when the request had one, `Idempotency-Key` plus `Http-Record-Index`. `FORWARD_HEADERS` (comma
  separated, e.g. `x-github-event,x-request-id`) copies those request headers onto every record.

## 3. `MODE=poll`

Calls `POLL_URL` every `POLL_INTERVAL` (Go-style duration, default `30s`, from `1s` to `24h`) and publishes what it returns.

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
- A response is published in slices of `POLL_SLICE_RECORDS` (default 1000), each its own publish with its own deadline
  and retries. A record is remembered as published only after its slice was stored. When a slice fails, exactly the
  records of the response not yet stored are held and published first on the next tick, before the API is called
  again; ticks never overlap (a slow poll delays the next one, it does not run beside it).
- Failures of the API (no answer, 5xx, 429) back off: the interval doubles up to `POLL_MAX_BACKOFF` (default `5m`, at
  most `24h`; when `POLL_INTERVAL` is longer, the interval is the longest wait),
  honouring `Retry-After`, and returns to `POLL_INTERVAL` after the first success. 401/403 are logged with the hint to
  fix the credentials and keep being retried at the backed-off pace (a token may be rotated in place).
- Record headers: `Http-Source` (`poll`), `Http-Received-At`, `Http-Url` (origin + path, no query string: it can carry a
  key), and `Http-Record-Id` when `ID_FIELD` is set.

## 4. Idempotency

| Mode | `Nats-Msg-Id` (NATS) / `Http-Dedup-Id` header (both brokers) |
|---|---|
| webhook, request has an idempotency key (`IDEMPOTENCY_HEADER`, default `idempotency-key`) | `<sha256hex(key + "\n" + record index + "\n" + record bytes) first 32>` |
| webhook, no key | none: every request is new records |
| poll with `ID_FIELD`, `POLL_EMIT=changed` | `<sha256hex(id + "\n" + record text) first 32>` |
| poll with `ID_FIELD`, `POLL_EMIT=all` | `<sha256hex(id + "\n" + poll time (ms) + "\n" + place in the response + "\n" + record text) first 32>`: every poll is stored; a held batch keeps its time, so its retries collapse |
| poll without `ID_FIELD` | none |

## 5. Operations

- Settings only from environment variables; `.env` loaded for local runs. Every invalid combination is refused at
  start with exit code 2 and a message that names the variable. Secrets never reach the log; URLs are logged as origin
  only.
- `METRICS_PORT` (off by default; never the webhook port) serves Prometheus text on `/metrics`:
  `condense_http_source_info{version}`, `_up`, `_records_published_total{mode}`, `_requests_total{status}` (webhook
  answers), `_polls_total{outcome}` (`ok`, `not_modified`, `failed`), `_publish_failures_total`,
  `_records_dropped_total{reason}` (polled records the broker will never take), `_kafka_sends_total` (produce calls),
  `_last_publish_timestamp_seconds`.
- `SIGTERM`/`SIGINT`: stop accepting (new requests get 503), let in-flight requests finish for up to
  `SHUTDOWN_GRACE_MS` (default 10000), flush and close the broker connection (within what is left of the grace, at
  least 1 s), exit 0.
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
8. `SIGTERM` during traffic: in-flight requests are answered, later ones get 503, exit code 0.

## Deviations (0.1.0 as built)

Real departures from the contract as first written, with the reason. Text above that was only outdated (defaults,
metrics, the both-brokers rule) has been corrected in place.

1. **Settings added**: `PUBLISH_BACKOFF_MS`, `PUBLISH_TIMEOUT_MS`, `POLL_MAX_BYTES` (a poll response is otherwise
   unbounded memory), `POLL_SLICE_RECORDS`, `KAFKA_BATCH_BYTES`, `METRICS_HOST`, `MAX_READING`, `MAX_CONNECTIONS`,
   `TARGET_BROKER`. Every time and size setting has an upper bound (times at most 1 h, the start-up wait 7 days) so no
   timer can overflow; so has the longest wait between retries, `PUBLISH_BACKOFF_MS` x 2^(`PUBLISH_RETRIES` - 1). A setting of the other mode is
   refused. `NATS_TLS_INSECURE_SKIP_VERIFY=true` and a `NATS_URL` with credentials are refused, as in the sink.
2. **Kafka producer is not idempotent** (first written: "idempotent"), as a precaution. Reading kafkajs 2.2.4
   (`src/producer/sendMessages.js` and its EOS manager) shows the idempotent producer moving a partition's sequence
   number forward before a produce and back on any error, also after a timeout where the broker may have written the
   batch; a later batch could then be acknowledged as a duplicate and never stored (a 200 for a lost record). This was
   NOT reproduced against Kafka 3.9.1: with `idempotent: true` (which kafkajs only allows with at least one retry of its
   own; mutation f) e2e steps 14 and 15 stay green. The cost of the precaution: a chunk that failed or timed out may
   have been stored (whole, or on some partitions) and a retry sends it again, so copies are possible after a 503 or a
   retry inside a 200; every copy carries the same `Http-Dedup-Id` when the sender used an idempotency key.
3. **Webhook dedup id includes the record bytes** (§4): `sha256(key)-index` let a reused key with a different body be
   answered 200 while NATS dropped it as a duplicate.
4. **Authentication before the body.** With both `WEBHOOK_TOKEN` and `HMAC_SECRET`, a wrong token (checked before the
   body) and a wrong HMAC (after it) get the same 401 body but not the same timing (first written: "same timing").
5. **Bounds moved off raw connections.** `MAX_IN_FLIGHT` counts only requests publishing; bodies being read are bounded
   by `MAX_READING` (after the pre-body checks) and `REQUEST_TIMEOUT_MS`, default 10000 (first written: 30000, which let
   a slow sender hold a slot three times longer). `MAX_CONNECTIONS` defaults to 0 (no cap): a cap counts idle sockets,
   which Node keeps until `headersTimeout`, so a few hundred idle sockets would lock every sender out.
6. **422 for a record larger than the broker accepts** (first written: 503), not retried; the sink treats 422 as a bad
   record and retries 413 and 503 for ever. On Kafka, which allows no size check before sending, the chunks before the
   too-large record are stored and nothing after its chunk is sent; records that shared its last refused chunk may
   already be stored on some partitions.
7. **Publish defaults** `PUBLISH_RETRIES=1` (first written: 3), `PUBLISH_BACKOFF_MS=500`, `PUBLISH_TIMEOUT_MS=4000`, so
   the worst-case answer, 2 x 4000 + 500 = 8.5 s, stays under the sink's 10 s HTTP timeout.
8. **ndjson**: only lines that are empty or hold spaces, tabs and CRs are skipped (first written: "non-empty line").
9. **`MODE=poll` also serves `/healthz` and `/readyz` on `PORT`.**
10. **Poll, broker failure**: what is not yet stored is held and published first on the next tick at `POLL_INTERVAL` (no backoff);
    the API is not called while it is held. Backoff (§3) applies to API failures and to an unusable response. A record
    the broker will never take is dropped, logged and counted so the rest and polling go on (under `POLL_EMIT=changed`
    its content is remembered, so it is not refused again every poll). A held batch is lost at shutdown; the number is
    logged.
11. **Poll, `POLL_EMIT=changed`**: an id that appears more than once in one response is published once, as its last
    occurrence.
12. **`Retry-After` is honoured up to one day** when it is longer than the current backoff (§3 sets no cap).
13. **`Http-Record-Id`** is percent-encoded when the id is not printable ASCII (a NATS header cannot carry line breaks).
14. **Kafka `/readyz`** turns 503 when a chunk send failed or ran past its request's deadline, and 200 again on the next
    stored chunk or answered metadata request: kafkajs reports no lost connection while nothing is sent.
15. **Shutdown drain time limit**, a precaution: closing the broker connection gets what is left of
    `SHUTDOWN_GRACE_MS` (at least 1 s), then closes without draining. A drain hanging on a NATS server that is down was
    NOT reproduced (e2e step 12 stays green without the limit, mutation g).
16. **Logs**: text from outside (OAuth error, record ids) is escaped; request paths and header values are not logged.
