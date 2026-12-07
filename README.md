# condense-http-source-connector

Draft README for 0.1.0.

A connector that takes records over HTTP and stores them in NATS JetStream or Apache Kafka. It is the counterpart of
[condense-http-sink-connector](https://github.com/aimanmalib/condense-http-sink-connector), which reads from the same two
brokers and sends records to an HTTP endpoint. The two can be chained: the sink signs its requests, and this connector
checks the signature with the same shared secret.

The contract the code is written against is [docs/SPEC.md](docs/SPEC.md); the reasons behind it are in
[docs/DECISIONS.md](docs/DECISIONS.md).

## Two modes

- `MODE=webhook` (the default): an HTTP server. A sender `POST`s records to `WEBHOOK_PATH`. The connector answers
  `200 {"accepted":n}` only after the broker stored all n records of the request. If the broker is down, a publish
  failed or timed out, or the connector is shutting down, the answer is `503` with `Retry-After: 5`, and nothing is
  promised: some records of that request may already be stored. A sender that retries with the same idempotency key
  lands on those records again (see "How the guarantee works").
- `MODE=poll`: the connector calls `POLL_URL` every `POLL_INTERVAL` and publishes the records in the response. With
  `ID_FIELD` it publishes a record only when its content differs from the last one published for that id.

Exactly one broker is used: `NATS_URL` selects NATS JetStream, `KAFKA_BROKERS` selects Kafka. Setting both, or neither,
stops the start with exit code 2.

## How the guarantee works

A record is acknowledged to its sender only after the broker stored it. Delivery is at least once: a record can be
stored twice, never accepted and then lost.

- NATS: every record is published with a request that waits for the stream's PubAck, carries `Nats-Expected-Stream`,
  and, when it has a dedup id, `Nats-Msg-Id`. A failed publish is retried `PUBLISH_RETRIES` times inside the request,
  starting from the first record the stream did not confirm. While the connection is down, a publish is refused at once
  instead of being buffered by the client, so a 503 answer and a record stored later cannot happen together through
  the client's buffer.
- Kafka: one `send` per request with all its records, `acks=-1`, idempotent producer, and the answer waited for. Sends
  run one at a time. Kafka has no broker-side deduplication across sends: a retried request adds copies, each marked
  with the same `Http-Dedup-Id` header so a consumer can drop them.
- Dedup ids. Webhook with an idempotency key (header `IDEMPOTENCY_HEADER`, default `idempotency-key`):
  `<first 32 hex digits of sha256(key)>-<record index>`. Webhook without a key: none, every request is new records.
  Poll with `ID_FIELD`: the first 32 hex digits of `sha256(id + "\n" + record text)`. Poll without `ID_FIELD`: none.
  On NATS the dedup id is `Nats-Msg-Id`, so the stream drops a copy that arrives within its duplicate window; on both
  brokers it is also the `Http-Dedup-Id` header.
- Poll: a record is remembered as published, and the response's `ETag` kept, only after the broker stored the batch.
  A batch the broker did not take is held and published first on the next tick, before the API is called again, so an
  API that hands each record out only once loses nothing. The memory of published contents is lost on restart: after a
  restart every record is published once more (on NATS, `Nats-Msg-Id` absorbs these within the duplicate window).

## Record headers

| Header | When | Value |
|---|---|---|
| `Http-Source` | always | `webhook` or `poll` |
| `Http-Received-At` | always | time the request arrived, or the poll was made (RFC 3339, UTC) |
| `Http-Content-Type` | webhook, request had one | the request's `Content-Type` as received |
| `Idempotency-Key` | webhook, request had a key | the key |
| `Http-Record-Index` | webhook, request had a key | the record's position in the request, from 0 |
| `Http-Url` | poll | `POLL_URL` without its query string (it can carry a key) |
| `Http-Record-Id` | poll with `ID_FIELD`, record has the id | the id; percent-encoded when it is not printable ASCII |
| `Http-Dedup-Id` | there is a dedup id | the dedup id above |
| headers in `FORWARD_HEADERS` | webhook, request had them | copied from the request |

On NATS, with `KEY_FIELD`, a record whose field holds a string or number goes to `<NATS_SUBJECT>.<token>`: the value
itself when it matches `[A-Za-z0-9_-]{1,64}`, otherwise the first 16 hex digits of its SHA-256. Other records go to
`NATS_SUBJECT`. On Kafka the field's value (as text) is the record key, or null.

## Webhook requests

- Routes: `POST <WEBHOOK_PATH>` takes data; other methods on it get `405` with `Allow: POST`; other paths `404`.
  `GET /healthz` is `200` while the process runs; `GET /readyz` is `200` only while the broker connection is up and the
  connector is not stopping. Neither needs authentication.
- Body (`BODY_FORMAT=auto`): `Content-Type: application/x-ndjson` (also `application/jsonl`, `application/x-jsonlines`,
  `application/jsonlines`) gives one record per non-empty line; `application/json` with an array at the top level gives
  one record per element, each the exact text of that element; anything else is one record, bytes untouched. JSON is
  never re-serialised, so `12345678901234567890` and `1.10` arrive as written. JSON bodies must be UTF-8.
- `Content-Encoding: gzip` is accepted; the signature is checked over the compressed bytes, then the body is inflated
  with its output limited to `MAX_BODY_BYTES` while inflating. Other encodings get `415`.
- Answers: `400` (empty body, no records, invalid JSON for a JSON format, invalid gzip, bad idempotency key or
  `Content-Type`), `401`
  (same body for every authentication failure; the reason goes to the log), `408` (body did not arrive within
  `REQUEST_TIMEOUT_MS`), `413` (body, inflated body or record count over the limit, or a record larger than the broker
  accepts), `415`, `429` with `Retry-After: 1` (`MAX_IN_FLIGHT` requests already in progress), `503` with
  `Retry-After: 5`.
- With only `WEBHOOK_TOKEN`, the token is checked before the body is read. With `HMAC_SECRET`, both checks run after the
  body is read, every time, so a wrong token and a wrong signature are answered the same way.
- A request counts against `MAX_IN_FLIGHT` from the moment its body starts to be read until it is answered, so the
  memory held for bodies is bounded by `MAX_IN_FLIGHT` and `MAX_BODY_BYTES` (each request holds its body, the inflated
  body and its records: a small multiple of `MAX_BODY_BYTES`).

## Configuration

Settings come from environment variables only (a `.env` file is read for local runs). An invalid value or combination
stops the start with exit code 2 and a message that names the variable. A setting of the other mode (for example
`POLL_URL` with `MODE=webhook`) is refused rather than ignored.

### General

| Variable | Default | Meaning |
|---|---|---|
| `MODE` | `webhook` | `webhook` or `poll` |
| `PORT` | `8080` | listener port: the webhook, and `/healthz` and `/readyz` in both modes |
| `METRICS_PORT` | off | port for Prometheus metrics on `/metrics`; must differ from `PORT` |
| `METRICS_HOST` | `0.0.0.0` | interface for the metrics port |
| `STARTUP_TIMEOUT_S` | `600` | how long start-up waits for the broker and the stream or topic; `0` = for ever. Refused credentials or permissions stop it at once |
| `SHUTDOWN_GRACE_MS` | `10000` | after SIGTERM or SIGINT, how long requests in progress (or the poll in progress) may take before they are answered 503 / cut |
| `KEY_FIELD` | none | dot path to the record key (`vehicleId`, `vehicle.id`): NATS subject token or Kafka key |
| `PUBLISH_RETRIES` | `3` | retries of a failed publish inside one request or poll |
| `PUBLISH_BACKOFF_MS` | `200` | wait before the first retry; doubles for each next one |
| `PUBLISH_TIMEOUT_MS` | `5000` | how long one publish attempt waits for the broker |

### NATS JetStream

| Variable | Default | Meaning |
|---|---|---|
| `NATS_URL` | none | server URLs, comma separated; selects NATS |
| `STREAM_NAME` | required | the stream; looked up at start, never created or changed. It must capture `NATS_SUBJECT` and, with `KEY_FIELD`, `<NATS_SUBJECT>.*` |
| `NATS_SUBJECT` | required | literal subject records are published to (no wildcards) |
| `NATS_CLIENT_NAME` | `condense-http-source` | connection name shown by the server |
| `NATS_AUTH_MECHANISM` | `NONE` | `NONE`, `JWT_NKEY_FILE`, `JWT_NKEY`, `NKEY`, `TOKEN` or `USERNAME_PASSWORD` (case-sensitive) |
| `NATS_CREDS_FILE` | none | path of a `.creds` file (`JWT_NKEY_FILE`) |
| `NATS_CREDS` | none | contents of a `.creds` file (`JWT_NKEY_FILE`) |
| `NATS_JWT` | none | user JWT (`JWT_NKEY`) |
| `NATS_NKEY` | none | NKEY seed signing the JWT (`JWT_NKEY`) |
| `NATS_USER_SEED` | none | NKEY seed (`NKEY`) |
| `NATS_TOKEN` | none | token (`TOKEN`) |
| `NATS_USERNAME` | none | user name (`USERNAME_PASSWORD`) |
| `NATS_PASSWORD` | none | password (`USERNAME_PASSWORD`) |
| `NATS_TLS_ENABLED` | `false` | use TLS |
| `NATS_TLS_CA` | none | CA certificate (PEM; `\n` accepted for line breaks) |
| `NATS_TLS_MODE` | none | `ONE_WAY_TLS` or `MUTUAL_TLS` |
| `NATS_TLS_CERT` | none | client certificate (PEM, `MUTUAL_TLS`) |
| `NATS_TLS_KEY` | none | client key (PEM, `MUTUAL_TLS`) |
| `NATS_TLS_INSECURE_SKIP_VERIFY` | | refused when true: give the CA in `NATS_TLS_CA` instead |

### Kafka

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | none | bootstrap servers, comma separated; selects Kafka |
| `KAFKA_BOOTSTRAP_SERVERS` | none | alias of `KAFKA_BROKERS` |
| `OUTPUT_TOPIC` | required | the topic; it must exist (start-up waits for it, and the producer does not create topics) |
| `KAFKA_TOPIC` | none | alias of `OUTPUT_TOPIC` |
| `KAFKA_USERNAME` | none | SASL user name (set with `KAFKA_PASSWORD`) |
| `KAFKA_PASSWORD` | none | SASL password |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` | `scram-sha-512`, `scram-sha-256` or `plain` |
| `KAFKA_SSL` | `false` | use TLS |
| `KAFKA_CLIENT_ID` | `condense-http-source` | Kafka client id |

### Webhook (`MODE=webhook`)

| Variable | Default | Meaning |
|---|---|---|
| `WEBHOOK_PATH` | `/` | path that takes data |
| `WEBHOOK_TOKEN` | none | required bearer token (`Authorization: Bearer <token>`), compared in constant time |
| `HMAC_SECRET` | none | shared secret of the sink's signature; with `WEBHOOK_TOKEN` too, both must pass |
| `ALLOW_UNAUTHENTICATED` | `false` | must be `true` to start without `WEBHOOK_TOKEN` and `HMAC_SECRET` |
| `SIGNATURE_HEADER` | `x-signature` | header carrying `t=<unix seconds>,v1=<hex>` |
| `SIGNATURE_MAX_AGE_S` | `300` | oldest (or furthest in the future) signature accepted |
| `IDEMPOTENCY_HEADER` | `idempotency-key` | header with the sender's idempotency key (also bound into the signature); `none` turns keys off |
| `FORWARD_HEADERS` | none | request headers copied onto every record, comma separated. Credentials (`authorization`, `cookie`, the signature header), `nats-*` and the connector's own headers are refused |
| `BODY_FORMAT` | `auto` | `auto`, `ndjson`, `json-array` or `single` |
| `MAX_BODY_BYTES` | `1048576` | largest body, before and after gunzip |
| `MAX_RECORDS_PER_REQUEST` | `10000` | most records in one request |
| `MAX_IN_FLIGHT` | `32` | requests in progress at once; more get 429 |
| `REQUEST_TIMEOUT_MS` | `30000` | time for the whole body to arrive |

### Poll (`MODE=poll`)

| Variable | Default | Meaning |
|---|---|---|
| `POLL_URL` | required | the API to call (http or https, no user name or password in it) |
| `POLL_INTERVAL` | `30s` | Go-style duration (`500ms`, `2s`, `1m`, a bare number is seconds); at least `1s` |
| `POLL_MAX_BACKOFF` | `5m` | longest wait after failures; at least `POLL_INTERVAL` |
| `POLL_METHOD` | `GET` | `GET` or `POST` |
| `POLL_BODY` | none | request body, `POST` only (sent as `application/json` unless `POLL_HEADERS` sets `Content-Type`) |
| `POLL_HEADERS` | none | JSON object of headers sent on every call |
| `HTTP_TIMEOUT_MS` | `10000` | timeout of one call, body included |
| `HTTP_USER_AGENT` | `condense-http-source/<version>` | `User-Agent` of the calls |
| `OAUTH2_TOKEN_URL` | none | turns on OAuth 2.0 client credentials |
| `OAUTH2_CLIENT_ID` | none | client id |
| `OAUTH2_CLIENT_SECRET` | none | client secret |
| `OAUTH2_SCOPE` | none | scope |
| `OAUTH2_AUDIENCE` | none | audience |
| `OAUTH2_AUTH_METHOD` | `basic` | `basic` (HTTP Basic) or `post` (in the form) |
| `RECORDS_PATH` | none | dot path to the array of records in the response; empty = the response itself (an array gives its elements, anything else one record) |
| `ID_FIELD` | none | dot path to each record's id |
| `POLL_EMIT` | `changed` with `ID_FIELD` | `changed` or `all`; needs `ID_FIELD` |
| `POLL_REMEMBER` | `100000` | most ids whose last content is remembered; the one updated longest ago is forgotten first |
| `POLL_MAX_BYTES` | `10485760` | largest response read |

Poll details: redirects are not followed (a 3xx is a failed poll). `ETag` is sent back as `If-None-Match`, and `304`
publishes nothing. A response that is not JSON, or has no array at `RECORDS_PATH`, is a failed poll and nothing is
published. After a failed call (no answer, any non-2xx answer other than 304, a response that cannot be read) the wait
doubles, from `POLL_INTERVAL` up to `POLL_MAX_BACKOFF`; `Retry-After` is honoured when it is longer (up to one day);
the first success returns to `POLL_INTERVAL`. 401 and 403 are logged with a hint to fix the credentials and retried at
the backed-off pace. A broker failure is retried at `POLL_INTERVAL`, with the held batch first. Ticks never overlap.

## Operations

- Logs: one line per event on stdout. Tokens, secrets, signatures and passwords are not logged; `POLL_URL` is logged as
  its origin only; NATS URLs with credentials are shown as `***`.
- Metrics (`METRICS_PORT`): `condense_http_source_info{version}`, `condense_http_source_up`,
  `condense_http_source_records_published_total{mode}`, `condense_http_source_requests_total{status}`,
  `condense_http_source_polls_total{outcome}` (`ok`, `not_modified`, `failed`),
  `condense_http_source_publish_failures_total` (requests or polls whose records could not all be stored after every
  retry), `condense_http_source_last_publish_timestamp_seconds`.
- SIGTERM or SIGINT: new requests get 503 and `/readyz` 503; requests in progress get up to `SHUTDOWN_GRACE_MS`; then
  the broker connection is drained and closed, and the process exits 0.
- Image: `node:22-alpine`, runs as the `node` user, `EXPOSE 8080`.

## Limits and what it does not do

- TLS on the listener is not built in: terminate TLS in front of it.
- No pagination or cursors for polling, no GTFS-Realtime or Avro decoding (DECISIONS.md D3).
- On NATS, ordering within a request holds when every publish succeeds. When a publish in the middle of a request
  fails, records after it may already be stored; the retry sends the failed record and everything after it again (with
  a dedup id the stream drops the copies; without one they are stored twice, and the retried record lands after them).
- On Kafka, sends run one at a time, so requests do not overlap at the broker. A send that times out may still be
  stored by the broker later; the request was answered 503 and a retry adds a copy marked with the same `Http-Dedup-Id`
  only if the sender used an idempotency key.
- With `POLL_EMIT=all` and `ID_FIELD`, a record whose content did not change keeps the same dedup id, so on NATS the
  stream drops the repeat within its duplicate window.
- A polled record that the broker refuses as too large keeps its batch held, and polling stops making progress until
  the broker's limit is raised; each tick logs the refusal and counts a failed poll.
- The poll memory is in the process: it is lost on restart (every record is published once more).
- `MAX_IN_FLIGHT` counts requests while their bodies are read, so slow senders can take slots; `REQUEST_TIMEOUT_MS`
  bounds how long.

## Tests

```bash
npm install
npm test          # unit tests, no network
```

End to end (real NATS and Kafka; it stops and starts the NATS container):

```bash
docker run -d --name nats-e2e -p 4222:4222 nats:2 -js --user e2e --pass e2e-pass
# Kafka with PLAINTEXT on 9092 and SASL/PLAIN (user e2e, password e2e-pass) on 9094, e.g. apache/kafka:3.9.1 with
#   KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,SASL_PLAINTEXT://:9094
#   KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092,SASL_PLAINTEXT://127.0.0.1:9094
#   KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT
#   KAFKA_SASL_ENABLED_MECHANISMS=PLAIN
#   KAFKA_LISTENER_NAME_SASL__PLAINTEXT_PLAIN_SASL_JAAS_CONFIG=org.apache.kafka.common.security.plain.PlainLoginModule required user_e2e="e2e-pass";
#   KAFKA_OPTS=-Dunused=1 (the image's start script requires the variable)
# (apache/kafka-native does not serve SASL/PLAIN: its broker closes the connection.)
SINK_DIR=../condense-http-sink-connector node test/e2e.mjs   # the sink checkout needs `npm ci`
```

`E2E_STEPS=1,2` runs some of the eight steps. Each step prints one `N ok:` line with what it measured.

## License

Apache-2.0.
