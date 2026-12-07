# condense-http-source-connector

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

Exactly one broker is used: `NATS_URL` selects NATS JetStream, `KAFKA_BROKERS` selects Kafka. When the environment holds
both (a platform that sets every broker's variables for every connector), `TARGET_BROKER=nats` or `TARGET_BROKER=kafka`
says which one; the other broker's settings are then ignored with a `warning:` log line each. Without `TARGET_BROKER`,
both set, neither set, or any setting of the broker that is not used stops the start with exit code 2.

## How the guarantee works

A webhook request is answered 200, and a polled record remembered as published, only after the broker stored it.
Delivery is at least once: a record can be stored twice. Polling holds what the broker has not taken yet in memory only
(see the last point).

A 503 promises nothing in either direction: some records of the request may already be stored, and on Kafka a send the
connector stopped waiting for may still be stored after the answer. The sender retries; on NATS a retry with the same
idempotency key and the same body lands on the copies already stored (within the stream's duplicate window).

- NATS: every record is published with a request that waits for the stream's PubAck, carries `Nats-Expected-Stream`,
  and, when it has a dedup id, `Nats-Msg-Id`. Before anything of a request is published, every record's encoded size
  (payload + headers) is checked against the server's `max_payload` and the stream's `max_msg_size`. When the check
  refuses a record, nothing of that request has been published, and the answer is 422 naming the record. A refusal by
  the stream's limit reads the stream again first, so a limit an operator just raised is used at once. If the limit is
  lowered while the connector runs, a record can pass the check and be refused by the server in the middle of a
  request: the answer is then 422 too, and the records before it are stored. A failed publish is retried
  `PUBLISH_RETRIES` times inside the request, starting from the first record the stream did not confirm. While the
  connection is known to be down, a publish is refused at once instead of being handed to the client, which would
  buffer it and send it after a reconnect.
- Kafka: records go out with `acks=-1` and the answer is waited for. Each request sends its own records, cut into
  consecutive chunks of at most `KAFKA_BATCH_BYTES` estimated bytes (value, key, header names and values, and a
  per-record and per-chunk overhead that a unit test checks is never below what kafkajs encodes), sent one after
  another, in order; requests run side by side. A chunk Kafka refuses as too large (`MESSAGE_TOO_LARGE`, which Kafka
  3.9.1 returns both for a batch over `message.max.bytes` and for one record over it; measured) is halved when it holds
  several records (`KAFKA_BATCH_BYTES` is then above the broker's limit, which is logged once), and when it holds one,
  that record is the request's too-large record: the answer is 422 naming it, the chunks before it ARE stored, and
  nothing after it is sent.
- Copies (Kafka): a chunk that failed or ran past the deadline may have been stored, in whole or (across partitions) in
  part, and a retry sends it again. So copies are possible whenever the answer was 503, or a retry happened inside a
  request that ended 200. Kafka has no deduplication across sends; every copy of a record carries the same headers,
  `Http-Dedup-Id` included when the request had an idempotency key, so a consumer can drop them.
- Kafka, idempotence: the producer is **not** idempotent, as a precaution. Reading kafkajs 2.2.4
  (`src/producer/sendMessages.js` and its EOS manager) shows the idempotent producer moving a partition's sequence
  number forward before a produce and back on any error, also after a timeout where the broker may already have
  written the batch, so a later batch could be acknowledged as a duplicate and never stored. This was **not**
  reproduced against Kafka 3.9.1: with `idempotent: true` (which kafkajs only allows with at least one retry of its
  own) e2e steps 14 and 15 stay green. kafkajs's own retries are off. The cost of the precaution is the copies above.
- Answer time: `PUBLISH_TIMEOUT_MS` is the deadline of one attempt for the whole request, on both brokers. When it
  fires, the records confirmed so far (a prefix) count as stored, nothing more of that request is sent by that
  attempt, and the retry goes on from there. Counted from the moment publishing starts, a request whose broker does
  not answer is answered 503 after at most `(PUBLISH_RETRIES + 1) x PUBLISH_TIMEOUT_MS` plus the backoffs
  (`PUBLISH_BACKOFF_MS`, doubling): 2 x 4000 + 500 = 8.5 s with the defaults. The time the sender takes to upload the
  body comes on top. When this connector receives from `condense-http-sink-connector`, keep the total below the sink's
  `HTTP_TIMEOUT_MS` (10 s by default), or the sink gives up first and sends again.
- Dedup ids. Webhook with an idempotency key (header `IDEMPOTENCY_HEADER`, default `idempotency-key`): the first 32 hex
  digits of `sha256(key + "\n" + record index + "\n" + record bytes)`. A retry of the same request (same key, same body:
  what the sink sends) gives the same ids; a reused key with a different body gives new ids, so those records are
  stored, not dropped as duplicates. Webhook without a key: none, every request is new records. Poll with `ID_FIELD` and
  `POLL_EMIT=changed`: the first 32 hex digits of `sha256(id + "\n" + record text)`. With `POLL_EMIT=all`: the same with
  the poll's time and the record's place in the response added, so every poll is stored and a held batch keeps its ids.
  Poll without `ID_FIELD`: none. On NATS the dedup id is `Nats-Msg-Id`; on both brokers it is also the `Http-Dedup-Id`
  header.
- Poll: a response is published in slices of `POLL_SLICE_RECORDS`, each its own publish with its own deadline and
  retries. A record is remembered as published once its slice is stored; the response's `ETag` is kept once all of it
  is. What the broker did not take is held in memory, exactly the records not yet stored, and published first on the
  next tick, before the API is called again, so an API that hands each record out only once loses nothing while the
  process keeps running. A held batch is lost when
  the process stops (the number dropped is logged at shutdown), and the memory of published contents too: after a
  restart every record is published once more (on NATS, with `POLL_EMIT=changed`, `Nats-Msg-Id` absorbs these within
  the duplicate window).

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
  `GET /healthz` is `200` while the process runs; `GET /readyz` is `200` while the broker connection is up and the
  connector is not stopping (for Kafka see "Operations"). Neither needs authentication.
- Before the connector reads a byte of the body: the route, the method, `Content-Encoding`, a declared
  `Content-Length` over `MAX_BODY_BYTES`, the bearer token (when `WEBHOOK_TOKEN` is set) and, with `HMAC_SECRET`, the
  signature header's presence, format and age. Only the HMAC itself is checked after the body, over the bytes as
  received. A client that sends `Expect: 100-continue` gets `100 Continue` only after these checks passed; one that
  fails them gets its answer (401, 413, ...) instead. A client that sends its body without waiting has it discarded.
- Body (`BODY_FORMAT=auto`): `Content-Type: application/x-ndjson` (also `application/jsonl`, `application/x-jsonlines`,
  `application/jsonlines`) gives one record per line; only empty lines and lines of spaces, tabs and carriage returns
  are skipped, any other line must be JSON. `application/json` with an array at the top level gives one record per
  element, each the exact text of that element; anything else is one record, bytes untouched. JSON is never
  re-serialised, so `12345678901234567890` and `1.10` arrive as written. JSON bodies must be UTF-8. Arrays and ndjson
  are split one record at a time and refused with 413 at record `MAX_RECORDS_PER_REQUEST + 1`, before the rest is
  parsed (measured: a 1 MiB array of 349,525 empty objects with the default limit is refused in 9 ms and about 2 MB of
  heap, on the development host).
- `Content-Encoding: gzip` is accepted; the body is inflated with its output limited to `MAX_BODY_BYTES` while
  inflating. Other encodings get `415`.
- `REQUEST_TIMEOUT_MS` is two timers: one for the headers (Node's `headersTimeout`, min(60 s, `REQUEST_TIMEOUT_MS`),
  checked every second), then one for the body, started when the headers are in. A request can so take up to about
  twice `REQUEST_TIMEOUT_MS` to arrive. At the default 10 s a 1 MiB body must arrive at about 105 KB/s or faster; a
  slower sender gets 408.
- Answers: `400` (empty body, no records, invalid JSON for a JSON format, invalid gzip, bad idempotency key or
  `Content-Type`), `401` (the same body for every authentication failure; the reason goes to the log, at most one line
  per second), `408` (body not received within `REQUEST_TIMEOUT_MS`), `413` (body, inflated body or record count over
  the limit), `415`, `422` (a record larger than the broker accepts, with `records`: its index in the request; on NATS
  nothing of the request was published when the size check refused it, on Kafka the chunks before it were stored; not
  retried, since retrying cannot help),
  `429` with `Retry-After: 1` (`MAX_IN_FLIGHT` requests are publishing), `503` with `Retry-After: 1` (`MAX_READING`
  bodies are being read), `503` with `Retry-After: 5` (records not stored).
- `MAX_IN_FLIGHT` counts requests past authentication and parsing, whose records are being published. `MAX_READING`
  counts requests whose body is being read after the checks above. Connections themselves are not capped by default
  (`MAX_CONNECTIONS=0`): a cap counts idle connections too, and Node keeps a connection that has sent nothing until its
  headers time out (`headersTimeout`, here min(60 s, `REQUEST_TIMEOUT_MS`)), so a few hundred idle sockets reopened in
  a loop would lock every sender out. Bounding raw connections is a job for the load balancer or proxy in front.

## Configuration

Settings come from environment variables only (a `.env` file is read for local runs). An invalid value or combination
stops the start with exit code 2 and a message that names the variable. A setting of the other mode (for example
`POLL_URL` with `MODE=webhook`) is refused rather than ignored.

### General

| Variable | Default | Meaning |
|---|---|---|
| `MODE` | `webhook` | `webhook` or `poll` |
| `TARGET_BROKER` | none | `nats` or `kafka`; needed only when both `NATS_URL` and `KAFKA_BROKERS` are set, and then the other broker's settings are ignored with a warning |
| `PORT` | `8080` | listener port: the webhook, and `/healthz` and `/readyz` in both modes |
| `METRICS_PORT` | `0` | port for Prometheus metrics on `/metrics`; `0` = off; must differ from `PORT` |
| `METRICS_HOST` | `0.0.0.0` | interface for the metrics port |
| `STARTUP_TIMEOUT_S` | `600` | how long start-up waits for the broker and the stream or topic; `0` = for ever. Refused credentials or permissions stop it at once |
| `SHUTDOWN_GRACE_MS` | `10000` | after SIGTERM or SIGINT, how long requests in progress (or the poll in progress) may take before they are answered 503 / cut |
| `KEY_FIELD` | none | dot path to the record key (`vehicleId`, `vehicle.id`): NATS subject token or Kafka key |
| `PUBLISH_RETRIES` | `1` | retries of a failed publish inside one request or poll; `0` or more |
| `PUBLISH_BACKOFF_MS` | `500` | wait before the first retry; doubles for each next one; `0` or more |
| `PUBLISH_TIMEOUT_MS` | `4000` | deadline of one publish attempt for a whole request; at least `1000` (Kafka's own ack timeout is this minus 500 ms) |

### NATS JetStream

| Variable | Default | Meaning |
|---|---|---|
| `NATS_URL` | none | server URLs, comma separated; selects NATS. A user name, password or token in the URL is refused (use `NATS_AUTH_MECHANISM`) |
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
| `KAFKA_BOOTSTRAP_SERVERS` | none | alias of `KAFKA_BROKERS`; both set to different values is refused |
| `OUTPUT_TOPIC` | required | the topic; it must exist (start-up waits for it, and the producer does not create topics) |
| `KAFKA_TOPIC` | none | alias of `OUTPUT_TOPIC`; both set to different values is refused |
| `KAFKA_USERNAME` | none | SASL user name (set with `KAFKA_PASSWORD`) |
| `KAFKA_PASSWORD` | none | SASL password |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` | `scram-sha-512`, `scram-sha-256` or `plain` |
| `KAFKA_SSL` | `false` | use TLS |
| `KAFKA_CLIENT_ID` | `condense-http-source` | Kafka client id |
| `KAFKA_BATCH_BYTES` | `900000` | most estimated bytes in one produce request (a chunk of a request's records); keep it below the broker's `message.max.bytes`; from `1024` to `67108864` |

### Webhook (`MODE=webhook`)

| Variable | Default | Meaning |
|---|---|---|
| `WEBHOOK_PATH` | `/` | path that takes data |
| `WEBHOOK_TOKEN` | none | required bearer token (`Authorization: Bearer <token>`), compared in constant time |
| `HMAC_SECRET` | none | shared secret of the sink's signature; with `WEBHOOK_TOKEN` too, both must pass |
| `ALLOW_UNAUTHENTICATED` | `false` | must be `true` to start without `WEBHOOK_TOKEN` and `HMAC_SECRET` |
| `SIGNATURE_HEADER` | `x-signature` | header carrying `t=<unix seconds>,v1=<hex>`; `none` is refused with `HMAC_SECRET` |
| `SIGNATURE_MAX_AGE_S` | `300` | oldest (or furthest in the future) signature accepted; at least `1` |
| `IDEMPOTENCY_HEADER` | `idempotency-key` | header with the sender's idempotency key (also bound into the signature); `none` turns keys off |
| `FORWARD_HEADERS` | none | request headers copied onto every record, comma separated. Credentials (`authorization`, `cookie`, the signature header), `nats-*` and the connector's own headers are refused |
| `BODY_FORMAT` | `auto` | `auto`, `ndjson`, `json-array` or `single` |
| `MAX_BODY_BYTES` | `1048576` | largest body, before and after gunzip; at most 268435456 |
| `MAX_RECORDS_PER_REQUEST` | `10000` | most records in one request; at least `1` |
| `MAX_IN_FLIGHT` | `32` | requests publishing at once (past authentication and parsing); more get 429; at least `1` |
| `MAX_READING` | `64` | requests whose body is being read after the checks that need no body; more get 503; at least `1` |
| `MAX_CONNECTIONS` | `0` | open connections; `0` = no cap. A cap counts idle connections too (see "Webhook requests") |
| `REQUEST_TIMEOUT_MS` | `10000` | time for the headers and the whole body to arrive; then 408; at least `100` |

### Poll (`MODE=poll`)

| Variable | Default | Meaning |
|---|---|---|
| `POLL_URL` | required | the API to call (http or https, no user name or password in it) |
| `POLL_INTERVAL` | `30s` | Go-style duration (`500ms`, `2s`, `1m`, a bare number is seconds); at least `1s` |
| `POLL_MAX_BACKOFF` | `5m` | longest wait after failures; at least `POLL_INTERVAL` |
| `POLL_METHOD` | `GET` | `GET` or `POST` |
| `POLL_BODY` | none | request body, `POST` only (sent as `application/json` unless `POLL_HEADERS` sets `Content-Type`) |
| `POLL_HEADERS` | none | JSON object of headers sent on every call |
| `HTTP_TIMEOUT_MS` | `10000` | timeout of one call, body included; at least `100` |
| `HTTP_USER_AGENT` | `condense-http-source/<version>` | `User-Agent` of the calls |
| `OAUTH2_TOKEN_URL` | none | turns on OAuth 2.0 client credentials |
| `OAUTH2_CLIENT_ID` | none | client id |
| `OAUTH2_CLIENT_SECRET` | none | client secret |
| `OAUTH2_SCOPE` | none | scope |
| `OAUTH2_AUDIENCE` | none | audience |
| `OAUTH2_AUTH_METHOD` | `basic` | `basic` (HTTP Basic) or `post` (in the form) |
| `RECORDS_PATH` | none | dot path to the array of records in the response; empty = the response itself (an array gives its elements, anything else one record) |
| `ID_FIELD` | none | dot path to each record's id |
| `POLL_EMIT` | `changed` with `ID_FIELD` | `changed` (one record per id per response, its last occurrence, only when its content changed) or `all` (every record of every poll); needs `ID_FIELD` |
| `POLL_REMEMBER` | `100000` | most ids whose last content is remembered; the one updated longest ago is forgotten first; at least `1` |
| `POLL_MAX_BYTES` | `10485760` | largest response read; from `1` to `1073741824` |
| `POLL_SLICE_RECORDS` | `1000` | records per publish call; each slice has its own deadline and retries and is remembered once stored; from `1` to `1000000` |

Poll details: redirects are not followed (a 3xx is a failed poll). `ETag` is sent back as `If-None-Match`, and `304`
publishes nothing. A response that is not JSON, or has no array at `RECORDS_PATH`, is a failed poll and nothing is
published. After a failed call (no answer, any non-2xx answer other than 304, a response that cannot be read) the wait
doubles, from `POLL_INTERVAL` up to `POLL_MAX_BACKOFF`; `Retry-After` is honoured when it is longer (up to one day);
the first success returns to `POLL_INTERVAL`. 401 and 403 are logged with a hint to fix the credentials and retried at
the backed-off pace. A broker failure is retried at `POLL_INTERVAL`, with the held batch first. A record the broker will
never take (too large) is dropped with a log line and counted in `condense_http_source_records_dropped_total
{reason="too_large"}`; the rest of the batch is published and polling goes on. Ticks never overlap.

## Operations

- Logs: one line per event on stdout. Tokens, secrets, signatures and passwords are not logged; `POLL_URL` is logged as
  its origin only. Text that comes from outside (an OAuth token endpoint's error, a record id) is logged escaped as a
  JSON string; request paths and header values are not logged. Refused requests give at most one `401` line per
  second, with the number left out since the last line.
- Metrics (`METRICS_PORT`): `condense_http_source_info{version}`, `condense_http_source_up`,
  `condense_http_source_records_published_total{mode}`, `condense_http_source_records_dropped_total{reason}`,
  `condense_http_source_requests_total{status}`, `condense_http_source_polls_total{outcome}` (`ok`, `not_modified`,
  `failed`), `condense_http_source_publish_failures_total` (requests or polls whose records could not all be stored
  after every retry), `condense_http_source_last_publish_timestamp_seconds`, `condense_http_source_kafka_sends_total` (produce calls to Kafka:
  one per chunk, halves of a refused chunk included).
- `/readyz` and `condense_http_source_up`: on NATS they follow the connection (the client reports a disconnect at
  once). On Kafka, kafkajs reports no lost connection while nothing is sent: they turn 503 / 0 when a chunk send
  failed or ran past its request's deadline, and back to 200 / 1 when a chunk is stored or the topic's metadata, asked
  for every 5 s while down, is answered. With the broker stopped, how long that takes depends on kafkajs's connection
  attempts (e2e step 14 prints it).
- SIGTERM or SIGINT: new requests get 503 and `/readyz` 503; requests in progress get up to `SHUTDOWN_GRACE_MS`; then the
  broker connection is drained and closed, with what is left of the grace (at least 1 s) for that; the process exits
  0. The time limit on the drain is a precaution: a drain hanging on a NATS server that is down was not reproduced
  (e2e step 12 passes with it removed too). Polled records still held for the broker are dropped (logged).
- Image: `node:22-alpine`, runs as the `node` user, `EXPOSE 8080`, `LICENSE` included.

## Limits and what it does not do

- TLS on the listener is not built in: terminate TLS in front of it.
- Memory held for bodies is at most `MAX_READING` x `MAX_BODY_BYTES` (64 MiB with the defaults), plus the inflated
  bodies and records of requests being parsed and published. With `WEBHOOK_TOKEN` set, a client without the token
  never gets a reading slot. With `HMAC_SECRET` only, a client without the secret can send a well-formed, fresh but
  forged signature header and so take a reading slot for up to `REQUEST_TIMEOUT_MS`: on a hostile network, use a token
  as well, or a proxy in front.
- Connections are not capped by default (see "Webhook requests"): an idle-connection flood is for the load balancer or
  proxy in front.
- With both `WEBHOOK_TOKEN` and `HMAC_SECRET`, a wrong token is refused before the body and a wrong HMAC after it: the
  answer is the same, the time it takes is not.
- No pagination or cursors for polling, no GTFS-Realtime or Avro decoding (DECISIONS.md D3).
- On NATS, ordering within a request holds when every publish succeeds. When a publish in the middle of a request
  fails, records after it may already be stored; the retry sends the failed record and everything after it again (with
  a dedup id the stream drops the copies; without one they are stored twice, and the retried record lands after them).
- On Kafka, copies are possible (see "How the guarantee works"), and a too-large record does not undo the chunks before
  it: they are stored, and when the sender sends the request again they become marked copies.
- Kafka record batches are much larger than the body: every record carries the `Http-*` headers. Measured with
  kafkajs's encoder, a 1 MiB ndjson body of 9,362 small records (sink-style idempotency key) encodes to 3,070,793 bytes,
  about 2.9 times the body and three times Kafka's default `message.max.bytes` (1,048,588). Such a request is sent in
  chunks of `KAFKA_BATCH_BYTES` (900,000 estimated bytes by default; e2e step 16 prints how many produce calls one such request took).
- The poll memory and a held poll batch are in the process: both are lost on restart.
- With `POLL_EMIT=all` or without `ID_FIELD`, a record too large for the broker is dropped again (and logged) on every
  poll that returns it.

## Tests

```bash
npm install
npm test          # unit tests, no network
```

End to end (real NATS and Kafka; it stops and starts the NATS and Kafka containers):

```bash
docker run -d --name nats-e2e -p 4222:4222 nats:2 -js --user e2e --pass e2e-pass
# Kafka (container kafka-e2e) with PLAINTEXT on 9092 and SASL/PLAIN (user e2e, password e2e-pass) on 9094, e.g.
# apache/kafka:3.9.1 with
#   KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,SASL_PLAINTEXT://:9094
#   KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092,SASL_PLAINTEXT://127.0.0.1:9094
#   KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT
#   KAFKA_SASL_ENABLED_MECHANISMS=PLAIN
#   KAFKA_LISTENER_NAME_SASL__PLAINTEXT_PLAIN_SASL_JAAS_CONFIG=org.apache.kafka.common.security.plain.PlainLoginModule required user_e2e="e2e-pass";
#   KAFKA_OPTS=-Dunused=1 (the image's start script requires the variable)
# (apache/kafka-native does not serve SASL/PLAIN: its broker closes the connection.)
SINK_DIR=../condense-http-sink-connector E2E_IPTABLES=1 node test/e2e.mjs   # the sink checkout needs `npm ci`
```

Steps 1-8 are in `test/e2e.mjs`, 9-15 in `test/e2e-more.mjs`, 16-22 in `test/e2e-limits.mjs`. Step 15 drops the
broker's answers with `sudo iptables`; without `E2E_IPTABLES=1` it is skipped. `E2E_STEPS=1,2` runs some steps. Each
step prints one `N ok:` line with what it measured; steps whose "once" depends on NATS deduplication print the stream's
duplicate window and how long the step took.

## License

Apache-2.0.
