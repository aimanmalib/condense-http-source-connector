<p align="center"><img src="docs/brand/logo.svg" width="112" height="112" alt="Condense HTTP Source Connector"></p>

<h1 align="center">Condense HTTP Source Connector</h1>

<p align="center"><a href="https://github.com/aimanmalib/condense-http-source-connector/actions/workflows/test.yml"><img src="https://github.com/aimanmalib/condense-http-source-connector/actions/workflows/test.yml/badge.svg" alt="test"></a> <a href="https://github.com/aimanmalib/condense-http-source-connector/releases"><img src="https://img.shields.io/github/v/release/aimanmalib/condense-http-source-connector?color=181818" alt="release"></a> <a href="https://github.com/aimanmalib/condense-http-source-connector/pkgs/container/condense-http-source-connector"><img src="https://img.shields.io/badge/image-ghcr.io-181818" alt="container image on GHCR"></a> <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-181818" alt="Apache-2.0 licence"></a></p>

<p align="center"><b>Any webhook or REST API into NATS JetStream or Kafka, acknowledged only after the broker stored it.</b><br>
<i>Mana-mana webhook atau REST API ke NATS JetStream atau Kafka, diakui hanya selepas broker menyimpannya.</i><br>
<a href="#quick-start">Quick start</a> · <a href="#configuration">Configuration</a> · <a href="#limits">Limits</a> · <a href="#bahasa-melayu">Bahasa Melayu</a><br>
Built in Malaysia by <a href="https://aimanmalib.com">Aiman Malib</a> · <a href="https://sasateguh.com">Sasa Teguh</a></p>

A connector for [Condense](https://www.condense.io) pipelines that takes records over HTTP, from senders that post to it (webhook mode) or from an API it calls on a schedule (poll mode), and stores them in NATS JetStream (the broker Condense 3.0 embeds) or Kafka. It runs against any other NATS server or Kafka cluster too. A sender gets `200` only after the broker confirmed every record of its request; anything less is `503`. On NATS a retry with the same idempotency key lands on the copies already stored; on Kafka the copies of a retry carry the same `Http-Dedup-Id`. In end-to-end step 13, run against real NATS and Kafka brokers, 1,000 Kafka records went through [condense-http-sink-connector](https://github.com/aimanmalib/condense-http-sink-connector) into this connector and on to a NATS stream while this connector was killed with `SIGKILL` in the middle and restarted: all 1,000 arrived, each once. It is the counterpart of that sink connector, and the two share one HMAC signature scheme. This is a community project: Zeliot, which makes Condense, does not maintain it.

```mermaid
flowchart LR
  W[Webhook sender] -- "POST records" --> C[condense-http-source]
  A[REST API] -- "polled every POLL_INTERVAL" --> C
  C -- "publish, wait for the broker" --> B[(NATS JetStream stream<br/>or Kafka topic)]
  C -- "200: every record stored" --> W
  C -- "503: not stored, retry" --> W
  C -- "401: token or signature wrong" --> W
  C -- "422: a record the broker never takes" --> W
```

## What it does

- **Acknowledged after the broker stored it.** A webhook request is answered `200 {"accepted":n}` only after NATS sent a PubAck for every record, or Kafka acknowledged it with `acks=-1`. Broker down, a publish that failed or timed out, or a shutdown: `503` with `Retry-After`, nothing promised. A polled record is remembered as published only after it is stored.
- **NATS JetStream or Kafka.** `NATS_URL` writes to a JetStream stream with the setting names of the [Condense NATS connectors](https://github.com/condense-io/nats-kafka-sink-connector); every publish carries `Nats-Msg-Id`, so the stream drops the copy a retry sends. `KAFKA_BROKERS` writes to a topic; every record carries an `Http-Dedup-Id` header for consumers to drop copies, since Kafka has no deduplication across sends.
- **Webhook or poll.** `MODE=webhook` (default) listens for `POST`s in ndjson, a JSON array or any single body, gzip included. `MODE=poll` calls an API with headers or OAuth 2.0 client credentials, follows `ETag`, and with `ID_FIELD` publishes only records whose content changed.
- **Records arrive as written.** JSON is never re-serialised: an array element is stored as the exact text it had, so `12345678901234567890` and `1.10` keep their text. Binary bodies are stored byte for byte.
- **Authentication before the body.** A bearer token, the sink's HMAC-SHA256 signature over the bytes on the wire, or both. The token and the signature header's form and age are checked before a byte of the body is read; a listener without either does not start unless told to.
- **Bounded.** Limits for body size (enforced while reading and while inflating gzip), records per request (counted while splitting), bodies being read, requests publishing, and body arrival time. Kafka sends are cut into chunks below the broker's message size before they go out.
- **Operable.** `/healthz`, `/readyz`, Prometheus metrics on a separate port, a graceful shutdown on `SIGTERM`, and no secret, signature or raw text from a sender in the log.

## Quick start

```bash
cd examples/quickstart
docker compose up --build -d
```

This starts NATS with JetStream, creates a stream `EVENTS` for `events.>`, and runs the connector in webhook mode with the token `quickstart-token` and `KEY_FIELD=vehicleId`.

Then send two records and read one back:

```bash
TOKEN=quickstart-token
curl -s -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/x-ndjson" \
  --data-binary $'{"vehicleId":"V1","speed":42}\n{"vehicleId":"V2","speed":17}\n' http://localhost:8080/
docker compose run --rm stream nats --server nats://nats:4222 stream get EVENTS 2
```

A real run:

<p align="center"><img src="docs/images/quickstart.png" width="720" alt="Terminal output of the quickstart: curl posts two ndjson records with a bearer token and gets {&quot;accepted&quot;:2}; record 2 read back from stream EVENTS is on subject events.in.V2 with headers Http-Source webhook, Http-Received-At and Http-Content-Type; the connector log shows it listening on port 8080 and publishing to events.in.&lt;key&gt; on stream EVENTS."></p>

<p align="center"><sub>Rendered by <a href="docs/tools/terminal_png.py"><code>docs/tools/terminal_png.py</code></a> from the session saved in <a href="docs/data/quickstart.txt"><code>docs/data/quickstart.txt</code></a>.</sub></p>


Stop with `docker compose down -v`.

## Run it

```bash
npm install
cp .env.example .env   # fill in the broker and the webhook token
npm start
```

With Docker:

```bash
docker build -t condense-http-source .
docker run --env-file .env -p 8080:8080 condense-http-source
```

From the first release, each release is published as `ghcr.io/aimanmalib/condense-http-source-connector:v<version>`, `:<version>` and, for the newest, `:latest`.

In Condense, publish this repository (or your fork) as an **Input Connector** and set the variables below as its ENVs. Use the Password type for `WEBHOOK_TOKEN`, `HMAC_SECRET`, `KAFKA_PASSWORD`, `NATS_PASSWORD`, `NATS_TOKEN` and the other NATS credentials, `OAUTH2_CLIENT_SECRET`, and for `POLL_HEADERS` when it holds a key. The connector has been tested against NATS 2.15 and Kafka 3.9.1, not yet inside a Condense workspace. In webhook mode the HTTP port must be reachable from the senders; in Condense that is the "Expose HTTP(s)" setting of a custom application, which the author has not tried yet.

## Configuration

Settings come from environment variables only (a `.env` file is read for local runs). An invalid value or combination stops the start with exit code 2 and a message that names the variable. A setting of the other mode (for example `POLL_URL` with `MODE=webhook`) is refused rather than ignored. Every time and size setting has an upper bound, so no timer can overflow.

### Webhook (`MODE=webhook`, the default)

| Variable | Default | Meaning |
|---|---|---|
| `MODE` | `webhook` | `webhook` or `poll` |
| `PORT` | `8080` | listener port: the webhook, and `/healthz` and `/readyz` in both modes; from `1` to `65535` |
| `WEBHOOK_PATH` | `/` | path that takes data |
| `WEBHOOK_TOKEN` | none | required bearer token (`Authorization: Bearer <token>`), compared in constant time, checked before the body is read |
| `HMAC_SECRET` | none | shared secret of the sink's signature; with `WEBHOOK_TOKEN` too, both must pass |
| `ALLOW_UNAUTHENTICATED` | `false` | must be `true` to start without `WEBHOOK_TOKEN` and `HMAC_SECRET` |
| `SIGNATURE_HEADER` | `x-signature` | header carrying `t=<unix seconds>,v1=<hex>`; `none` is refused with `HMAC_SECRET` |
| `SIGNATURE_MAX_AGE_S` | `300` | oldest (or furthest in the future) signature accepted; from `1` to `86400` |
| `IDEMPOTENCY_HEADER` | `idempotency-key` | header with the sender's idempotency key (also bound into the signature); `none` turns keys off |
| `FORWARD_HEADERS` | none | request headers copied onto every record, comma separated. Credentials (`authorization`, `cookie`, the signature header), `nats-*` and the connector's own headers are refused |
| `BODY_FORMAT` | `auto` | `auto`, `ndjson`, `json-array` or `single` |
| `MAX_BODY_BYTES` | `1048576` | largest body, before and after gunzip; from `1` to `268435456` |
| `MAX_RECORDS_PER_REQUEST` | `10000` | most records in one request; from `1` to `1000000` |
| `MAX_IN_FLIGHT` | `32` | requests publishing at once (past authentication and parsing); more get 429; from `1` to `100000` |
| `MAX_READING` | `64` | requests whose body is being read after the checks that need no body; more get 503; from `1` to `100000` |
| `MAX_CONNECTIONS` | `0` | open connections; `0` = no cap, at most `1000000`. A cap counts idle connections too (see [Limits](#limits)) |
| `REQUEST_TIMEOUT_MS` | `10000` | time for the headers, then again for the body; then 408; from `100` to `3600000` |

### Poll (`MODE=poll`)

| Variable | Default | Meaning |
|---|---|---|
| `POLL_URL` | required | the API to call (http or https, no user name or password in it) |
| `POLL_INTERVAL` | `30s` | Go-style duration (`500ms`, `2s`, `1m`, `6h`, a bare number is seconds); from `1s` to `24h` |
| `POLL_MAX_BACKOFF` | `5m` | longest wait after failures, from `1s` to `24h`; when `POLL_INTERVAL` is longer, the interval is the longest wait |
| `POLL_METHOD` | `GET` | `GET` or `POST` |
| `POLL_BODY` | none | request body, `POST` only (sent as `application/json` unless `POLL_HEADERS` sets `Content-Type`) |
| `POLL_HEADERS` | none | JSON object of headers sent on every call |
| `HTTP_TIMEOUT_MS` | `10000` | timeout of one call, body included; from `100` to `3600000` |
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
| `POLL_REMEMBER` | `100000` | most ids whose last content is remembered; the one updated longest ago is forgotten first; from `1` to `10000000` |
| `POLL_MAX_BYTES` | `10485760` | largest response read; from `1` to `1073741824` |
| `POLL_SLICE_RECORDS` | `1000` | records per publish call; each slice has its own deadline and retries and is remembered once stored; from `1` to `1000000` |

Redirects are not followed (a 3xx is a failed poll). `ETag` is sent back as `If-None-Match`, and `304` publishes nothing. A response that is not JSON, or has no array at `RECORDS_PATH`, is a failed poll and nothing is published. After a failed call the wait doubles, from `POLL_INTERVAL` up to the longest wait above; `Retry-After` is honoured when it is longer (up to one day); the first success returns to `POLL_INTERVAL`. 401 and 403 are logged with a hint to fix the credentials and retried at the backed-off pace. A broker failure is retried at `POLL_INTERVAL`, with what was not stored first, and the API is not called meanwhile. A record the broker will never take (too large) is dropped with a log line and counted; the rest is published and polling goes on. Ticks never overlap.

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
| `KAFKA_BOOTSTRAP_SERVERS` | none | alias of `KAFKA_BROKERS`; both set to different lists is refused |
| `OUTPUT_TOPIC` | required | the topic; it must exist (start-up waits for it, and the producer does not create topics) |
| `KAFKA_TOPIC` | none | alias of `OUTPUT_TOPIC`; both set to different values is refused |
| `KAFKA_USERNAME` | none | SASL user name (set with `KAFKA_PASSWORD`) |
| `KAFKA_PASSWORD` | none | SASL password |
| `KAFKA_SASL_MECHANISM` | `scram-sha-512` | `scram-sha-512`, `scram-sha-256` or `plain` |
| `KAFKA_SSL` | `false` | use TLS |
| `KAFKA_CLIENT_ID` | `condense-http-source` | Kafka client id |
| `KAFKA_BATCH_BYTES` | `900000` | most estimated bytes in one produce request (a chunk of a request's records); keep it below the broker's `message.max.bytes`; from `1024` to `67108864` |

### Publishing (both brokers)

| Variable | Default | Meaning |
|---|---|---|
| `TARGET_BROKER` | none | `nats` or `kafka`; needed only when both `NATS_URL` and `KAFKA_BROKERS` are set, and then the other broker's settings are ignored with a `warning:` log line each |
| `KEY_FIELD` | none | dot path to the record key (`vehicleId`, `vehicle.id`): NATS subject token or Kafka key |
| `PUBLISH_RETRIES` | `1` | retries of a failed publish inside one request or poll slice; from `0` to `100`, and `PUBLISH_BACKOFF_MS` x 2^(`PUBLISH_RETRIES` - 1) at most `3600000` |
| `PUBLISH_BACKOFF_MS` | `500` | wait before the first retry; doubles for each next one; from `0` to `3600000` |
| `PUBLISH_TIMEOUT_MS` | `4000` | deadline of one publish attempt for a whole request; from `1000` to `3600000` |

### Operations

| Variable | Default | Meaning |
|---|---|---|
| `METRICS_PORT` | `0` | port for Prometheus metrics on `/metrics`; `0` = off; must differ from `PORT`; at most `65535` |
| `METRICS_HOST` | `0.0.0.0` | interface for the metrics port |
| `STARTUP_TIMEOUT_S` | `600` | how long start-up waits for the broker and the stream or topic; `0` = for ever, at most `604800`. Refused credentials or permissions stop it at once |
| `SHUTDOWN_GRACE_MS` | `10000` | after `SIGTERM` or `SIGINT`, how long requests or the poll in progress may take; from `0` to `3600000` |

- Logs: one line per event on stdout. Tokens, secrets, signatures and passwords are not logged; `POLL_URL` is logged as its origin only. Text that comes from outside (an OAuth token endpoint's error, a record id) is logged escaped as a JSON string; request paths and header values are not logged. Refused requests give at most one `401` line per second, with the number left out since the last line.
- `/readyz`: on NATS it follows the connection (the client reports a disconnect at once). On Kafka, kafkajs reports no lost connection while nothing is sent: `/readyz` turns 503 when a chunk send failed or ran past its request's deadline, and back to 200 when a chunk is stored or the topic's metadata, asked for every 5 s while down, is answered.
- `SIGTERM` or `SIGINT`: new requests get 503 and `/readyz` 503; requests and the poll in progress get up to `SHUTDOWN_GRACE_MS`; then publishing in flight is cut (both drivers stop between chunks or windows and during one), the broker connection is drained and closed with what is left of the grace (at least 1 s), and the process exits 0. The time limit on the drain is a precaution: a drain hanging on a NATS server that is down was not reproduced. Polled records still held for the broker are dropped, and the number is logged.

## How the guarantee works

A webhook request is answered 200, and a polled record remembered as published, only after the broker stored it. Delivery is at least once: a record can be stored more than once. A `503` promises nothing in either direction: some records of the request may already be stored, and a send the connector stopped waiting for may still be stored after the answer. The sender retries; on NATS a retry with the same idempotency key and the same body lands on the copies already stored, within the stream's duplicate window.

- **NATS.** Every record is published with a request that waits for the stream's PubAck, carries `Nats-Expected-Stream` and, when it has a dedup id, `Nats-Msg-Id`. Before anything of a request is published, every record's encoded size (payload and headers) is checked against the server's `max_payload` and the stream's `max_msg_size`. When the check refuses a record, nothing of that request has been published, and the answer is `422` naming the record. A refusal that rests on the stream's limit is answered `422` only after the stream was read again by a read that started after the request was refused, so a limit an operator just raised is used. Such reads are shared by the requests waiting for one and start at most once a second, which can add up to a second to those requests; if the read does not finish before the request's deadline the answer is `503`, not `422`. If the limit is lowered while the connector runs, a record can pass the check and be refused by the server in the middle of a request: the answer is then `422` with the records before it stored. A failed publish is retried `PUBLISH_RETRIES` times inside the request, starting from the first record the stream did not confirm. While the connection is known to be down, a publish is refused at once instead of being buffered by the client.
- **Kafka.** Each request sends its own records, cut into consecutive chunks of at most the batch size in estimated bytes (value, key, header names and values, plus a per-record and per-chunk overhead that a unit test checks against kafkajs's own encoder), one after another, in order; requests run side by side. The batch size starts at `KAFKA_BATCH_BYTES`. When Kafka refuses a chunk of several records as too large (`MESSAGE_TOO_LARGE`, which Kafka 3.9.1 returns both for a batch over `message.max.bytes` and for one record over it; measured), the broker's limit is below the batch size: the connector halves it (never below the largest record of that chunk), logs the new value once, cuts the rest of the request again, and keeps the lower size for later requests. When Kafka refuses a chunk of one record, that record is the request's too-large record: the answer is `422` naming it, the chunks before it are stored, and nothing after it is sent.
- **Copies on Kafka.** Kafka appends per partition and kafkajs reports the first error, so a chunk that failed, ran past the deadline or was refused as too large may already be stored on some partitions. Its records are sent again: by the retry after a failure or timeout, by the smaller chunks after a too-large refusal. So copies can occur whenever the answer was `503`, a retry happened inside a request that ended `200`, or the batch size was lowered during a `200`. In the `422` case, records after the too-large one that shared its last refused chunk may already be stored. Every copy of a record carries the same headers, `Http-Dedup-Id` included when the request had an idempotency key, so a consumer can drop them.
- **Kafka, idempotence.** The producer is not idempotent, as a precaution. Reading kafkajs 2.2.4 (`src/producer/sendMessages.js` and its EOS manager) shows the idempotent producer moving a partition's sequence number forward before a produce and back on any error, also after a timeout where the broker may already have written the batch, so a later batch could be acknowledged as a duplicate and never stored. This was not reproduced against Kafka 3.9.1: with `idempotent: true` (which kafkajs only allows with at least one retry of its own) end-to-end steps 14 and 15 stay green. kafkajs's own retries are off. The cost of the precaution is the copies above.
- **Answer time.** `PUBLISH_TIMEOUT_MS` is the deadline of one attempt for the whole request, on both brokers. When it fires, the records confirmed so far (a prefix) count as stored, nothing more of that request is sent by that attempt, and the retry goes on from there. Counted from the moment publishing starts, a request whose broker does not answer is answered `503` after at most `(PUBLISH_RETRIES + 1) x PUBLISH_TIMEOUT_MS` plus the backoffs (`PUBLISH_BACKOFF_MS`, doubling): 2 x 4000 + 500 = 8.5 s with the defaults. The time the sender takes to upload the body comes on top.
- **Dedup ids.** Webhook with an idempotency key (header `IDEMPOTENCY_HEADER`): the first 32 hex digits of `sha256(key + "\n" + record index + "\n" + record bytes)`. A retry of the same request (same key, same body) gives the same ids; a reused key with a different body gives new ids, so those records are stored, not dropped as duplicates. Webhook without a key: none. Poll with `ID_FIELD` and `POLL_EMIT=changed`: the first 32 hex digits of `sha256(id + "\n" + record text)`; with `POLL_EMIT=all` the poll's time and the record's place in the response are added, so every poll is stored and a held slice keeps its ids. Poll without `ID_FIELD`: none. On NATS the dedup id is `Nats-Msg-Id`; on both brokers it is also the `Http-Dedup-Id` header.
- **Poll.** A response is published in slices of `POLL_SLICE_RECORDS`, each its own publish with its own deadline and retries. A record is remembered as published once its slice is stored; the response's `ETag` is kept once all of it is. What the broker did not take is held in memory, exactly the records not yet stored, and published first on the next tick, before the API is called again. A held batch is lost when the process stops, and the memory of published contents too: after a restart every record is published once more (on NATS, with `POLL_EMIT=changed`, `Nats-Msg-Id` absorbs these within the duplicate window).

### Requests and answers

- Routes: `POST <WEBHOOK_PATH>` takes data; other methods on it get `405` with `Allow: POST`; other paths `404`. `GET /healthz` is `200` while the process runs; `GET /readyz` is `200` while the broker connection is up and the connector is not stopping. Neither needs authentication.
- Before the connector reads a byte of the body: the route, the method, `Content-Encoding`, a declared `Content-Length` over `MAX_BODY_BYTES`, the bearer token (when `WEBHOOK_TOKEN` is set) and, with `HMAC_SECRET`, the signature header's presence, format and age. Only the HMAC itself is checked after the body, over the bytes as received. A client that sends `Expect: 100-continue` gets `100 Continue` only after these checks passed; one that fails them gets its answer instead.
- Body (`BODY_FORMAT=auto`): `Content-Type: application/x-ndjson` (also `application/jsonl`, `application/x-jsonlines`, `application/jsonlines`) gives one record per line; only empty lines and lines of spaces, tabs and carriage returns are skipped, any other line must be JSON. `application/json` with an array at the top level gives one record per element, each the exact text of that element; anything else is one record, bytes untouched. JSON bodies must be UTF-8. Arrays and ndjson are split one record at a time and refused with `413` at record `MAX_RECORDS_PER_REQUEST + 1`, before the rest is parsed.
- `Content-Encoding: gzip` is accepted; the body is inflated with its output limited to `MAX_BODY_BYTES` while inflating. Other encodings get `415`.
- `REQUEST_TIMEOUT_MS` is two timers: one for the headers (Node's `headersTimeout`, the smaller of 60 s and `REQUEST_TIMEOUT_MS`, checked every second), then one for the body, started when the headers are in. A request can so take up to about twice `REQUEST_TIMEOUT_MS` to arrive. At the default 10 s, a 1 MiB body must arrive at about 105 KB/s or faster; a slower sender gets `408`.
- Answers: `400` (empty body, no records, invalid JSON for a JSON format, invalid gzip, bad idempotency key or `Content-Type`), `401` (the same body for every authentication failure; the reason goes to the log), `408`, `413` (body, inflated body or record count over the limit), `415`, `422` (a record larger than the broker accepts, with `records`: its index in the request; not retried, since retrying cannot help), `429` with `Retry-After: 1` (`MAX_IN_FLIGHT` requests are publishing), `503` with `Retry-After: 1` (`MAX_READING` bodies are being read), `503` with `Retry-After: 5` (records not stored).

### Record headers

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

On NATS, with `KEY_FIELD`, a record whose field holds a string or number goes to `<NATS_SUBJECT>.<token>`: the value itself when it matches `[A-Za-z0-9_-]{1,64}`, otherwise the first 16 hex digits of its SHA-256. Other records go to `NATS_SUBJECT`. On Kafka the field's value (as text) is the record key, or null.

## Sink to source

[condense-http-sink-connector](https://github.com/aimanmalib/condense-http-sink-connector) reads Kafka or NATS and posts the records; this connector receives them and writes them to a broker. Chained, they move records between two brokers, or two sites, over HTTP. End-to-end steps 5, 13 and 18 run this chain with the sink v0.6.0.

| Sink (sender) | Source (receiver) |
|---|---|
| `HTTP_URL=https://<source host>/` (the `WEBHOOK_PATH`) | `MODE=webhook` |
| `HMAC_SECRET=<shared secret>` | `HMAC_SECRET=<the same secret>` |
| `HTTP_COMPRESS=gzip` (optional) | gzip accepted; the signature covers the compressed bytes |
| idempotency key on (default) | `IDEMPOTENCY_HEADER=idempotency-key` (default): the key is bound into the signature and gives the dedup ids |
| `BODY_FORMAT=ndjson` (default) | `BODY_FORMAT=auto` (default) reads it as ndjson |
| `HTTP_TIMEOUT_MS` (10 s default) | keep the answer time of [How the guarantee works](#how-the-guarantee-works) below it |

The sink treats `400` and `422` as bad records: a record this connector's broker will never take (`422`) is dead-lettered or dropped by the sink, and the rest of its batch arrives (step 18). Everything else, `503` included, the sink retries with the same idempotency key, which NATS absorbs (steps 5 and 13).

## Metrics

On `METRICS_PORT` (off by default), `/metrics` in Prometheus text:

| Metric | Meaning |
|---|---|
| `condense_http_source_info{version}` | connector version |
| `condense_http_source_up` | 1 while the broker connection is up (as `/readyz`) |
| `condense_http_source_records_published_total{mode}` | records the broker confirmed as stored, by `webhook` or `poll` (NATS duplicates included) |
| `condense_http_source_records_dropped_total{reason}` | polled records dropped because the broker will never take them (`too_large`) |
| `condense_http_source_requests_total{status}` | webhook answers by HTTP status |
| `condense_http_source_polls_total{outcome}` | polls by outcome: `ok`, `not_modified`, `failed` |
| `condense_http_source_publish_failures_total` | requests or poll slices whose records could not all be stored after every retry |
| `condense_http_source_kafka_sends_total` | produce calls to Kafka: one per chunk |
| `condense_http_source_last_publish_timestamp_seconds` | Unix time of the last successful publish |

## Tests

```bash
npm install
npm test                       # unit tests, no network
bash scripts/e2e-brokers.sh    # NATS 2.15 (nats-e2e) and Kafka 3.9.1 (kafka-e2e) in Docker
git clone --depth 1 --branch v0.6.0 https://github.com/aimanmalib/condense-http-sink-connector.git ../sink && (cd ../sink && npm ci)
SINK_DIR=../sink E2E_IPTABLES=1 node test/e2e.mjs
```

The end-to-end test stops and starts both containers, and step 15 drops the broker's answers with `sudo iptables` (skipped without `E2E_IPTABLES=1`). `E2E_STEPS=1,2` runs some steps. Steps 1 to 8 are in `test/e2e.mjs`, 9 to 15 in `test/e2e-more.mjs`, 16 to 24 in `test/e2e-limits.mjs`. Each prints one `N ok:` line with what it measured; steps whose "once" depends on NATS deduplication print the stream's duplicate window and how long the step took.

1. Webhook to NATS: 500 records from 5 concurrent requests in mixed formats, in order per request, bytes identical.
2. NATS down: requests get 503; back up, the same requests get 200; each record stored once.
3. A request sent again after its 200: nothing added on NATS; marked copies on Kafka.
4. Webhook to Kafka with `KEY_FIELD`; an unknown topic and a wrong SASL password stop the start.
5. Bridge: sink (Kafka, HMAC, gzip) to this connector to NATS, the connector stopped for 10 s in the middle: every record once.
6. Poll: only changed records, backoff on API failure, a broker outage loses nothing, a restart is absorbed by `Nats-Msg-Id`.
7. Authentication: no token, wrong token, stale and wrong signatures get the same 401; nothing published.
8. `SIGTERM` during traffic: requests in flight answered, later ones 503, exit code 0.
9. One idempotency key, two bodies: both stored; the same body again: not stored twice.
10. Senders with forged signatures and unfinished bodies do not take the publishing slots of a signed sender.
11. A record over the stream's `max_msg_size`: 422, not retried.
12. `SIGTERM` while NATS is down: exit code 0 within the grace.
13. Bridge with the connector killed (`SIGKILL`) mid-traffic: every record once.
14. Kafka stopped and started: 503 in bounded time, then 200; every record there, every copy marked.
15. The broker's answers dropped while it keeps writing: every record answered 200 is there, every copy marked.
16. A 1 MiB body to a 3-partition topic: 200, every record once, exactly the produce calls `chunks()` predicts.
17. NATS, one record over `max_msg_size` in the middle of a request: 422 naming it, nothing stored.
18. Bridge with one oversized record: the sink drops exactly that record, the rest arrive once.
19. 300 idle and 100 slow-header connections held open: 50 signed requests all get 200.
20. 200 concurrent one-record requests to Kafka: all 200, one produce call each.
21. 32 concurrent 1 MiB bodies to Kafka: all 200, every record there; no copies when no chunk had to be resent.
22. Poll of a 5 MB response (50,000 records) to Kafka in slices of 1000: every record once, the API polled again.
23. A topic with `max.message.bytes` 200000: a 1 MiB body stored completely after the batch size is lowered (logged once per new value), a later body without a new lowering, a 300 kB record answered 422.
24. NATS: the stream's `max_msg_size` raised while the connector runs: the next request with a record between the two limits gets 200.

Each guarantee has a mutation that removes it from a copy of the code; the test named must then fail ([CONTRIBUTING.md](CONTRIBUTING.md) has the commands):

| Mutation (`scripts/mutate.mjs`) | Removes | End-to-end step that fails |
|---|---|---|
| `a` | answering 200 only after the publish | 2 |
| `b` | the record bytes in the webhook dedup id | 9 |
| `c` | the HMAC check after the body | 7 |
| `d2` | holding a failed poll slice | 6 |
| `e` | counting only publishing requests in `MAX_IN_FLIGHT` | 10 |
| `h` | no default connection cap, and `MAX_READING` | 19 |
| `i` | the NATS size check before publishing | 17 |
| `k` | Kafka chunking and the lowering of the batch size | 16 |
| `l` | poll slices | none: a unit test |
| `m` | reading the stream's limit again before a 422 | 24 |
| `n` | keeping the lowered Kafka batch size for later requests | 23 |
| `o` | cutting a Kafka chunk in flight at shutdown | none: unit tests |

Each mutation also turns at least one unit test red.

The two precautions, `f` (an idempotent Kafka producer) and `g` (no time limit on the NATS drain), leave every test green.

## Limits

- TLS on the listener is not built in: terminate TLS in front of it.
- Memory held for bodies is at most `MAX_READING` x `MAX_BODY_BYTES` (64 MiB with the defaults), plus the inflated bodies and records of requests being parsed and published. With `WEBHOOK_TOKEN` set, a client without the token never gets a reading slot. With `HMAC_SECRET` only, a client without the secret can send a well-formed, fresh but forged signature header and so take a reading slot for up to `REQUEST_TIMEOUT_MS`: on a hostile network, use a token as well, or a proxy in front.
- Connections are not capped by default (`MAX_CONNECTIONS=0`). A cap counts idle connections too, and Node keeps a connection that has sent nothing until its headers time out, so a few hundred idle sockets reopened in a loop would lock every sender out. Bounding raw connections is a job for the load balancer or proxy in front.
- With both `WEBHOOK_TOKEN` and `HMAC_SECRET`, a wrong token is refused before the body and a wrong HMAC after it: the answer is the same, the time it takes is not.
- On NATS, ordering within a request holds when every publish succeeds. When a publish in the middle of a request fails, records after it may already be stored; the retry sends the failed record and everything after it again (with a dedup id the stream drops the copies; without one they are stored twice, and the retried record lands after them).
- On Kafka, copies are possible (see [How the guarantee works](#how-the-guarantee-works)), and ordering has the same caveat: a chunk the connector stopped waiting for may still be stored after a retry stored later records, so within one partition an original can land after records that came after it in the request.
- Kafka record batches are larger than the body, because every record carries the `Http-*` headers: a body under `MAX_BODY_BYTES` can encode to more than Kafka's default `message.max.bytes` (1,048,588). That is why a request is sent in chunks of `KAFKA_BATCH_BYTES` estimated bytes, and a unit test checks the estimate against kafkajs's own encoder (it is never below the encoded size). End-to-end step 16 sends a 1 MiB body of 9,057 records to a broker with the default limit: 4 produce calls, every record stored once.
- No pagination or cursors for polling, no GTFS-Realtime or Avro decoding.
- The poll memory and a held poll batch are in the process: both are lost on restart. With `POLL_EMIT=all` or without `ID_FIELD`, a record too large for the broker is dropped again, and logged, on every poll that returns it.

## Bahasa Melayu

Connector ini menerima rekod melalui HTTP, sama ada pengirim menghantar `POST` kepadanya (mod webhook) atau ia memanggil sebuah API mengikut jadual (mod poll), lalu menyimpannya dalam stream NATS JetStream (broker terbina dalam Condense 3.0) atau topik Kafka. Ia dibina untuk saluran [Condense](https://www.condense.io), dan berjalan atas mana-mana pelayan NATS atau kluster Kafka.

- **Diakui hanya selepas disimpan.** Pengirim mendapat `200` hanya selepas broker mengesahkan setiap rekod permintaannya. Bila broker jatuh atau gagal, jawapannya `503` dan pengirim mencuba semula; di NATS, cubaan semula dengan idempotency key yang sama tidak menyimpan pendua.
- **NATS JetStream atau Kafka.** `NATS_URL` menulis ke stream JetStream dengan nama tetapan yang sama seperti connector NATS Condense; `KAFKA_BROKERS` menulis ke topik Kafka, dan setiap rekod membawa `Http-Dedup-Id` supaya pengguna boleh membuang pendua.
- **Webhook atau poll.** Webhook menerima ndjson, tatasusunan JSON atau satu badan apa sahaja (gzip juga). Poll memanggil API dengan header atau OAuth 2.0, mengikut `ETag`, dan dengan `ID_FIELD` hanya menerbitkan rekod yang berubah.
- **Selamat di port awam.** Token atau tandatangan HMAC (skema yang sama dengan sink) disemak sebelum badan dibaca; saiz badan, bilangan rekod dan bacaan serentak dihadkan.
- **Pasangan sink.** Bersama [condense-http-sink-connector](https://github.com/aimanmalib/condense-http-sink-connector), rekod bergerak antara dua broker melalui HTTP; dalam ujian, 1,000 rekod sampai sekali setiap satu walaupun connector ini dibunuh di tengah jalan.

Cara paling cepat mencuba: `cd examples/quickstart && docker compose up --build -d`, kemudian arahan `curl` dalam [Quick start](#quick-start). Untuk Condense, terbitkan repo ini sebagai **Input Connector** dan isi pemboleh ubah dalam jadual Configuration sebagai ENV.

## License

Apache-2.0. See [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

Made by [Aiman Malib](https://aimanmalib.com) at [Sasa Teguh](https://sasateguh.com), Malaysia.

## Work with Sasa Teguh

[![Work with Sasa Teguh: book a call](https://raw.githubusercontent.com/sasateguh/.github/main/assets/work-with-sasa-teguh.png)](https://sasateguh.com/book)

I built this project. I run [Sasa Teguh](https://sasateguh.com), a studio in Malaysia that builds websites found on Google and in AI answers, and sets up systems like this one for businesses.

[Book a call](https://sasateguh.com/book) · hello@sasateguh.com · [More from Sasa Teguh](https://github.com/sasateguh)
