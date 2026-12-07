# Decisions

Newest first. Each entry: what was decided, why, and how to undo it.

## D1 — One-way doors, answered before the first line of code (8 Dec 2026)

House rule (`~/ops/PINTU-SEHALA.md` §2): a new repo answers six questions first. This is an open-source connector, not a
product with accounts or money, so four of the six are "not applicable"; they are written down so nobody has to wonder.

| Door | Answer | Source |
|---|---|---|
| Stack | Node.js 22, plain ES modules, no build step; `kafkajs` and `@nats-io/*` clients. Same as `condense-http-sink-connector`, whose settings parser, signature scheme, OAuth client and metrics this repo reuses. Not TypeScript: PINTU-SEHALA §1 door 1 sets TypeScript for web products; this is a 600-line container with no UI, and its sibling is plain JS. | sink repo; PINTU-SEHALA §1 |
| Data + institutions | Stateless. It stores nothing: records go from an HTTP request or response straight to the broker. No tenants. | this file |
| Mobile | Not applicable. | — |
| Payments | Not applicable. Apache-2.0, free. | LICENSE |
| Hosting | Runs wherever the user runs it: a Condense custom connector, or any container runtime. Image on GHCR, public. Nothing is hosted by us. | sink repo release workflow |
| Identity | No accounts. A webhook caller proves itself with a bearer token or an HMAC signature (the sink's scheme); polling signs in to the API with headers or OAuth 2.0 client credentials. | D3 |

Undo: nothing to undo; a later decision replaces a row.

## D2 — Why this connector, and why both brokers (8 Dec 2026)

Measured on docs.condense.io, 8 Dec 2026:

- Condense 2.6.0 listed "HTTP (Input, Stream)" with **Polling and Webhook modes** and "HTTP (Output, Stream)" among about
  45 prebuilt connectors.
- The Condense 3.0.0 Library is open source and lists four connectors (Scania, NATS to MongoDB, NATS to Apache Kafka,
  Apache Kafka to NATS) plus the Data Simulator. No HTTP in either direction.
- 3.0.0 packages an **Embedded NATS JetStream Broker**; its Library treats NATS as the pipeline side ("Apache Kafka to
  NATS" is an Input, "NATS to …" are Outputs). Kafka stays available (Condense Kafka, Confluent Cloud, self-managed).

So the pair "HTTP in, HTTP out" is a gap the platform itself once filled, and a connector that speaks only Kafka does
not fit a 3.0 pipeline on the embedded broker. Decision: this connector writes to **NATS JetStream or Kafka**, with the
setting names of the Condense NATS connectors (`NATS_URL`, `STREAM_NAME`, `NATS_AUTH_MECHANISM`, `NATS_TLS_*`), and
`condense-http-sink-connector` 0.6.0 reads from both.

Undo: none needed; dropping a broker is deleting one module.

## D3 — Scope of 0.1.0 (8 Dec 2026)

Two modes, like the 2.6.0 connector: `MODE=webhook` (default) and `MODE=poll`. The full contract is `docs/SPEC.md`.
Left out on purpose until someone asks: GTFS-Realtime (protobuf) decoding, pagination and cursors for polling, Avro,
digest authentication, mutual TLS on the webhook listener (terminate TLS in front of it).

Refusals that are decisions, not gaps:

- A webhook listener with no authentication does not start unless `ALLOW_UNAUTHENTICATED=true` is set.
- A request is answered 2xx only after the broker stored every record of it. A broker that is down is answered 503 with
  `Retry-After`, never buffered in memory and never acknowledged early.
