# Contributing

Issues and pull requests are welcome.

```bash
npm install
npm test                       # unit tests, no network
bash scripts/e2e-brokers.sh    # NATS 2.15 (container nats-e2e) and Kafka 3.9.1 (kafka-e2e), plaintext 9092, SASL 9094
git clone --depth 1 --branch v0.6.0 https://github.com/aimanmalib/condense-http-sink-connector.git ../sink && (cd ../sink && npm ci)
SINK_DIR=../sink E2E_IPTABLES=1 node test/e2e.mjs   # end to end, all steps
docker rm -fv nats-e2e kafka-e2e                    # afterwards
```

The end-to-end test stops and starts both containers. `E2E_STEPS=2,9` runs some steps. Step 15 needs passwordless
`sudo iptables` and `E2E_IPTABLES=1`; without them it is skipped. `NATS_URL`, `KAFKA_BROKERS`, `KAFKA_SASL_BROKERS`,
`NATS_CONTAINER` and `KAFKA_CONTAINER` change where it looks.

A change to delivery behaviour (`src/webhook.js`, `src/publish*.js`, `src/poll.js`, `src/dedup.js`) needs a test that
fails without it. Every value an operator may want to change belongs in `src/config.js` and the configuration table in
the README; `test/readme.test.js` checks names, defaults and upper bounds against the code.

## Mutation checks

Each guarantee has a mutation in `scripts/mutate.mjs` that removes it from a copy of the code. After a change, check that
the test named still fails without its guarantee:

```bash
rm -rf /tmp/mut && cp -r . /tmp/mut
node scripts/mutate.mjs /tmp/mut a
(cd /tmp/mut && npm test; SINK_DIR=$PWD/../sink E2E_STEPS=2 node test/e2e.mjs)   # both must fail
```

| Mutation | Removes | End-to-end step that must fail |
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

`f` (an idempotent Kafka producer) and `g` (no time limit on the NATS drain) are the two precautions: every test stays
green with them, and the README says so. When a mutation reports "text not found", the code it targets changed: update
the case in `scripts/mutate.mjs` together with the code.

## README numbers

Every number in the README comes from a run, never from hand edits: the quickstart output from
`examples/quickstart` (`docker compose up --build -d`, then the `curl` shown), the end-to-end facts from
`node test/e2e.mjs`, and the Kafka batch size of a 1 MiB body from kafkajs's encoder (`kafkajs/src/protocol/recordBatch`).
After a change that affects one of them, run it again and update the README (English and Malay).

## Releases

Raise `version` in `package.json`, add the CHANGELOG entry, then push one tag `vX.Y.Z`. Wait for the release workflow
before pushing another tag: GitHub keeps one waiting run per concurrency group and cancels it when a third tag arrives.
