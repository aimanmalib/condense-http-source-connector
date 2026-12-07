#!/usr/bin/env bash
# Starts the two brokers the end-to-end test needs, as containers nats-e2e and kafka-e2e:
#   NATS 2.15 with JetStream and one user (e2e), on 4222;
#   Kafka 3.9.1 (the JVM image: kafka-native cannot do SASL/PLAIN), plaintext on 9092 and SASL/PLAIN on 9094.
#   (With SASL enabled the image's start script stops unless KAFKA_OPTS is set; any value will do.)
# Remove them afterwards with: docker rm -fv nats-e2e kafka-e2e
set -euo pipefail
PASS="${NATS_E2E_PASS:-e2e-pass}"
docker run -d --name nats-e2e -p 4222:4222 nats:2.15.3 -js --user e2e --pass "$PASS" >/dev/null
JAAS="org.apache.kafka.common.security.plain.PlainLoginModule required user_e2e=\"$PASS\";"
docker run -d --name kafka-e2e -p 9092:9092 -p 9094:9094 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,SASL_PLAINTEXT://:9094 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092,SASL_PLAINTEXT://127.0.0.1:9094 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT \
  -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN -e "KAFKA_LISTENER_NAME_SASL__PLAINTEXT_PLAIN_SASL_JAAS_CONFIG=$JAAS" \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 -e KAFKA_OPTS=-Dkafka.e2e=1 apache/kafka:3.9.1 >/dev/null
# An open port is not a ready broker (Docker's proxy accepts connections before Kafka listens): wait for the server's
# own "started" line, and show its log if the container stops instead.
for _ in $(seq 1 120); do
  if docker logs kafka-e2e 2>&1 | grep -q "Kafka Server started"; then
    echo "brokers up: nats-e2e (4222), kafka-e2e (9092, SASL 9094)"
    exit 0
  fi
  if [ "$(docker inspect -f '{{.State.Running}}' kafka-e2e 2>/dev/null)" != "true" ]; then break; fi
  sleep 1
done
echo "kafka-e2e did not start:" >&2
docker logs kafka-e2e 2>&1 | tail -30 >&2
exit 1
