#!/usr/bin/env bash
# Ask Apache Kafka the questions of tests/transactions_wire.rs and
# tests/compaction_wire.rs, which `cargo test` asks Kascada, so that the expected
# answers stay Kafka's. Needs Java 17 or later.
set -euo pipefail
cd "$(dirname "$0")/.."

kafka=$(ci/fetch-kafka.sh "${KAFKA_DIR:-target/kafka}")
port=29092
controller=29093
run=$(mktemp -d)
broker=
cleanup() {
  if [ -n "$broker" ]; then
    kill "$broker" 2>/dev/null || true
    wait "$broker" 2>/dev/null || true
  fi
  rm -rf "$run"
}
trap cleanup EXIT

cat > "$run/server.properties" <<PROPERTIES
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$controller
listeners=PLAINTEXT://127.0.0.1:$port,CONTROLLER://127.0.0.1:$controller
advertised.listeners=PLAINTEXT://127.0.0.1:$port
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$run/data
offsets.topic.replication.factor=1
# More than one, so that a group that was not added to a transaction is told from one
# that was: Kafka knows them by the partition of its offsets topic.
offsets.topic.num.partitions=50
group.initial.rebalance.delay.ms=0
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.state.log.num.partitions=1
# Compaction is looked at as often as the tests do it on Kascada, with a small map.
log.cleaner.backoff.ms=200
log.cleaner.dedupe.buffer.size=8388608
PROPERTIES
# The first transaction protocol, the only one Kascada has.
"$kafka/bin/kafka-storage.sh" format -t "$("$kafka/bin/kafka-storage.sh" random-uuid)" \
  -c "$run/server.properties" --feature transaction.version=1
# kafka-server-start.sh replaces itself with Java, so this is the broker's process.
LOG_DIR="$run/logs" "$kafka/bin/kafka-server-start.sh" "$run/server.properties" > "$run/kafka.log" 2>&1 &
broker=$!
for _ in $(seq 120); do
  grep -q "Kafka Server started" "$run/kafka.log" && break
  kill -0 "$broker" 2>/dev/null || break
  sleep 1
done
grep -q "Kafka Server started" "$run/kafka.log" || { cat "$run/kafka.log"; exit 1; }

KASCADA_TEST_BROKER=127.0.0.1:$port cargo test --locked --test transactions_wire --test compaction_wire
