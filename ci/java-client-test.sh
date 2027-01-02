#!/usr/bin/env bash
# Run the unchanged Java client's transactions against Kascada. Needs Java 17 or later.
set -euo pipefail
cd "$(dirname "$0")/.."

kafka=$(ci/fetch-kafka.sh "${KAFKA_DIR:-target/kafka}")
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
port=29192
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

cargo build --locked
"${CARGO_TARGET_DIR:-target}/debug/kascada" serve --data-dir "$run/data" \
  --listener "127.0.0.1:$port=127.0.0.1:$port" > "$run/kascada.log" 2>&1 &
broker=$!
for _ in $(seq 60); do
  "${CARGO_TARGET_DIR:-target}/debug/kascada" probe "127.0.0.1:$port" > /dev/null 2>&1 && break
  kill -0 "$broker" 2>/dev/null || { cat "$run/kascada.log"; exit 1; }
  sleep 1
done

# The Kafka distribution holds the Java client.
"$java" -cp "$kafka/libs/*" ci/Transactions.java "127.0.0.1:$port"
