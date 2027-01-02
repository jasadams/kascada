#!/usr/bin/env bash
# Run the unchanged Java client's transactions, and Kafka's transaction tool, against
# Kascada, then side by side a Flink job with exactly-once output in both of the sink's
# naming modes, a Flink upsert table on a compacted topic and the Java client on one,
# then rewritten batches, and a read-process-write program that is killed again and again.
# Needs a JDK, 17 or later, and Maven.
set -euo pipefail
cd "$(dirname "$0")/.."

kafka=$(ci/fetch-kafka.sh "${KAFKA_DIR:-target/kafka}")
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
javac=${JAVA_HOME:+$JAVA_HOME/bin/}javac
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

# Kafka's own tool on a transaction that stays open.
"$java" -cp "$kafka/libs/*" ci/OpenTransaction.java "127.0.0.1:$port" stuck-topic stuck-id
tool() {
  "$kafka/bin/kafka-transactions.sh" --bootstrap-server "127.0.0.1:$port" "$@"
}
# The rows of a table the tool printed, with single spaces.
rows() {
  tail -n +2 | tr -s '[:space:]' ' ' | sed 's/ $//'
}
expect() {
  [[ $1 =~ $2 ]] || { echo "kafka-transactions.sh $3 answered: $1" >&2; exit 1; }
  echo "kafka-transactions.sh $3: $1"
}
number='[0-9]+'

listed=$(tool list | grep stuck-id | tr -s '[:space:]' ' ')
expect "$listed" "^stuck-id 0 ($number) Ongoing $" list
producer=${BASH_REMATCH[1]}
expect "$(tool describe --transactional-id stuck-id | rows)" \
  "^0 stuck-id $producer 0 Ongoing 600000 $number $number stuck-topic-0$" describe
# Producer, epoch, coordinator epoch, sequence, time and where the transaction starts.
expect "$(tool describe-producers --topic stuck-topic --partition 0 | rows)" \
  "^$producer 0 -1 0 $number 0$" describe-producers
# It is open and the coordinator knows it, so it is not hanging. With no minimum age the
# tool checks it against the coordinator, and finds nothing.
for where in "--topic stuck-topic --partition 0" "--broker-id 0"; do
  # shellcheck disable=SC2086
  found=$(tool find-hanging $where --max-transaction-timeout 0)
  # Its heading and no rows.
  if [[ $found != Topic* || $found == *$'\n'* ]]; then
    echo "kafka-transactions.sh find-hanging $where answered: $found" >&2
    exit 1
  fi
  echo "kafka-transactions.sh find-hanging $where found nothing"
done
# Aborting from outside needs WriteTxnMarkers, which is not offered.
if aborted=$(tool abort --topic stuck-topic --partition 0 --start-offset 0 2>&1); then
  echo "kafka-transactions.sh abort did not fail: $aborted" >&2
  exit 1
fi
expect "$aborted" "does not support WRITE_TXN_MARKERS" abort

# The Flink job, once for each way the sink can name its transactions, the upsert table
# and the Java client on compacted topics, side by side.
flink=$run/flink-libs
mvn -q -B -C -f ci/flink/pom.xml dependency:copy-dependencies -DoutputDirectory="$flink"
"$javac" -d "$run/flink" -cp "$flink/*" ci/flink/ExactlyOnce.java ci/flink/Upsert.java
names=()
jobs=()
start() {
  names+=("$1")
  "${@:2}" > "$run/job-$1.log" 2>&1 &
  jobs+=($!)
}
flink_job() {
  "$java" -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$run/flink:$flink/*" "$@"
}
for naming in INCREMENTING POOLING; do
  start "$naming" flink_job ExactlyOnce "127.0.0.1:$port" "$naming"
done
start upsert flink_job Upsert "127.0.0.1:$port"
start compaction "$java" -cp "$kafka/libs/*" ci/Compaction.java "127.0.0.1:$port"
failed=
for job in "${!jobs[@]}"; do
  wait "${jobs[$job]}" || { failed=yes; echo "the ${names[$job]} job failed" >&2; cat "$run/job-${names[$job]}.log"; }
done
[ -z "$failed" ] || exit 1
grep -h "^failing\|^INCREMENTING\|^POOLING\|^upsert table\|^compacted topics" "$run"/job-*.log

# Batches rewritten without some of their records, beside what Kafka made of the same ones.
KAFKA_CLASSPATH="$kafka/libs/*" cargo test --locked --test rewritten_batches -- --ignored

# It starts brokers of its own, which it kills.
"$javac" -d "$run/classes" -cp "$kafka/libs/*" ci/ReadProcessWrite.java
"$java" -cp "$run/classes:$kafka/libs/*" ReadProcessWrite "${CARGO_TARGET_DIR:-target}/debug/kascada"
