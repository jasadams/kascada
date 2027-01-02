// An unchanged Flink job writes numbers to Kafka with exactly-once delivery, fails after a
// checkpoint is complete and before its transaction is committed, and recovers. A committed
// reader must then see every number once. Run by ci/java-client-test.sh:
//   java ExactlyOnce ADDRESS INCREMENTING|POOLING
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.LongStream;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.TransactionNamingStrategy;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class ExactlyOnce {
    static final int NUMBERS = 6000;
    static final int PER_SECOND = 1000;

    // One JVM holds the whole job, so these outlive its restart.
    static volatile long failedAt = -1;
    static volatile long restoredFrom = -1;
    static volatile String uncommitted;

    /**
     * Fails the job when a checkpoint is complete. It is chained ahead of the sink's
     * committer, so the checkpoint's transaction is not committed yet. It asks the broker
     * to be sure of that, then and again when the job restarts.
     */
    static class FailBeforeCommit extends ProcessFunction<String, String>
            implements CheckpointedFunction, CheckpointListener {
        private final String address;
        private final String topic;
        private String last;
        private String lastInCheckpoint;
        private long checkpoint;

        FailBeforeCommit(String address, String topic) {
            this.address = address;
            this.topic = topic;
        }

        @Override
        public void processElement(String value, Context context, Collector<String> out) {
            last = value;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            checkpoint = context.getCheckpointId();
            lastInCheckpoint = last;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {
            context.getRestoredCheckpointId().ifPresent(id -> {
                // Before the committer is restored, which commits the transaction: nothing
                // may have committed it since the failure.
                check(!read(address, topic, "read_committed").contains(uncommitted),
                        "committed between the failure and the restart: " + uncommitted);
                restoredFrom = id;
            });
        }

        @Override
        public void notifyCheckpointComplete(long id) throws Exception {
            // A few checkpoints in, and with records written since the checkpoint, which
            // the recovery must abort and write again.
            if (failedAt >= 0 || id < 3 || id != checkpoint || lastInCheckpoint == null
                    || last.equals(lastInCheckpoint)) {
                return;
            }
            long deadline = System.currentTimeMillis() + 30_000;
            while (!read(address, topic, "read_uncommitted").contains(last)) {
                check(System.currentTimeMillis() < deadline, last + " never reached the broker");
            }
            List<String> committed = read(address, topic, "read_committed");
            check(!committed.contains(lastInCheckpoint),
                    "checkpoint " + id + " was already committed at " + lastInCheckpoint);
            failedAt = id;
            uncommitted = lastInCheckpoint;
            System.out.println("failing after checkpoint " + id + ", whose records up to "
                    + lastInCheckpoint + " are written and not committed");
            // An Error: Flink catches an Exception here and still tells the committer.
            throw new Error("failing before the commit");
        }
    }

    public static void main(String[] args) throws Exception {
        String address = args[0];
        TransactionNamingStrategy naming = TransactionNamingStrategy.valueOf(args[1]);
        String topic = "flink-" + naming;
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", address))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
        }

        Configuration config = new Configuration();
        config.setString("restart-strategy.type", "fixed-delay");
        config.setString("restart-strategy.fixed-delay.attempts", "1");
        config.setString("restart-strategy.fixed-delay.delay", "200 ms");
        // Small, so that two jobs fit on one machine.
        config.setString("taskmanager.memory.managed.size", "32m");
        config.setString("taskmanager.memory.network.min", "16m");
        config.setString("taskmanager.memory.network.max", "16m");
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.enableCheckpointing(500);

        var source = new DataGeneratorSource<>(
                (GeneratorFunction<Long, Long>) i -> i, NUMBERS,
                RateLimiterStrategy.perSecond(PER_SECOND), Types.LONG);
        DataStream<String> values = env.fromSource(source, WatermarkStrategy.noWatermarks(), "numbers")
                .map((MapFunction<Long, String>) String::valueOf)
                .returns(Types.STRING);
        // Attached before the sink, so that it hears of a completed checkpoint first.
        values.process(new FailBeforeCommit(address, topic)).returns(Types.STRING)
                .sinkTo(new DiscardingSink<>());
        values.sinkTo(KafkaSink.<String>builder()
                .setBootstrapServers(address)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(topic)
                .setTransactionNamingStrategy(naming)
                // Flink's default of an hour is above the broker's maximum.
                .setProperty("transaction.timeout.ms", "600000")
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build());
        env.execute();

        check(failedAt >= 0, "the job never failed between a checkpoint and its commit");
        check(restoredFrom == failedAt, "failed after checkpoint " + failedAt + ", restored " + restoredFrom);
        List<String> expected = LongStream.range(0, NUMBERS).mapToObj(String::valueOf).toList();
        List<String> committed = read(address, topic, "read_committed");
        check(committed.equals(expected), "a committed reader got " + difference(expected, committed));
        // The check can fail: without the isolation level, what the failed attempt wrote
        // after the checkpoint is there twice.
        List<String> all = read(address, topic, "read_uncommitted");
        check(all.size() > NUMBERS && !all.equals(expected), "nothing was aborted: " + all.size());
        System.out.println(naming + ": failed after checkpoint " + failedAt + " and recovered; a committed reader got "
                + committed.size() + " numbers once each, in order; an uncommitted one " + all.size());
    }

    /** Every value a reader at this isolation level gets, in order. */
    static List<String> read(String address, String topic, String isolation) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", address);
        properties.put("isolation.level", isolation);
        var partition = new TopicPartition(topic, 0);
        List<String> values = new ArrayList<>();
        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            // The end for this isolation level.
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long deadline = System.currentTimeMillis() + 30_000;
            while (consumer.position(partition) < end) {
                check(System.currentTimeMillis() < deadline, "did not reach the end of " + topic);
                consumer.poll(Duration.ofMillis(100)).forEach(r -> values.add(r.value()));
            }
        }
        return values;
    }

    static String difference(List<String> expected, List<String> got) {
        int at = 0;
        while (at < Math.min(expected.size(), got.size()) && expected.get(at).equals(got.get(at))) {
            at++;
        }
        return got.size() + " records, which differ from record " + at + " on: "
                + got.subList(at, Math.min(got.size(), at + 10));
    }

    static void check(boolean holds, String message) {
        if (!holds) {
            throw new AssertionError(message);
        }
    }
}
