// An unchanged Flink job writes an upsert table to a compacted topic, and another reads
// it once it is compacted. Each fails after a checkpoint and restarts from it, and the
// table read must hold the latest value of every key, without the deleted ones. Run by
// ci/java-client-test.sh:
//   java Upsert ADDRESS
import static org.apache.flink.table.api.Expressions.$;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class Upsert {
    static final String TOPIC = "flink-upsert";
    static final int CHANGES = 6000;
    static final int KEYS = 300;

    // One JVM holds a whole job, so these outlive its restart.
    static volatile boolean failed;
    static volatile boolean restored;
    static volatile int readAfterRestart;
    static final Map<String, String> table = new ConcurrentHashMap<>();

    /** Passes records on, and fails once after a checkpoint that some of them are in. */
    static class FailOnce<T> implements MapFunction<T, T>, CheckpointedFunction, CheckpointListener {
        private final long slowMillis;
        private int passed;
        private boolean due;

        FailOnce(long slowMillis) {
            this.slowMillis = slowMillis;
        }

        @Override
        public T map(T value) throws Exception {
            if (due && !failed) {
                failed = true;
                throw new Exception("failing after a checkpoint");
            }
            Thread.sleep(slowMillis);
            passed++;
            if (restored) {
                readAfterRestart++;
            }
            return value;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {}

        @Override
        public void initializeState(FunctionInitializationContext context) {
            restored |= context.isRestored();
        }

        @Override
        public void notifyCheckpointComplete(long id) {
            due = passed > 50;
        }
    }

    public static void main(String[] args) throws Exception {
        String address = args[0];
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", address))) {
            var settings = Map.of("cleanup.policy", "compact", "segment.ms", "1000",
                    "min.cleanable.dirty.ratio", "0.01");
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1).configs(settings))).all().get();
        }

        write(address);
        check(failed && restored, "the writing job did not restart from a checkpoint");
        int written = compacted(address);

        failed = false;
        restored = false;
        readAfterRestart = 0;
        read(address);
        check(failed && restored, "the reading job did not restart from a checkpoint");
        check(readAfterRestart < written, "the reading job began again: " + readAfterRestart + " of " + written);

        Map<String, String> expected = new HashMap<>();
        expected.put("roll", "r");
        for (int i = CHANGES - KEYS; i < CHANGES; i++) {
            if (!deletes(i)) {
                expected.put("k" + i % KEYS, "v" + i);
            }
        }
        check(table.equals(expected), "the table read holds " + table.size() + " keys, not " + expected.size()
                + ": " + table);
        System.out.println("upsert table: " + CHANGES + " changes written, " + written + " records left after"
                + " compaction, " + expected.size() + " keys read; both jobs restarted from a checkpoint");
    }

    /** The last change of every seventh key deletes it. */
    static boolean deletes(long i) {
        return i >= CHANGES - KEYS && i % KEYS % 7 == 0;
    }

    static StreamExecutionEnvironment environment() {
        Configuration config = new Configuration();
        config.setString("restart-strategy.type", "fixed-delay");
        config.setString("restart-strategy.fixed-delay.attempts", "1");
        config.setString("restart-strategy.fixed-delay.delay", "200 ms");
        // Small, so that several jobs fit on one machine.
        config.setString("taskmanager.memory.managed.size", "32m");
        config.setString("taskmanager.memory.network.min", "16m");
        config.setString("taskmanager.memory.network.max", "16m");
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.enableCheckpointing(200);
        return env;
    }

    static void declare(StreamTableEnvironment tables, String address) {
        tables.executeSql("CREATE TABLE changes_by_key (k STRING, v STRING, PRIMARY KEY (k) NOT ENFORCED) WITH ("
                + "'connector' = 'upsert-kafka', 'topic' = '" + TOPIC + "', "
                + "'properties.bootstrap.servers' = '" + address + "', "
                + "'key.format' = 'raw', 'value.format' = 'raw', 'value.fields-include' = 'EXCEPT_KEY', "
                + "'scan.bounded.mode' = 'latest-offset')");
    }

    static void write(String address) throws Exception {
        var env = environment();
        var tables = StreamTableEnvironment.create(env);
        declare(tables, address);
        var source = new DataGeneratorSource<>(
                (GeneratorFunction<Long, Long>) i -> i, CHANGES,
                RateLimiterStrategy.perSecond(3000), Types.LONG);
        TypeInformation<Row> rows = Types.ROW_NAMED(new String[] {"k", "v"}, Types.STRING, Types.STRING);
        DataStream<Row> changes = env.fromSource(source, WatermarkStrategy.noWatermarks(), "changes")
                .map(new FailOnce<Long>(0)).returns(Types.LONG)
                .map((MapFunction<Long, Row>) i -> Row.ofKind(deletes(i) ? RowKind.DELETE : RowKind.UPDATE_AFTER,
                        "k" + i % KEYS, "v" + i))
                .returns(rows);
        var schema = Schema.newBuilder()
                .column("k", DataTypes.STRING().notNull())
                .column("v", DataTypes.STRING())
                .primaryKey("k")
                .build();
        tables.fromChangelogStream(changes, schema, ChangelogMode.upsert())
                .select($("k"), $("v"))
                .executeInsert("changes_by_key")
                .await();
    }

    /** Seal what was written, and wait until compaction has been over it. Returns the records left. */
    static int compacted(String address) throws Exception {
        Thread.sleep(1200);
        var properties = new Properties();
        properties.put("bootstrap.servers", address);
        try (var producer = new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(TOPIC, "roll", "r")).get();
        }
        var partition = new TopicPartition(TOPIC, 0);
        long deadline = System.currentTimeMillis() + 60_000;
        while (true) {
            int records = 0;
            try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
                consumer.assign(List.of(partition));
                consumer.seekToBeginning(List.of(partition));
                long end = consumer.endOffsets(List.of(partition)).get(partition);
                while (consumer.position(partition) < end) {
                    records += consumer.poll(Duration.ofMillis(100)).count();
                }
            }
            // One for each key, deleted ones too, and the record that sealed them.
            if (records == KEYS + 1) {
                return records;
            }
            check(System.currentTimeMillis() < deadline, "not compacted: " + records + " records");
            Thread.sleep(200);
        }
    }

    static void read(String address) throws Exception {
        var env = environment();
        // The source reads the whole topic at once. The checkpoint must not wait behind it.
        env.getCheckpointConfig().enableUnalignedCheckpoints();
        var tables = StreamTableEnvironment.create(env);
        declare(tables, address);
        tables.toChangelogStream(tables.from("changes_by_key"))
                .map(new FailOnce<Row>(5)).returns(Types.ROW_NAMED(new String[] {"k", "v"}, Types.STRING, Types.STRING))
                .map((MapFunction<Row, String>) row -> {
                    String key = (String) row.getField("k");
                    if (row.getKind() == RowKind.DELETE) {
                        table.remove(key);
                    } else if (row.getKind() != RowKind.UPDATE_BEFORE) {
                        table.put(key, (String) row.getField("v"));
                    }
                    return key;
                })
                .returns(Types.STRING)
                .sinkTo(new DiscardingSink<>());
        env.execute();
    }

    static void check(boolean holds, String message) {
        if (!holds) {
            throw new AssertionError(message);
        }
    }
}
