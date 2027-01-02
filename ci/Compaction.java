// An unchanged Java client writes, deletes and reads a compacted topic in every codec:
// from the start, from a gap and by time, committed and uncommitted, with transactions.
// Run by ci/java-client-test.sh with a broker's address, one topic per codec, side by
// side. It runs on Apache Kafka too.
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class Compaction {
    /** One record as read: offset, key, value (null for a delete) and time. */
    record Entry(long offset, String key, String value, long time) {}

    static final String VALUE = "-" + "x".repeat(100);

    public static void main(String[] args) throws Exception {
        String address = args[0];
        var codecs = List.of("none", "gzip", "snappy", "lz4", "zstd");
        var pool = Executors.newFixedThreadPool(codecs.size());
        try {
            List<Future<?>> runs = new ArrayList<>();
            for (String codec : codecs) {
                runs.add(pool.submit(() -> {
                    run(address, codec);
                    return null;
                }));
            }
            for (Future<?> run : runs) {
                run.get();
            }
        } finally {
            pool.shutdownNow();
        }
        System.out.println("compacted topics: written, deleted and read in every codec");
    }

    static void run(String address, String codec) throws Exception {
        String topic = "java-compacted-" + codec + "-" + System.nanoTime();
        var partition = new TopicPartition(topic, 0);
        try (Admin admin = Admin.create(properties(address))) {
            var settings = Map.of("cleanup.policy", "compact", "segment.ms", "1000",
                    "min.cleanable.dirty.ratio", "0.01");
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1).configs(settings))).all().get();
        }
        long started = System.currentTimeMillis();
        long t = started - 10_000;
        Properties plain = properties(address);
        plain.put("compression.type", codec);
        plain.put("linger.ms", "100");
        try (var producer = new KafkaProducer<>(plain, new StringSerializer(), new StringSerializer())) {
            var first = List.of(
                    queue(producer, topic, "a", "1" + VALUE, t), // 0
                    queue(producer, topic, "b", "1" + VALUE, t + 100), // 1
                    queue(producer, topic, "a", "2" + VALUE, t + 200), // 2
                    queue(producer, topic, "gone", "1" + VALUE, t + 300), // 3
                    queue(producer, topic, "gone", null, t + 400), // 4
                    queue(producer, topic, "b", "2" + VALUE, t + 500)); // 5
            for (var sent : first) {
                sent.get();
            }
            refusesARecordWithoutAKey(producer, topic);

            // A committed transaction and an aborted one: 6 and 7, and the marker 8;
            // 9 and 10, and the marker 11.
            Properties transactional = properties(address);
            transactional.putAll(plain);
            transactional.put("transactional.id", topic);
            try (var x = new KafkaProducer<>(transactional, new StringSerializer(), new StringSerializer())) {
                x.initTransactions();
                x.beginTransaction();
                queue(x, topic, "c", "committed" + VALUE, t + 600);
                queue(x, topic, "d", "committed" + VALUE, t + 700);
                x.commitTransaction();
                x.beginTransaction();
                queue(x, topic, "c", "aborted" + VALUE, t + 800);
                queue(x, topic, "only-aborted", "aborted" + VALUE, t + 900);
                x.flush();
                x.abortTransaction();
            }
            // Seal what was written.
            Thread.sleep(1200);
            queue(producer, topic, "roll", "r", started + 10_000).get(); // 12
        }

        var left = List.of(
                new Entry(2, "a", "2" + VALUE, t + 200),
                new Entry(4, "gone", null, t + 400),
                new Entry(5, "b", "2" + VALUE, t + 500),
                new Entry(6, "c", "committed" + VALUE, t + 600),
                new Entry(7, "d", "committed" + VALUE, t + 700),
                new Entry(12, "roll", "r", started + 10_000));
        for (String isolation : List.of("read_committed", "read_uncommitted")) {
            long deadline = System.currentTimeMillis() + 60_000;
            List<Entry> got;
            while (!(got = read(address, partition, isolation, 0)).equals(left)) {
                check(System.currentTimeMillis() < deadline, topic + " " + isolation + " holds " + got);
                Thread.sleep(200);
            }
            // From an offset that is gone, and from one in the middle of the log.
            for (var from : List.of(new int[] {0, 0}, new int[] {1, 0}, new int[] {3, 1}, new int[] {8, 5})) {
                equal(read(address, partition, isolation, from[0]), left.subList(from[1], left.size()),
                        topic + " " + isolation + " from " + from[0]);
            }
        }
        // By time: the first record left at or after it. A marker has the time it was
        // written, and counts.
        try (var consumer = consumer(address, "read_uncommitted")) {
            equal(consumer.beginningOffsets(List.of(partition)).get(partition), 0L, topic + " start");
            equal(consumer.endOffsets(List.of(partition)).get(partition), 13L, topic + " end");
            for (long[] ask : new long[][] {{t, 2}, {t + 250, 4}, {t + 500, 5}, {t + 800, 8}}) {
                var found = consumer.offsetsForTimes(Map.of(partition, ask[0])).get(partition);
                equal(found.offset(), ask[1], topic + " at " + (ask[0] - t));
            }
        }
    }

    static void refusesARecordWithoutAKey(KafkaProducer<String, String> producer, String topic) throws Exception {
        try {
            producer.send(new ProducerRecord<>(topic, 0, null, "no key")).get();
            check(false, topic + " took a record without a key");
        } catch (java.util.concurrent.ExecutionException refused) {
            check(refused.getCause() instanceof InvalidRecordException, "refused with " + refused.getCause());
            equal(refused.getCause().getMessage(),
                    "Compacted topic cannot accept message without key in topic partition " + topic + "-0",
                    "message");
        }
    }

    static Future<?> queue(KafkaProducer<String, String> producer, String topic, String key, String value, long time) {
        return producer.send(new ProducerRecord<>(topic, 0, time, key, value));
    }

    static Properties properties(String address) {
        var properties = new Properties();
        properties.put("bootstrap.servers", address);
        properties.put("enable.metrics.push", "false");
        return properties;
    }

    static KafkaConsumer<String, String> consumer(String address, String isolation) {
        Properties p = properties(address);
        p.put("isolation.level", isolation);
        p.put("check.crcs", "true");
        p.put("auto.offset.reset", "none");
        return new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer());
    }

    static List<Entry> read(String address, TopicPartition partition, String isolation, long from) {
        List<Entry> out = new ArrayList<>();
        try (var consumer = consumer(address, isolation)) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, from);
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long deadline = System.currentTimeMillis() + 30_000;
            while (consumer.position(partition) < end) {
                check(System.currentTimeMillis() < deadline, "did not reach the end of " + partition);
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(100))) {
                    out.add(new Entry(r.offset(), r.key(), r.value(), r.timestamp()));
                }
            }
        }
        return out;
    }

    static void equal(Object got, Object expected, String what) {
        check(Objects.equals(got, expected), what + ": " + got + ", not " + expected);
    }

    static void check(boolean holds, String message) {
        if (!holds) {
            throw new AssertionError(message);
        }
    }
}
