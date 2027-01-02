// Records batches before and after Apache Kafka 4.4.0 compacts them.
// Usage: java -cp "$KAFKA/libs/*" CompactionFixtures.java ADDRESS KAFKA_DATA_DIR OUT_DIR
// The broker needs log.cleaner.backoff.ms=200. The program writes nothing but OUT_DIR.
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.io.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;

public class CompactionFixtures {
    static String address;
    static Path data, out;
    static long now;

    record R(String key, String value, long time, Header... headers) {}
    static R r(String key, String value, long time, Header... headers) { return new R(key, value, time, headers); }
    static Header h(String key, String value) {
        return new RecordHeader(key, value == null ? null : value.getBytes(StandardCharsets.UTF_8));
    }

    static KafkaProducer<String, String> producer(String codec, String transactionalId) {
        var p = new Properties();
        p.put("bootstrap.servers", address);
        p.put("enable.metrics.push", "false");
        p.put("compression.type", codec);
        p.put("linger.ms", "60000");
        p.put("batch.size", "1000000");
        if (transactionalId != null) p.put("transactional.id", transactionalId);
        return new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
    }

    // The records of one call are one batch.
    static void batch(KafkaProducer<String, String> p, String topic, R... records) throws Exception {
        var sent = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
        for (R r : records) sent.add(p.send(new ProducerRecord<>(topic, 0, r.time, r.key, r.value, List.of(r.headers))));
        p.flush();
        for (var f : sent) f.get();
    }

    static void create(Admin admin, String topic, Map<String, String> extra) throws Exception {
        var config = new HashMap<>(Map.of("cleanup.policy", "compact", "min.cleanable.dirty.ratio", "0.01",
            "segment.ms", "2000", "delete.retention.ms", "86400000"));
        config.putAll(extra);
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1).configs(config))).all().get();
    }

    // Every segment of the partition, one after the other.
    static byte[] segments(String topic) throws Exception {
        try (var files = Files.list(data.resolve(topic + "-0"))) {
            var bytes = new ByteArrayOutputStream();
            for (Path f : files.filter(f -> f.toString().endsWith(".log")).sorted().toList())
                bytes.write(Files.readAllBytes(f));
            return bytes.toByteArray();
        }
    }

    // The cleaner swaps files while this reads them, so read until two reads agree and the
    // log starts where it did.
    static void snapshot(String topic, String name) throws Exception {
        byte[] before = null;
        while (true) {
            byte[] bytes;
            try {
                bytes = segments(topic);
            } catch (NoSuchFileException e) {
                bytes = null;
            }
            if (bytes != null && Arrays.equals(bytes, before) && bytes.length >= 8
                    && java.nio.ByteBuffer.wrap(bytes).getLong() == 0) {
                Files.write(out.resolve(name), bytes);
                return;
            }
            before = bytes;
            Thread.sleep(500);
        }
    }

    // Seal the segment being written and give the cleaner time to compact.
    static void compact(KafkaProducer<String, String> p, String topic) throws Exception {
        Thread.sleep(2500);
        batch(p, topic, r("roll", "roll", System.currentTimeMillis()));
        Thread.sleep(3000);
    }

    static void data(String topic, String codec) throws Exception {
        long t = now - 60000;
        try (var p = producer(codec, null)) {
            // Each batch is named for the records that go. The times fall as well as rise.
            batch(p, topic, r("f1", "one", t + 500), r("f2", "two", t + 50), r("f3", "three", t + 200));
            batch(p, topic, r("m1", "one", t + 100), r("m2", "two", t + 300), r("m3", "three", t + 20));
            batch(p, topic, r("l1", "one", t + 100), r("l2", "two", t + 50), r("l3", "three", t + 900));
            batch(p, topic, r("o1", "one", t + 100), r("o2", "two", t + 101), r("o3", "three", t + 102),
                r("o4", "four", t + 103));
            batch(p, topic, r("n1", "one", t + 100), r("n2", "two", t + 101));
            batch(p, topic, r("h1", "gone", t + 100),
                r("h2", "headers", t + 101, h("a", "1"), h("b", null), h("", ""), h("a", "again")),
                r("", "empty key", t + 102), r("h3", "", t + 103, h("e", "")));
            // A delete, with a record to go and without.
            batch(p, topic, r("d1", null, t + 100), r("d2", "two", t + 101), r("d3", "three", t + 102));
            // The time to go is a day ahead: the differences are negative and grow by several bytes.
            batch(p, topic, r("e1", null, t + 100), r("e2", "x".repeat(55), t + 101), r("e3", null, 1000));
            batch(p, topic, r("f1", "new", t + 400), r("m2", "new", t + 400), r("l3", "new", t + 400),
                r("o1", "new", t + 400), r("o2", "new", t + 400), r("o4", "new", t + 400),
                r("h1", "new", t + 400), r("d2", "new", t + 400));
            snapshot(topic, topic + ".produced");
            compact(p, topic);
            snapshot(topic, topic + ".compacted");
            // A second compaction of batches that already have a time to go.
            batch(p, topic, r("d3", "new", System.currentTimeMillis()), r("e2", "new", System.currentTimeMillis()));
            compact(p, topic);
            snapshot(topic, topic + ".compacted-again");
        }
    }

    static void transactions(String topic) throws Exception {
        long t = now - 60000;
        try (var q = producer("none", null); var p = producer("none", "fixtures")) {
            p.initTransactions();
            p.beginTransaction();
            batch(p, topic, r("a", "committed", t + 100), r("b", "committed", t + 101));
            batch(p, topic, r("c", "committed", t + 102), r("keep", "committed", t + 103));
            p.commitTransaction();
            p.beginTransaction();
            batch(p, topic, r("x", "committed", t + 104), r("y", "committed", t + 105));
            p.commitTransaction();
            p.beginTransaction();
            batch(p, topic, r("z", "aborted", t + 106));
            p.abortTransaction();
            batch(q, topic, r("a", "new", t + 200), r("x", "new", t + 200), r("y", "new", t + 200));
            snapshot(topic, topic + ".produced");
            // A marker goes only after its transaction's records, which takes more than one pass.
            for (int i = 0; i < 3; i++) compact(q, topic);
            snapshot(topic, topic + ".compacted");
        }
    }

    public static void main(String[] args) throws Exception {
        address = args[0];
        data = Path.of(args[1]);
        out = Path.of(args[2]);
        Files.createDirectories(out);
        now = System.currentTimeMillis();
        var properties = new Properties();
        properties.put("bootstrap.servers", address);
        var topics = new LinkedHashMap<String, String>();
        for (String codec : List.of("none", "gzip", "snappy", "lz4", "zstd")) topics.put(codec, codec);
        topics.put("append-time", "none");
        try (Admin admin = Admin.create(properties)) {
            for (String topic : topics.keySet())
                create(admin, topic, topic.equals("append-time") ? Map.of("message.timestamp.type", "LogAppendTime") : Map.of());
            create(admin, "transactions", Map.of());
        }
        var threads = new ArrayList<Thread>();
        var failed = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        for (var e : topics.entrySet())
            threads.add(new Thread(() -> { try { data(e.getKey(), e.getValue()); } catch (Throwable x) { failed.set(x); } }));
        threads.add(new Thread(() -> { try { transactions("transactions"); } catch (Throwable x) { failed.set(x); } }));
        for (var th : threads) th.start();
        for (var th : threads) th.join();
        if (failed.get() != null) throw new AssertionError(failed.get());
    }
}
