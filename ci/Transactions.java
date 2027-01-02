// An unchanged Java client commits, aborts and reads at both isolation levels.
// Run by ci/java-client-test.sh with a broker's address.
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class Transactions {
    static final String TOPIC = "java-transactions";
    static final List<TopicPartition> PARTITIONS =
        List.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1));

    public static void main(String[] args) throws Exception {
        String address = args[0];
        Properties admin = new Properties();
        admin.put("bootstrap.servers", address);
        try (Admin a = Admin.create(admin)) {
            a.createTopics(List.of(new NewTopic(TOPIC, 2, (short) 1))).all().get();
        }

        Properties p = new Properties();
        p.put("bootstrap.servers", address);
        p.put("transactional.id", "java");
        p.put("enable.metrics.push", "false");
        try (var producer = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
            for (String prefix : List.of("first", "dropped", "second")) {
                producer.beginTransaction();
                send(producer, prefix);
                if (prefix.equals("dropped")) {
                    // Sent, so that there is something for the abort to hide.
                    producer.flush();
                    producer.abortTransaction();
                } else {
                    producer.commitTransaction();
                }
            }
            producer.beginTransaction();
            send(producer, "open");
            producer.flush();

            check(read(address, "read_committed"), "first-0", "first-1", "second-0", "second-1");
            check(read(address, "read_uncommitted"), "dropped-0", "dropped-1", "first-0", "first-1",
                "open-0", "open-1", "second-0", "second-1");

            // Consumer offsets inside a transaction: they count once it commits. This
            // consumer assigns partitions itself, so its group has no members.
            Properties c = new Properties();
            c.put("bootstrap.servers", address);
            c.put("group.id", "group");
            c.put("enable.metrics.push", "false");
            try (var consumer = new KafkaConsumer<>(c, new StringDeserializer(), new StringDeserializer())) {
                for (boolean commit : List.of(true, false)) {
                    producer.commitTransaction();
                    producer.beginTransaction();
                    producer.sendOffsetsToTransaction(
                        Map.of(PARTITIONS.get(0), new OffsetAndMetadata(commit ? 1 : 2)),
                        new ConsumerGroupMetadata("group"));
                    if (commit) {
                        producer.commitTransaction();
                    } else {
                        producer.abortTransaction();
                    }
                    long position = consumer.committed(Set.of(PARTITIONS.get(0))).get(PARTITIONS.get(0)).offset();
                    if (position != 1) {
                        throw new AssertionError("the group is at " + position);
                    }
                    producer.beginTransaction();
                }
            }
        }
        System.out.println("the Java client's transactions work");
    }

    static void send(KafkaProducer<String, String> producer, String prefix) {
        for (TopicPartition tp : PARTITIONS) {
            producer.send(new ProducerRecord<>(TOPIC, tp.partition(), "k", prefix + "-" + tp.partition()));
        }
    }

    /** Every value a reader at this isolation level gets, sorted. */
    static List<String> read(String address, String isolation) {
        Properties c = new Properties();
        c.put("bootstrap.servers", address);
        c.put("isolation.level", isolation);
        c.put("enable.metrics.push", "false");
        List<String> values = new ArrayList<>();
        try (var consumer = new KafkaConsumer<>(c, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(PARTITIONS);
            consumer.seekToBeginning(PARTITIONS);
            // The end for this isolation level.
            Map<TopicPartition, Long> ends = consumer.endOffsets(PARTITIONS);
            long deadline = System.currentTimeMillis() + 30_000;
            while (PARTITIONS.stream().anyMatch(tp -> consumer.position(tp) < ends.get(tp))) {
                if (System.currentTimeMillis() > deadline) {
                    throw new AssertionError("did not reach the end: " + values);
                }
                consumer.poll(Duration.ofMillis(200)).forEach(r -> values.add(r.value()));
            }
        }
        Collections.sort(values);
        return values;
    }

    static void check(List<String> got, String... expected) {
        if (!got.equals(List.of(expected))) {
            throw new AssertionError("expected " + List.of(expected) + ", read " + got);
        }
    }
}
