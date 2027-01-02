// Prints what an unchanged Java client reads from partition 0 of each topic, for
// tests/rewritten_batches.rs, which ci/java-client-test.sh runs.
// Usage: java -cp "$KAFKA/libs/*" ci/RewrittenBatches.java ADDRESS ISOLATION TOPIC...
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;

public class RewrittenBatches {
    public static void main(String[] args) {
        var p = new Properties();
        p.put("bootstrap.servers", args[0]);
        p.put("isolation.level", args[1]);
        p.put("check.crcs", "true");
        p.put("enable.metrics.push", "false");
        try (var consumer = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            for (int i = 2; i < args.length; i++) {
                var partition = new TopicPartition(args[i], 0);
                consumer.assign(List.of(partition));
                consumer.seekToBeginning(List.of(partition));
                long end = consumer.endOffsets(List.of(partition)).get(partition);
                long deadline = System.currentTimeMillis() + 30_000;
                while (consumer.position(partition) < end) {
                    if (System.currentTimeMillis() > deadline) {
                        throw new AssertionError(args[i] + " stopped at " + consumer.position(partition));
                    }
                    for (var r : consumer.poll(Duration.ofMillis(200))) {
                        var headers = new ArrayList<String>();
                        for (Header h : r.headers()) {
                            headers.add(h.key() + "=" + (h.value() == null ? null
                                : "'" + new String(h.value(), StandardCharsets.UTF_8) + "'"));
                        }
                        System.out.println(args[i] + "\t" + r.offset() + "\t" + r.timestampType() + " "
                            + r.timestamp() + "\t" + quoted(r.key()) + "\t" + quoted(r.value()) + "\t" + headers);
                    }
                }
            }
        }
    }

    static String quoted(String s) {
        return s == null ? "null" : "'" + s + "'";
    }
}
