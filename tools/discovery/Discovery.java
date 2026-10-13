import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.AppInfoParser;

/** Real pinned Java client's metadata-only boundary; no produce/fetch/group claims. */
public class Discovery {
    public static void main(String[] args) {
        if (!AppInfoParser.getVersion().equals("3.4.0")) throw new AssertionError("un-pinned Java client");
        Properties properties = new Properties();
        properties.put("bootstrap.servers", args[0]);
        properties.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        properties.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            List<PartitionInfo> partitions = consumer.partitionsFor("discovery-events", Duration.ofSeconds(10));
            if (partitions.size() != 2) throw new AssertionError(partitions);
            for (int index = 0; index < 2; index++) {
                PartitionInfo info = partitions.get(index);
                if (info.partition() != index || info.leader().id() != 9 || info.leader().port() != Integer.parseInt(args[1])) throw new AssertionError(info);
                if (!info.leader().host().equals(args[2])) throw new AssertionError(info);
                if (info.replicas().length != 1 || info.inSyncReplicas().length != 1) throw new AssertionError(info);
            }
            if (!consumer.listTopics(Duration.ofSeconds(10)).containsKey("discovery-events")) throw new AssertionError("missing catalog topic");
            System.out.println("Java Kafka 3.4.0 discovery passed " + args[0]);
        }
    }
}
