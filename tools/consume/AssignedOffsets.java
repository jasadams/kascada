// Actual pinned Kafka3.4 manually assigned asynchronous checkpoint-style commits.
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
public class AssignedOffsets {
  public static void main(String[] args) {
    Properties config = new Properties();
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    config.put(ConsumerConfig.GROUP_ID_CONFIG, args[1]);
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    var first = new TopicPartition("deployment-events", 0);
    var second = new TopicPartition("deployment-events", 1);
    try (var consumer = new KafkaConsumer<byte[], byte[]>(config)) {
      consumer.assign(List.of(first, second));
      var expected = Map.of(first, new OffsetAndMetadata(17, Optional.of(3), "checkpoint-a"),
                            second, new OffsetAndMetadata(29, Optional.empty(), "checkpoint-b"));
      if (args[2].equals("commit")) {
        var done = new AtomicBoolean(); var error = new AtomicReference<Exception>();
        consumer.commitAsync(expected, (offsets, failure) -> {
          error.set(failure);
          System.out.println(failure == null ? "COMMIT_CALLBACK_OK" : "COMMIT_CALLBACK_ERROR " + failure);
          System.out.flush(); done.set(true);
        });
        System.out.println("COMMIT_SUBMITTED"); System.out.flush();
        long end = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!done.get() && System.nanoTime() < end) consumer.poll(Duration.ofMillis(50));
        if (!done.get() || error.get() != null) throw new AssertionError("async completion", error.get());
      }
      var actual = consumer.committed(Set.of(first, second));
      if (args[2].equals("commit") && !actual.equals(expected)) throw new AssertionError("committed " + actual);
      System.out.println("COMMITTED_OBSERVED " + actual);
      System.out.println("ASSIGNED_OFFSETS_OK " + args[1] + " " + args[2]);
    }
  }
}
