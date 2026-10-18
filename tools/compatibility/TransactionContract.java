import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;

/** Explicit synthetic transactional profile; not an Arcstream/Flink job. */
public class TransactionContract {
    static Properties producer(String broker, String id) {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", broker);
        p.setProperty("transactional.id", id);
        p.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        return p;
    }
    public static void main(String[] args) throws Exception {
        if(args.length==3 && args[0].equals("read-flink")) {
            read(args[1],args[2],List.of("flink0","flink1"),List.of());return;
        }
        if (args.length != 3) throw new IllegalArgumentException("broker topic transactionId");
        try (KafkaProducer<String,String> p = new KafkaProducer<>(producer(args[0],args[2]))) {
            p.initTransactions();
            for (String mode : List.of("commit", "abort")) {
                p.beginTransaction();
                for (int partition=0; partition<2; partition++)
                    p.send(new ProducerRecord<>(args[1],partition,mode,mode+partition)).get();
                p.flush();
                if (mode.equals("commit")) p.commitTransaction(); else p.abortTransaction();
                System.out.println("{\"event\":\""+mode+"_acknowledged\"}");
            }
        }
        read(args[0],args[1],List.of("commit0","commit1"),List.of("abort0","abort1"));
    }
    static void read(String broker,String topic,List<String> committed,List<String> aborted) {
        for (String isolation : List.of("read_committed", "read_uncommitted")) {
            Properties c = new Properties();
            c.setProperty("bootstrap.servers",broker); c.setProperty("enable.auto.commit","false");
            c.setProperty("isolation.level",isolation);
            c.setProperty("key.deserializer","org.apache.kafka.common.serialization.StringDeserializer");
            c.setProperty("value.deserializer","org.apache.kafka.common.serialization.StringDeserializer");
            try (KafkaConsumer<String,String> consumer = new KafkaConsumer<>(c)) {
                List<TopicPartition> parts=List.of(new TopicPartition(topic,0),new TopicPartition(topic,1));
                consumer.assign(parts); consumer.seekToBeginning(parts);
                Map<TopicPartition,Long> high=consumer.endOffsets(parts); Set<String> actual=new TreeSet<>();
                long end=System.nanoTime()+Duration.ofSeconds(30).toNanos();
                while (System.nanoTime()<end) {
                    for (ConsumerRecord<String,String> r:consumer.poll(Duration.ofMillis(100))) {
                        if (!actual.add(r.value())) throw new AssertionError("duplicate value");
                    }
                    boolean done=true;
                    for(TopicPartition tp:parts) done &= consumer.position(tp)>=high.get(tp);
                    if(done) break;
                }
                Set<String> expected=new TreeSet<>(committed);
                if(isolation.equals("read_uncommitted")) expected.addAll(aborted);
                if(!actual.equals(expected)) throw new AssertionError(isolation+actual);
                for(TopicPartition tp:parts) if(consumer.position(tp)<high.get(tp)) throw new AssertionError("captured high not reached");
                System.out.println("{\"event\":\"readback\",\"isolation\":\""+isolation+"\",\"records\":"+actual.size()+"}");
            }
        }
    }
}
