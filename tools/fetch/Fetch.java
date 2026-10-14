// Actual pinned Kafka3.4 consumer: ordinary assignment/seek/poll, unchanged defaults.
import java.util.*;
import java.time.Duration;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
public class Fetch {
  public static void main(String[] args) {
    for(String isolation:List.of("read_uncommitted","read_committed")) {
      Properties p=new Properties();p.put("bootstrap.servers",args[0]);
      p.put("key.deserializer",ByteArrayDeserializer.class.getName());p.put("value.deserializer",ByteArrayDeserializer.class.getName());
      p.put("isolation.level",isolation);p.put("client.id","kas58-fetch-"+isolation);
      try(KafkaConsumer<byte[],byte[]> c=new KafkaConsumer<>(p)) {
        var tp=new TopicPartition("deployment-events",0);c.assign(List.of(tp));c.seek(tp,1);
        long expected=1;long deadline=System.nanoTime()+Duration.ofSeconds(15).toNanos();
        while(expected<6 && System.nanoTime()<deadline) for(var record:c.poll(Duration.ofMillis(200))) {
          if(record.offset()!=expected++) throw new AssertionError("offset ordering");
          long shape=record.offset()%3;
          if(shape==1 && (record.key()!=null || record.value()!=null || record.timestamp()!=995)) throw new AssertionError("null/timestamp preservation");
          if(shape==2 && (record.key().length!=0 || record.value().length!=2048 || record.timestamp()!=1010)) throw new AssertionError("empty/large preservation");
          if(shape==0 && (!Arrays.equals(record.key(),"key".getBytes()) || !Arrays.equals(record.value(),"first".getBytes()) || record.headers().toArray().length!=2)) throw new AssertionError("key/value/header preservation");
        }
        if(expected!=6 || c.position(tp)!=6) throw new AssertionError("readback incomplete");
        System.out.println("FETCH_OK "+isolation);
      }
    }
  }
}
