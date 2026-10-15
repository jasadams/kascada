// Real pinned Kafka3.4 KafkaProducer. Delivery/idempotence/retry/max-in-flight
// settings are deliberately absent: this qualifies their unchanged defaults.
import java.io.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
public class RetryProducer {
  public static void main(String[] args) throws Exception {
    Properties p=new Properties();
    p.put("bootstrap.servers",args[0]);
    p.put("key.serializer",ByteArraySerializer.class.getName());
    p.put("value.serializer",ByteArraySerializer.class.getName());
    try(KafkaProducer<byte[],byte[]> producer=new KafkaProducer<>(p)) {
      List<Future<RecordMetadata>> sent=new ArrayList<>();
      // Each oversized single record is its own batch with the default16KiB
      // batch size. More than five requests are ready without waiting for ACKs.
      for(int n=0;n<6;n++) for(int partition=0;partition<2;partition++) {
        byte[] value=new byte[32768];Arrays.fill(value,(byte)(n+partition*16));
        sent.add(producer.send(new ProducerRecord<>("deployment-events",partition,1000L+n,new byte[]{(byte)n},value)));
      }
      int index=0;
      for(var future:sent) {
        var m=future.get(45,TimeUnit.SECONDS);
        int n=index/2, partition=index%2;
        if(m.partition()!=partition || m.offset()!=n) throw new AssertionError("retry offsets "+m);
        System.out.println("ACK "+partition+" "+m.offset());index++;
      }
      producer.flush();System.out.println("READY");System.out.flush();
      if(!"FENCE".equals(new BufferedReader(new InputStreamReader(System.in)).readLine())) throw new AssertionError("fence command");
      try {
        producer.send(new ProducerRecord<>("deployment-events",0,new byte[]{99},new byte[]{99})).get(30,TimeUnit.SECONDS);
        throw new AssertionError("old producer epoch succeeded");
      } catch(ExecutionException e) {
        if(!(e.getCause() instanceof InvalidProducerEpochException)) throw e;
        System.out.println("FENCED "+e.getCause().getClass().getSimpleName());System.out.flush();
      }
    }
  }
}
