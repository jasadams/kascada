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
      if(args.length>1 && "wrap".equals(args[1])) seedWrap(producer);
      boolean pending=args.length>1 && "pending".equals(args[1]);
      for(int phase=0;phase<(pending?2:1);phase++) {
      List<Future<RecordMetadata>> sent=new ArrayList<>();
      // Each oversized single record is its own batch with the default16KiB
      // batch size. More than five requests are ready without waiting for ACKs.
      for(int n=0;n<6;n++) for(int partition=0;partition<2;partition++) {
        if(pending && partition!=phase) continue;
        byte[] value=new byte[32768];Arrays.fill(value,(byte)(n+partition*16));
        sent.add(producer.send(new ProducerRecord<>("deployment-events",partition,1000L+n,new byte[]{(byte)n},value)));
      }
      int index=0;
      for(var future:sent) {
        var m=future.get(45,TimeUnit.SECONDS);
        int n=pending?index:index/2, partition=pending?phase:index%2;
        if(m.partition()!=partition || m.offset()!=n) throw new AssertionError("retry offsets "+m);
        System.out.println("ACK "+partition+" "+m.offset());index++;
      }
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
  // Pinned-client qualification seam: initialize only idle next-sequence state.
  // The real sender allocates the PID, and Kafka's unchanged builder/increment/
  // retry algorithms produce all wire bytes, including wrap. No client property,
  // batch, receipt or network bytes are patched.
  static void seedWrap(KafkaProducer<byte[],byte[]> producer) throws Exception {
    var field=KafkaProducer.class.getDeclaredField("transactionManager");field.setAccessible(true);
    Object manager=field.get(producer);Class<?> type=manager.getClass();
    var hasId=type.getDeclaredMethod("hasProducerId");hasId.setAccessible(true);
    long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
    while(!(boolean)hasId.invoke(manager)) {
      if(System.nanoTime()>deadline) throw new AssertionError("actual producer ID allocation");
      Thread.sleep(1);
    }
    var sequence=type.getDeclaredMethod("sequenceNumber",org.apache.kafka.common.TopicPartition.class);
    var update=type.getDeclaredMethod("maybeUpdateProducerIdAndEpoch",org.apache.kafka.common.TopicPartition.class);
    var set=type.getDeclaredMethod("setNextSequence",org.apache.kafka.common.TopicPartition.class,int.class);
    sequence.setAccessible(true);update.setAccessible(true);set.setAccessible(true);
    synchronized(manager) {
      for(int partition=0;partition<2;partition++) {
        var tp=new org.apache.kafka.common.TopicPartition("deployment-events",partition);
        if((int)sequence.invoke(manager,tp)!=0) throw new AssertionError("fresh sequence");
        update.invoke(manager,tp);set.invoke(manager,tp,Integer.MAX_VALUE-1);
        if((int)sequence.invoke(manager,tp)!=Integer.MAX_VALUE-1) throw new AssertionError("seed sequence");
      }
    }
  }

}
