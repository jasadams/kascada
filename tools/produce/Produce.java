// Real Kafka3.4 producer; this intermediate non-idempotent fixture does not alter Arcstream.
import java.util.*;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
public class Produce {
  public static void main(String[] args) throws Exception {
    int rounds=args.length>3?Integer.parseInt(args[3]):1;
    long firstTimestamp=args.length>5?Long.parseLong(args[5]):1000L;
    int payload=args.length>4?Integer.parseInt(args[4]):2048;
    if(rounds<1||rounds>8||payload<2048||payload>700000) throw new IllegalArgumentException("bounded qualification inputs");
    Properties p=new Properties();p.put("bootstrap.servers",args[0]);p.put("compression.type",args[1]);p.put("acks",args[2]);
    p.put("enable.idempotence","false");p.put("linger.ms","200");p.put("batch.size",payload>2048?"1048576":"32768");
    p.put("delivery.timeout.ms","10000");p.put("request.timeout.ms","5000");p.put("retries","0");
    p.put("key.serializer",ByteArraySerializer.class.getName());p.put("value.serializer",ByteArraySerializer.class.getName());
    try(KafkaProducer<byte[],byte[]> producer=new KafkaProducer<>(p)) {
      for(int round=0;round<rounds;round++) {
      List<java.util.concurrent.Future<RecordMetadata>> sent=new ArrayList<>();
      for(int partition=0;partition<2;partition++) for(int i=0;i<3;i++) {
        byte[] key=i==1?null:(i==0?"key".getBytes(StandardCharsets.UTF_8):new byte[0]);
        byte[] value=i==1?null:(i==0?"first".getBytes(StandardCharsets.UTF_8):new byte[payload]);
        if(i==2 && payload>2048) new Random(230023L).nextBytes(value);
        List<org.apache.kafka.common.header.Header> headers=List.of(new RecordHeader("dup",null),new RecordHeader("dup",new byte[0]));
        final int record=i;
        var r=new ProducerRecord<byte[],byte[]>("produce-events",partition,firstTimestamp+round*1000L+(i==0?0L:(i==1?-5L:10L)),key,value,headers);
        sent.add(producer.send(r,(m,e)->{
          if(e!=null) { e.printStackTrace(); return; }
          System.out.println("ACK {\"partition\":"+m.partition()+",\"offset\":"+m.offset()+",\"record\":"+record+"}");System.out.flush();
        }));
      }
      for(var future:sent) future.get();producer.flush();
      }
    }
  }
}
