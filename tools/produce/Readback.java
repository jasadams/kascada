// Actual pinned Kafka consumer. Expectations come from qualification producer inputs,
// not decoded broker storage or another broker receipt.
import java.util.*;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
public class Readback {
  static void require(boolean ok,String what) { if(!ok) throw new AssertionError(what); }
  static byte[] large(int bytes) { byte[] value=new byte[bytes]; if(bytes>2048) new Random(230023L).nextBytes(value); return value; }
  static void record(ConsumerRecord<byte[],byte[]> r,int bytes,int epoch,long continuedFrom) {
    int index=(int)(r.offset()%3);
    if(epoch>=0)require(r.leaderEpoch().orElseThrow()==(r.offset()>=continuedFrom?epoch:0),"stored authoritative epoch "+r.offset());
    require(r.timestamp()==1000L*(r.offset()/3+1)+(index==0?0:(index==1?-5:10)),"timestamp "+r.offset());
    byte[] key=index==1?null:(index==0?"key".getBytes(StandardCharsets.UTF_8):new byte[0]);
    byte[] value=index==1?null:(index==0?"first".getBytes(StandardCharsets.UTF_8):large(bytes));
    require(Arrays.equals(r.key(),key)&&Arrays.equals(r.value(),value),"payload "+r.offset());
    var headers=r.headers().toArray();
    require(headers.length==2&&headers[0].key().equals("dup")&&headers[0].value()==null&&headers[1].key().equals("dup")&&Arrays.equals(headers[1].value(),new byte[0]),"headers");
  }
  public static void main(String[] args) {
    int expected=Integer.parseInt(args[1]), bytes=Integer.parseInt(args[2]);
    int epoch=args.length>3?Integer.parseInt(args[3]):-1;long continuedFrom=args.length>4?Long.parseLong(args[4]):Long.MAX_VALUE;
    require(expected>0&&expected<=192&&expected%3==0,"bounded expected history");
    for(String isolation:List.of("read_uncommitted","read_committed")) {
      Properties p=new Properties();p.put("bootstrap.servers",args[0]);p.put("enable.auto.commit","false");
      p.put("key.deserializer",ByteArrayDeserializer.class.getName());p.put("value.deserializer",ByteArrayDeserializer.class.getName());
      p.put("isolation.level",isolation);p.put("request.timeout.ms","5000");p.put("default.api.timeout.ms","10000");
      try(KafkaConsumer<byte[],byte[]> c=new KafkaConsumer<>(p)) {
        List<TopicPartition> parts=List.of(new TopicPartition("produce-events",0),new TopicPartition("produce-events",1));
        c.assign(parts);
        require(c.beginningOffsets(parts).values().stream().allMatch(v->v==0L),"retained start");
        require(c.endOffsets(parts).values().stream().allMatch(v->v==expected),"committed end");
        if(epoch>=0) {
          try {
            var field=KafkaConsumer.class.getDeclaredField("metadata");field.setAccessible(true);
            org.apache.kafka.clients.Metadata metadata=(org.apache.kafka.clients.Metadata)field.get(c);
            for(var tp:parts)require(metadata.currentLeader(tp).epoch.orElseThrow()==epoch,"authoritative current metadata epoch");
          } catch(ReflectiveOperationException failure) { throw new AssertionError(failure); }
          System.out.println("CURRENT_EPOCH_OK "+epoch);
        }
        c.seekToBeginning(parts);
        long[] next={0,0};long deadline=System.nanoTime()+Duration.ofSeconds(20).toNanos();
        while(next[0]<expected||next[1]<expected) {
          require(System.nanoTime()<deadline,"bounded full readback deadline");
          for(var r:c.poll(Duration.ofMillis(100))) {
            require(r.offset()==next[r.partition()]++,"exact partition order");record(r,bytes,epoch,continuedFrom);
          }
        }
        require(next[0]==expected&&next[1]==expected,"exact cardinality");
        // Public timestamp lookups exercise the first, middle and last retained segments.
        for(int batch: new int[]{0,expected/6,expected/3-1}) {
          long timestamp=1000L*(batch+1)+1;
          Map<TopicPartition,Long> wanted=new HashMap<>();for(var tp:parts) wanted.put(tp,timestamp);
          var found=c.offsetsForTimes(wanted);
          for(var tp:parts) { var hit=found.get(tp);require(hit!=null&&hit.offset()==batch*3+2&&hit.timestamp()==timestamp+9,"truthful timestamp seek "+batch); }
        }
        for(long offset:new long[]{0,expected/2,expected-1}) {
          for(var tp:parts)c.seek(tp,offset);
          Set<Integer> seen=new HashSet<>();deadline=System.nanoTime()+Duration.ofSeconds(10).toNanos();
          while(seen.size()<2) {
            require(System.nanoTime()<deadline,"bounded offset seek deadline");
            for(var r:c.poll(Duration.ofMillis(100))) if(seen.add(r.partition())) {require(r.offset()==offset,"offset seek");record(r,bytes,epoch,continuedFrom);}
          }
        }
        Map<TopicPartition,Long> absent=new HashMap<>();for(var tp:parts)absent.put(tp,1000L*(expected/3+1));
        require(c.offsetsForTimes(absent).values().stream().allMatch(Objects::isNull),"past maximum timestamp sentinel");
        System.out.println("READBACK_OK "+isolation+" "+expected);System.out.flush();
      }
    }
  }
}
