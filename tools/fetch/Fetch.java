// Actual pinned Kafka3.4 clients. Intermediate non-idempotent fixture, not Arcstream.
import java.util.*;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.lang.reflect.*;
import org.apache.kafka.clients.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData;
import org.apache.kafka.common.requests.OffsetsForLeaderEpochResponse;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
public class Fetch {
  static final String TOPIC="deployment-events";
  static void require(boolean value,String message) { if(!value) throw new AssertionError(message); }
  static byte[] utf8(String value) { return value.getBytes(StandardCharsets.UTF_8); }
  // Observe actual sends to the original NetworkClient. Every invocation, including
  // poll/close, delegates unchanged; no generated request or response replaces it.
  static class Trace {
    final EnumMap<ApiKeys,Integer> counts=new EnumMap<>(ApiKeys.class);
    final Map<Integer,Map<TopicPartition,Integer>> pendingEpochs=new HashMap<>();
    final Set<TopicPartition> validated=new HashSet<>();
    final List<String> errors=new ArrayList<>();
    void response(ClientResponse response) {
      if(response.requestHeader().apiKey()!=ApiKeys.OFFSET_FOR_LEADER_EPOCH)return;
      int correlation=response.requestHeader().correlationId();
      var expected=pendingEpochs.remove(correlation);
      try {
        require(expected!=null,"uncorrelated automatic epoch response "+correlation);
        require(response.requestHeader().apiVersion()==3 && !response.wasDisconnected() && response.versionMismatch()==null,"epoch response version/transport");
        require(response.responseBody() instanceof OffsetsForLeaderEpochResponse,"epoch response body");
        var body=((OffsetsForLeaderEpochResponse)response.responseBody()).data();
        var covered=new HashSet<TopicPartition>();
        for(var topic:body.topics())for(var part:topic.partitions()) {
          var tp=new TopicPartition(topic.topic(),part.partition());
          require(expected.containsKey(tp) && covered.add(tp),"unexpected/duplicate epoch partition "+tp);
          require(part.errorCode()==0 && part.leaderEpoch()==expected.get(tp) && part.endOffset()==6,"epoch result "+tp+" error="+part.errorCode()+" epoch="+part.leaderEpoch()+" end="+part.endOffset());
          System.out.println("EPOCH_RESPONSE_OK correlation="+correlation+" partition="+tp+" epoch="+part.leaderEpoch()+" end="+part.endOffset());
        }
        require(covered.equals(expected.keySet()),"missing epoch response partition");
        validated.addAll(covered);
      } catch(AssertionError e) { errors.add(e.getMessage()); }
    }
  }
  static Trace trace(KafkaConsumer<byte[],byte[]> consumer) throws Exception {
    Field outer=KafkaConsumer.class.getDeclaredField("client");outer.setAccessible(true);
    Object consumerNetwork=outer.get(consumer);
    Field inner=consumerNetwork.getClass().getDeclaredField("client");inner.setAccessible(true);
    KafkaClient original=(KafkaClient)inner.get(consumerNetwork);
    var trace=new Trace();
    Object proxy=Proxy.newProxyInstance(KafkaClient.class.getClassLoader(),new Class<?>[]{KafkaClient.class},(p,m,a)->{
      try {
        Object result=m.invoke(original,a);
        if(m.getName().equals("send")) {
          ClientRequest request=(ClientRequest)a[0];ApiKeys key=request.requestBuilder().apiKey();
          trace.counts.merge(key,1,Integer::sum);
          if(key==ApiKeys.OFFSET_FOR_LEADER_EPOCH) {
            // Read the original builder's data without constructing a second request.
            Field dataField=request.requestBuilder().getClass().getDeclaredField("data");dataField.setAccessible(true);
            var data=(OffsetForLeaderEpochRequestData)dataField.get(request.requestBuilder());
            var requested=new HashMap<TopicPartition,Integer>();
            for(var topic:data.topics())for(var part:topic.partitions()) {
              var tp=new TopicPartition(topic.topic(),part.partition());
              require(requested.put(tp,part.leaderEpoch())==null,"duplicate automatic epoch request partition");
            }
            require(trace.pendingEpochs.put(request.correlationId(),requested)==null,"duplicate epoch correlation");
          }
          System.out.println("CLIENT_SEND api="+key+" count="+trace.counts.get(key)+" correlation="+request.correlationId());
        }
        if(m.getName().equals("poll")) for(Object item:(List<?>)result) {
          ClientResponse response=(ClientResponse)item;trace.response(response);
          System.out.println("CLIENT_RESPONSE api="+response.requestHeader().apiKey()+" version="+response.requestHeader().apiVersion()+" correlation="+response.requestHeader().correlationId());
        }
        return result;
      } catch(InvocationTargetException e) { throw e.getCause(); }
    });
    inner.set(consumerNetwork,proxy);return trace;
  }
  static void produce(String address) throws Exception {
    for(String compression:List.of("none","lz4")) {
      Properties p=new Properties();p.put("bootstrap.servers",address);
      p.put("compression.type",compression);p.put("acks","all");p.put("enable.idempotence","false");
      p.put("linger.ms","200");p.put("batch.size","32768");
      p.put("delivery.timeout.ms","10000");p.put("request.timeout.ms","5000");p.put("retries","0");
      p.put("key.serializer",ByteArraySerializer.class.getName());p.put("value.serializer",ByteArraySerializer.class.getName());
      try(KafkaProducer<byte[],byte[]> producer=new KafkaProducer<>(p)) {
        var sent=new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
        for(int i=0;i<3;i++) {
          byte[] key=i==1?null:(i==0?utf8("key"):new byte[0]);
          byte[] value=i==1?null:(i==0?utf8("first"):new byte[2048]);
          List<org.apache.kafka.common.header.Header> headers=List.of(new RecordHeader("dup",null),new RecordHeader("dup",new byte[0]));
          sent.add(producer.send(new ProducerRecord<byte[],byte[]>(TOPIC,1,i==0?1000L:(i==1?995L:1010L),key,value,headers)));
        }
        long base=compression.equals("none")?0:3;
        for(int i=0;i<3;i++) {
          var ack=sent.get(i).get();require(ack.partition()==1 && ack.offset()==base+i,"actual producer ACK ordering");
          System.out.println("PRODUCE_ACK compression="+compression+" partition=1 offset="+ack.offset());
        }
        producer.flush();
      }
    }
  }
  static void record(ConsumerRecord<byte[],byte[]> r,long expected) {
    require(r.offset()==expected,"offset ordering");
    long shape=r.offset()%3;
    require(r.timestamp()==(shape==0?1000:shape==1?995:1010),"timestamp preservation");
    require(Arrays.equals(r.key(),shape==0?utf8("key"):shape==1?null:new byte[0]),"key/null/empty preservation");
    require(Arrays.equals(r.value(),shape==0?utf8("first"):shape==1?null:new byte[2048]),"value/null/empty preservation");
    var h=r.headers().toArray();
    if(r.partition()==1 || shape==0) {
      require(h.length==2 && h[0].key().equals("dup") && h[0].value()==null && h[1].key().equals("dup") && Arrays.equals(h[1].value(),new byte[0]),"duplicate/null/empty headers");
    } else if(shape==1) {
      require(h.length==1 && h[0].key().equals("empty") && Arrays.equals(h[0].value(),new byte[]{0,1,(byte)255}),"binary header preservation");
    } else require(h.length==0,"zero headers");
    require(r.leaderEpoch().isPresent(),"record leader epoch");
  }
  static void read(KafkaConsumer<byte[],byte[]> c,List<TopicPartition> parts,long start) {
    var expected=new HashMap<TopicPartition,Long>();for(var tp:parts)expected.put(tp,start);
    long deadline=System.nanoTime()+Duration.ofSeconds(15).toNanos();
    while(expected.values().stream().anyMatch(n->n<6) && System.nanoTime()<deadline) {
      for(var r:c.poll(Duration.ofMillis(200))) {
        var tp=new TopicPartition(r.topic(),r.partition());require(expected.containsKey(tp),"unexpected partition");
        record(r,expected.get(tp));expected.put(tp,expected.get(tp)+1);
      }
    }
    for(var tp:parts)require(expected.get(tp)==6 && c.position(tp)==6,"readback incomplete "+tp);
  }
  public static void main(String[] args) throws Exception {
    produce(args[0]);
    var failures=new ArrayList<String>();
    for(String isolation:List.of("read_uncommitted","read_committed")) {
      for(int reconnect=0;reconnect<2;reconnect++) {
        Properties p=new Properties();p.put("bootstrap.servers",args[0]);
        p.put("key.deserializer",ByteArrayDeserializer.class.getName());p.put("value.deserializer",ByteArrayDeserializer.class.getName());
        p.put("isolation.level",isolation);p.put("client.id","kas22-fetch-"+isolation+"-"+reconnect);
        try(KafkaConsumer<byte[],byte[]> c=new KafkaConsumer<>(p)) {
          var observed=trace(c);var counts=observed.counts;var parts=List.of(new TopicPartition(TOPIC,0),new TopicPartition(TOPIC,1));
          String session="isolation="+isolation+" reconnect="+reconnect;
          try {
          var timeout=Duration.ofSeconds(10);
          var discovered=c.partitionsFor(TOPIC,timeout);require(discovered.size()==2,"partition discovery");
          int port=Integer.parseInt(args[0].substring(args[0].lastIndexOf(':')+1));
          for(var info:discovered)require(info.leader()!=null && info.leader().host().equals("127.0.0.1") && info.leader().port()==port,"listener address");
          for(var tp:parts) {
            require(c.beginningOffsets(parts,timeout).get(tp)==0,"beginning offset");
            require(c.endOffsets(parts,timeout).get(tp)==6,"end offset");
            var found=c.offsetsForTimes(Map.of(tp,1001L),timeout).get(tp);
            require(found!=null && found.offset()==2 && found.timestamp()==1010 && found.leaderEpoch().isPresent(),"timestamp lookup");
          }
          c.assign(parts);for(var tp:parts)c.seek(tp,1);read(c,parts,1);
          require(observed.pendingEpochs.isEmpty(),"unfinished initial epoch requests");
          observed.validated.clear();counts.remove(ApiKeys.OFFSET_FOR_LEADER_EPOCH);
          System.out.println("EPOCH_SEEK_BEGIN "+session);
          // Public epoch-bearing seek requests automatic broker validation during poll.
          for(var tp:parts)c.seek(tp,new OffsetAndMetadata(2,Optional.of(0),""));
          read(c,parts,2);
          require(counts.getOrDefault(ApiKeys.METADATA,0)>0 && counts.getOrDefault(ApiKeys.LIST_OFFSETS,0)>0 && counts.getOrDefault(ApiKeys.FETCH,0)>0,"actual discovery/lookup/fetch sends");

          Field metadataField=KafkaConsumer.class.getDeclaredField("metadata");metadataField.setAccessible(true);
          Metadata metadata=(Metadata)metadataField.get(c);
          for(var tp:parts)System.out.println("LEADER_TRACE partition="+tp+" current="+metadata.currentLeader(tp));
          System.out.println("READ_SESSION_OK "+session+" trace="+counts);
          } catch(Exception | AssertionError e) {
            String failure=session+" operations: "+e;failures.add(failure);System.out.println("SESSION_FAILURE "+failure);
          }
          if(counts.getOrDefault(ApiKeys.OFFSET_FOR_LEADER_EPOCH,0)==0 || !observed.validated.equals(new HashSet<>(parts)) || !observed.errors.isEmpty()) {
            String failure=session+" automatic OFL3 success missing: sends="+counts.getOrDefault(ApiKeys.OFFSET_FOR_LEADER_EPOCH,0)+" validated="+observed.validated+" responseErrors="+observed.errors;
            failures.add(failure);System.out.println("SESSION_FAILURE "+failure);
          } else System.out.println("EPOCH_SESSION_OK "+session+" validated="+observed.validated);
        }
      }

    }
    // Qualification requires actual automatic client validation in every session.
    // Never substitute explicit generated-codec traffic for this send.
    require(failures.isEmpty(),"qualification failures: "+failures);
    for(String isolation:List.of("read_uncommitted","read_committed"))System.out.println("FETCH_OK "+isolation);
  }
}
