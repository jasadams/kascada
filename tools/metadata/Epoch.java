// KAS-71 focused epoch validation; trace adapted from reviewed KAS-22 fixture.
// KAS-22 source SHA3024940c9f8acfe85a6ebf762945d6c561ad1ad214cb08c6fc525500974dfbca.
import java.util.*;
import java.time.Duration;
import java.lang.reflect.*;
import org.apache.kafka.clients.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.message.OffsetForLeaderEpochRequestData;
import org.apache.kafka.common.requests.OffsetsForLeaderEpochResponse;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
public class Epoch {
  static void require(boolean value,String message) { if(!value) throw new AssertionError(message); }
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
  public static void main(String[] args) throws Exception {
    var failures=new ArrayList<String>();
    for(String isolation:List.of("read_uncommitted","read_committed"))for(int reconnect=0;reconnect<2;reconnect++) {
      Properties p=new Properties();p.put("bootstrap.servers",args[0]);
      p.put("key.deserializer",ByteArrayDeserializer.class.getName());p.put("value.deserializer",ByteArrayDeserializer.class.getName());
      p.put("isolation.level",isolation);p.put("client.id","kas71-epoch-"+isolation+"-"+reconnect);
      String session="isolation="+isolation+" reconnect="+reconnect;
      try(KafkaConsumer<byte[],byte[]> consumer=new KafkaConsumer<>(p)) {
        Trace trace=trace(consumer);
        var parts=List.of(new TopicPartition("deployment-events",0),new TopicPartition("deployment-events",1));
        try {
          consumer.assign(parts);consumer.seekToBeginning(parts);
          for(var tp:parts)require(consumer.position(tp,Duration.ofSeconds(10))==0,"beginning position");
          // Only evidence after this explicit public epoch-bearing seek qualifies.
          require(trace.pendingEpochs.isEmpty(),"unfinished initial epoch requests");
          trace.validated.clear();trace.counts.remove(ApiKeys.OFFSET_FOR_LEADER_EPOCH);
          System.out.println("EPOCH_SEEK_BEGIN "+session);
          for(var tp:parts)consumer.seek(tp,new OffsetAndMetadata(2,Optional.of(0),""));
          for(var tp:parts)require(consumer.position(tp,Duration.ofSeconds(10))==2,"validated position");
          require(trace.counts.getOrDefault(ApiKeys.OFFSET_FOR_LEADER_EPOCH,0)>0,"missing automatic OFL send");
          require(trace.validated.equals(new HashSet<>(parts)) && trace.errors.isEmpty(),"missing successful correlated partition results "+trace.validated+" errors="+trace.errors);
          require(trace.counts.getOrDefault(ApiKeys.FETCH,0)==0,"focused epoch fixture unexpectedly required Fetch");
          Field field=KafkaConsumer.class.getDeclaredField("metadata");field.setAccessible(true);
          org.apache.kafka.clients.Metadata metadata=(org.apache.kafka.clients.Metadata)field.get(consumer);
          for(var tp:parts)require(metadata.currentLeader(tp).epoch.orElseThrow()==Integer.parseInt(args[1]),"authoritative current leader epoch");
          System.out.println("EPOCH_SESSION_OK "+session+" validated="+trace.validated+" currentEpoch="+args[1]);
        } catch(Exception | AssertionError failure) { failures.add(session+": "+failure);System.out.println("EPOCH_SESSION_FAILURE "+session+": "+failure); }
      }
    }
    require(failures.isEmpty(),"epoch qualification failures "+failures);
  }
}
