// Pinned Kafka3.4 public consumer APIs; no Fetch, group or application workaround.
import java.util.*;
import java.io.*;
import java.net.Socket;
import java.nio.ByteBuffer;
import org.apache.kafka.common.message.*;
import org.apache.kafka.common.protocol.*;
import java.time.Duration;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
public class Seek {
  static void require(boolean value,String message) { if(!value) throw new AssertionError(message); }
  // Actual pinned Kafka generated codec over a real broker socket, not a mocked response.
  static void validateEpoch(String address,int epoch,long position) throws Exception {
    var partition=new OffsetForLeaderEpochRequestData.OffsetForLeaderPartition()
      .setPartition(0).setCurrentLeaderEpoch(-1).setLeaderEpoch(epoch);
    var topic=new OffsetForLeaderEpochRequestData.OffsetForLeaderTopic()
      .setTopic("deployment-events").setPartitions(List.of(partition));
    var data=new OffsetForLeaderEpochRequestData().setReplicaId(-1).setTopics(new OffsetForLeaderEpochRequestData.OffsetForLeaderTopicCollection(List.of(topic).iterator()));
    var body=MessageUtil.toByteBuffer(data,(short)3);
    String[] endpoint=address.split(":");
    try(Socket socket=new Socket(endpoint[0],Integer.parseInt(endpoint[1]))) {
      socket.setSoTimeout(10000);var out=new DataOutputStream(socket.getOutputStream());
      out.writeInt(10+body.remaining());out.writeShort(23);out.writeShort(3);out.writeInt(987);out.writeShort(-1);
      byte[] bytes=new byte[body.remaining()];body.get(bytes);out.write(bytes);out.flush();
      var input=new DataInputStream(socket.getInputStream());int length=input.readInt();
      require(length>=4 && length<=1048576,"epoch response size");byte[] response=input.readNBytes(length);
      require(response.length==length && ByteBuffer.wrap(response).getInt()==987,"epoch response correlation");
      var decoded=new OffsetForLeaderEpochResponseData(new ByteBufferAccessor(ByteBuffer.wrap(response,4,length-4)),(short)3);
      var result=decoded.topics().iterator().next().partitions().iterator().next();
      require(result.errorCode()==0 && result.leaderEpoch()==epoch && result.endOffset()==6 && position<=result.endOffset(),"broker epoch position validation");
      System.out.println("EPOCH_WIRE_OK epoch="+result.leaderEpoch()+" end="+result.endOffset()+" position="+position);
    }
  }
  public static void main(String[] args) throws Exception {
    for(String isolation:List.of("read_uncommitted","read_committed")) for(int reconnect=0;reconnect<2;reconnect++) {
      Properties p=new Properties();p.put("bootstrap.servers",args[0]);
      p.put("key.deserializer",ByteArrayDeserializer.class.getName());p.put("value.deserializer",ByteArrayDeserializer.class.getName());
      p.put("isolation.level",isolation);p.put("client.id","kas57-consumer-"+isolation+"-"+reconnect);
      // No group ID: ordinary manual-assignment consumer, with automatic commit disabled by Kafka.
      try(KafkaConsumer<byte[],byte[]> c=new KafkaConsumer<>(p)) {
        TopicPartition tp=new TopicPartition("deployment-events",0);
        var parts=List.of(tp);var timeout=Duration.ofSeconds(10);
        require(c.beginningOffsets(parts,timeout).get(tp)==0L,"beginning");
        require(c.endOffsets(parts,timeout).get(tp)==6L,"end");
        var found=c.offsetsForTimes(Map.of(tp,1001L),timeout).get(tp);
        require(found.offset()==2 && found.timestamp()==1010,"timestamp first record");
        require(c.offsetsForTimes(Map.of(tp,1011L),timeout).get(tp)==null,"missing timestamp");
        c.assign(parts);c.seek(tp,1);require(c.position(tp,timeout)==1,"seek inside batch");
        c.seekToBeginning(parts);require(c.position(tp,timeout)==0,"seek beginning");
        c.seekToEnd(parts);require(c.position(tp,timeout)==6,"seek end");
        c.seek(tp,new OffsetAndMetadata(2,found.leaderEpoch(),""));
        require(c.position(tp,timeout)==2,"epoch position");
        validateEpoch(args[0],found.leaderEpoch().orElseThrow(),c.position(tp,timeout));
        System.out.println("SEEK_OK isolation="+isolation+" reconnect="+reconnect+" epoch="+found.leaderEpoch());
      }
    }
  }
}
