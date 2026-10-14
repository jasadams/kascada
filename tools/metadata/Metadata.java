// Independent unmodified pinned Kafka3.4 generated schema codecs over real TCP.
import java.util.*;
import java.io.*;
import java.net.Socket;
import java.nio.ByteBuffer;
import org.apache.kafka.common.message.*;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.protocol.types.RawTaggedField;
public class Metadata {
  static void require(boolean value,String message) { if(!value)throw new AssertionError(message); }
  static MetadataResponseData exchange(String address,short version,List<String> names) throws Exception {
    var data=new MetadataRequestData().setAllowAutoTopicCreation(true).setIncludeClusterAuthorizedOperations(true).setIncludeTopicAuthorizedOperations(true);
    if(names==null)data.setTopics(null);else {
      List<MetadataRequestData.MetadataRequestTopic> topics=new ArrayList<>();
      for(String name:names) { var topic=new MetadataRequestData.MetadataRequestTopic().setName(name);
        if(version==9)topic.unknownTaggedFields().add(new RawTaggedField(7,new byte[]{1,2}));topics.add(topic); }
      data.setTopics(topics);
    }
    if(version==9)data.unknownTaggedFields().add(new RawTaggedField(9,new byte[]{3,4}));
    var body=MessageUtil.toByteBuffer(data,version);String[] endpoint=address.split(":");
    try(Socket socket=new Socket(endpoint[0],Integer.parseInt(endpoint[1]))) {
      socket.setSoTimeout(10000);var out=new DataOutputStream(socket.getOutputStream());
      int header=version==9?14:10;out.writeInt(header+body.remaining());out.writeShort(3);out.writeShort(version);out.writeInt(987);out.writeShort(-1);
      if(version==9)out.write(new byte[]{1,5,1,8}); // Unknown header tag5.
      byte[] bytes=new byte[body.remaining()];body.get(bytes);out.write(bytes);out.flush();
      var input=new DataInputStream(socket.getInputStream());int length=input.readInt();require(length>=4 && length<=1048576,"response size");
      bytes=input.readNBytes(length);require(bytes.length==length,"response truncation");var response=ByteBuffer.wrap(bytes);
      require(response.getInt()==987,"correlation");if(version==9)require(response.get()==0,"response header tags");
      var decoded=new MetadataResponseData(new ByteBufferAccessor(response),version);require(!response.hasRemaining(),"response trailing bytes");return decoded;
    }
  }
  public static void main(String[] args) throws Exception {
    for(short version:new short[]{8,9}) {
      for(List<String> names:Arrays.<List<String>>asList(null,List.<String>of(),List.of("deployment-events","absent","bad/name"))) {
        var response=exchange(args[0],version,names);
        require(response.throttleTimeMs()==0 && response.brokers().size()==1,"broker array/throttle");
        var broker=response.brokers().iterator().next();
        require(broker.nodeId()==9 && broker.host().equals(args[1]) && broker.port()==Integer.parseInt(args[0].split(":")[1]) && broker.rack()==null,"listener/identity");
        require(response.clusterId().equals("0000000000000000000000000000000b") && response.controllerId()==9 && response.clusterAuthorizedOperations()==0x1fa0,"cluster identity/ops");
        require(response.topics().size()==(names==null?2:names.size()),"null/empty/explicit topics");
        for(var topic:response.topics()) {
          short error=(short)(topic.name().equals("absent")?3:topic.name().equals("bad/name")?17:0);
          require(topic.errorCode()==error,"topic error");
          require(topic.partitions().size()==(error==0?2:0),"partition count");
          require(topic.topicAuthorizedOperations()==(error==0?0x0df8:Integer.MIN_VALUE),"topic operations");
          require(topic.isInternal()==topic.name().equals("deployment-coordinators"),"internal flag");
          var indices=new HashSet<Integer>();for(var partition:topic.partitions()) {
            require(indices.add(partition.partitionIndex()) && partition.errorCode()==0 && partition.leaderId()==9 && partition.leaderEpoch()==Integer.parseInt(args[2]),"partition epoch/leader");
            require(partition.replicaNodes().equals(List.of(9)) && partition.isrNodes().equals(List.of(9)) && partition.offlineReplicas().isEmpty(),"replica fields");
          }
        }
        System.out.println("METADATA_SCHEMA_OK version="+version+" selection="+(names==null?"all":names));
      }
    }
  }
}
