// Independent exact batch-size oracle from Kafka 3.4.0 MemoryRecords builder.
import org.apache.kafka.common.record.*;
public class Size {
  public static void main(String[] args) {
    int[][] pairs={{0,0},{1,63},{63,64},{64,63},{64,64},{1,8191},{1,8192},{8191,1},{8192,1},{4,1048500},{4,1048501},{4,1048502},{4,1048503},{4,1048504}};
    System.out.print("{\"generator\":\"Kafka 3.4.0 MemoryRecords\",\"rows\":[");
    for(int i=0;i<pairs.length;i++) {
      if(i>0)System.out.print(",");int key=pairs[i][0],value=pairs[i][1];
      MemoryRecords records=MemoryRecords.withRecords(CompressionType.NONE,new SimpleRecord(0,new byte[key],new byte[value]));
      System.out.print("["+key+","+value+","+records.sizeInBytes()+"]");
    }
    System.out.println("]}");
  }
}
