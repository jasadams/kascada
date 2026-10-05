// Independent real Kafka builder batches at configured native/expanded/count edges.
import java.nio.*;
import java.nio.file.*;
import org.apache.kafka.common.record.*;
public class Boundaries {
  static MemoryRecords one(int value,CompressionType codec){return MemoryRecords.withRecords(codec,new SimpleRecord(0,new byte[4],new byte[value]));}
  static void write(Path out,String name,MemoryRecords records)throws Exception{ByteBuffer b=records.buffer();byte[] bytes=new byte[b.remaining()];b.get(bytes);Files.write(out.resolve(name+".batch"),bytes);}
  public static void main(String[] args)throws Exception{
    if(args[0].equals("--decode")){
      byte[] bytes=Files.readAllBytes(Path.of(args[1]));MemoryRecords records=MemoryRecords.readableRecords(ByteBuffer.wrap(bytes));long expanded=0;int count=0,batches=0;
      for(MutableRecordBatch batch:records.batches()){
        if(batches++!=0)throw new AssertionError("one batch");batch.ensureValid();
        for(org.apache.kafka.common.record.Record record:batch){
          if(record.offset()!=count || record.timestamp()!=0)throw new AssertionError("record identity");
          for(ByteBuffer data:new ByteBuffer[]{record.key(),record.value()}) {if(data==null)throw new AssertionError("nonnull fixture");while(data.hasRemaining())if(data.get()!=0)throw new AssertionError("zero payload");}
          expanded+=record.sizeInBytes();count++;
        }
        if(count!=batch.countOrNull())throw new AssertionError("count");
      }
      System.out.println("{\"native_bytes\":"+bytes.length+",\"records\":"+count+",\"expanded_bytes\":"+expanded+"}");return;
    }
    Path out=Path.of(args[0]);Files.createDirectories(out);
    write(out,"native-limit",one(1048500,CompressionType.NONE));
    write(out,"native-over-limit",one(1048501,CompressionType.NONE));
    int value=16777216-17;
    if(one(value,CompressionType.NONE).sizeInBytes()-61!=16777216)throw new AssertionError("reference expanded size");
    write(out,"expanded-limit",one(value,CompressionType.LZ4));
    write(out,"expanded-over-limit",one(value+1,CompressionType.LZ4));
    for(int count:new int[]{65536,65537}){
      MemoryRecordsBuilder builder=MemoryRecords.builder(ByteBuffer.allocate(1048576),CompressionType.NONE,TimestampType.CREATE_TIME,0);
      for(int i=0;i<count;i++)builder.append(0L,new byte[0],new byte[0]);
      write(out,count==65536?"records-limit":"records-over-limit",builder.build());
    }
  }
}
