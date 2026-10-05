// Independent Kafka 3.4.0 fixture producer/decoder; no Kascada codec is used.
import java.nio.*;
import java.nio.file.*;
import org.apache.kafka.common.record.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
public class Generate {
  public static void main(String[] args) throws Exception {
    Path out = Path.of(args[0]); Files.createDirectories(out);
    for (CompressionType codec : new CompressionType[]{CompressionType.NONE, CompressionType.LZ4}) {
      ByteBuffer buffer=ByteBuffer.allocate(32768);
      MemoryRecordsBuilder builder=MemoryRecords.builder(buffer,(byte)2,codec,TimestampType.CREATE_TIME,0,1000,42L,(short)2,Integer.MAX_VALUE-1,false,false,-1);
      builder.append(1000L,"key".getBytes(),"first".getBytes(),new Header[]{new RecordHeader("dup",null),new RecordHeader("dup",new byte[0])});
      builder.append(995L,(byte[])null,(byte[])null,new Header[]{new RecordHeader("empty",new byte[]{0,1,(byte)255})});
      builder.append(1010L,new byte[0],new byte[2048],new Header[0]);
      MemoryRecords records=builder.build(); ByteBuffer bytes=records.buffer();
      byte[] data=new byte[bytes.remaining()]; bytes.get(data);
      Files.write(out.resolve("java-"+codec.name().toLowerCase()+".batch"),data);
      for (MutableRecordBatch batch:records.batches()) {
        batch.ensureValid(); int count=0;
        for(org.apache.kafka.common.record.Record r:batch) { count++; }
        if(count!=3 || batch.lastSequence()!=0 || batch.maxTimestamp()!=1010) throw new AssertionError("reference fixture");
      }
    }
  }
}
