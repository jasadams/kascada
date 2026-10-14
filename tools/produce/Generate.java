// KAS-56 non-idempotent native literals using the unmodified pinned Kafka serializer.
import java.nio.*;
import java.nio.file.*;
import org.apache.kafka.common.record.*;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
public class Generate {
  public static void main(String[] args) throws Exception {
    Path out = Path.of(args[0]); Files.createDirectories(out);
    if (args.length == 2 && args[1].equals("large")) {
      ByteBuffer buffer = ByteBuffer.allocate(2 * 1024 * 1024);
      MemoryRecordsBuilder builder = MemoryRecords.builder(buffer,(byte)2,CompressionType.NONE,TimestampType.CREATE_TIME,0,1000,-1L,(short)-1,-1,false,false,-1);
      builder.append(1000L,(byte[])null,new byte[1048400],new Header[0]);
      MemoryRecords records = builder.build(); ByteBuffer bytes = records.buffer();
      byte[] data = new byte[bytes.remaining()]; bytes.get(data);
      if (data.length > 1048576 || data.length + 456 <= 1048576) throw new AssertionError("natural roll fixture size");
      for (MutableRecordBatch batch : records.batches()) batch.ensureValid();
      Files.write(out.resolve("java-large.batch"),data); return;
    }
    for (CompressionType codec : new CompressionType[]{CompressionType.NONE, CompressionType.LZ4}) {
      ByteBuffer buffer=ByteBuffer.allocate(32768);
      MemoryRecordsBuilder builder=MemoryRecords.builder(buffer,(byte)2,codec,TimestampType.CREATE_TIME,0,1000,-1L,(short)-1,-1,false,false,-1);
      builder.append(1000L,"key".getBytes(),"first".getBytes(),new Header[]{new RecordHeader("dup",null),new RecordHeader("dup",new byte[0])});
      builder.append(995L,(byte[])null,(byte[])null,new Header[]{new RecordHeader("empty",new byte[]{0,1,(byte)255})});
      builder.append(1010L,new byte[0],new byte[2048],new Header[0]);
      MemoryRecords records=builder.build(); ByteBuffer bytes=records.buffer();
      byte[] data=new byte[bytes.remaining()]; bytes.get(data);
      Files.write(out.resolve("java-"+codec.name().toLowerCase()+".batch"),data);
      for (MutableRecordBatch batch:records.batches()) {
        batch.ensureValid(); int count=0;
        for(org.apache.kafka.common.record.Record r:batch) { count++; }
        if(count!=3 || batch.lastSequence()!=-1 || batch.maxTimestamp()!=1010) throw new AssertionError("reference fixture");
      }
    }
  }
}
