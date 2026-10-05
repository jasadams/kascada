// Independent Kafka 3.4.0 decoder for generated and broker-assigned batches.
import java.nio.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.apache.kafka.common.record.*;
import org.apache.kafka.common.header.Header;
public class Decode {
  static String hex(byte[] b){return b==null?"null":"\""+HexFormat.of().formatHex(b)+"\"";}
  static byte[] bytes(ByteBuffer b){if(b==null)return null;byte[] v=new byte[b.remaining()];b.duplicate().get(v);return v;}
  public static void main(String[] args)throws Exception{
    MemoryRecords records=MemoryRecords.readableRecords(ByteBuffer.wrap(Files.readAllBytes(Path.of(args[0]))));int batches=0;
    for(MutableRecordBatch batch:records.batches()){
      if(batches++!=0)throw new AssertionError("exactly one reference batch");batch.ensureValid();
      System.out.print("{\"base_offset\":"+batch.baseOffset()+",\"leader_epoch\":"+batch.partitionLeaderEpoch()+",\"max_timestamp\":"+batch.maxTimestamp()+",\"producer_id\":"+batch.producerId()+",\"producer_epoch\":"+batch.producerEpoch()+",\"base_sequence\":"+batch.baseSequence()+",\"last_sequence\":"+batch.lastSequence()+",\"records\":[");
      int count=0;for(org.apache.kafka.common.record.Record record:batch){
        if(count++>0)System.out.print(",");byte[] value=bytes(record.value());
        System.out.print("{\"offset\":"+record.offset()+",\"timestamp\":"+record.timestamp()+",\"sequence\":"+record.sequence()+",\"key_hex\":"+hex(bytes(record.key()))+",\"value_bytes\":"+(value==null?-1:value.length)+",\"value_sha256\":"+hex(value==null?null:MessageDigest.getInstance("SHA-256").digest(value))+",\"headers\":[");
        int h=0;for(Header header:record.headers()){if(h++>0)System.out.print(",");System.out.print("["+hex(header.key().getBytes(java.nio.charset.StandardCharsets.UTF_8))+","+hex(header.value())+"]");}
        System.out.print("]}");
      }
      if(count!=batch.countOrNull())throw new AssertionError("reference count");System.out.println("]}");
    }
    if(batches!=1)throw new AssertionError("missing batch");
  }
}
