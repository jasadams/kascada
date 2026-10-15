// Pinned Kafka 3.4 generated API22v3 codec against an actual broker socket.
// This qualifies allocation only, not automatic producer idempotence.
import java.io.*;
import java.net.Socket;
import java.nio.ByteBuffer;
import org.apache.kafka.common.message.*;
import org.apache.kafka.common.protocol.*;
public class ProducerId {
  public static void main(String[] args) throws Exception {
    String[] address=args[0].split(":");
    var request=new InitProducerIdRequestData().setTransactionalId(null)
      .setTransactionTimeoutMs(60000).setProducerId(Long.parseLong(args[1])).setProducerEpoch(Short.parseShort(args[2]));
    var body=MessageUtil.toByteBuffer(request,(short)3);
    try(var socket=new Socket(address[0],Integer.parseInt(address[1]))) {
      socket.setSoTimeout(10000);
      var out=new DataOutputStream(socket.getOutputStream());
      out.writeInt(11+body.remaining());out.writeShort(22);out.writeShort(3);out.writeInt(591);out.writeShort(-1);out.writeByte(0);
      byte[] bytes=new byte[body.remaining()];body.get(bytes);out.write(bytes);out.flush();
      var input=new DataInputStream(socket.getInputStream());int length=input.readInt();
      if(length!=22)throw new AssertionError("response size "+length);
      bytes=input.readNBytes(length);
      var buffer=ByteBuffer.wrap(bytes);
      if(buffer.getInt()!=591 || buffer.get()!=0)throw new AssertionError("response header");
      var response=new InitProducerIdResponseData(new ByteBufferAccessor(buffer),(short)3);
      if(response.errorCode()!=0 || response.producerId()<0 || response.producerEpoch()!=0 || buffer.hasRemaining())throw new AssertionError("allocation "+response);
      System.out.println("PID_OK "+response.producerId());
    }
  }
}
