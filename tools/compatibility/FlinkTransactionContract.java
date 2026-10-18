import java.lang.reflect.*;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.clients.producer.*;

/** Pinned connector producer-class request/resume ONLY; no Flink job/checkpoint claim. */
public class FlinkTransactionContract {
    static Object invoke(Object producer,String name,Class<?>[] types,Object...args) throws Exception {
        Method m=producer.getClass().getDeclaredMethod(name,types);m.setAccessible(true);
        try{return m.invoke(producer,args);}catch(InvocationTargetException e){throw new RuntimeException(e.getCause());}
    }
    public static void main(String[] args) throws Exception {
        if(args.length!=5) throw new IllegalArgumentException("prepare|resume broker topic transactionalId identityFile");
        Class<?> type=Class.forName("org.apache.flink.connector.kafka.sink.FlinkKafkaInternalProducer");
        Constructor<?> constructor=type.getDeclaredConstructor(Properties.class,String.class);constructor.setAccessible(true);
        KafkaProducer<?,?> p=(KafkaProducer<?,?>)constructor.newInstance(TransactionContract.producer(args[1],args[3]),args[3]);
        if(args[0].equals("prepare")) {
            p.initTransactions();p.beginTransaction();
            for(int i=0;i<2;i++) {
                Object sent=KafkaProducer.class.getMethod("send",ProducerRecord.class).invoke(p,new ProducerRecord<>(args[2],i,"flink-prepare","flink"+i));
                ((java.util.concurrent.Future<?>)sent).get();
            }
            p.flush();
            long id=(Long)invoke(p,"getProducerId",new Class<?>[]{});
            short epoch=(Short)invoke(p,"getEpoch",new Class<?>[]{});
            Files.writeString(Path.of(args[4]),id+"\n"+epoch+"\n",StandardOpenOption.CREATE_NEW);
            System.out.println("{\"event\":\"connector_prepared\",\"producer_id\":"+id+",\"epoch\":"+epoch+"}");
            // Fresh JVM resumes; no EndTxn or payload replay here.
            p.close(java.time.Duration.ZERO);
        } else if(args[0].equals("resume")) {
            var lines=Files.readAllLines(Path.of(args[4]));
            invoke(p,"resumeTransaction",new Class<?>[]{long.class,short.class},Long.parseLong(lines.get(0)),Short.parseShort(lines.get(1)));
            p.commitTransaction();p.close();
            System.out.println("{\"event\":\"connector_resumed_commit_acknowledged\"}");
        } else throw new IllegalArgumentException("mode");
    }
}
