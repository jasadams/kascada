// Leaves a transaction open, as a producer that stops part way does, and exits.
// Run by ci/java-client-test.sh: java OpenTransaction.java ADDRESS TOPIC TRANSACTIONAL_ID
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class OpenTransaction {
    public static void main(String[] args) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", args[0]);
        try (Admin a = Admin.create(p)) {
            a.createTopics(List.of(new NewTopic(args[1], 1, (short) 1))).all().get();
        }
        p.put("transactional.id", args[2]);
        p.put("transaction.timeout.ms", "600000");
        p.put("enable.metrics.push", "false");
        var producer = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
        producer.initTransactions();
        producer.beginTransaction();
        producer.send(new ProducerRecord<>(args[1], "k", "v")).get();
        // Without closing the producer, which would abort the transaction.
        Runtime.getRuntime().halt(0);
    }
}
