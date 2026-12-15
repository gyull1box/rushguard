import java.nio.file.Files;
import java.nio.file.Path;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/** Runs only in the local chaos harness on the Maven test classpath. */
class ChaosBroker {
    public static void main(String[] args) throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1, 1,
                "payment.approved.v1", "payment.approved.v1.dlq");
        broker.afterPropertiesSet();
        Runtime.getRuntime().addShutdownHook(new Thread(broker::destroy));
        Files.writeString(Path.of(args[0]), broker.getBrokersAsString());
        Thread.sleep(600_000);
    }
}
