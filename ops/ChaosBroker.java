import java.nio.file.Files;
import java.nio.file.Path;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/** Temporary local broker on the Maven test classpath. */
class ChaosBroker {
    public static void main(String[] args) throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1, 1,
                "payment.approved.v1", "payment.approved.v1.dlq");
        broker.afterPropertiesSet();
        Runtime.getRuntime().addShutdownHook(new Thread(broker::destroy));
        Files.writeString(Path.of(args[0]), broker.getBrokersAsString());
        Thread.sleep(args.length > 1 ? Long.parseLong(args[1]) * 1000L : 600_000L);
    }
}
