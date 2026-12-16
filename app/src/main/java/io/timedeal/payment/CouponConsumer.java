package io.timedeal.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;
import org.apache.kafka.common.TopicPartition;

@Configuration(proxyBeanMethods = false)
@Profile("payment")
class CouponConsumer {
    static final String GROUP = "coupons-v1";
    record Event(UUID eventId, long orderId, long paymentId, long amountKrw) {}

    private final ObjectMapper json;
    private final TransactionTemplate tx;
    private final JdbcTemplate db;

    // Keep Boot's primary datasource, JPA manager and JdbcTemplate unchanged.
    @Bean(defaultCandidate=false, destroyMethod="close")
    @ConditionalOnProperty(name="payment.coupon.isolated", havingValue="true", matchIfMissing=true)
    @Qualifier("couponPool")
    static HikariDataSource couponPool(DataSourceProperties properties) {
        var pool = properties.initializeDataSourceBuilder().type(HikariDataSource.class).build();
        pool.setPoolName("coupon");
        pool.setMaximumPoolSize(1);
        pool.setMinimumIdle(0);
        pool.setConnectionTimeout(3000);
        return pool;
    }

    CouponConsumer(ObjectMapper json, HikariDataSource primary,
                   @Qualifier("couponPool") Optional<HikariDataSource> dedicated) {
        this.json = json;
        var pool = dedicated.orElse(primary);
        this.tx = new TransactionTemplate(new JdbcTransactionManager(pool));
        this.db = new JdbcTemplate(pool);
    }

    @Bean
    DefaultErrorHandler couponErrors(KafkaTemplate<String, String> producer) {
        var dlq = new DeadLetterPublishingRecoverer(producer, (record, ex) ->
                new TopicPartition(PaymentService.TOPIC + ".dlq", record.partition()));
        dlq.setFailIfSendResultIsError(true);
        return new DefaultErrorHandler(dlq, new FixedBackOff(250, 2));
    }

    @Bean
    @ConditionalOnProperty(name="spring.kafka.listener.ack-mode", havingValue="batch")
    BatchDelivery batchDelivery() {
        logDelivery("batch");
        return new BatchDelivery();
    }

    @Bean
    @ConditionalOnProperty(name="spring.kafka.listener.ack-mode", havingValue="record")
    RecordDelivery recordDelivery() {
        logDelivery("record");
        return new RecordDelivery();
    }

    private void logDelivery(String mode) {
        var pool = (HikariDataSource) db.getDataSource();
        LoggerFactory.getLogger(CouponConsumer.class).info("Coupon delivery mode={} pool={}",
                mode, pool.getPoolName());
    }

    class BatchDelivery {
        @KafkaListener(topics=PaymentService.TOPIC, groupId=GROUP, batch="true",
                properties="max.poll.records=32")
        void consume(List<ConsumerRecord<String,String>> records) {
            receiveBatch(records);
        }
    }

    class RecordDelivery {
        @KafkaListener(topics=PaymentService.TOPIC, groupId=GROUP, batch="false",
                properties="max.poll.records=32")
        void consume(String payload) throws JsonProcessingException {
            receive(payload);
        }
    }

    void receiveBatch(List<ConsumerRecord<String,String>> records) {
        try {
            var events = new ArrayList<Event>();
            for (var record : records) events.add(json.readValue(record.value(), Event.class));
            tx.executeWithoutResult(s -> issue(events));
        } catch (JsonProcessingException | RuntimeException batchFailure) {
            // The failed batch committed no prefix. Only identify a failing offset
            // after every earlier record has committed in its own transaction.
            for (int i = 0; i < records.size(); i++) {
                try {
                    receive(records.get(i).value());
                } catch (JsonProcessingException | RuntimeException failure) {
                    failure.addSuppressed(batchFailure);
                    throw new BatchListenerFailedException("Coupon delivery failed", failure, i);
                }
            }
        }
    }

    void receive(String payload) throws JsonProcessingException {
        Event event = json.readValue(payload, Event.class);
        tx.executeWithoutResult(s -> issue(List.of(event)));
    }

    private void issue(List<Event> events) {
        if (events.isEmpty()) return;
        // Lock the approved pairs before looking up consumer history. A replay
        // racing in another JVM will see the committed marker after acquiring the lock.
        var valid = new HashSet<Payment>();
        db.query("""
                SELECT p.id,p.order_id,p.amount_krw FROM payments p JOIN orders o ON o.id=p.order_id
                WHERE p.status='APPROVED' AND o.status='PAID' AND o.price_krw=p.amount_krw
                AND p.id IN (%s) ORDER BY p.id FOR UPDATE
                """.formatted(placeholders(events.size(), "?")),
                (org.springframework.jdbc.core.RowCallbackHandler) rs -> {
                    valid.add(new Payment(rs.getLong(1), rs.getLong(2), rs.getLong(3)));
                }, events.stream().map(Event::paymentId).toArray());
        var fresh = new LinkedHashMap<UUID,Event>();
        for (var e : events) {
            if (e.eventId == null || !valid.contains(new Payment(e.paymentId, e.orderId, e.amountKrw)))
                throw new IllegalArgumentException("Invalid payment event");
            var previous = fresh.putIfAbsent(e.eventId, e);
            if (previous != null && !previous.equals(e))
                throw new IllegalArgumentException("Conflicting payment event");
        }
        var keys = new ArrayList<Object>();
        keys.add(GROUP);
        fresh.keySet().forEach(id -> keys.add(id.toString()));
        var seen = db.queryForList("SELECT BIN_TO_UUID(event_id) FROM processed_events " +
                "WHERE consumer_name=? AND event_id IN (" + placeholders(fresh.size(), "UUID_TO_BIN(?)") + ")",
                String.class, keys.toArray());
        seen.forEach(id -> fresh.remove(UUID.fromString(id)));
        if (fresh.isEmpty()) return;

        var markers = new ArrayList<Object>();
        var coupons = new ArrayList<Object>();
        for (var e : fresh.values()) {
            markers.add(GROUP);
            markers.add(e.eventId.toString());
            coupons.add(e.orderId);
            coupons.add(UUID.randomUUID().toString());
        }
        db.update("INSERT INTO processed_events(consumer_name,event_id) VALUES " +
                placeholders(fresh.size(), "(?,UUID_TO_BIN(?))"), markers.toArray());
        db.update("INSERT INTO coupons(order_id,code) VALUES " +
                placeholders(fresh.size(), "(?,?)"), coupons.toArray());
    }

    private record Payment(long id, long orderId, long amount) {}

    private static String placeholders(int size, String pattern) {
        return String.join(",", Collections.nCopies(size, pattern));
    }
}
