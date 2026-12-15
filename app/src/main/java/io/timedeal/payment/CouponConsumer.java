package io.timedeal.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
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

    CouponConsumer(ObjectMapper json, TransactionTemplate tx, JdbcTemplate db) {
        this.json = json;
        this.tx = tx;
        this.db = db;
    }

    @Bean
    DefaultErrorHandler couponErrors(KafkaTemplate<String, String> producer) {
        var dlq = new DeadLetterPublishingRecoverer(producer, (record, ex) ->
                new TopicPartition(PaymentService.TOPIC + ".dlq", record.partition()));
        dlq.setFailIfSendResultIsError(true);
        return new DefaultErrorHandler(dlq, new FixedBackOff(250, 2));
    }

    @KafkaListener(topics=PaymentService.TOPIC, groupId=GROUP)
    void receive(String payload) throws JsonProcessingException {
        Event e = json.readValue(payload, Event.class);
        String id = e.eventId.toString();
        tx.executeWithoutResult(s -> {
            // A locking read serializes concurrent replays of the same event.
            var valid = db.query("""
                    SELECT p.id FROM payments p JOIN orders o ON o.id=p.order_id
                    WHERE p.id=? AND p.order_id=? AND p.amount_krw=? AND p.status='APPROVED'
                    AND o.status='PAID' AND o.price_krw=p.amount_krw FOR UPDATE
                    """, (rs,n) -> rs.getLong(1), e.paymentId, e.orderId, e.amountKrw);
            if (valid.isEmpty()) throw new IllegalArgumentException("Invalid payment event");
            if (db.queryForObject("""
                    SELECT COUNT(*) FROM processed_events WHERE consumer_name=? AND event_id=UUID_TO_BIN(?)
                    """, Integer.class, GROUP, id) != 0) return;
            db.update("INSERT INTO processed_events(consumer_name,event_id) VALUES (?,UUID_TO_BIN(?))", GROUP, id);
            db.update("INSERT INTO coupons(order_id,code) VALUES (?,?)", e.orderId, UUID.randomUUID().toString());
        });
    }
}
