package io.timedeal.payment;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.scheduling.annotation.*;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.JdbcTemplate;
import io.timedeal.queue.PaymentBackpressure;
import java.util.Optional;

@Configuration(proxyBeanMethods = false)
@Profile("payment")
@ConditionalOnProperty(name="payment.scheduling", matchIfMissing=true)
@EnableScheduling
class Workers {
    private final PaymentService payments;
    private final OutboxRelay relay;

    private final JdbcTemplate db;
    private final AtomicLong pending;
    private final AtomicLong outstanding;
    private final AtomicLong oldestMs;
    private final AtomicLong failed;

    private final Optional<PaymentBackpressure> pressure;

    Workers(PaymentService payments, OutboxRelay relay, JdbcTemplate db, MeterRegistry registry,
            Optional<PaymentBackpressure> pressure) {
        this.pressure = pressure;
        this.payments = payments;
        this.relay = relay;
        this.db = db;
        pending = registry.gauge("payment.unresolved", new AtomicLong());
        outstanding = registry.gauge("outbox.pending", new AtomicLong());
        oldestMs = registry.gauge("outbox.oldest.milliseconds", new AtomicLong());
        failed = registry.gauge("outbox.failed", new AtomicLong());
    }

    @Scheduled(fixedDelay=2000)
    void observe() {
        pending.set(db.queryForObject("SELECT COUNT(*) FROM payments WHERE status IN ('PENDING','UNKNOWN')", Long.class));
        pressure.ifPresent(controller -> controller.observe(pending.get()));
        db.query("""
                SELECT COUNT(*), COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(created_at), UTC_TIMESTAMP(6)) DIV 1000, 0)
                FROM outbox_events WHERE status IN ('READY','SENDING')
                """, rs -> {
            outstanding.set(rs.getLong(1));
            oldestMs.set(Math.max(0,rs.getLong(2)));
        });
        failed.set(db.queryForObject("SELECT COUNT(*) FROM outbox_events WHERE status='FAILED'", Long.class));
    }

    @Scheduled(fixedDelay=250) void relay() { relay.publish(); }
    @Scheduled(fixedDelay=1000) void recover() { payments.recover(); }
    @Scheduled(fixedDelay=1000) void expire() { payments.expire(); }
}
