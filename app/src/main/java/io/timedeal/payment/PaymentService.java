package io.timedeal.payment;

import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.micrometer.core.instrument.MeterRegistry;
import io.timedeal.payment.domain.*;
import io.timedeal.payment.PaymentTransactions.Order;
import org.slf4j.*;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@Profile("payment")
@Transactional(propagation = Propagation.NEVER)
public class PaymentService {
    static final String TOPIC = "payment.approved.v1";
    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    public record Receipt(long orderId, long amountKrw, String status, String pgReference) {
        boolean pending() { return "PENDING".equals(status) || "UNKNOWN".equals(status); }
    }
    private final PaymentTransactions transactions;
    private final PaymentGateway gateway;
    private final MeterRegistry metrics;

    PaymentService(PaymentTransactions transactions, PaymentGateway gateway, MeterRegistry metrics) {
        this.transactions = transactions;
        this.gateway = gateway;
        this.metrics = metrics;
    }

    public Receipt pay(long orderId, long buyer, String key, long amount) {
        PaymentCommand command = new PaymentCommand(orderId, buyer, key, amount);
        long started = System.nanoTime();
        PaymentTransactions.Attempt attempt;
        try {
            attempt = transactions.begin(command);
        } catch (DuplicateKeyException conflict) {
            throw new PaymentRejected(PaymentRejected.Reason.KEY_REUSED);
        }
        if (attempt.replay() != null) return attempt.replay();
        return dispatch(attempt.order(), false, System.nanoTime() - started);
    }

    private Receipt dispatch(Order order, boolean recover, long beginNanos) {
        long sent = System.nanoTime();
        Settlement result;
        try {
            result = gateway.charge(order.admission(), order.price(), recover);
        } catch (CallNotPermittedException | BulkheadFullException blocked) {
            metrics.counter("pg.deferred").increment();
            return transactions.receipt(order.id());
        } catch (IllegalStateException unknown) {
            metrics.counter("pg.unknown").increment();
            log.warn("PG result unknown order={} cause={}", order.id(), unknown.getMessage());
            return transactions.markUnknown(order.id());
        }
        long confirmed = System.nanoTime();
        // Count completed dispatches, including explicit declines. A recovery
        // dispatch may involve both a lookup and a charge HTTP request.
        metrics.counter("pg.confirmed").increment();
        Receipt receipt = transactions.finish(order, result);
        if (!recover && log.isDebugEnabled()) {
            log.debug("checkout order={} beginUs={} gatewayUs={} finishUs={}",
                    order.id(), beginNanos / 1000, (confirmed - sent) / 1000,
                    (System.nanoTime() - confirmed) / 1000);
        }
        return receipt;
    }

    public void recover() {
        for (int n = 0; n < 16; n++) {
            Long id = transactions.claimDue();
            if (id == null) break;
            Order order = transactions.paying(id);
            if (order != null) dispatch(order, true, 0);
        }
    }

    public void expire() {
        for (int n = 0; n < 64; n++) {
            if (!transactions.expireOne()) break;
        }
    }
}
