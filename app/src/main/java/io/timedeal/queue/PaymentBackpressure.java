package io.timedeal.queue;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** One update per committed backlog observation, never a DB call on the queue path. */
@Component
@Profile("payment")
@ConditionalOnProperty(name="deal.queue.payment-backpressure", havingValue="true")
public final class PaymentBackpressure {
    private record Sample(int limit, long at) {}
    private final int max;
    private final MeterRegistry metrics;
    private volatile Sample latest;
    private int healthy;

    public PaymentBackpressure(@Value("${deal.queue.permits-per-second}") int max,
                               @Value("${payment.scheduling:true}") boolean scheduled,
                               MeterRegistry metrics) {
        if (!scheduled || max < 1) throw new IllegalArgumentException("Payment observations required");
        this.max = max;
        this.metrics = metrics;
        metrics.gauge("admission.payment.limit", this, p -> p.rate());
        metrics.gauge("admission.payment.stale", this, p -> p.stale(System.nanoTime()) ? 1 : 0);
        metrics.counter("admission.payment.reductions");
    }

    public void observe(long pending) {
        update(pending, System.nanoTime());
    }

    synchronized void update(long pending, long now) {
        if (stale(now)) healthy = 0;
        int previous = latest == null ? max : rate(now);
        int next = previous;
        if (pending >= 80) {
            next = Math.min(previous, fraction(pending >= 240 ? 50 : 70));
            healthy = 0;
        } else if (pending <= 40) {
            if (++healthy >= 2) {
                next = Math.min(max, previous + fraction(10));
                healthy = 0;
            }
        } else {
            healthy = 0;
        }
        if (next < previous) metrics.counter("admission.payment.reductions").increment();
        latest = new Sample(next, now);
    }

    private int fraction(int percent) {
        return Math.max(1, (int)((long)max * percent / 100));
    }

    private boolean stale(long now) {
        Sample s = latest;
        return s == null || now - s.at > TimeUnit.SECONDS.toNanos(6);
    }

    int rate(long now) {
        return stale(now) ? fraction(50) : latest.limit;
    }

    int rate() {
        return rate(System.nanoTime());
    }
}
