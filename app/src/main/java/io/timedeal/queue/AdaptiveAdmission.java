package io.timedeal.queue;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerMapping;

@Component
@EnableScheduling
@ConditionalOnProperty(name="deal.queue.adaptive", havingValue="true")
class AdaptiveAdmission extends OncePerRequestFilter {
    private final HikariDataSource pool;
    private final MeterRegistry metrics;
    private final AdmissionPolicy policy;
    private final long[] samples = new long[1024];
    private int cursor;
    private int ticks;
    private double previousRequests, previousFailures;
    private volatile double failureRate;
    private volatile long p95;
    private volatile int rate;
    private volatile long sampledAt = System.nanoTime();

    AdaptiveAdmission(HikariDataSource pool, MeterRegistry metrics,
                      @Value("${deal.queue.permits-per-second}") int maximum) {
        this.pool = pool;
        this.metrics = metrics;
        this.policy = new AdmissionPolicy(maximum);
        this.rate = maximum;
        metrics.gauge("admission.rate", this, AdaptiveAdmission::rate);
        metrics.gauge("admission.order.p95.ms", this, a -> a.p95);
        metrics.gauge("admission.pg.failure.ratio", this, a -> a.failureRate);
    }

    int capacity(int configured) {
        // Bound the first burst even before the next feedback sample.
        return Math.min(configured, pool.getMaximumPoolSize());
    }

    int rate() {
        // Do not keep a high limit indefinitely if the scheduler is starved.
        return System.nanoTime() - sampledAt > TimeUnit.SECONDS.toNanos(2) ? 1 : rate;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws IOException, ServletException {
        long start = System.nanoTime();
        try {
            chain.doFilter(request, response);
        } finally {
            if ("/deals/{deal}/orders".equals(request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))) {
                synchronized (samples) {
                    samples[cursor++ % samples.length] = System.nanoTime() - start;
                }
            }
        }
    }

    private long percentile() {
        long[] batch;
        synchronized (samples) {
            batch = Arrays.copyOf(samples, Math.min(samples.length, cursor));
            cursor = 0;
        }
        if (batch.length == 0) return 0;
        Arrays.sort(batch);
        return TimeUnit.NANOSECONDS.toMillis(batch[(int)Math.ceil(batch.length * .95) - 1]);
    }

    private double gauge(String name) {
        var meter = metrics.find(name).gauge();
        return meter == null ? 0 : meter.value();
    }

    private double count(String name) {
        return metrics.find(name).counters().stream().mapToDouble(c -> c.count()).sum();
    }

    @Scheduled(fixedDelay=250)
    void sample() {
        var state = pool.getHikariPoolMXBean();
        if (state == null) return;
        if (++ticks == 4) {
            ticks = 0;
            p95 = percentile();
            double failures = count("pg.unknown");
            double requests = count("pg.confirmed") + failures;
            double attempted = requests - previousRequests;
            failureRate = attempted > 0 ? Math.min(1, (failures - previousFailures) / attempted) : 0;
            previousRequests = requests;
            previousFailures = failures;
        }
        int next = policy.tick(new AdmissionPolicy.Signals(
                (double)state.getActiveConnections() / pool.getMaximumPoolSize(),
                state.getThreadsAwaitingConnection(), p95, failureRate,
                gauge("pg.breaker.open") > 0, (long)gauge("outbox.pending")));
        if (next != rate) metrics.counter("admission.adjustments",
                "direction", next < rate ? "down" : "up").increment();
        rate = next;
        sampledAt = System.nanoTime();
    }
}
