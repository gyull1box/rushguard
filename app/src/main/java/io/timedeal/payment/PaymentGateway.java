package io.timedeal.payment;

import io.timedeal.payment.domain.Settlement;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.bulkhead.*;
import io.github.resilience4j.circuitbreaker.*;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("payment")
class PaymentGateway {
    record Result(UUID merchantId, long amount, String status, UUID reference) {}

    private final String base;
    private final Duration timeout;
    private final HttpClient http;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final Bulkhead capacity;
    private final int recoveryParallelism;
    private final AtomicInteger recovering = new AtomicInteger();
    private final AtomicInteger peakRecovering = new AtomicInteger();
    final CircuitBreaker breaker = CircuitBreaker.of("pg", CircuitBreakerConfig.custom()
            .slidingWindowSize(10).minimumNumberOfCalls(5).failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(5))
            .permittedNumberOfCallsInHalfOpenState(2).build());

    PaymentGateway(@Value("${payment.pg}") String base, @Value("${payment.timeout-ms}") int timeoutMs,
                   @Value("${payment.bulkhead-wait-ms:0}") int waitMs,
                   @Value("${payment.bulkhead-size:8}") int bulkheadSize,
                   @Value("${payment.recovery-parallelism:4}") int parallelism,
                   ObjectMapper json, MeterRegistry metrics) {
        if (parallelism < 1 || parallelism > PaymentService.MAX_RECOVERY_PARALLELISM
                || parallelism > bulkheadSize) {
            throw new IllegalArgumentException("Recovery parallelism must fit PG capacity and claim limit");
        }
        recoveryParallelism = parallelism;
        capacity = Bulkhead.of("pg", BulkheadConfig.custom().maxConcurrentCalls(bulkheadSize)
                .maxWaitDuration(Duration.ofMillis(waitMs)).build());
        this.base = base;
        this.timeout = Duration.ofMillis(timeoutMs);
        this.json = json;
        this.metrics = metrics;
        http = HttpClient.newBuilder().connectTimeout(timeout).version(HttpClient.Version.HTTP_1_1).build();
        metrics.gauge("pg.breaker.open", breaker, b -> b.getState() == CircuitBreaker.State.OPEN ? 1 : 0);
        metrics.gauge("pg.recovery.limit", this, g -> g.recoveryParallelism);
        metrics.gauge("pg.recovery.peak", peakRecovering);
        metrics.gauge("pg.bulkhead.limit", capacity, b -> b.getBulkheadConfig().getMaxConcurrentCalls());
    }

    int recoverySlots() {
        // Only a hint. The shared bulkhead still enforces the actual limit.
        int free = capacity.getMetrics().getAvailableConcurrentCalls();
        return Math.min(free, breaker.getState() == CircuitBreaker.State.CLOSED ? recoveryParallelism : 1);
    }

    Settlement charge(UUID merchantId, long amount, boolean recover) {
        // Capacity rejection and open circuit mean no HTTP request was sent.
        return capacity.executeSupplier(() -> breaker.executeSupplier(() -> {
            if (!recover) return request(merchantId, amount, false);
            peakRecovering.accumulateAndGet(recovering.incrementAndGet(), Math::max);
            try {
                Settlement existing = request(merchantId, amount, true);
                return existing != null ? existing : request(merchantId, amount, false);
            } finally {
                recovering.decrementAndGet();
            }
        }));
    }

    private Settlement request(UUID key, long amount, boolean lookup) {
        var builder = HttpRequest.newBuilder(URI.create(base + "/charges/" + key)).timeout(timeout);
        if (!lookup) builder.POST(HttpRequest.BodyPublishers.ofString(Long.toString(amount)));
        metrics.counter("pg.requests", "operation", lookup ? "lookup" : "charge").increment();
        try {
            var response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            if (lookup && response.statusCode() == 404) return null;
            if (response.statusCode() != 200) throw new IllegalStateException("PG HTTP " + response.statusCode());
            Result result = json.readValue(response.body(), Result.class);
            if (result == null || !key.equals(result.merchantId()) || amount != result.amount())
                throw new IllegalStateException("PG mismatch");
            return Settlement.confirmed(result.status(), result.reference());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
    }
}
