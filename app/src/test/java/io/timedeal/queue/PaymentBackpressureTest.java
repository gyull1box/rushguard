package io.timedeal.queue;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PaymentBackpressureTest {
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final PaymentBackpressure policy = new PaymentBackpressure(50, true, metrics);

    @Test void stepsDownAndRecoversOnlyAfterConsecutiveLowSamples() {
        long t = 0;
        for (int[] pair : new int[][]{{79,50},{80,35},{239,35},{240,25},{85,25},{40,25},
                {41,25},{0,25},{40,30},{0,30},{0,35},{0,35},{0,40},{0,40},{0,45},{0,45},{0,50}}) {
            t += 2_000_000_000L;
            policy.update(pair[0], t);
            assertEquals(pair[1], policy.rate(t));
        }
        assertEquals(2, metrics.get("admission.payment.reductions").counter().count());
    }

    @Test void missingOrStaleObservationsRestrictAndResetRecovery() {
        assertEquals(25, policy.rate(0));
        policy.update(0, 0);
        assertEquals(50, policy.rate(6_000_000_000L));
        assertEquals(25, policy.rate(6_000_000_001L));
        policy.update(0, 7_000_000_000L);
        assertEquals(25, policy.rate(7_000_000_000L));
    }

    @Test void minimumOnePermitAndRequiresObservationWorker() {
        var small = new PaymentBackpressure(1, true, new SimpleMeterRegistry());
        small.update(500, 0);
        assertEquals(1, small.rate(0));
        assertThrows(IllegalArgumentException.class, () -> new PaymentBackpressure(50, false, metrics));
    }
}
