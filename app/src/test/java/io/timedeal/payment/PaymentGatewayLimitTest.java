package io.timedeal.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PaymentGatewayLimitTest {
    private PaymentGateway gateway(int capacity, int jobs) {
        return new PaymentGateway("http://127.0.0.1", 800, 0, capacity, jobs,
                new ObjectMapper(), new SimpleMeterRegistry());
    }

    @Test void enforcesLimitsAndProbesOneAtATime() {
        for (int jobs : new int[]{4, 8, 12}) {
            var pg = gateway(24, jobs);
            assertEquals(jobs, pg.recoverySlots());
            pg.breaker.transitionToOpenState();
            assertEquals(1, pg.recoverySlots());
            pg.breaker.transitionToHalfOpenState();
            assertEquals(1, pg.recoverySlots());
        }
    }

    @Test void rejectsSilentlyClippedOrInvalidSettings() {
        assertThrows(IllegalArgumentException.class, () -> gateway(8, 12));
        assertThrows(IllegalArgumentException.class, () -> gateway(24, 13));
        assertThrows(IllegalArgumentException.class, () -> gateway(24, 0));
    }
}
