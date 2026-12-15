package io.timedeal.payment.domain;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import static io.timedeal.payment.domain.PaymentCommand.Action.*;
import static io.timedeal.payment.domain.PaymentCommand.OrderState.*;
import static io.timedeal.payment.domain.PaymentRejected.Reason.AMOUNT_MISMATCH;
import static io.timedeal.payment.domain.PaymentRejected.Reason.INVALID_REQUEST;
import static io.timedeal.payment.domain.PaymentRejected.Reason.ORDER_OR_KEY_CONFLICT;
import static org.junit.jupiter.api.Assertions.*;

class PaymentDomainTest {
    private final PaymentCommand command = new PaymentCommand(1, 2, "key", 10000);

    @Test void onlyReservedCanStart() {
        assertEquals(START, command.decide(RESERVED, 10000, false));
        for (var state : new PaymentCommand.OrderState[]{PAYING, PAID, CANCELLED}) {
            assertEquals(REPLAY, command.decide(state, 10000, true));
            assertEquals(ORDER_OR_KEY_CONFLICT, assertThrows(PaymentRejected.class,
                    () -> command.decide(state, 10000, false)).reason());
        }
        assertThrows(PaymentRejected.class, () -> command.decide(EXPIRED, 10000, false));
        assertThrows(PaymentRejected.class, () -> command.decide(EXPIRED, 10000, true));
        assertThrows(PaymentRejected.class, () -> command.decide(RESERVED, 10000, true));
    }

    @Test void replayCannotChangeAmount() {
        assertEquals(AMOUNT_MISMATCH, assertThrows(PaymentRejected.class,
                () -> command.decide(PAID, 9000, true)).reason());
    }

    @Test void keyBoundaries() {
        new PaymentCommand(1, 2, "!~".repeat(64), 1);
        for (String key : new String[]{null, "", "a b", "한", "a".repeat(129)})
            assertEquals(INVALID_REQUEST, assertThrows(PaymentRejected.class,
                    () -> new PaymentCommand(1, 2, key, 1)).reason());
    }

    @Test void onlyExplicitDeclineCancels() {
        UUID ref = UUID.randomUUID();
        assertEquals(PAID, Settlement.confirmed("APPROVED", ref).target());
        assertEquals(CANCELLED, Settlement.confirmed("DECLINED", ref).target());
        for (String status : new String[]{null, "UNKNOWN", "PENDING", "ERROR"})
            assertThrows(IllegalStateException.class, () -> Settlement.confirmed(status, ref));
        assertThrows(IllegalStateException.class, () -> Settlement.confirmed("APPROVED", null));
    }
}
