package io.timedeal.payment.domain;

import java.util.UUID;
import static io.timedeal.payment.domain.PaymentCommand.OrderState;

// Only a definitive gateway response may enter the settlement transaction.
public record Settlement(Decision decision, UUID reference) {
    public enum Decision { APPROVED, DECLINED }

    public Settlement {
        if (decision == null || reference == null) throw new IllegalStateException("Incomplete PG result");
    }

    public static Settlement confirmed(String status, UUID reference) {
        if ("APPROVED".equals(status)) return new Settlement(Decision.APPROVED, reference);
        if ("DECLINED".equals(status)) return new Settlement(Decision.DECLINED, reference);
        throw new IllegalStateException("Unconfirmed PG result");
    }

    public OrderState target() {
        return switch (decision) {
            case APPROVED -> OrderState.PAID;
            case DECLINED -> OrderState.CANCELLED;
        };
    }
}
