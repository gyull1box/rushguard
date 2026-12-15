package io.timedeal.payment.domain;

public final class PaymentRejected extends RuntimeException {
    public enum Reason {
        INVALID_REQUEST, ORDER_NOT_FOUND, AMOUNT_MISMATCH, ORDER_OR_KEY_CONFLICT, KEY_REUSED, EXPIRED
    }

    private final Reason reason;

    public PaymentRejected(Reason reason) {
        super(reason.name());
        this.reason = reason;
    }

    public Reason reason() { return reason; }
}
