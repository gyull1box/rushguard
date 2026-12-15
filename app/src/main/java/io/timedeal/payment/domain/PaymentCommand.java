package io.timedeal.payment.domain;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.regex.Pattern;
import static io.timedeal.payment.domain.PaymentRejected.Reason.*;

public record PaymentCommand(long orderId, long buyer, String key, long amount) {
    private static final Pattern KEY = Pattern.compile("[!-~]{1,128}");

    public PaymentCommand {
        if (amount <= 0 || key == null || !KEY.matcher(key).matches())
            throw new PaymentRejected(INVALID_REQUEST);
    }

    public enum OrderState { RESERVED, PAYING, PAID, CANCELLED, EXPIRED }
    public enum Action { START, REPLAY }

    public Action decide(OrderState state, long price, boolean matchingPayment) {
        if (price != amount) throw new PaymentRejected(AMOUNT_MISMATCH);
        if (state == OrderState.RESERVED && !matchingPayment) return Action.START;
        if (matchingPayment && (state == OrderState.PAYING || state == OrderState.PAID
                || state == OrderState.CANCELLED)) return Action.REPLAY;
        throw new PaymentRejected(ORDER_OR_KEY_CONFLICT);
    }

    // Preserve the canonical encoding of requests persisted before this refactoring.
    public byte[] fingerprint() {
        String canonical = orderId + ":" + buyer + ":" + amount;
        try {
            return MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
