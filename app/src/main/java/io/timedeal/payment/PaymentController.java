package io.timedeal.payment;

import org.springframework.context.annotation.Profile;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import io.timedeal.payment.domain.PaymentRejected;

@RestController
@Profile("payment")
class PaymentController {
    private final PaymentService payments;

    PaymentController(PaymentService payments) {
        this.payments = payments;
    }

    record Request(long amountKrw) {}

    @PostMapping("/orders/{id}/payments")
    ResponseEntity<PaymentService.Receipt> pay(@PathVariable long id,
            @RequestHeader("X-Buyer-Id") long buyer, @RequestHeader("Idempotency-Key") String key,
            @RequestBody Request request) {
        var receipt = payments.pay(id, buyer, key, request.amountKrw());
        return ResponseEntity.status(receipt.pending() ? HttpStatus.ACCEPTED : HttpStatus.OK).body(receipt);
    }

    @ExceptionHandler(PaymentRejected.class)
    ResponseEntity<ProblemDetail> rejected(PaymentRejected ex) {
        HttpStatus status = switch (ex.reason()) {
            case INVALID_REQUEST -> HttpStatus.BAD_REQUEST;
            case ORDER_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case AMOUNT_MISMATCH, ORDER_OR_KEY_CONFLICT, KEY_REUSED, EXPIRED -> HttpStatus.CONFLICT;
        };
        return ResponseEntity.status(status).body(ProblemDetail.forStatusAndDetail(status, ex.getMessage()));
    }
}
