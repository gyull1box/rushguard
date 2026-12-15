package io.timedeal;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
class DatabaseUnavailableAdvice {
    @ExceptionHandler({CannotCreateTransactionException.class, CannotGetJdbcConnectionException.class,
            jakarta.persistence.QueryTimeoutException.class, org.springframework.transaction.TransactionTimedOutException.class})
    ProblemDetail unavailable() {
        // Payment may already have reached the gateway. Retry with the same key.
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "DATABASE_UNAVAILABLE");
    }
}
