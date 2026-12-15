package io.timedeal.order;

import io.timedeal.queue.WaitingQueue;
import io.timedeal.TrafficLane;
import java.util.UUID;
import org.redisson.client.RedisException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class DealController {
    private final WaitingQueue queue;
    private final OrderService orders;
    private final TrafficLane lane;
    public DealController(WaitingQueue queue, OrderService orders, TrafficLane lane) {
        this.lane = lane;
        this.queue = queue;
        this.orders = orders;
    }

    @PostMapping("/deals/{deal}/queue")
    public WaitingQueue.Ticket join(@PathVariable long deal, @RequestHeader("X-Buyer-Id") long buyer) {
        validate(deal, buyer);
        requireLane(false);
        return queue.join(deal, buyer);
    }

    @PostMapping("/deals/{deal}/orders")
    public OrderService.Receipt order(@PathVariable long deal, @RequestHeader("X-Buyer-Id") long buyer,
                                      @RequestHeader("X-Admission-Id") UUID admission) {
        validate(deal, buyer);
        requireLane(false);
        return orders.order(deal, buyer, admission);
    }

    @PostMapping("/shop/{deal}/orders")
    public OrderService.Receipt regular(@PathVariable long deal, @RequestHeader("X-Buyer-Id") long buyer) {
        validate(deal, buyer);
        requireLane(true);
        return orders.regular(deal, buyer);
    }

    private void requireLane(boolean regular) {
        if (!lane.accepts(regular)) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    }

    private static void validate(long deal, long buyer) {
        if (deal < 1 || buyer < 1) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<ProblemDetail> rejected(ResponseStatusException ex) {
        return ResponseEntity.status(ex.getStatusCode()).body(ex.getBody());
    }

    @ExceptionHandler({RedisException.class, TransientDataAccessException.class})
    ProblemDetail unavailable() {
        return ProblemDetail.forStatus(HttpStatus.SERVICE_UNAVAILABLE);
    }
}
