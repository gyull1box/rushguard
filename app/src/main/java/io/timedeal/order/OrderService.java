package io.timedeal.order;

import io.micrometer.core.instrument.MeterRegistry;
import io.timedeal.inventory.StockEngine;
import io.timedeal.inventory.StockStrategy;
import io.timedeal.queue.WaitingQueue;
import java.util.UUID;
import org.redisson.client.RedisException;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {
    public record Receipt(long orderId, long priceKrw, String status) {}
    private final OrderRepository repository;
    private final StockEngine engine;
    private final WaitingQueue queue;
    private final StockStrategy strategy;
    private final MeterRegistry metrics;

    public OrderService(OrderRepository repository, StockEngine engine, WaitingQueue queue,
                        @Value("${deal.strategy}") StockStrategy strategy, MeterRegistry metrics) {
        this.repository = repository;
        this.engine = engine;
        this.queue = queue;
        this.strategy = strategy;
        this.metrics = metrics;
    }

    Receipt regular(long deal, long buyer) {
        if (!repository.isRegular(deal)) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        Receipt existing = repository.find(deal, buyer);
        return existing != null ? existing : reserve(StockStrategy.PESSIMISTIC, deal, buyer, UUID.randomUUID());
    }

    public Receipt order(long deal, long buyer, UUID admission) {
        if (repository.isRegular(deal)) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        Receipt existing = repository.find(deal, buyer);
        if (existing != null) return existing;
        if (!queue.valid(deal, buyer, admission)) {
            existing = repository.find(deal, buyer);
            if (existing != null) return existing;
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "INVALID_ADMISSION");
        }
        Receipt receipt;
        try {
            receipt = reserve(strategy, deal, buyer, admission);
        } catch (StockEngine.SoldOut soldOut) {
            // A sold-out buyer has finished. Holding their slot until TTL stalls later buyers.
            releaseSlot(deal, buyer, admission);
            throw soldOut;
        }
        releaseSlot(deal, buyer, admission);
        return receipt;
    }

    private void releaseSlot(long deal, long buyer, UUID admission) {
        try {
            queue.finish(deal, buyer, admission);
        } catch (RedisException failure) {
            LoggerFactory.getLogger(OrderService.class).warn("Ticket cleanup deferred to TTL", failure);
        }
    }

    Receipt reserve(StockStrategy mode, long deal, long buyer, UUID admission) {
        Receipt receipt;
        try {
            receipt = metrics.timer("stock.reservation", "strategy", mode.name()).record(() ->
                engine.reserve(mode, deal, admission, () -> {
                    if (!repository.insertOpenDeal(deal, buyer, admission))
                        throw new ResponseStatusException(HttpStatus.CONFLICT, "DEAL_CLOSED");
                    return repository.find(deal, buyer);
                }));
        } catch (DuplicateKeyException | StockEngine.SoldOut concurrent) {
            receipt = repository.find(deal, buyer);
            if (receipt == null) throw concurrent;
        }
        return receipt;
    }
}
