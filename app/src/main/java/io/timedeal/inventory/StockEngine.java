package io.timedeal.inventory;

import io.micrometer.core.instrument.MeterRegistry;
import io.timedeal.Lua;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.*;
import org.springframework.web.server.ResponseStatusException;

@Service
public class StockEngine {
    private static final Logger log = LoggerFactory.getLogger(StockEngine.class);
    private final TransactionTemplate tx;
    private final RedissonClient redis;
    private final StockRecovery recovery;
    private final EntityManager em;
    private final JdbcTemplate db;
    private final MeterRegistry metrics;

    public StockEngine(PlatformTransactionManager manager, RedissonClient redis, EntityManager em,
                       JdbcTemplate db, MeterRegistry metrics, StockRecovery recovery) {
        this.tx = new TransactionTemplate(manager);
        tx.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
        tx.setTimeout(5);
        this.redis = redis;
        this.recovery = recovery;
        this.em = em;
        this.db = db;
        this.metrics = metrics;
    }

    public static class SoldOut extends ResponseStatusException {
        public SoldOut() { super(HttpStatus.CONFLICT, "SOLD_OUT"); }
    }

    private static class Collision extends RuntimeException {}

    public <T> T reserve(StockStrategy strategy, long deal, UUID admission, Supplier<T> insert) {
        Supplier<T> attempt = () -> tx.execute(status -> {
            deduct(strategy, deal);
            T receipt = insert.get();
            recovery.reserved(deal, admission, null);
            return receipt;
        });
        try {
            return switch (strategy) {
                case PESSIMISTIC -> attempt.get();
                case OPTIMISTIC -> retry(attempt);
                case REDISSON -> locked(deal, attempt);
                case LUA -> preclaim(deal, admission, insert);
            };
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "INTERRUPTED");
        }
    }

    private void deduct(StockStrategy strategy, long deal) {
        if (strategy == StockStrategy.PESSIMISTIC) {
            Inventory row = em.find(Inventory.class, deal, LockModeType.PESSIMISTIC_WRITE);
            if (row == null || row.availableQty == 0) throw new SoldOut();
            row.availableQty--;
            em.flush();
        } else if (strategy == StockStrategy.OPTIMISTIC) {
            Inventory row = em.find(Inventory.class, deal);
            if (row == null || row.availableQty == 0) throw new SoldOut();
            int count = db.update("""
                UPDATE inventory SET available_qty=available_qty-1, version=version+1
                WHERE deal_id=? AND version=? AND available_qty>0
                """, deal, row.version);
            if (count == 0) throw new Collision();
        } else {
            int count = db.update("""
                UPDATE inventory SET available_qty=available_qty-1, version=version+1
                WHERE deal_id=? AND available_qty>0
                """, deal);
            if (count == 0) throw new SoldOut();
        }
    }

    private <T> T retry(Supplier<T> attempt) throws InterruptedException {
        long started = System.nanoTime();
        for (int n = 0; ; n++) {
            try {
                return attempt.get();
            } catch (Collision conflict) {
                metrics.counter("stock.optimistic.conflicts").increment();
                if (n >= 24 || System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(5))
                    throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "RETRY_LIMIT");
                Thread.sleep(ThreadLocalRandom.current().nextLong(1, 4L << Math.min(n, 5)));
            }
        }
    }

    private <T> T locked(long deal, Supplier<T> attempt) throws InterruptedException {
        var lock = redis.getLock(Lua.prefix(deal) + "lock");
        if (!lock.tryLock(3, TimeUnit.SECONDS))
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "LOCK_TIMEOUT");
        try {
            return attempt.get();
        } finally {
            try {
                lock.unlock();
            } catch (RedisException | IllegalMonitorStateException failure) {
                log.warn("Lock release failed for deal {}", deal, failure);
            }
        }
    }

    private <T> T preclaim(long deal, UUID admission, Supplier<T> insert) {
        var hold = recovery.hold(deal, admission);
        return tx.execute(status -> {
            recovery.onRollback(hold);
            deduct(StockStrategy.LUA, deal);
            T receipt = insert.get();
            recovery.reserved(deal, admission, hold);
            return receipt;
        });
    }
}
