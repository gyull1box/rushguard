package io.timedeal.inventory;

import io.micrometer.core.instrument.MeterRegistry;
import io.timedeal.Lua;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.*;
import org.springframework.web.server.ResponseStatusException;

@Service
public class StockRecovery {
    private static final Logger log = LoggerFactory.getLogger(StockRecovery.class);
    record Hold(long deal, String admission, String attempt) {}
    record Snapshot(long version, int available) {}
    private record Job(long deal, String token) {}

    private final JdbcTemplate db;
    private final TransactionTemplate separate;
    private final Lua script;
    private final MeterRegistry metrics;

    StockRecovery(JdbcTemplate db, PlatformTransactionManager manager, RedissonClient redis,
                  MeterRegistry metrics) throws IOException {
        this.db = db;
        this.separate = new TransactionTemplate(manager);
        separate.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
        this.script = new Lua(redis, "stock.lua");
        this.metrics = metrics;
    }

    private Snapshot snapshot(long deal) {
        return db.queryForObject("SELECT version,available_qty FROM inventory WHERE deal_id=?",
                (rs,n) -> new Snapshot(rs.getLong(1),rs.getInt(2)),deal);
    }

    private String apply(String op, long deal, Hold hold, Snapshot snapshot) {
        String prefix = Lua.prefix(deal);
        return script.run(List.of(prefix+"stock",prefix+"stock:pending"),op,
                hold==null ? "" : hold.admission, hold==null ? "" : hold.attempt,
                snapshot==null ? "" : Long.toString(snapshot.version),
                snapshot==null ? "" : Integer.toString(snapshot.available));
    }

    Hold hold(long deal, UUID admission) {
        Hold hold = new Hold(deal, admission.toString(), UUID.randomUUID().toString());
        String result = apply("hold",deal,hold,null);
        if ("COLD".equals(result)) {
            // Commit the recurring repair job BEFORE Redis can create the first hold.
            Snapshot seed = separate.execute(s -> {
                var rows = db.query("SELECT version,available_qty FROM inventory WHERE deal_id=?",
                        (rs,n) -> new Snapshot(rs.getLong(1),rs.getInt(2)),deal);
                if (rows.isEmpty()) throw new StockEngine.SoldOut();
                db.update("""
                        INSERT INTO stock_recovery(deal_id,next_run_at) VALUES (?,UTC_TIMESTAMP(6))
                        ON DUPLICATE KEY UPDATE next_run_at=COALESCE(next_run_at,UTC_TIMESTAMP(6))
                        """,deal);
                return rows.getFirst();
            });
            result = apply("hold",deal,hold,seed);
        }
        if ("EMPTY".equals(result)) throw new StockEngine.SoldOut();
        if (!"OK".equals(result)) throw new ResponseStatusException(HttpStatus.CONFLICT,"IN_PROGRESS");
        return hold;
    }

    // Called inside the same TX as both the inventory decrement and the order insert.
    void reserved(long deal, UUID admission, Hold hold) {
        int count = db.update("""
                INSERT INTO stock_movements(deal_id,inventory_version,order_id,reason,delta,available_after)
                SELECT i.deal_id,i.version,o.id,'RESERVE',-1,i.available_qty
                FROM inventory i JOIN orders o ON o.deal_id=i.deal_id
                WHERE i.deal_id=? AND o.admission_id=UUID_TO_BIN(?)
                """,deal,admission.toString());
        if (count!=1) throw new IllegalStateException("Missing reservation movement");
        if (hold!=null) publishAfterCommit(deal,hold);
    }

    @Transactional(propagation=Propagation.MANDATORY)
    public void restore(long deal, long order, String reason) {
        if (db.update("""
                UPDATE inventory SET available_qty=available_qty+1,version=version+1 WHERE deal_id=?
                """,deal)!=1) throw new IllegalStateException("Missing inventory");
        int count = db.update("""
                INSERT INTO stock_movements(deal_id,inventory_version,order_id,reason,delta,available_after)
                SELECT i.deal_id,i.version,o.id,?,1,i.available_qty
                FROM inventory i JOIN orders o ON i.deal_id=o.deal_id WHERE o.id=? AND i.deal_id=?
                """,reason,order,deal);
        if (count!=1) throw new IllegalStateException("Missing return movement");
        // A newer return invalidates any running job's completion token.
        if (db.update("""
                UPDATE stock_recovery SET next_run_at=UTC_TIMESTAMP(6),lease_token=NULL WHERE deal_id=?
                """,deal)>0) publishAfterCommit(deal,null);
    }

    private void publishAfterCommit(long deal, Hold hold) {
        Snapshot committed = snapshot(deal);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() {
                finish(deal,hold,committed);
            }
        });
    }

    void onRollback(Hold hold) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCompletion(int status) {
                if (status==STATUS_ROLLED_BACK) finish(hold.deal,hold,null);
                // Unknown outcomes are left to the durable job and the hold deadline.
            }
        });
    }

    void finish(long deal, Hold hold, Snapshot state) {
        try {
            apply(hold==null ? "sync" : "finish", deal,hold,state);
        } catch (RuntimeException failure) {
            metrics.counter("stock.sync.deferred").increment();
            log.warn("Stock sync deferred deal={}",deal,failure);
        }
    }

    private Job claim() {
        return separate.execute(s -> {
            var rows = db.query("""
                    SELECT deal_id FROM stock_recovery WHERE next_run_at<=UTC_TIMESTAMP(6)
                    ORDER BY next_run_at,deal_id LIMIT 1 FOR UPDATE SKIP LOCKED
                    """,(rs,n) -> new Job(rs.getLong(1),UUID.randomUUID().toString()));
            if (rows.isEmpty()) return null;
            Job job = rows.getFirst();
            db.update("""
                    UPDATE stock_recovery SET lease_token=UUID_TO_BIN(?),
                    next_run_at=UTC_TIMESTAMP(6)+INTERVAL 30 SECOND WHERE deal_id=?
                    """,job.token,job.deal);
            return job;
        });
    }

    public void repair() {
        for (int n=0;n<32;n++) {
            Job job = claim();
            if (job==null) return;
            try {
                String result = apply("sync",job.deal,null,snapshot(job.deal));
                boolean pending = "PENDING".equals(result);
                db.update("""
                        UPDATE stock_recovery r JOIN deals d ON r.deal_id=d.id
                        SET r.failures=0,r.lease_token=NULL,r.last_success_at=UTC_TIMESTAMP(6),
                        r.next_run_at=IF(? OR d.ends_at>UTC_TIMESTAMP(6),
                            UTC_TIMESTAMP(6)+INTERVAL 5 SECOND,NULL)
                        WHERE r.deal_id=? AND r.lease_token=UUID_TO_BIN(?)
                        """,pending,job.deal,job.token);
                metrics.counter("stock.repair.success").increment();
            } catch (RuntimeException failure) {
                db.update("""
                        UPDATE stock_recovery SET lease_token=NULL,
                        next_run_at=TIMESTAMPADD(SECOND,1 << LEAST(6,failures+1),UTC_TIMESTAMP(6)),
                        failures=failures+1 WHERE deal_id=? AND lease_token=UUID_TO_BIN(?)
                        """,job.deal,job.token);
                metrics.counter("stock.repair.failure").increment();
                log.warn("Stock repair will retry deal={}",job.deal,failure);
                return;
            }
        }
    }
}
