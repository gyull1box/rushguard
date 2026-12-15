package io.timedeal.inventory;

import io.timedeal.Lua;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.redisson.api.*;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties={"stock.recovery.enabled=false"})
@EnabledIfEnvironmentVariable(named="TIMED_TEST",matches="true")
class StockRecoveryTest {
    @Autowired JdbcTemplate db;
    @Autowired StockEngine engine;
    @Autowired StockRecovery recovery;
    @Autowired RedissonClient redis;
    @Autowired TransactionTemplate tx;
    long deal;
    String prefix;
    RMap<String,String> stock;

    @BeforeEach void seed() {
        deal = ThreadLocalRandom.current().nextLong(1_000_000,2_000_000_000);
        prefix = Lua.prefix(deal);
        stock = redis.getMap(prefix+"stock",StringCodec.INSTANCE);
        db.update("""
                INSERT INTO deals VALUES (?,'stock-recovery-test',10000,
                    UTC_TIMESTAMP()-INTERVAL 1 HOUR,UTC_TIMESTAMP()+INTERVAL 1 HOUR)
                """,deal);
        db.update("INSERT INTO inventory VALUES (?,10,10,0)",deal);
    }

    @AfterEach void cleanup() {
        db.update("DELETE FROM stock_movements WHERE deal_id=?", deal);
        db.update("DELETE FROM orders WHERE deal_id=?",deal);
        db.update("DELETE FROM inventory WHERE deal_id=?",deal);
        db.update("DELETE FROM deals WHERE id=?",deal);
        redis.getKeys().deleteByPattern(prefix+"*");
    }

    void due() {
        db.update("UPDATE stock_recovery SET next_run_at=UTC_TIMESTAMP(6) WHERE deal_id=?",deal);
        recovery.repair();
    }

    int value(String column,String table) {
        return db.queryForObject("SELECT "+column+" FROM "+table+" WHERE deal_id=?",Integer.class,deal);
    }

    long reserve() {
        UUID id = UUID.randomUUID();
        return engine.reserve(StockStrategy.LUA,deal,id,() -> {
            db.update("""
                    INSERT INTO orders(deal_id,buyer_id,admission_id,price_krw,status,expires_at)
                    VALUES (?,1,UUID_TO_BIN(?),10000,'RESERVED',UTC_TIMESTAMP()+INTERVAL 5 MINUTE)
                    """,deal,id.toString());
            return db.queryForObject("SELECT id FROM orders WHERE deal_id=?",Long.class,deal);
        });
    }

    @Test void expiredOrphanIsRemovedButLiveHoldAndRetrySurvive() {
        UUID admission = UUID.randomUUID();
        var orphan = recovery.hold(deal,admission);
        var live = recovery.hold(deal,UUID.randomUUID());
        assertEquals("8",stock.get("left"));
        assertEquals(1,value("COUNT(*)","stock_recovery"));
        redis.getScoredSortedSet(prefix+"stock:pending",StringCodec.INSTANCE).add(0,admission.toString());
        due();
        assertEquals("9",stock.get("left"));
        assertEquals(live.attempt(),stock.get(live.admission()));
        var retry = recovery.hold(deal,admission);
        recovery.finish(deal,orphan,null);
        assertEquals(retry.attempt(),stock.get(retry.admission()));
        assertEquals("8",stock.get("left"));
        assertEquals(10,value("available_qty","inventory"));
        assertEquals(0,value("COUNT(*)","stock_movements"));
    }

    @Test void returnSurvivesRedisFailureAndStaleCallbacks() throws Exception {
        long order = reserve();
        assertEquals("9",stock.get("left"));
        // Force Redis WRONGTYPE after the database has committed, including on the first retry.
        redis.getBucket(prefix+"stock",StringCodec.INSTANCE).set("unavailable");
        tx.executeWithoutResult(s -> {
            db.update("UPDATE orders SET status='EXPIRED' WHERE id=?",order);
            recovery.restore(deal,order,"EXPIRE");
        });
        assertEquals(10,value("available_qty","inventory"));
        assertEquals(2,value("COUNT(*)","stock_movements"));
        due();
        assertEquals(1,value("failures","stock_recovery"));
        redis.getKeys().delete(prefix+"stock");
        db.update("UPDATE stock_recovery SET next_run_at=UTC_TIMESTAMP(6) WHERE deal_id=?",deal);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(recovery::repair);
            var b = pool.submit(recovery::repair);
            a.get(10,TimeUnit.SECONDS);
            b.get(10,TimeUnit.SECONDS);
        }
        assertEquals("10",stock.get("left"));
        assertEquals(0,value("failures","stock_recovery"));
        recovery.finish(deal,null,new StockRecovery.Snapshot(1,9));
        due();
        due();
        assertEquals("2",stock.get("version"));
        assertEquals("10",stock.get("left"));
        assertEquals(2,value("COUNT(*)","stock_movements"));
    }

    @Test void committedReservationSurvivesCacheLossAndDrift() {
        reserve();
        stock.delete();
        due();
        assertEquals("9",stock.get("left"));
        stock.put("left","99");
        stock.put("base","99");
        due();
        assertEquals("9",stock.get("left"));
        assertEquals(9,value("available_qty","inventory"));
        assertEquals(1,value("COUNT(*)","stock_movements"));
    }

    @Test void rollbackIncludesMovementAndJobWakeup() {
        long order = reserve();
        tx.executeWithoutResult(s -> {
            recovery.restore(deal,order,"EXPIRE");
            s.setRollbackOnly();
        });
        assertEquals("9",stock.get("left"));
        assertEquals(9,value("available_qty","inventory"));
        assertEquals(1,value("COUNT(*)","stock_movements"));
    }
}
