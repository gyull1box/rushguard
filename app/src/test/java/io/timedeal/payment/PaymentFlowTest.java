package io.timedeal.payment;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.MeterRegistry;
import io.timedeal.Lua;
import io.timedeal.order.OrderService;
import io.timedeal.queue.WaitingQueue;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.BatchListenerFailedException;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.*;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.web.servlet.MockMvc;
import io.timedeal.payment.domain.PaymentRejected;
import org.springframework.transaction.IllegalTransactionStateException;
import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@EnabledIfSystemProperty(named="PAYMENT_IT", matches="true")
@SpringBootTest(properties={"payment.scheduling=false","stock.recovery.enabled=false","deal.strategy=LUA","payment.timeout-ms=900",
        "logging.level.org.apache.kafka=WARN","logging.level.kafka=WARN"})
@AutoConfigureMockMvc
@ActiveProfiles("payment")
@EmbeddedKafka(kraft=true, partitions=1, topics={"payment.approved.v1","payment.approved.v1.dlq"},
        bootstrapServersProperty="spring.kafka.bootstrap-servers")
@DirtiesContext
class PaymentFlowTest {
    @Autowired JdbcTemplate db;
    @Autowired OrderService orders;
    @Autowired WaitingQueue queue;
    @Autowired PaymentService payments;
    @Autowired TransactionTemplate tx;
    @Autowired PaymentGateway pg;
    @Autowired PaymentTransactions transactions;
    @Autowired OutboxRelay relay;
    @Autowired CouponConsumer coupons;
    @Autowired HikariDataSource mainPool;
    @Autowired @Qualifier("couponPool") HikariDataSource couponPool;
    @Autowired RedissonClient redis;
    @Autowired KafkaTemplate<String,String> kafka;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired MeterRegistry metrics;
    @Autowired MockMvc mvc;
    private static Process simulator;
    private static String base;
    private static final HttpClient http = HttpClient.newHttpClient();
    private long deal;

    @DynamicPropertySource
    static void start(DynamicPropertyRegistry properties) throws Exception {
        try (var socket = new ServerSocket(0)) {
            base = "http://127.0.0.1:" + socket.getLocalPort();
        }
        Path ledger = Files.createTempFile("pg-test-", ".sqlite");
        ledger.toFile().deleteOnExit();
        // The simulator may be terminated before SQLite checkpoints its WAL.
        Path.of(ledger + "-wal").toFile().deleteOnExit();
        Path.of(ledger + "-shm").toFile().deleteOnExit();
        simulator = new ProcessBuilder(System.getProperty("python","python3"), "pg-simulator/server.py",
                // Two recovery workers can submit eight simultaneous connections.
                "--backlog", "16", "--port", base.substring(base.lastIndexOf(':')+1), "--db", ledger.toString())
                .inheritIO().start();
        properties.add("payment.pg", () -> base);
    }

    @AfterAll static void stop() throws Exception {
        if (simulator != null) {
            simulator.destroy();
            if (!simulator.waitFor(5, TimeUnit.SECONDS)) simulator.destroyForcibly();
        }
    }

    void mode(String value) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base+"/mode/"+value))
                .PUT(HttpRequest.BodyPublishers.noBody()).build();
        assertEquals(200, http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
    }

    @BeforeEach void seed() throws Exception {
        assertEquals(0, count("SELECT COUNT(*) FROM orders"), "Use an empty isolated test DB");
        mode("normal");
        pg.breaker.reset();
        long id = ThreadLocalRandom.current().nextLong(1000000, 1000000000);
        db.update("INSERT INTO deals VALUES (?, 'payment-it', 10000, UTC_TIMESTAMP()-INTERVAL 1 HOUR, UTC_TIMESTAMP()+INTERVAL 1 HOUR)", id);
        deal = id;
        db.update("INSERT INTO inventory VALUES (?,20,20,0)", deal);
    }

    @AfterEach void clean() {
        if (deal == 0) return;
        db.update("DELETE FROM stock_movements WHERE deal_id=?",deal);
        db.update("""
                DELETE pe FROM processed_events pe JOIN outbox_events e ON pe.event_id=e.event_id
                JOIN payments p ON e.payment_id=p.id JOIN orders o ON o.id=p.order_id WHERE o.deal_id=?
                """, deal);
        db.update("DELETE c FROM coupons c JOIN orders o ON c.order_id=o.id WHERE o.deal_id=?", deal);
        db.update("DELETE e FROM outbox_events e JOIN payments p ON e.payment_id=p.id JOIN orders o ON o.id=p.order_id WHERE o.deal_id=?", deal);
        db.update("DELETE p FROM payments p JOIN orders o ON o.id=p.order_id WHERE o.deal_id=?", deal);
        db.update("DELETE FROM orders WHERE deal_id=?",deal);
        db.update("DELETE FROM inventory WHERE deal_id=?",deal);
        db.update("DELETE FROM deals WHERE id=?",deal);
        redis.getKeys().deleteByPattern(Lua.prefix(deal)+"*");
    }

    int count(String sql) { return db.queryForObject(sql, Integer.class); }
    long order(long buyer) {
        return orders.order(deal,buyer,queue.join(deal,buyer).admissionId()).orderId();
    }
    void due() {
        db.update("UPDATE payments SET updated_at=UTC_TIMESTAMP()-INTERVAL 10 SECOND WHERE status IN ('UNKNOWN','PENDING')");
        payments.recover();
    }
    double charges() {
        return metrics.counter("pg.requests","operation","charge").count();
    }

    @Test void refusesAmbientTransactionBeforeAnyCharge() {
        long id = order(1);
        double before = charges();
        assertThrows(IllegalTransactionStateException.class, () ->
                tx.executeWithoutResult(s -> payments.pay(id, 1, "outer", 10000)));
        assertEquals(before, charges());
        assertEquals(0, count("SELECT COUNT(*) FROM payments"));
        assertEquals(1, count("SELECT COUNT(*) FROM orders WHERE status='RESERVED'"));
    }

    @Test void rejectionHttpContract() throws Exception {
        long id = order(1);
        for (var test : List.of(
                new Case(1, 0, 400, "INVALID_REQUEST"),
                new Case(2, 10000, 404, "ORDER_NOT_FOUND"),
                new Case(1, 9999, 409, "AMOUNT_MISMATCH"))) {
            mvc.perform(post("/orders/"+id+"/payments").header("X-Buyer-Id", test.buyer())
                    .header("Idempotency-Key", "key").contentType("application/json")
                    .content("{\"amountKrw\":"+test.amount()+"}"))
                    .andExpect(status().is(test.status()))
                    .andExpect(jsonPath("$.detail").value(test.detail()));
        }
        assertEquals(0, count("SELECT COUNT(*) FROM payments"));
    }

    record Case(int buyer, int amount, int status, String detail) {}

    @Test void concurrentReplayAndCoupon() throws Exception {
        long id = order(1);
        double before = charges();
        try (var pool = Executors.newFixedThreadPool(8)) {
            var start = new CountDownLatch(1);
            List<Future<PaymentService.Receipt>> futures = new ArrayList<>();
            for (int i=0;i<16;i++)
                futures.add(pool.submit(() -> { start.await(); return payments.pay(id,1,"same",10000); }));
            start.countDown();
            for (var f : futures) assertEquals(id, f.get(15,TimeUnit.SECONDS).orderId());
        }
        assertEquals(1,charges()-before);
        assertEquals(1,count("SELECT COUNT(*) FROM payments WHERE status='APPROVED'"));
        assertEquals(1,count("SELECT COUNT(*) FROM outbox_events WHERE status='READY'"));
        mvc.perform(post("/orders/"+id+"/payments").header("X-Buyer-Id",1).header("Idempotency-Key","same")
                .contentType("application/json").content("{\"amountKrw\":10000}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("APPROVED"));
        assertThrows(PaymentRejected.class, () -> payments.pay(id,1,"other",10000));
        assertThrows(PaymentRejected.class, () -> payments.pay(id,1,"same",123));
        assertThrows(PaymentRejected.class, () -> payments.pay(id,2,"same",10000));
        long second = order(2);
        assertThrows(PaymentRejected.class, () -> payments.pay(second,2,"same",10000));
        assertEquals(1,count("SELECT COUNT(*) FROM orders WHERE status='RESERVED'"));
        relay.publish();
        assertEquals(1,count("SELECT COUNT(*) FROM outbox_events WHERE status='PUBLISHED'"));
        await().atMost(Duration.ofSeconds(20)).until(() -> count("SELECT COUNT(*) FROM coupons")==1);
        String payload = db.queryForObject("SELECT payload FROM outbox_events",String.class);
        coupons.receive(payload);
        db.update("UPDATE outbox_events SET status='SENDING',available_at=UTC_TIMESTAMP()-INTERVAL 1 SECOND");
        relay.publish();
        assertEquals(2,count("SELECT attempts FROM outbox_events"));
        assertEquals(1,count("SELECT COUNT(*) FROM coupons"));
        assertEquals(1,count("SELECT COUNT(*) FROM processed_events WHERE consumer_name='coupons-v1'"));
    }

    @Test void lostAndSlowKeepStock() throws Exception {
        double before = charges();
        for (int i=1;i<=2;i++) {
            mode(i==1?"lost":"slow");
            long id = order(i);
            assertEquals("UNKNOWN",payments.pay(id,i,"k"+i,10000).status());
            db.update("UPDATE orders SET created_at=UTC_TIMESTAMP()-INTERVAL 10 MINUTE,expires_at=UTC_TIMESTAMP()-INTERVAL 1 MINUTE WHERE id=?",id);
            payments.expire();
            assertEquals(1,count("SELECT COUNT(*) FROM orders WHERE status='PAYING'"));
            mode("normal");
            due();
            assertEquals("APPROVED",payments.pay(id,i,"k"+i,10000).status());
        }
        assertEquals(2,charges()-before);
        assertEquals(2,count("SELECT COUNT(*) FROM outbox_events"));
        assertEquals(18,count("SELECT available_qty FROM inventory WHERE deal_id="+deal));
    }

    @Test void declineAndExpiryReturnOnce() throws Exception {
        mode("decline");
        long id = order(1);
        assertEquals("DECLINED",payments.pay(id,1,"no",10000).status());
        payments.pay(id,1,"no",10000);
        long expired = order(2);
        db.update("UPDATE orders SET created_at=UTC_TIMESTAMP()-INTERVAL 10 MINUTE,expires_at=UTC_TIMESTAMP()-INTERVAL 1 MINUTE WHERE id=?",expired);
        assertThrows(PaymentRejected.class, () -> payments.pay(expired,2,"late",10000));
        payments.expire();
        payments.expire();
        assertEquals(20,count("SELECT available_qty FROM inventory WHERE deal_id="+deal));
        assertEquals("20",redis.getMap(Lua.prefix(deal)+"stock", StringCodec.INSTANCE).get("left"));
        assertEquals(4,count("SELECT COUNT(*) FROM stock_movements WHERE deal_id="+deal));
        assertEquals(0,count("SELECT SUM(delta) FROM stock_movements WHERE deal_id="+deal));
        assertEquals(1,count("SELECT COUNT(*) FROM stock_movements WHERE reason='DECLINE' AND deal_id="+deal));
        assertEquals(1,count("SELECT COUNT(*) FROM stock_movements WHERE reason='EXPIRE' AND deal_id="+deal));
        assertEquals(0,count("SELECT COUNT(*) FROM outbox_events"));
    }

    @Test void outageOpensCircuitAndRecovers() throws Exception {
        mode("down");
        double before = charges();
        for (int i=1;i<=5;i++) assertEquals("UNKNOWN",payments.pay(order(i),i,"u"+i,10000).status());
        assertEquals(CircuitBreaker.State.OPEN,pg.breaker.getState());
        assertEquals("PENDING",payments.pay(order(6),6,"blocked",10000).status());
        assertEquals(5,charges()-before);
        mode("normal");
        pg.breaker.transitionToHalfOpenState();
        due();
        assertEquals(CircuitBreaker.State.CLOSED,pg.breaker.getState());
        assertEquals(6,count("SELECT COUNT(*) FROM payments WHERE status='APPROVED'"));
    }

    @Test void recoveryClaimsAreBoundedAndCrashLeasesExpire() {
        pg.breaker.transitionToForcedOpenState();
        for (int i=1; i<=6; i++)
            assertEquals("PENDING",payments.pay(order(i),i,"claim-"+i,10000).status());
        assertTrue(transactions.claimDue(4).isEmpty());
        db.update("UPDATE payments SET updated_at=UTC_TIMESTAMP()-INTERVAL 10 SECOND");
        var claimed = transactions.claimDue(4);
        assertEquals(4, claimed.size());
        var remaining = transactions.claimDue(4);
        assertEquals(2, remaining.size());
        assertTrue(Collections.disjoint(claimed, remaining));
        assertTrue(transactions.claimDue(4).isEmpty());
        pg.breaker.reset();
        due();
        assertEquals(6,count("SELECT COUNT(*) FROM payments WHERE status='APPROVED'"));
    }

    @Test void concurrentRecoveryDrainsMoreThanOneLegacyBatchWithoutDuplicateCharges() throws Exception {
        double before = charges();
        pg.breaker.transitionToForcedOpenState();
        for (int i=1; i<=20; i++)
            assertEquals("PENDING",payments.pay(order(i),i,"drain-"+i,10000).status());
        pg.breaker.reset();
        db.update("UPDATE payments SET updated_at=UTC_TIMESTAMP()-INTERVAL 10 SECOND");
        try (var pool = Executors.newFixedThreadPool(2)) {
            var one = pool.submit(payments::recover);
            var two = pool.submit(payments::recover);
            one.get(15,TimeUnit.SECONDS);
            two.get(15,TimeUnit.SECONDS);
        }
        assertEquals(20,charges()-before);
        assertEquals(20,count("SELECT COUNT(*) FROM payments WHERE status='APPROVED'"));
        assertEquals(20,count("SELECT COUNT(*) FROM outbox_events"));
        assertEquals(0,count("SELECT available_qty FROM inventory WHERE deal_id="+deal));
    }

    @Test void interruptedAfterPgCommit() throws Exception {
        long id = order(1);
        UUID key = UUID.fromString(db.queryForObject("SELECT BIN_TO_UUID(admission_id) FROM orders WHERE id=?",
                String.class, id));
        // Reproduce the durable state at the instant of a crash between PG commit and TX3.
        tx.executeWithoutResult(s -> {
            db.update("UPDATE orders SET status='PAYING' WHERE id=?",id);
            db.update("""
                    INSERT INTO payments(order_id,idempotency_key,request_hash,amount_krw,status)
                    VALUES (?,'interrupted',UNHEX(SHA2(CONCAT(?,':1:10000'),256)),10000,'PENDING')
                    """,id,id);
        });
        var approved = pg.charge(key,10000,false);
        double sent = charges();
        due();
        var receipt = payments.pay(id,1,"interrupted",10000);
        assertEquals(approved.reference().toString(),receipt.pgReference());
        assertEquals("APPROVED",receipt.status());
        assertEquals(sent,charges());
        assertEquals(1,count("SELECT COUNT(*) FROM outbox_events WHERE status='READY'"));
    }

    @Test void exhaustedProducerStopsAndPreservesEvent() {
        long id = order(1);
        payments.pay(id,1,"broker-failure",10000);
        String before = db.queryForObject("SELECT BIN_TO_UUID(event_id) FROM outbox_events", String.class);
        var unavailable = new KafkaTemplate<String,String>(kafka.getProducerFactory()) {
            @Override public CompletableFuture<org.springframework.kafka.support.SendResult<String,String>>
                    send(String topic, String key, String value) {
                return CompletableFuture.failedFuture(new TimeoutException("injected ACK loss"));
            }
        };
        try {
            var failing = new OutboxRelay(db,tx,unavailable,32);
            for (int i=1;i<=5;i++) {
                db.update("UPDATE outbox_events SET available_at=UTC_TIMESTAMP()-INTERVAL 1 SECOND");
                failing.publish();
                assertEquals(i,count("SELECT attempts FROM outbox_events"));
                assertEquals(i<5?"READY":"FAILED",db.queryForObject("SELECT status FROM outbox_events",String.class));
            }
            assertEquals(before,db.queryForObject("SELECT BIN_TO_UUID(event_id) FROM outbox_events", String.class));
            assertEquals(1,count("SELECT COUNT(*) FROM orders WHERE status='PAID'"));
            assertEquals(0,count("SELECT COUNT(*) FROM coupons"));
        } finally {
            unavailable.destroy();
        }
    }

    @Test void partialFailureAndUnsentRowsAreSeparated() {
        for (int i=1; i<=4; i++) payments.pay(order(i),i,"partial-"+i,10000);
        var producer = new KafkaTemplate<String,String>(kafka.getProducerFactory()) {
            int calls;
            final CompletableFuture<SendResult<String,String>> first = new CompletableFuture<>();
            @Override public CompletableFuture<SendResult<String,String>> send(String t,String k,String v) {
                switch (++calls) {
                    case 1: return first;
                    case 2:
                        first.complete(null);
                        return CompletableFuture.failedFuture(new TimeoutException("ACK lost"));
                    default: throw new IllegalStateException("broker unavailable");
                }
            }
        };
        try {
            new OutboxRelay(db,tx,producer,4).publish();
            assertEquals(3,producer.calls);
            assertEquals(1,count("SELECT COUNT(*) FROM outbox_events WHERE status='PUBLISHED' AND attempts=1"));
            assertEquals(2,count("SELECT COUNT(*) FROM outbox_events WHERE status='READY' AND attempts=1"));
            assertEquals(1,count("SELECT COUNT(*) FROM outbox_events WHERE status='READY' AND attempts=0"));
            assertEquals(0,count("SELECT COUNT(*) FROM outbox_events WHERE lease_token IS NOT NULL"));
        } finally {
            producer.destroy();
        }
    }

    @Test void concurrentRelaysClaimDisjointBatchesAndRejectStaleAck() throws Exception {
        for (int i=1; i<=4; i++) payments.pay(order(i),i,"lease-"+i,10000);
        var sent = ConcurrentHashMap.<String>newKeySet();
        CountDownLatch dispatched = new CountDownLatch(4);
        CompletableFuture<SendResult<String,String>> ack = new CompletableFuture<>();
        var producer = new KafkaTemplate<String,String>(kafka.getProducerFactory()) {
            @Override public CompletableFuture<SendResult<String,String>> send(String t,String key,String v) {
                if (!sent.add(key)) throw new AssertionError("double claim");
                dispatched.countDown();
                return ack;
            }
        };
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(new OutboxRelay(db,tx,producer,2)::publish);
            var b = pool.submit(new OutboxRelay(db,tx,producer,2)::publish);
            try {
                assertTrue(dispatched.await(5,TimeUnit.SECONDS));
                assertEquals(2,count("SELECT COUNT(DISTINCT lease_token) FROM outbox_events"));
                // Simulate a new worker taking one expired lease before the old ACK arrives.
                db.update("UPDATE outbox_events SET lease_token=UUID_TO_BIN(UUID()) LIMIT 1");
            } finally {
                ack.complete(null);
            }
            a.get(5,TimeUnit.SECONDS);
            b.get(5,TimeUnit.SECONDS);
            assertEquals(3,count("SELECT COUNT(*) FROM outbox_events WHERE status='PUBLISHED'"));
            assertEquals(1,count("SELECT COUNT(*) FROM outbox_events WHERE status='SENDING'"));
        } finally {
            producer.destroy();
        }
    }

    private ConsumerRecord<String,String> event(int buyer) {
        long id = order(buyer);
        assertEquals("APPROVED",payments.pay(id,buyer,"batch-"+buyer,10000).status());
        String payload = db.queryForObject("""
                SELECT e.payload FROM outbox_events e JOIN payments p ON e.payment_id=p.id
                WHERE p.order_id=?
                """,String.class,id);
        return new ConsumerRecord<>(PaymentService.TOPIC,0,buyer,"key-"+buyer,payload);
    }

    @Test void couponBatchCommitsOnceWithMainPoolExhausted() throws Exception {
        assertNotSame(mainPool,couponPool);
        assertEquals(1,couponPool.getMaximumPoolSize());
        var a = event(1);
        var b = event(2);
        var held = new ArrayList<java.sql.Connection>();
        try {
            for (int i=0; i<mainPool.getMaximumPoolSize(); i++) held.add(mainPool.getConnection());
            coupons.receiveBatch(List.of(a,b,a));
            coupons.receiveBatch(List.of(b,a));
        } finally {
            for (var connection : held) connection.close();
        }
        assertEquals(2,count("SELECT COUNT(*) FROM coupons"));
        assertEquals(2,count("SELECT COUNT(*) FROM processed_events"));
    }

    @Test void failingBatchCommitsOnlyValidPrefixAndReplaysTail() {
        var first = event(1);
        var last = event(2);
        var invalid = new ConsumerRecord<>(PaymentService.TOPIC,0,2L,"invalid",
                first.value().replaceFirst("[0-9a-fA-F]{8}-[0-9a-fA-F-]{27}", UUID.randomUUID().toString()));
        var failure = assertThrows(BatchListenerFailedException.class,
                () -> coupons.receiveBatch(List.of(first,invalid,last)));
        assertEquals(1,failure.getIndex());
        assertEquals(1,count("SELECT COUNT(*) FROM coupons"));
        assertEquals(1,count("SELECT COUNT(*) FROM processed_events"));
        coupons.receiveBatch(List.of(first,last));
        assertEquals(2,count("SELECT COUNT(*) FROM coupons"));
        assertEquals(2,count("SELECT COUNT(*) FROM processed_events"));
    }

    @Test void poisonToDlq() throws Exception {
        String dlq = PaymentService.TOPIC+".dlq";
        try (var consumer = new KafkaConsumer<String,String>(KafkaTestUtils.consumerProps(
                "dlq-test","false",broker),new org.apache.kafka.common.serialization.StringDeserializer(),
                new org.apache.kafka.common.serialization.StringDeserializer())) {
            broker.consumeFromAnEmbeddedTopic(consumer,dlq);
            var first = event(1);
            var last = event(2);
            kafka.send(PaymentService.TOPIC,first.key(),first.value()).get(10,TimeUnit.SECONDS);
            kafka.send(PaymentService.TOPIC,"invalid","broken").get(10,TimeUnit.SECONDS);
            kafka.send(PaymentService.TOPIC,last.key(),last.value()).get(10,TimeUnit.SECONDS);
            assertEquals("broken",KafkaTestUtils.getSingleRecord(consumer,dlq,Duration.ofSeconds(20)).value());
            await().atMost(Duration.ofSeconds(20)).until(() -> count("SELECT COUNT(*) FROM coupons")==2);
            assertEquals(2,count("SELECT COUNT(*) FROM processed_events"));
        }
    }
}
