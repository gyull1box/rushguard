package io.timedeal.order;

import io.timedeal.Lua;
import io.timedeal.inventory.StockEngine;
import io.timedeal.inventory.StockStrategy;
import io.timedeal.queue.WaitingQueue;
import java.util.*;
import java.util.concurrent.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.Path;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"deal.strategy=REDISSON", "server.address=127.0.0.1"})
@EnabledIfEnvironmentVariable(named = "TIMED_TEST", matches = "true")
class ReservationTest {
    @LocalServerPort int port;
    @Autowired ObjectMapper json;
    @Autowired OrderService orders;
    @Autowired OrderRepository repository;
    @Autowired JdbcTemplate db;
    @Autowired RedissonClient redis;
    private long deal;

    @BeforeEach void prepare() {
        deal = ThreadLocalRandom.current().nextLong(100000000L, Long.MAX_VALUE);
        db.update("""
            INSERT INTO deals VALUES (?, 'step2-test', 10000,
              UTC_TIMESTAMP(6)-INTERVAL 1 HOUR, UTC_TIMESTAMP(6)+INTERVAL 1 HOUR)
            """, deal);
        db.update("INSERT INTO inventory VALUES (?, 20, 20, 0)", deal);
    }

    @AfterEach void cleanup() {
        db.update("DELETE FROM stock_movements WHERE deal_id=?", deal);
        db.update("DELETE FROM orders WHERE deal_id=?", deal);
        db.update("DELETE FROM inventory WHERE deal_id=?", deal);
        db.update("DELETE FROM deals WHERE id=?", deal);
        redis.getKeys().deleteByPattern(Lua.prefix(deal) + "*");
    }

    @Test void rejectsInsertOutsideStockTransaction() {
        assertThrows(org.springframework.transaction.IllegalTransactionStateException.class,
                () -> repository.insertOpenDeal(deal, 1, UUID.randomUUID()));
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM orders WHERE deal_id=?", Integer.class, deal));
    }

    @ParameterizedTest @EnumSource(StockStrategy.class)
    void race(StockStrategy strategy) throws Exception {
        int threads = Integer.getInteger("workers", 12);
        int requests = Integer.getInteger("requests", 80);
        int stock = Integer.getInteger("stock", 20);
        assertTrue(requests >= stock && stock > 0);
        db.update("UPDATE inventory SET initial_qty=?, available_qty=? WHERE deal_id=?", stock, stock, deal);
        var start = new CountDownLatch(1);
        var durations = new ArrayList<Long>();
        int success = 0;
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Long>> results = new ArrayList<>();
            for (int i = 1; i <= requests; i++) {
                long buyer = i;
                results.add(pool.submit(() -> {
                    start.await();
                    long before = System.nanoTime();
                    try {
                        orders.reserve(strategy, deal, buyer, UUID.randomUUID());
                        return System.nanoTime() - before;
                    } catch (StockEngine.SoldOut exhausted) {
                        return before - System.nanoTime();
                    }
                }));
            }
            long before = System.nanoTime();
            start.countDown();
            for (var future : results) {
                long duration = future.get(30, TimeUnit.SECONDS);
                if (duration > 0) success++;
                durations.add(Math.abs(duration));
            }
            double seconds = (System.nanoTime() - before) / 1e9;
            Collections.sort(durations);
            System.out.printf(Locale.ROOT,
                "BENCH %s workers=%d attempts=%d commits=%d elapsed=%.3fs commits/s=%.1f p95=%.2fms p99=%.2fms%n",
                strategy, threads, requests, success, seconds, success / seconds,
                durations.get((int)Math.ceil(requests * .95) - 1) / 1e6,
                durations.get((int)Math.ceil(requests * .99) - 1) / 1e6);
        }
        assertEquals(stock, success);
        check(stock, stock);
    }

    @ParameterizedTest @EnumSource(StockStrategy.class)
    void duplicateAndRollback(StockStrategy strategy) {
        var first = orders.reserve(strategy, deal, 1, UUID.randomUUID());
        assertEquals(first, orders.reserve(strategy, deal, 1, UUID.randomUUID()));
        db.update("UPDATE deals SET ends_at=UTC_TIMESTAMP(6)-INTERVAL 1 MINUTE WHERE id=?", deal);
        var error = assertThrows(ResponseStatusException.class,
                () -> orders.reserve(strategy, deal, 2, UUID.randomUUID()));
        assertEquals("DEAL_CLOSED", error.getReason());
        check(20, 1);
        if (strategy == StockStrategy.LUA) {
            var state = redis.getMap(Lua.prefix(deal)+"stock", StringCodec.INSTANCE).readAllMap();
            assertEquals("19",state.get("left"));
            assertEquals("1",state.get("version"));
            assertEquals(3,state.size());
        }
    }

    private void check(int initial, int sold) {
        assertEquals(sold, db.queryForObject(
                "SELECT COUNT(*) FROM stock_movements WHERE deal_id=? AND delta=-1", Integer.class, deal));
        assertEquals(initial - sold, db.queryForObject(
                "SELECT available_qty FROM inventory WHERE deal_id=?", Integer.class, deal));
        assertEquals(sold, db.queryForObject("SELECT version FROM inventory WHERE deal_id=?", Integer.class, deal));
        assertEquals(sold, db.queryForObject("SELECT COUNT(*) FROM orders WHERE deal_id=?", Integer.class, deal));
    }

    @Test void slowerNodeProtectsActiveBuyerAndFifoAcrossPolls() throws Exception {
        var script = new Lua(redis, "queue.lua");
        String prefix = Lua.prefix(deal);
        java.util.function.BiFunction<String,String,String> poll = (buyer,limit) ->
                script.run(List.of(prefix+"waiting",prefix+"sequence",prefix+"active",prefix+"tokens",
                        prefix+"budget",prefix+"rate:"+buyer), buyer,UUID.randomUUID().toString(),
                        "100",limit,"30000","10","4","1");
        String first = poll.apply("1","50");
        assertTrue(first.startsWith("PASS:"));
        assertEquals("WAIT:1", poll.apply("2","1"));
        assertEquals("WAIT:2", poll.apply("3","50"));
        assertEquals(first, poll.apply("1","50"));
        // Advance the shared hold-down deadline without relying on a sleep.
        redis.getMap(prefix+"budget",StringCodec.INSTANCE).put("untilMs","0");
        assertEquals("WAIT:1", poll.apply("3","50"));
        assertTrue(poll.apply("2","50").startsWith("PASS:"));
    }

    @Test void paymentCeilingPreservesTicketsAndDoesNotCapActiveCount() throws Exception {
        var script = new Lua(redis, "queue.lua");
        String p = Lua.prefix(deal);
        var budget = redis.getMap(p+"budget", StringCodec.INSTANCE);
        java.util.function.BiFunction<String,String,String> poll = (buyer,limit) ->
                script.run(List.of(p+"waiting",p+"sequence",p+"active",p+"tokens",
                        p+"budget",p+"rate:"+buyer), buyer,UUID.randomUUID().toString(),
                        "100",limit,"30000","10","50","2");
        String first = poll.apply("1","1");
        assertTrue(first.startsWith("PASS:"));
        // Simulate a refilled token while a low ceiling from another node is still valid.
        budget.put("untilMs", "9999999999999");
        budget.put("credit", "1000");
        assertTrue(poll.apply("2","50").startsWith("PASS:"));
        assertEquals("1", budget.get("ceiling"));
        assertEquals(first, poll.apply("1","1"));
    }

    @Test void soldOutFreesAdmissionSlot() throws Exception {
        db.update("UPDATE inventory SET available_qty=0 WHERE deal_id=?", deal);
        var queue = new WaitingQueue(redis, 1, 10, 30000, 10);
        UUID first = queue.join(deal, 1).admissionId();
        assertEquals(1, queue.join(deal, 2).position());
        assertThrows(StockEngine.SoldOut.class, () -> orders.order(deal, 1, first));
        assertNotNull(queue.join(deal, 2).admissionId());
    }

    @Test void fifoAndReplay() throws Exception {
        var queue = new WaitingQueue(redis, 1, 10, 30000, 10);
        UUID first = queue.join(deal, 1).admissionId();
        assertNotNull(first);
        assertEquals(first, queue.join(deal, 1).admissionId());
        assertEquals(1, queue.join(deal, 2).position());
        assertEquals(2, queue.join(deal, 3).position());
        assertEquals(1, queue.join(deal, 2).position());
        assertThrows(ResponseStatusException.class, () -> orders.order(deal, 3, first));
        var order = orders.order(deal, 1, first);
        assertEquals(order, orders.order(deal, 1, first));
        assertFalse(queue.valid(deal, 1, first));
        assertEquals(1, queue.join(deal, 3).position());
        assertNotNull(queue.join(deal, 2).admissionId());
        check(20, 1);
    }

    @Test @EnabledIfEnvironmentVariable(named = "TWO_NODES", matches = "true")
    void twoJvmRedisson() throws Exception {
        int second;
        try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            second = socket.getLocalPort();
        }
        var node = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx384m", "-cp", System.getProperty("surefire.test.class.path"),
                "io.timedeal.TimeDealApplication", "--server.address=127.0.0.1", "--server.port=" + second,
                "--deal.strategy=REDISSON").inheritIO().start();
        try (var client = HttpClient.newHttpClient(); var pool = Executors.newFixedThreadPool(8)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(150);
            while (true) {
                assertTrue(node.isAlive() && System.nanoTime() < deadline, "second instance unavailable");
                try {
                    var health = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + second + "/actuator/health"))
                            .timeout(java.time.Duration.ofSeconds(3)).build();
                    if (client.send(health, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) break;
                } catch (java.io.IOException starting) {
                    // Wait for Tomcat to listen.
                }
                Thread.sleep(250);
            }
            List<Future<Integer>> calls = new ArrayList<>();
            for (int i = 1; i <= 40; i++) {
                int buyer = i;
                calls.add(pool.submit(() -> {
                    int entry = buyer % 2 == 0 ? port : second;
                    int exit = entry == port ? second : port;
                    var ticket = post(client, entry, buyer, null);
                    assertEquals(200, ticket.statusCode());
                    String token = json.readTree(ticket.body()).required("admissionId").asText();
                    var result = post(client, exit, buyer, token);
                    if (result.statusCode() == 200) return 1;
                    assertEquals(409, result.statusCode(), result.body());
                    assertEquals("SOLD_OUT", json.readTree(result.body()).path("detail").asText());
                    return 0;
                }));
            }
            int successes = 0;
            for (var call : calls) successes += call.get(30, TimeUnit.SECONDS);
            assertEquals(20, successes);
            check(20, 20);
        } finally {
            node.destroy();
            if (!node.waitFor(15, TimeUnit.SECONDS)) node.destroyForcibly();
        }
    }

    private HttpResponse<String> post(HttpClient client, int target, int buyer, String token)
            throws Exception {
        var path = "http://127.0.0.1:" + target + "/deals/" + deal + (token == null ? "/queue" : "/orders");
        var request = HttpRequest.newBuilder(URI.create(path)).header("X-Buyer-Id", "" + buyer)
                .timeout(java.time.Duration.ofSeconds(15)).POST(HttpRequest.BodyPublishers.noBody());
        if (token != null) request.header("X-Admission-Id", token);
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test void limitsAndExpiration() throws Exception {
        var queue = new WaitingQueue(redis, 2, 1, 100, 1);
        UUID first = queue.join(deal, 1).admissionId();
        assertNotNull(first);
        assertEquals(1, queue.join(deal, 2).position());
        assertEquals(429, assertThrows(ResponseStatusException.class,
                () -> queue.join(deal, 1)).getStatusCode().value());
        Thread.sleep(150);
        assertFalse(queue.valid(deal, 1, first));
        Thread.sleep(900);
        assertNotNull(queue.join(deal, 2).admissionId());
    }
}
