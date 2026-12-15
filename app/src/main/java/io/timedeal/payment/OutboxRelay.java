package io.timedeal.payment;

import java.util.*;
import java.util.concurrent.*;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@Profile("payment")
class OutboxRelay {
    private record Event(byte[] id, String order, String payload) {}
    private record Batch(String lease, List<Event> events, long started) {}
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private final JdbcTemplate db;
    private final NamedParameterJdbcTemplate sql;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String,String> kafka;
    private final int batchSize;

    OutboxRelay(JdbcTemplate db, TransactionTemplate template, KafkaTemplate<String,String> kafka,
                @Value("${payment.outbox.batch-size:32}") int batchSize) {
        if (batchSize < 1 || batchSize > 256) throw new IllegalArgumentException("Invalid outbox batch size");
        this.db = db;
        this.sql = new NamedParameterJdbcTemplate(db);
        this.tx = new TransactionTemplate(Objects.requireNonNull(template.getTransactionManager()));
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.kafka = kafka;
        this.batchSize = batchSize;
    }

    private List<Event> due(String status, int limit) {
        // One status per query keeps the index order (status, available_at, event_id).
        return db.query("""
                SELECT event_id,payload->>'$.orderId',payload FROM outbox_events
                WHERE status=? AND available_at<=UTC_TIMESTAMP(6) AND event_type=?
                ORDER BY available_at,event_id LIMIT ? FOR UPDATE SKIP LOCKED
                """, (rs,n) -> new Event(rs.getBytes(1),rs.getString(2),rs.getString(3)),
                status, PaymentService.TOPIC, limit);
    }

    private Batch claim() {
        return tx.execute(s -> {
            var events = new ArrayList<>(due("SENDING",batchSize));
            if (events.size()<batchSize) events.addAll(due("READY",batchSize-events.size()));
            if (events.isEmpty()) return null;
            String lease = UUID.randomUUID().toString();
            long started = System.nanoTime();
            int changed = sql.update("""
                    UPDATE outbox_events SET status='SENDING', attempts=attempts+1,
                    lease_token=UUID_TO_BIN(:lease),available_at=UTC_TIMESTAMP(6)+INTERVAL 15 SECOND
                    WHERE event_id IN (:ids)
                    """, Map.of("lease",lease,"ids",events.stream().map(Event::id).toList()));
            if (changed!=events.size()) throw new IllegalStateException("Incomplete outbox claim");
            return new Batch(lease,events,started);
        });
    }

    void publish() {
        // Drain full batches immediately, but yield to other scheduled work under sustained load.
        for (int i=0;i<64 && !Thread.currentThread().isInterrupted();i++) {
            Batch batch = claim();
            if (batch == null || !send(batch) || batch.events.size()<batchSize) return;
        }
    }

    private boolean send(Batch batch) {
        // Allow for max.block.ms=2000, delivery.timeout.ms=6000 and DB finalization within 15s.
        List<CompletableFuture<?>> sends = new ArrayList<>();
        for (var event : batch.events) {
            if (Thread.currentThread().isInterrupted()
                    || System.nanoTime()-batch.started >= TimeUnit.SECONDS.toNanos(4)) break;
            try {
                sends.add(kafka.send(PaymentService.TOPIC,event.order,event.payload));
            } catch (RuntimeException error) {
                sends.add(CompletableFuture.failedFuture(error));
                break;
            }
        }
        try {
            long remaining = TimeUnit.SECONDS.toNanos(12)-(System.nanoTime()-batch.started);
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
                    .get(Math.max(0,remaining),TimeUnit.NANOSECONDS);
        } catch (InterruptedException stop) {
            Thread.currentThread().interrupt();
            // Leave the lease intact. A new owner can safely replay the original IDs.
            return false;
        } catch (ExecutionException | TimeoutException failure) {
            log.warn("Outbox batch {} had an incomplete ACK: {}",batch.lease,failure.toString());
        }

        List<byte[]> success = new ArrayList<>(), failed = new ArrayList<>(), unsent = new ArrayList<>();
        for (int i=0;i<batch.events.size();i++) {
            byte[] id = batch.events.get(i).id;
            if (i>=sends.size()) unsent.add(id);
            else if (sends.get(i).state()==Future.State.SUCCESS) success.add(id);
            else failed.add(id);
        }
        tx.executeWithoutResult(s -> {
            finish(batch,success,"status='PUBLISHED',published_at=UTC_TIMESTAMP(6)");
            finish(batch,failed,"""
                    status=IF(attempts>=5,'FAILED','READY'),
                    available_at=TIMESTAMPADD(SECOND,1 << LEAST(5,attempts),UTC_TIMESTAMP(6))
                    """);
            finish(batch,unsent,"status='READY',attempts=attempts-1,available_at=UTC_TIMESTAMP(6)");
        });
        return failed.isEmpty() && unsent.isEmpty();
    }

    private void finish(Batch batch, List<byte[]> ids, String assignments) {
        if (ids.isEmpty()) return;
        int updated = sql.update("UPDATE outbox_events SET " + assignments + """
                ,lease_token=NULL WHERE status='SENDING' AND lease_token=UUID_TO_BIN(:lease)
                AND event_id IN (:ids)
                """, Map.of("lease",batch.lease,"ids",ids));
        if (updated!=ids.size()) log.warn("Ignored {} stale completions for lease {}",ids.size()-updated,batch.lease);
    }
}
