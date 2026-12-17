package io.timedeal.payment;

import io.timedeal.inventory.StockRecovery;
import io.timedeal.TrafficLane;
import io.timedeal.payment.PaymentService.Receipt;
import io.timedeal.payment.domain.*;
import java.util.UUID;
import java.util.List;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import static io.timedeal.payment.domain.PaymentRejected.Reason.*;

@Repository
@Profile("payment")
class PaymentTransactions {
    record Order(long id, long deal, long price, UUID admission, PaymentCommand.OrderState status) {}
    record Attempt(Order order, Receipt replay) {}
    private final JdbcTemplate db;
    private final StockRecovery stock;

    private final TrafficLane lane;

    PaymentTransactions(JdbcTemplate db, StockRecovery stock, TrafficLane lane) {
        this.lane = lane;
        this.db = db;
        this.stock = stock;
    }

    @Transactional
    public Attempt begin(PaymentCommand command) {
        long id = command.orderId();
        Order order = lockOrder(id, command.buyer());
        byte[] hash = command.fingerprint();
        boolean matches = order.status != PaymentCommand.OrderState.RESERVED && db.queryForObject("""
                SELECT COUNT(*) FROM payments WHERE order_id=? AND idempotency_key=? AND request_hash=?
                """, Integer.class, id, command.key(), hash) == 1;
        if (command.decide(order.status, order.price, matches) == PaymentCommand.Action.REPLAY)
            return new Attempt(order, receipt(id));

        // Evaluate expiry against the database clock after acquiring the row lock.
        if (db.update("""
                UPDATE orders SET status='PAYING'
                WHERE id=? AND status='RESERVED' AND expires_at>UTC_TIMESTAMP(6)
                """, id) != 1) throw new PaymentRejected(EXPIRED);
        requireOne(db.update("""
                INSERT INTO payments(order_id,idempotency_key,request_hash,amount_krw,status)
                VALUES (?,?,?,?,'PENDING')
                """, id, command.key(), hash, command.amount()));
        return new Attempt(order, null);
    }

    private Order lockOrder(long id, long buyer) {
        return db.query("""
                SELECT id,deal_id,price_krw,BIN_TO_UUID(admission_id),status FROM orders
                WHERE id=? AND buyer_id=? AND
                  (?='SHARED' OR EXISTS(SELECT 1 FROM regular_sales r WHERE r.deal_id=orders.deal_id) = ?)
                FOR UPDATE
                """, (rs,n) -> new Order(rs.getLong(1), rs.getLong(2), rs.getLong(3),
                UUID.fromString(rs.getString(4)), PaymentCommand.OrderState.valueOf(rs.getString(5))),
                id, buyer, lane.name(), lane == TrafficLane.REGULAR)
                .stream().findFirst().orElseThrow(() -> new PaymentRejected(ORDER_NOT_FOUND));
    }

    @Transactional
    public Receipt markUnknown(long orderId) {
        db.update("""
                UPDATE payments SET status='UNKNOWN', updated_at=UTC_TIMESTAMP(6)
                WHERE order_id=? AND status IN ('PENDING','UNKNOWN')
                """, orderId);
        return receipt(orderId);
    }

    @Transactional
    public Receipt finish(Order order, Settlement result) {
        int changed = db.update("UPDATE orders SET status=? WHERE id=? AND status='PAYING'",
                result.target().name(), order.id);
        if (changed == 0) return receipt(order.id);
        requireOne(db.update("""
                UPDATE payments SET status=?,pg_reference=?
                WHERE order_id=? AND status IN ('PENDING','UNKNOWN')
                """, result.decision().name(), result.reference().toString(), order.id));
        if (result.decision() == Settlement.Decision.APPROVED) {
            String event = UUID.randomUUID().toString();
            requireOne(db.update("""
                    INSERT INTO outbox_events(event_id,payment_id,event_type,payload)
                    SELECT UUID_TO_BIN(?),id,?,JSON_OBJECT('eventId',?,'orderId',order_id,
                           'paymentId',id,'amountKrw',amount_krw)
                    FROM payments WHERE order_id=?
                    """, event, PaymentService.TOPIC, event, order.id));
        } else {
            stock.restore(order.deal, order.id, "DECLINE");
        }
        return receipt(order.id);
    }

    Receipt receipt(long order) {
        return db.queryForObject("SELECT amount_krw,status,pg_reference FROM payments WHERE order_id=?",
                (rs,n) -> new Receipt(order, rs.getLong(1), rs.getString(2), rs.getString(3)), order);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public List<Long> claimDue(int limit) {
        if (limit < 1 || limit > PaymentService.MAX_RECOVERY_PARALLELISM) throw new IllegalArgumentException("Invalid recovery batch");
        var ids = db.query("""
                SELECT order_id FROM payments WHERE status IN ('PENDING','UNKNOWN')
                AND updated_at < UTC_TIMESTAMP(6) - INTERVAL 5 SECOND
                ORDER BY updated_at,id LIMIT ? FOR UPDATE SKIP LOCKED
                """, (rs,i) -> rs.getLong(1), limit);
        if (!ids.isEmpty()) {
            String slots = String.join(",", java.util.Collections.nCopies(ids.size(), "?"));
            int claimed = db.update("UPDATE payments SET updated_at=UTC_TIMESTAMP(6) WHERE order_id IN ("
                    + slots + ")", ids.toArray());
            if (claimed != ids.size()) throw new IllegalStateException("Incomplete recovery claim");
        }
        return ids;
    }

    Order paying(long id) {
        var rows = db.query("""
                SELECT id,deal_id,price_krw,BIN_TO_UUID(admission_id),status FROM orders
                WHERE id=? AND status='PAYING'
                """, (rs,i) -> new Order(id, rs.getLong(2), rs.getLong(3),
                UUID.fromString(rs.getString(4)), PaymentCommand.OrderState.valueOf(rs.getString(5))), id);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    @Transactional
    public boolean expireOne() {
        var rows = db.query("""
                SELECT id,deal_id FROM orders WHERE status='RESERVED' AND expires_at<=UTC_TIMESTAMP(6)
                ORDER BY expires_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
                """, (rs,n) -> new long[]{rs.getLong(1),rs.getLong(2)});
        if (rows.isEmpty()) return false;
        long[] item = rows.getFirst();
        requireOne(db.update("UPDATE orders SET status='EXPIRED' WHERE id=? AND status='RESERVED'", item[0]));
        stock.restore(item[1], item[0], "EXPIRE");
        return true;
    }

    private static void requireOne(int count) {
        if (count != 1) throw new IllegalStateException("Payment invariant violated");
    }

}
