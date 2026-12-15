package io.timedeal.order;

import io.timedeal.order.OrderService.Receipt;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
class OrderRepository {
    private final JdbcTemplate db;

    OrderRepository(JdbcTemplate db) {
        this.db = db;
    }

    // The stock strategy owns this transaction, including each optimistic retry.
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean insertOpenDeal(long deal, long buyer, UUID admission) {
        return db.update("""
                INSERT INTO orders(deal_id,buyer_id,admission_id,price_krw,status,expires_at)
                SELECT id, ?, UUID_TO_BIN(?), price_krw, 'RESERVED', UTC_TIMESTAMP(6)+INTERVAL 5 MINUTE
                FROM deals WHERE id=? AND starts_at<=UTC_TIMESTAMP(6) AND ends_at>UTC_TIMESTAMP(6)
                """, buyer, admission.toString(), deal) == 1;
    }

    boolean isRegular(long deal) {
        return db.queryForObject("SELECT EXISTS(SELECT 1 FROM regular_sales WHERE deal_id=?)",
                Boolean.class, deal);
    }

    Receipt find(long deal, long buyer) {
        return db.query("SELECT id,price_krw,status FROM orders WHERE deal_id=? AND buyer_id=?",
                (rs, n) -> new Receipt(rs.getLong(1), rs.getLong(2), rs.getString(3)),
                deal, buyer).stream().findFirst().orElse(null);
    }
}
