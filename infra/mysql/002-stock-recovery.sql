USE timedeal;

CREATE TABLE IF NOT EXISTS stock_movements (
    deal_id BIGINT NOT NULL,
    inventory_version BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    reason VARCHAR(16) NOT NULL,
    delta SMALLINT NOT NULL,
    available_after INT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (deal_id, inventory_version),
    UNIQUE KEY uq_order_direction (order_id, delta),
    CHECK ((reason='RESERVE' AND delta=-1) OR (reason IN ('DECLINE','EXPIRE') AND delta=1)),
    CHECK (available_after >= 0),
    FOREIGN KEY (order_id) REFERENCES orders(id)
) ENGINE=InnoDB;

-- One durable, coalescing repair job per Lua deal. NULL next_run_at means dormant.
CREATE TABLE IF NOT EXISTS stock_recovery (
    deal_id BIGINT PRIMARY KEY,
    next_run_at DATETIME(6),
    lease_token BINARY(16),
    failures INT NOT NULL DEFAULT 0,
    last_success_at DATETIME(6),
    KEY ix_stock_due (next_run_at,deal_id),
    FOREIGN KEY (deal_id) REFERENCES inventory(deal_id) ON DELETE CASCADE
) ENGINE=InnoDB;
