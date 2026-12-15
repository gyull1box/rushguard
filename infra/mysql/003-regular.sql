USE timedeal;

-- Insert once in the same transaction that creates a regular sale and inventory.
CREATE TABLE IF NOT EXISTS regular_sales (
    deal_id BIGINT PRIMARY KEY,
    FOREIGN KEY (deal_id) REFERENCES deals(id) ON DELETE CASCADE
) ENGINE=InnoDB;
