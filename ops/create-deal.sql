-- Creates one independent local experiment. Use the returned id.
START TRANSACTION;
INSERT INTO deals(title, price_krw, starts_at, ends_at)
VALUES ('Local reservation experiment', 10000, UTC_TIMESTAMP(6) - INTERVAL 1 MINUTE,
        UTC_TIMESTAMP(6) + INTERVAL 1 HOUR);
SET @deal_id = LAST_INSERT_ID();
INSERT INTO inventory(deal_id, initial_qty, available_qty)
VALUES (@deal_id, 20, 20);
COMMIT;
SELECT @deal_id AS deal_id;
