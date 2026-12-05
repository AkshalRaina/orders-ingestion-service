-- Orders schema. Applied identically to EVERY physical shard (see scripts/migrate.js).
-- Each shard holds the subset of orders whose customer_id hashes to one of its logical shards.

CREATE TABLE IF NOT EXISTS orders (
    order_id       uuid           NOT NULL,
    customer_id    text           NOT NULL,
    order_date     timestamptz    NOT NULL,
    order_amount   numeric(14, 2) NOT NULL,
    status         text           NOT NULL,

    -- Added fields
    logical_shard  smallint       NOT NULL,  -- hash(customer_id) % LOGICAL_SHARDS; lets a whole logical shard be moved during rebalancing
    upload_id      uuid           NOT NULL,  -- which upload (GCS object) this row came from; lineage / audit
    ingested_at    timestamptz    NOT NULL DEFAULT now(),

    CONSTRAINT orders_pkey PRIMARY KEY (order_id),
    CONSTRAINT orders_amount_non_negative CHECK (order_amount >= 0),
    CONSTRAINT orders_customer_id_not_blank CHECK (length(customer_id) BETWEEN 1 AND 64),
    CONSTRAINT orders_status_valid CHECK (
        status IN ('pending', 'processing', 'shipped', 'delivered', 'cancelled', 'refunded')
    )
);

-- Main read path: "orders for a customer, newest first". Always shard-local because customer_id is the shard key.
CREATE INDEX IF NOT EXISTS orders_customer_date_idx
    ON orders (customer_id, order_date DESC);

-- Time-range scans / reporting. BRIN is tiny and nearly free to maintain on append-heavy data
-- whose order_date roughly correlates with insertion order.
CREATE INDEX IF NOT EXISTS orders_order_date_brin
    ON orders USING brin (order_date);

-- Used when rebalancing: copy/delete all rows of one logical shard.
CREATE INDEX IF NOT EXISTS orders_logical_shard_idx
    ON orders (logical_shard);
