-- run on both orders_shard_0 and orders_shard_1
CREATE TABLE IF NOT EXISTS orders (
    order_id      UUID            PRIMARY KEY,
    customer_id   VARCHAR(255)    NOT NULL,
    order_date    TIMESTAMPTZ     NOT NULL,
    order_amount  NUMERIC(12, 2)  NOT NULL,
    status        VARCHAR(50)     NOT NULL,
    created_at    TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders (customer_id);
