-- only needed if order_date was previously DATE
-- psql -U postgres -d orders_shard_0 -f schema-migration.sql
ALTER TABLE orders
    ALTER COLUMN order_date TYPE TIMESTAMPTZ
    USING order_date::timestamptz;
