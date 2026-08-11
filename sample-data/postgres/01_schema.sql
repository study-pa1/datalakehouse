-- ============================================================
-- Retail OLTP schema for Data Lakehouse Demo
-- Target: PostgreSQL
-- ============================================================

CREATE SCHEMA IF NOT EXISTS retail;
SET search_path TO retail, public;

-- Regions / stores
CREATE TABLE IF NOT EXISTS regions (
    region_id       SERIAL PRIMARY KEY,
    region_code     VARCHAR(10) NOT NULL UNIQUE,
    region_name     VARCHAR(100) NOT NULL,
    country         VARCHAR(50) NOT NULL DEFAULT 'USA'
);

CREATE TABLE IF NOT EXISTS stores (
    store_id        SERIAL PRIMARY KEY,
    store_code      VARCHAR(20) NOT NULL UNIQUE,
    store_name      VARCHAR(150) NOT NULL,
    region_id       INT NOT NULL REFERENCES regions(region_id),
    city            VARCHAR(100) NOT NULL,
    state           VARCHAR(50),
    opened_at       DATE NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id     SERIAL PRIMARY KEY,
    customer_code   VARCHAR(30) NOT NULL UNIQUE,
    first_name      VARCHAR(80) NOT NULL,
    last_name       VARCHAR(80) NOT NULL,
    email           VARCHAR(200) NOT NULL UNIQUE,
    phone           VARCHAR(40),
    loyalty_tier    VARCHAR(20) NOT NULL DEFAULT 'Bronze'
        CHECK (loyalty_tier IN ('Bronze','Silver','Gold','Platinum')),
    signup_date     DATE NOT NULL,
    city            VARCHAR(100),
    state           VARCHAR(50),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS product_categories (
    category_id     SERIAL PRIMARY KEY,
    category_code   VARCHAR(30) NOT NULL UNIQUE,
    category_name   VARCHAR(100) NOT NULL,
    parent_id       INT REFERENCES product_categories(category_id)
);

CREATE TABLE IF NOT EXISTS products (
    product_id      SERIAL PRIMARY KEY,
    sku             VARCHAR(40) NOT NULL UNIQUE,
    product_name    VARCHAR(200) NOT NULL,
    category_id     INT NOT NULL REFERENCES product_categories(category_id),
    brand           VARCHAR(100),
    unit_cost       NUMERIC(12,2) NOT NULL,
    unit_price      NUMERIC(12,2) NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
    order_id        BIGSERIAL PRIMARY KEY,
    order_number    VARCHAR(40) NOT NULL UNIQUE,
    customer_id     INT NOT NULL REFERENCES customers(customer_id),
    store_id        INT NOT NULL REFERENCES stores(store_id),
    order_ts        TIMESTAMP NOT NULL,
    order_status    VARCHAR(20) NOT NULL
        CHECK (order_status IN ('PENDING','CONFIRMED','SHIPPED','DELIVERED','CANCELLED','RETURNED')),
    channel         VARCHAR(20) NOT NULL
        CHECK (channel IN ('POS','WEB','MOBILE','MARKETPLACE')),
    payment_method  VARCHAR(30) NOT NULL,
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    subtotal_amt    NUMERIC(14,2) NOT NULL,
    discount_amt    NUMERIC(14,2) NOT NULL DEFAULT 0,
    tax_amt         NUMERIC(14,2) NOT NULL DEFAULT 0,
    shipping_amt    NUMERIC(14,2) NOT NULL DEFAULT 0,
    total_amt       NUMERIC(14,2) NOT NULL,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id   BIGSERIAL PRIMARY KEY,
    order_id        BIGINT NOT NULL REFERENCES orders(order_id),
    product_id      INT NOT NULL REFERENCES products(product_id),
    quantity        INT NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12,2) NOT NULL,
    discount_amt    NUMERIC(12,2) NOT NULL DEFAULT 0,
    line_total      NUMERIC(14,2) NOT NULL,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inventory_snapshots (
    snapshot_id     BIGSERIAL PRIMARY KEY,
    store_id        INT NOT NULL REFERENCES stores(store_id),
    product_id      INT NOT NULL REFERENCES products(product_id),
    snapshot_date   DATE NOT NULL,
    on_hand_qty     INT NOT NULL,
    reserved_qty    INT NOT NULL DEFAULT 0,
    reorder_point   INT NOT NULL DEFAULT 10,
    UNIQUE (store_id, product_id, snapshot_date)
);

CREATE INDEX IF NOT EXISTS idx_orders_ts ON orders(order_ts);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_store ON orders(store_id);
CREATE INDEX IF NOT EXISTS idx_order_items_order ON order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_order_items_product ON order_items(product_id);
CREATE INDEX IF NOT EXISTS idx_customers_tier ON customers(loyalty_tier);
CREATE INDEX IF NOT EXISTS idx_inventory_date ON inventory_snapshots(snapshot_date);

-- CDC helper: track last extract watermark
CREATE TABLE IF NOT EXISTS etl_watermarks (
    pipeline_name   VARCHAR(100) PRIMARY KEY,
    last_watermark  TIMESTAMP NOT NULL,
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO etl_watermarks (pipeline_name, last_watermark)
VALUES ('orders_to_bronze', '2023-12-31 00:00:00')
ON CONFLICT (pipeline_name) DO NOTHING;

COMMENT ON SCHEMA retail IS 'Acme Retail operational source for lakehouse demo';
