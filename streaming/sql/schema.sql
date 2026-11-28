-- =============================================================================
-- Food delivery streaming sink - PostgreSQL schema
-- Big Data Engineering | ITESO - Final Project Part II
--
-- Runs automatically the first time the postgres container starts
-- (mounted in /docker-entrypoint-initdb.d by docker-compose.yml).
-- Every fact table has a primary key so the consumer can upsert with
-- INSERT ... ON CONFLICT (pk) DO UPDATE. All timestamps are TIMESTAMPTZ (UTC).
-- =============================================================================

-- Restaurant catalog (dimension), loaded by the consumer at start-up
CREATE TABLE IF NOT EXISTS restaurants (
    restaurant_id    VARCHAR(10)      PRIMARY KEY,
    restaurant_name  VARCHAR(80)      NOT NULL,
    cuisine          VARCHAR(30)      NOT NULL,
    zone             VARCHAR(30)      NOT NULL,
    lat              DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lon              DOUBLE PRECISION NOT NULL CHECK (lon BETWEEN -180 AND 180),
    avg_prep_min     SMALLINT         NOT NULL CHECK (avg_prep_min > 0),
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT now()
);

-- Latest known state of every order (one row per order)
CREATE TABLE IF NOT EXISTS orders (
    order_id         VARCHAR(20)   PRIMARY KEY,
    customer_id      VARCHAR(10)   NOT NULL,
    restaurant_id    VARCHAR(10)   NOT NULL REFERENCES restaurants (restaurant_id),
    courier_id       VARCHAR(10),
    zone             VARCHAR(30)   NOT NULL,
    status           VARCHAR(12)   NOT NULL
                     CHECK (status IN ('PLACED', 'ACCEPTED', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    items_count      SMALLINT      NOT NULL CHECK (items_count > 0),
    order_total      NUMERIC(10,2) NOT NULL CHECK (order_total >= 0),
    delivery_fee     NUMERIC(8,2)  NOT NULL CHECK (delivery_fee >= 0),
    tip              NUMERIC(8,2)  NOT NULL DEFAULT 0 CHECK (tip >= 0),
    payment_method   VARCHAR(8)    NOT NULL CHECK (payment_method IN ('CARD', 'WALLET', 'CASH')),
    distance_km      NUMERIC(5,2)  NOT NULL CHECK (distance_km > 0),
    placed_at        TIMESTAMPTZ,
    accepted_at      TIMESTAMPTZ,
    picked_up_at     TIMESTAMPTZ,
    delivered_at     TIMESTAMPTZ,
    cancelled_at     TIMESTAMPTZ,
    cancel_reason    VARCHAR(30),
    last_event_time  TIMESTAMPTZ   NOT NULL,
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders (status);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders (restaurant_id);

-- Orders, sales and cancellations per delivery zone in 1-minute tumbling windows
CREATE TABLE IF NOT EXISTS zone_metrics_1m (
    window_start     TIMESTAMPTZ   NOT NULL,
    window_end       TIMESTAMPTZ   NOT NULL,
    zone             VARCHAR(30)   NOT NULL,
    orders_placed    INT           NOT NULL CHECK (orders_placed >= 0),
    orders_delivered INT           NOT NULL CHECK (orders_delivered >= 0),
    orders_cancelled INT           NOT NULL CHECK (orders_cancelled >= 0),
    gross_sales      NUMERIC(12,2) NOT NULL CHECK (gross_sales >= 0),
    avg_ticket       NUMERIC(10,2),
    tips             NUMERIC(10,2) NOT NULL CHECK (tips >= 0),
    avg_distance_km  NUMERIC(5,2),
    events           INT           NOT NULL CHECK (events > 0),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, zone),
    CHECK (window_end = window_start + INTERVAL '1 minute')
);

-- Sales per restaurant in 5-minute windows sliding every minute (enriched with the catalog)
CREATE TABLE IF NOT EXISTS restaurant_metrics_5m (
    window_start     TIMESTAMPTZ   NOT NULL,
    window_end       TIMESTAMPTZ   NOT NULL,
    restaurant_id    VARCHAR(10)   NOT NULL REFERENCES restaurants (restaurant_id),
    restaurant_name  VARCHAR(80)   NOT NULL,
    cuisine          VARCHAR(30)   NOT NULL,
    orders_placed    INT           NOT NULL CHECK (orders_placed >= 0),
    orders_cancelled INT           NOT NULL CHECK (orders_cancelled >= 0),
    gross_sales      NUMERIC(12,2) NOT NULL CHECK (gross_sales >= 0),
    avg_ticket       NUMERIC(10,2),
    avg_items        NUMERIC(5,2),
    unique_customers INT           NOT NULL CHECK (unique_customers >= 0),
    events           INT           NOT NULL CHECK (events > 0),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, restaurant_id),
    CHECK (window_end = window_start + INTERVAL '5 minutes')
);

-- Delivered orders with their delivery time (stream-stream join PLACED x DELIVERED)
CREATE TABLE IF NOT EXISTS deliveries (
    order_id         VARCHAR(20)   PRIMARY KEY,
    restaurant_id    VARCHAR(10)   NOT NULL REFERENCES restaurants (restaurant_id),
    courier_id       VARCHAR(10)   NOT NULL,
    zone             VARCHAR(30)   NOT NULL,
    placed_at        TIMESTAMPTZ   NOT NULL,
    delivered_at     TIMESTAMPTZ   NOT NULL,
    delivery_seconds NUMERIC(8,1)  NOT NULL CHECK (delivery_seconds >= 0),
    distance_km      NUMERIC(5,2)  NOT NULL CHECK (distance_km > 0),
    order_total      NUMERIC(10,2) NOT NULL CHECK (order_total >= 0),
    tip              NUMERIC(8,2)  NOT NULL CHECK (tip >= 0),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CHECK (delivered_at >= placed_at)
);
CREATE INDEX IF NOT EXISTS idx_deliveries_zone ON deliveries (zone);

-- One row per micro-batch written by each streaming query (audit / live progress)
CREATE TABLE IF NOT EXISTS batch_log (
    query_name       VARCHAR(40)   NOT NULL,
    batch_id         BIGINT        NOT NULL,
    rows_upserted    INT           NOT NULL,
    processed_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (query_name, batch_id)
);

-- Staging tables: Spark JDBC writes each micro-batch here, then the consumer merges it
-- into the target with INSERT ... ON CONFLICT. UNLOGGED: no WAL, the data is transient.
CREATE UNLOGGED TABLE IF NOT EXISTS stg_restaurants       (LIKE restaurants       INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_orders            (LIKE orders            INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_zone_metrics_1m   (LIKE zone_metrics_1m   INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_restaurant_metrics_5m (LIKE restaurant_metrics_5m INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_deliveries        (LIKE deliveries        INCLUDING DEFAULTS);
