-- =====================================================================
-- Entrepot ShopPulse : shoppulse_dw
-- Prefixes : stg_ = zone brute (ELT) | dw_ = dimensions/faits | mart_ = agregats | ops_ = supervision
-- Dates stockees en TEXT ISO-8601 ('YYYY-MM-DD HH:MM:SS') pour que le meme DDL/SQL
-- fonctionne sur PostgreSQL et SQLite (tests). Pas de cles etrangeres : les CSV Olist
-- tronques a ~10 000 lignes contiennent des orphelins, gere par LEFT JOIN.
-- Les instructions sont separees par des lignes "-- @@"
-- =====================================================================

-- ---------- ELT : zone brute ----------
CREATE TABLE IF NOT EXISTS stg_order_items (
    order_id TEXT NOT NULL, order_item_id INTEGER NOT NULL, product_id TEXT, seller_id TEXT,
    shipping_limit_date TEXT, price DOUBLE PRECISION, freight_value DOUBLE PRECISION, loaded_at TEXT,
    PRIMARY KEY (order_id, order_item_id)
);
-- @@
CREATE TABLE IF NOT EXISTS stg_inventory (
    product_id TEXT NOT NULL, warehouse TEXT NOT NULL, stock_qty INTEGER, reorder_level INTEGER,
    unit_cost DOUBLE PRECISION, last_updated TEXT, loaded_at TEXT,
    PRIMARY KEY (product_id, warehouse)
);
-- @@
-- ---------- ETL : dimensions ----------
CREATE TABLE IF NOT EXISTS dw_dim_customer (
    customer_id TEXT PRIMARY KEY, customer_unique_id TEXT, zip_prefix TEXT, city TEXT, state TEXT,
    lat DOUBLE PRECISION, lng DOUBLE PRECISION, loaded_at TEXT
);
-- @@
CREATE TABLE IF NOT EXISTS dw_dim_product (
    product_id TEXT PRIMARY KEY, category_pt TEXT, category_en TEXT, weight_g DOUBLE PRECISION,
    volume_cm3 DOUBLE PRECISION, photos_qty INTEGER, loaded_at TEXT
);
-- @@
CREATE TABLE IF NOT EXISTS dw_dim_seller (
    seller_id TEXT PRIMARY KEY, zip_prefix TEXT, city TEXT, state TEXT,
    lat DOUBLE PRECISION, lng DOUBLE PRECISION, loaded_at TEXT
);
-- @@
-- ---------- ETL : fait commandes ----------
CREATE TABLE IF NOT EXISTS dw_fact_orders (
    order_id TEXT PRIMARY KEY, customer_id TEXT, customer_state TEXT, order_status TEXT,
    purchase_ts TEXT, purchase_date TEXT, purchase_month TEXT, approved_ts TEXT,
    delivered_customer_ts TEXT, estimated_delivery_ts TEXT,
    payment_value DOUBLE PRECISION, payment_type TEXT, n_payments INTEGER,
    fx_brl_eur DOUBLE PRECISION, payment_value_eur DOUBLE PRECISION, review_score DOUBLE PRECISION,
    delivery_days DOUBLE PRECISION, delay_days DOUBLE PRECISION, is_late INTEGER, loaded_at TEXT
);
-- @@
-- ---------- ELT : fait lignes de commande + marts (construits en SQL) ----------
CREATE TABLE IF NOT EXISTS dw_fact_order_items (
    order_id TEXT NOT NULL, order_item_id INTEGER NOT NULL, product_id TEXT, seller_id TEXT,
    category_en TEXT, price DOUBLE PRECISION, freight_value DOUBLE PRECISION, item_total DOUBLE PRECISION,
    ship_month TEXT, order_status TEXT, loaded_at TEXT,
    PRIMARY KEY (order_id, order_item_id)
);
-- @@
CREATE TABLE IF NOT EXISTS mart_sales_monthly_category (
    month TEXT NOT NULL, category_en TEXT NOT NULL, items_sold INTEGER, revenue DOUBLE PRECISION,
    freight DOUBLE PRECISION, avg_price DOUBLE PRECISION, loaded_at TEXT,
    PRIMARY KEY (month, category_en)
);
-- @@
CREATE TABLE IF NOT EXISTS mart_seller_performance (
    seller_id TEXT PRIMARY KEY, seller_state TEXT, items_sold INTEGER, revenue DOUBLE PRECISION,
    avg_freight DOUBLE PRECISION, loaded_at TEXT
);
-- @@
CREATE TABLE IF NOT EXISTS mart_orders_monthly (
    month TEXT PRIMARY KEY, orders INTEGER, revenue_brl DOUBLE PRECISION, revenue_eur DOUBLE PRECISION,
    avg_review DOUBLE PRECISION, late_rate DOUBLE PRECISION, loaded_at TEXT
);
-- @@
CREATE TABLE IF NOT EXISTS mart_inventory_alerts (
    product_id TEXT NOT NULL, warehouse TEXT NOT NULL, category_en TEXT, stock_qty INTEGER,
    reorder_level INTEGER, stock_value DOUBLE PRECISION, alert_level TEXT, loaded_at TEXT,
    PRIMARY KEY (product_id, warehouse)
);
-- @@
-- ---------- Streaming ----------
CREATE TABLE IF NOT EXISTS dw_stream_events (
    event_id TEXT PRIMARY KEY, seq INTEGER, event_type TEXT, order_id TEXT, customer_id TEXT,
    event_time TEXT, order_status TEXT, payment_value DOUBLE PRECISION, loaded_at TEXT
);
-- @@
CREATE TABLE IF NOT EXISTS dw_stream_kpi_hourly (
    window_hour TEXT NOT NULL, event_type TEXT NOT NULL, events INTEGER, revenue DOUBLE PRECISION,
    loaded_at TEXT, PRIMARY KEY (window_hour, event_type)
);
-- @@
CREATE TABLE IF NOT EXISTS ops_stream_offsets (
    consumer TEXT PRIMARY KEY, byte_pos BIGINT, last_seq BIGINT, loaded_at TEXT
);
-- @@
-- ---------- Supervision / orchestration ----------
CREATE TABLE IF NOT EXISTS ops_dq_results (
    run_key TEXT NOT NULL, dataset TEXT NOT NULL, rows_in INTEGER, rows_valid INTEGER,
    rows_rejected INTEGER, loaded_at TEXT, PRIMARY KEY (run_key, dataset)
);
-- @@
CREATE TABLE IF NOT EXISTS ops_events (
    event_id TEXT PRIMARY KEY, ts TEXT, level TEXT, component TEXT, run_key TEXT, task TEXT, message TEXT
);
-- @@
CREATE TABLE IF NOT EXISTS ops_watermarks (
    source TEXT PRIMARY KEY, watermark TEXT, loaded_at TEXT
);
