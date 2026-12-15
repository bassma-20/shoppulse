-- =====================================================================
-- Base SOURCE (simule le systeme operationnel/ERP de stock) : shoppulse_source
-- Les instructions sont separees par des lignes "-- @@"
-- =====================================================================
CREATE TABLE IF NOT EXISTS src_inventory (
    product_id    TEXT NOT NULL,
    warehouse     TEXT NOT NULL,
    stock_qty     INTEGER NOT NULL,
    reorder_level INTEGER NOT NULL,
    unit_cost     DOUBLE PRECISION NOT NULL,
    last_updated  TEXT NOT NULL,
    PRIMARY KEY (product_id, warehouse)
);
-- @@
CREATE INDEX IF NOT EXISTS idx_src_inventory_updated ON src_inventory (last_updated);
