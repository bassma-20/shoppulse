-- =====================================================================
-- ELT : transformations executees DANS la base a partir de la zone brute (stg_*).
-- Re-executable a l'identique (idempotent) : UPSERT SQL pour le fait, DELETE+INSERT
-- (dans la meme transaction) pour les marts.
-- =====================================================================

-- @@ 1. Fait lignes de commande : UPSERT en SQL (INSERT ... ON CONFLICT DO UPDATE)
INSERT INTO dw_fact_order_items
    (order_id, order_item_id, product_id, seller_id, category_en, price, freight_value,
     item_total, ship_month, order_status, loaded_at)
SELECT i.order_id, i.order_item_id, i.product_id, i.seller_id,
       COALESCE(p.category_en, 'unknown'), i.price, i.freight_value,
       i.price + i.freight_value, substr(i.shipping_limit_date, 1, 7), o.order_status,
       CAST(CURRENT_TIMESTAMP AS TEXT)
FROM stg_order_items i
LEFT JOIN dw_dim_product p ON p.product_id = i.product_id
LEFT JOIN dw_fact_orders o ON o.order_id = i.order_id
WHERE 1 = 1
ON CONFLICT (order_id, order_item_id) DO UPDATE SET
    product_id = excluded.product_id, seller_id = excluded.seller_id,
    category_en = excluded.category_en, price = excluded.price,
    freight_value = excluded.freight_value, item_total = excluded.item_total,
    ship_month = excluded.ship_month, order_status = excluded.order_status,
    loaded_at = excluded.loaded_at;

-- @@ 2. Mart ventes par mois et categorie
DELETE FROM mart_sales_monthly_category;
-- @@
INSERT INTO mart_sales_monthly_category (month, category_en, items_sold, revenue, freight, avg_price, loaded_at)
SELECT ship_month, category_en, COUNT(*), SUM(price), SUM(freight_value), AVG(price),
       CAST(CURRENT_TIMESTAMP AS TEXT)
FROM dw_fact_order_items
GROUP BY ship_month, category_en;

-- @@ 3. Mart performance vendeurs
DELETE FROM mart_seller_performance;
-- @@
INSERT INTO mart_seller_performance (seller_id, seller_state, items_sold, revenue, avg_freight, loaded_at)
SELECT i.seller_id, COALESCE(MAX(s.state), 'NA'), COUNT(*), SUM(i.price), AVG(i.freight_value),
       CAST(CURRENT_TIMESTAMP AS TEXT)
FROM dw_fact_order_items i
LEFT JOIN dw_dim_seller s ON s.seller_id = i.seller_id
GROUP BY i.seller_id;

-- @@ 4. Mart commandes par mois (a partir du fait ETL)
DELETE FROM mart_orders_monthly;
-- @@
INSERT INTO mart_orders_monthly (month, orders, revenue_brl, revenue_eur, avg_review, late_rate, loaded_at)
SELECT purchase_month, COUNT(*), COALESCE(SUM(payment_value), 0), COALESCE(SUM(payment_value_eur), 0),
       AVG(review_score),
       CASE WHEN COUNT(is_late) = 0 THEN NULL ELSE 1.0 * SUM(is_late) / COUNT(is_late) END,
       CAST(CURRENT_TIMESTAMP AS TEXT)
FROM dw_fact_orders
GROUP BY purchase_month;

-- @@ 5. Mart alertes de stock (source = base SQL operationnelle)
DELETE FROM mart_inventory_alerts;
-- @@
INSERT INTO mart_inventory_alerts
    (product_id, warehouse, category_en, stock_qty, reorder_level, stock_value, alert_level, loaded_at)
SELECT v.product_id, v.warehouse, COALESCE(p.category_en, 'unknown'), v.stock_qty, v.reorder_level,
       v.stock_qty * v.unit_cost,
       CASE WHEN v.stock_qty = 0 THEN 'OUT' WHEN v.stock_qty <= v.reorder_level THEN 'LOW' ELSE 'OK' END,
       CAST(CURRENT_TIMESTAMP AS TEXT)
FROM stg_inventory v
LEFT JOIN dw_dim_product p ON p.product_id = v.product_id;
