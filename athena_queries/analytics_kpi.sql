-- =============================================================================
-- AMAZON ATHENA ANALYTICS QUERIES (GOLD LAYER & DATA QUALITY & FINOPS)
-- Chay tung cau lenh mot trong Amazon Athena Query Editor
-- =============================================================================

-- KPI 1: Ty le giao hang dung han (SLA Rate) theo Hang van chuyen & Khu vuc
SELECT
    w.region,
    c.carrier_name,
    f.service_level,
    COUNT(*) AS total_shipments,
    SUM(CASE WHEN f.is_sla_met THEN 1 ELSE 0 END) AS on_time_shipments,
    ROUND(100.0 * SUM(CASE WHEN f.is_sla_met THEN 1 ELSE 0 END) / COUNT(*), 2) AS sla_rate_pct,
    ROUND(AVG(f.delay_hours), 2) AS avg_delay_hours
FROM jp_logistics_gold.fact_shipment_delivery f
JOIN jp_logistics_gold.dim_warehouse w ON f.warehouse_id = w.warehouse_id
JOIN jp_logistics_gold.dim_carrier c ON f.carrier_id = c.carrier_id
WHERE f.ship_year = 2026 AND f.ship_month IN (10, 11)
GROUP BY w.region, c.carrier_name, f.service_level
ORDER BY sla_rate_pct ASC;


-- KPI 2: Phat hien nut that co chai (Thoi gian xu ly tung chang tai moi Kho)
SELECT
    w.warehouse_name,
    w.region,
    COUNT(*) AS total_orders,
    ROUND(AVG(f.pickup_lead_hours), 2) AS avg_warehouse_pickup_hours,
    ROUND(AVG(f.transit_hours), 2) AS avg_carrier_transit_hours,
    ROUND(AVG(f.total_delivery_hours), 2) AS avg_total_hours
FROM jp_logistics_gold.fact_shipment_delivery f
JOIN jp_logistics_gold.dim_warehouse w ON f.warehouse_id = w.warehouse_id
GROUP BY w.warehouse_name, w.region
ORDER BY avg_warehouse_pickup_hours DESC;


-- KPI 3: Doanh thu & Chi phi van chuyen (JPY) theo Thang va Kenh ban hang
SELECT
    f.ship_year,
    f.ship_month,
    f.sales_channel,
    COUNT(*) AS order_count,
    SUM(f.order_amount_jpy) AS total_revenue_jpy,
    SUM(f.shipping_fee_jpy) AS total_shipping_fee_jpy,
    ROUND(100.0 * SUM(f.shipping_fee_jpy) / NULLIF(SUM(f.order_amount_jpy), 0), 2) AS shipping_cost_ratio_pct
FROM jp_logistics_gold.fact_shipment_delivery f
GROUP BY f.ship_year, f.ship_month, f.sales_channel
ORDER BY f.ship_year, f.ship_month, total_revenue_jpy DESC;


-- KPI 4: Canh bao ton kho thap (Low Stock Risk) tai ngay snapshot moi nhat
WITH latest_snapshot AS (
    SELECT MAX(date_key) AS max_date_key
    FROM jp_logistics_gold.fact_daily_inventory
)
SELECT
    d.full_date AS snapshot_date,
    w.warehouse_name,
    p.sku_id,
    p.product_name,
    p.category,
    i.stock_qty,
    i.safety_stock,
    (i.safety_stock - i.stock_qty) AS shortage_qty
FROM jp_logistics_gold.fact_daily_inventory i
JOIN latest_snapshot ls ON i.date_key = ls.max_date_key
JOIN jp_logistics_gold.dim_date d ON i.date_key = d.date_key
JOIN jp_logistics_gold.dim_warehouse w ON i.warehouse_id = w.warehouse_id
JOIN jp_logistics_gold.dim_product p ON i.sku_id = p.sku_id
WHERE i.is_low_stock = TRUE
ORDER BY shortage_qty DESC;


-- KPI 5: Kiem chung bao mat APPI (Khong lo thong tin ca nhan goc trong Gold)
SELECT
    recipient_key,
    recipient_name_hash,
    recipient_phone_masked,
    recipient_prefecture
FROM jp_logistics_gold.dim_recipient
LIMIT 10;


-- KPI 6 (BONUS DATA QUALITY): Bao cao phan loai loi du lieu tai vung Quarantine
SELECT
    dq_failed_rules,
    COUNT(*) AS failed_records
FROM jp_logistics_bronze.quarantine_shipments_json
GROUP BY dq_failed_rules
ORDER BY failed_records DESC;


-- =============================================================================
-- FINOPS BENCHMARK: SO SANH DATA SCANNED (BRONZE CSV vs GOLD PARQUET+PARTITION)
-- Hay chay lan luot 2 cau ben duoi va chup anh muc "Data scanned" tren Athena!
-- =============================================================================

-- [A] Truy van tren TANG BRONZE (CSV tho, khong partition, phai scan toan bo file)
SELECT
    service_level,
    COUNT(*) AS cnt,
    SUM(TRY_CAST(shipping_fee_jpy AS BIGINT)) AS total_shipping_fee_jpy
FROM jp_logistics_bronze.bronze_shipments_csv
WHERE shipped_at LIKE '2026-11%'
GROUP BY service_level;

-- [B] Truy van tuong duong tren TANG GOLD (Parquet dang cot + Partition pruning thang 11)
SELECT
    service_level,
    COUNT(*) AS cnt,
    SUM(shipping_fee_jpy) AS total_shipping_fee_jpy
FROM jp_logistics_gold.fact_shipment_delivery
WHERE ship_year = 2026 AND ship_month = 11
GROUP BY service_level;
