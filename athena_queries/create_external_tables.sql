-- =============================================================================
-- AMAZON ATHENA DDL: CREATE EXTERNAL TABLE (KHONG CAN GLUE CRAWLER)
-- HUONG DAN:
--   1. Tim & Thay the tat ca `jp-logistics-dw-duongtrong-2026` bang ten S3 bucket cua ban
--      (vi du: jp-logistics-dw-tenban-2026).
--   2. Chay TUNG CAU LENH mot trong Amazon Athena Query Editor
--      (Athena chi cho chay 1 cau lenh/lan bam Run).
-- =============================================================================

-- -----------------------------------------------------------------------------
-- PHAN A: TANG BRONZE & QUARANTINE (Database: jp_logistics_bronze)
-- -----------------------------------------------------------------------------

-- 1. Bang Bronze Shipments (CSV tho - dung de so sanh FinOps Data Scanned)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_bronze.bronze_shipments_csv (
    shipment_id STRING,
    order_id STRING,
    warehouse_id STRING,
    carrier_id STRING,
    service_level STRING,
    weight_kg STRING,
    shipping_fee_jpy STRING,
    shipped_at STRING,
    delivered_at STRING,
    recipient_name STRING,
    recipient_phone STRING,
    recipient_email STRING,
    recipient_prefecture STRING,
    recipient_address STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    'separatorChar' = ',',
    'quoteChar' = '"'
)
LOCATION 's3://jp-logistics-dw-duongtrong-2026/bronze/shipments/'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- 2. Bang Quarantine Shipments (JSON - chua 15 ban ghi Failed Data Quality)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_bronze.quarantine_shipments_json (
    shipment_id STRING,
    order_id STRING,
    warehouse_id STRING,
    carrier_id STRING,
    service_level STRING,
    weight_kg DOUBLE,
    shipping_fee_jpy BIGINT,
    shipped_at STRING,
    delivered_at STRING,
    recipient_prefecture STRING,
    shipped_at_jst STRING,
    delivered_at_jst STRING,
    recipient_name_hash STRING,
    recipient_email_hash STRING,
    recipient_phone_masked STRING,
    recipient_address_hash STRING,
    recipient_key STRING,
    dq_evaluation_result STRING,
    dq_failed_rules STRING
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://jp-logistics-dw-duongtrong-2026/quarantine/shipments/';


-- -----------------------------------------------------------------------------
-- PHAN B: TANG GOLD - STAR SCHEMA (Database: jp_logistics_gold, PARQUET)
-- -----------------------------------------------------------------------------

-- 3. FACT_SHIPMENT_DELIVERY (Parquet + Partitioned by ship_year, ship_month)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.fact_shipment_delivery (
    shipment_id STRING,
    order_id STRING,
    date_key INT,
    warehouse_id STRING,
    carrier_id STRING,
    recipient_key STRING,
    sales_channel STRING,
    payment_method STRING,
    service_level STRING,
    weight_kg DOUBLE,
    order_amount_jpy BIGINT,
    shipping_fee_jpy BIGINT,
    pickup_lead_hours DOUBLE,
    transit_hours DOUBLE,
    total_delivery_hours DOUBLE,
    sla_target_hours INT,
    is_sla_met BOOLEAN,
    delay_hours DOUBLE
)
PARTITIONED BY (ship_year INT, ship_month INT)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/fact_shipment_delivery/';

-- Quet tu dong cac thu muc partition (ship_year=2026/ship_month=10, 11)
MSCK REPAIR TABLE jp_logistics_gold.fact_shipment_delivery;


-- 4. FACT_DAILY_INVENTORY (Parquet + Partitioned by snapshot_year, snapshot_month)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.fact_daily_inventory (
    date_key INT,
    warehouse_id STRING,
    sku_id STRING,
    stock_qty INT,
    safety_stock INT,
    inventory_value_jpy BIGINT,
    is_low_stock BOOLEAN
)
PARTITIONED BY (snapshot_year INT, snapshot_month INT)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/fact_daily_inventory/';

-- Quet tu dong cac thu muc partition (snapshot_year=2026/snapshot_month=10, 11)
MSCK REPAIR TABLE jp_logistics_gold.fact_daily_inventory;


-- 5. DIM_WAREHOUSE (Parquet)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.dim_warehouse (
    warehouse_id STRING,
    warehouse_name STRING,
    region STRING,
    prefecture STRING
)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/dim_warehouse/';


-- 6. DIM_CARRIER (Parquet)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.dim_carrier (
    carrier_id STRING,
    carrier_name STRING,
    sla_hours_standard INT,
    sla_hours_express INT
)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/dim_carrier/';


-- 7. DIM_RECIPIENT (Parquet - Da Hash/Mask PII theo chuan APPI Nhat Ban)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.dim_recipient (
    recipient_key STRING,
    recipient_name_hash STRING,
    recipient_phone_masked STRING,
    recipient_email_hash STRING,
    recipient_prefecture STRING,
    recipient_address_hash STRING
)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/dim_recipient/';


-- 8. DIM_PRODUCT (Parquet)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.dim_product (
    sku_id STRING,
    product_name STRING,
    category STRING,
    unit_cost_jpy BIGINT
)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/dim_product/';


-- 9. DIM_DATE (Parquet)
CREATE EXTERNAL TABLE IF NOT EXISTS jp_logistics_gold.dim_date (
    date_key INT,
    full_date STRING,
    year INT,
    quarter INT,
    month INT,
    day INT,
    day_of_week STRING,
    is_weekend BOOLEAN
)
STORED AS PARQUET
LOCATION 's3://jp-logistics-dw-duongtrong-2026/gold/dim_date/';
