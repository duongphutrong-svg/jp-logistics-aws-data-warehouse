"""
AWS Glue PySpark Job: Build Gold Layer (Star Schema - Apache Parquet + Partitioning)

Tham so Job Parameters can khai bao trong AWS Glue Job Details:
  --BUCKET_NAME : ten S3 bucket cua ban (khong co s3://)
  --CATALOG_DB  : ten Glue Data Catalog database chua cac bang bronze (vd: jp_logistics_bronze)
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET_NAME", "CATALOG_DB"])
BUCKET = args["BUCKET_NAME"]
CATALOG_DB = args["CATALOG_DB"]

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

GOLD_BASE = f"s3://{BUCKET}/gold"

# 1. Doc du lieu tu Silver (S3 Parquet) & Glue Data Catalog (Bronze)
df_shipments = spark.read.parquet(f"s3://{BUCKET}/silver/shipments/")
df_orders = glueContext.create_dynamic_frame.from_catalog(database=CATALOG_DB, table_name="bronze_orders").toDF()
df_warehouses = glueContext.create_dynamic_frame.from_catalog(database=CATALOG_DB, table_name="bronze_warehouses").toDF()
df_carriers = glueContext.create_dynamic_frame.from_catalog(database=CATALOG_DB, table_name="bronze_carriers").toDF()
df_tracking = glueContext.create_dynamic_frame.from_catalog(database=CATALOG_DB, table_name="bronze_tracking_events").toDF()
df_inventory = glueContext.create_dynamic_frame.from_catalog(database=CATALOG_DB, table_name="bronze_inventory_snapshots").toDF()

# 2. Xu ly tracking_events bang Window Function (khu trung lap + tinh moc thoi gian JST)
df_tracking_ts = df_tracking.withColumn(
    "event_ts_jst",
    F.from_utc_timestamp(F.to_timestamp("event_timestamp"), "Asia/Tokyo")
)

w_dedup = Window.partitionBy("shipment_id", "event_status").orderBy(F.col("event_ts_jst").asc())
df_tracking_dedup = (
    df_tracking_ts
    .withColumn("rn", F.row_number().over(w_dedup))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

df_tracking_pivot = (
    df_tracking_dedup
    .groupBy("shipment_id")
    .pivot("event_status", ["PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED"])
    .agg(F.min("event_ts_jst"))
    .withColumnRenamed("PICKED_UP", "picked_up_at_jst")
    .withColumnRenamed("IN_TRANSIT", "in_transit_at_jst")
    .withColumnRenamed("OUT_FOR_DELIVERY", "out_for_delivery_at_jst")
    .withColumnRenamed("DELIVERED", "tracking_delivered_at_jst")
)

# 3. Chuan hoa order_created_at sang JST
df_orders_jst = df_orders.withColumn(
    "order_created_at_jst",
    F.from_utc_timestamp(F.to_timestamp("order_created_at"), "Asia/Tokyo")
)

# 4. Xay dung FACT_SHIPMENT_DELIVERY
df_fact_ship = (
    df_shipments.alias("s")
    .join(df_orders_jst.alias("o"), "order_id", "inner")
    .join(df_carriers.alias("c"), "carrier_id", "inner")
    .join(df_tracking_pivot.alias("t"), "shipment_id", "left")
    .withColumn(
        "sla_target_hours",
        F.when(F.col("s.service_level") == "EXPRESS", F.col("c.sla_hours_express"))
         .otherwise(F.col("c.sla_hours_standard"))
    )
    .withColumn(
        "pickup_lead_hours",
        F.round((F.unix_timestamp("t.picked_up_at_jst") - F.unix_timestamp("o.order_created_at_jst")) / 3600.0, 2)
    )
    .withColumn(
        "transit_hours",
        F.round((F.unix_timestamp("s.delivered_at_jst") - F.unix_timestamp("t.picked_up_at_jst")) / 3600.0, 2)
    )
    .withColumn(
        "total_delivery_hours",
        F.round((F.unix_timestamp("s.delivered_at_jst") - F.unix_timestamp("o.order_created_at_jst")) / 3600.0, 2)
    )
    .withColumn("is_sla_met", F.col("total_delivery_hours") <= F.col("sla_target_hours"))
    .withColumn(
        "delay_hours",
        F.when(F.col("total_delivery_hours") > F.col("sla_target_hours"),
               F.round(F.col("total_delivery_hours") - F.col("sla_target_hours"), 2))
         .otherwise(F.lit(0.0))
    )
    .withColumn("date_key", F.date_format("s.shipped_at_jst", "yyyyMMdd").cast("int"))
    .withColumn("ship_year", F.year("s.shipped_at_jst"))
    .withColumn("ship_month", F.month("s.shipped_at_jst"))
    .select(
        "shipment_id", "order_id", "date_key", "warehouse_id", "carrier_id", "recipient_key",
        "o.sales_channel", "o.payment_method", "s.service_level",
        F.col("s.weight_kg").cast("double").alias("weight_kg"),
        F.col("o.order_amount_jpy").cast("bigint").alias("order_amount_jpy"),
        F.col("s.shipping_fee_jpy").cast("bigint").alias("shipping_fee_jpy"),
        "pickup_lead_hours", "transit_hours", "total_delivery_hours",
        "sla_target_hours", "is_sla_met", "delay_hours",
        "ship_year", "ship_month"
    )
)

df_fact_ship.write.mode("overwrite").partitionBy("ship_year", "ship_month").parquet(f"{GOLD_BASE}/fact_shipment_delivery/")

# 5. Xay dung FACT_DAILY_INVENTORY
df_fact_inv = (
    df_inventory
    .withColumn("snapshot_dt", F.to_date("snapshot_date", "yyyy-MM-dd"))
    .withColumn("date_key", F.date_format("snapshot_dt", "yyyyMMdd").cast("int"))
    .withColumn("stock_qty", F.col("stock_qty").cast("int"))
    .withColumn("safety_stock", F.col("safety_stock").cast("int"))
    .withColumn("unit_cost_jpy", F.col("unit_cost_jpy").cast("bigint"))
    .withColumn("inventory_value_jpy", F.col("stock_qty") * F.col("unit_cost_jpy"))
    .withColumn("is_low_stock", F.col("stock_qty") < F.col("safety_stock"))
    .withColumn("snapshot_year", F.year("snapshot_dt"))
    .withColumn("snapshot_month", F.month("snapshot_dt"))
    .select(
        "date_key", "warehouse_id", "sku_id",
        "stock_qty", "safety_stock", "inventory_value_jpy", "is_low_stock",
        "snapshot_year", "snapshot_month"
    )
)

df_fact_inv.write.mode("overwrite").partitionBy("snapshot_year", "snapshot_month").parquet(f"{GOLD_BASE}/fact_daily_inventory/")

# 6. Xay dung cac bang Dimension (Parquet)
df_warehouses.write.mode("overwrite").parquet(f"{GOLD_BASE}/dim_warehouse/")
df_carriers.write.mode("overwrite").parquet(f"{GOLD_BASE}/dim_carrier/")

df_dim_recipient = (
    df_shipments
    .select(
        "recipient_key", "recipient_name_hash", "recipient_phone_masked",
        "recipient_email_hash", "recipient_prefecture", "recipient_address_hash"
    )
    .dropDuplicates(["recipient_key"])
)
df_dim_recipient.write.mode("overwrite").parquet(f"{GOLD_BASE}/dim_recipient/")

df_dim_product = (
    df_inventory
    .select("sku_id", "product_name", "category", F.col("unit_cost_jpy").cast("bigint").alias("unit_cost_jpy"))
    .dropDuplicates(["sku_id"])
)
df_dim_product.write.mode("overwrite").parquet(f"{GOLD_BASE}/dim_product/")

df_dates_ship = df_shipments.select(F.to_date("shipped_at_jst").alias("full_date"))
df_dates_inv = df_inventory.select(F.to_date("snapshot_date", "yyyy-MM-dd").alias("full_date"))
df_dim_date = (
    df_dates_ship.union(df_dates_inv).dropna().dropDuplicates()
    .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("full_date"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
    .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))
)
df_dim_date.write.mode("overwrite").parquet(f"{GOLD_BASE}/dim_date/")

job.commit()
