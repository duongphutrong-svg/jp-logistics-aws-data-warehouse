"""
Local Python ETL Pipeline (Thay the AWS Glue Job khi tai khoan AWS chua mo Glue)
Thuc hien tron ven logic Medallion Architecture:
  1. Bronze:     Xuat du lieu tho (CSV/JSON) de luu S3 Bronze & chay FinOps Benchmark
  2. Silver:     Lam sach chuoi, chuyen mui gio UTC -> JST (Asia/Tokyo),
                 Hash SHA-256 / Masking PII (chuan APPI Nhat Ban),
                 Data Quality Engine tach 2 nhanh Passed (Silver Parquet) vs Failed (Quarantine JSON)
  3. Gold:       Khu trung lap tracking_events (Window/dedup), tinh SLA tung chang,
                 xay dung Star Schema (2 Fact Parquet + Hive Partition, 5 Dim Parquet)

Yeu cau:
  pip install pandas pyarrow
"""

import csv
import glob
import hashlib
import json
import os
import re
import shutil
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(BASE_DIR)
DATA_OUT_DIR = os.path.join(PROJECT_DIR, "data_generator", "output")
S3_OUT_DIR = os.path.join(BASE_DIR, "s3_output")

SALT = "jp_logistics_appi_2026_salt"


# =============================================================================
# 1. DOC DU LIEU TU 3 NGUON (SQL RDS, JSON DYNAMODB, CSV S3 LANDING)
# =============================================================================
def parse_insert_values(sql_text: str, table_name: str):
    """Doc cac dong INSERT INTO <table_name> VALUES (...); tu rds_mysql_init.sql."""
    pattern = re.compile(rf"INSERT INTO {table_name} VALUES \((.*)\);")
    rows = []
    for line in sql_text.splitlines():
        m = pattern.match(line.strip())
        if not m:
            continue
        raw_vals = m.group(1)
        # Dung csv.reader voi dau nhay don de tach gia tri chuan xac
        parsed = next(csv.reader([raw_vals], delimiter=",", quotechar="'", skipinitialspace=True))
        cleaned = [None if v == "NULL" else v for v in parsed]
        rows.append(cleaned)
    return rows


def load_sources():
    sql_path = os.path.join(DATA_OUT_DIR, "rds_mysql_init.sql")
    with open(sql_path, "r", encoding="utf-8") as f:
        sql_text = f.read()

    df_warehouses = pd.DataFrame(
        parse_insert_values(sql_text, "warehouses"),
        columns=["warehouse_id", "warehouse_name", "region", "prefecture"],
    )

    df_carriers = pd.DataFrame(
        parse_insert_values(sql_text, "carriers"),
        columns=["carrier_id", "carrier_name", "sla_hours_standard", "sla_hours_express"],
    )
    df_carriers["sla_hours_standard"] = df_carriers["sla_hours_standard"].astype("int32")
    df_carriers["sla_hours_express"] = df_carriers["sla_hours_express"].astype("int32")

    df_orders = pd.DataFrame(
        parse_insert_values(sql_text, "orders"),
        columns=["order_id", "order_created_at", "sales_channel", "order_amount_jpy", "payment_method"],
    )
    df_orders["order_amount_jpy"] = df_orders["order_amount_jpy"].astype("int64")

    df_shipments = pd.DataFrame(
        parse_insert_values(sql_text, "shipments"),
        columns=[
            "shipment_id", "order_id", "warehouse_id", "carrier_id", "service_level",
            "weight_kg", "shipping_fee_jpy", "shipped_at", "delivered_at",
            "recipient_name", "recipient_phone", "recipient_email",
            "recipient_prefecture", "recipient_address",
        ],
    )
    df_shipments["weight_kg"] = pd.to_numeric(df_shipments["weight_kg"], errors="coerce")
    df_shipments["shipping_fee_jpy"] = pd.to_numeric(df_shipments["shipping_fee_jpy"], errors="coerce").astype("Int64")

    # Nguon 2: DynamoDB JSON
    ddb_path = os.path.join(DATA_OUT_DIR, "dynamodb_tracking_events.json")
    with open(ddb_path, "r", encoding="utf-8") as f:
        df_tracking = pd.DataFrame(json.load(f))

    # Nguon 3: S3 Landing CSVs
    csv_files = sorted(glob.glob(os.path.join(DATA_OUT_DIR, "s3_landing", "*.csv")))
    df_inventory = pd.concat([pd.read_csv(p) for p in csv_files], ignore_index=True)

    return df_warehouses, df_carriers, df_orders, df_shipments, df_tracking, df_inventory


# =============================================================================
# 2. TIEN ICH GHI PARQUET TUONG THICH 100% AMAZON ATHENA
# =============================================================================
def write_athena_parquet(df: pd.DataFrame, file_path: str):
    """Ghi file Parquet nen Snappy, chuan hoa timestamp sang microsecond cho Athena."""
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, file_path, compression="snappy", coerce_timestamps="us", allow_truncated_timestamps=True)


def write_partitioned_parquet(df: pd.DataFrame, base_dir: str, partition_cols: list):
    """Ghi Parquet theo Hive Partition (col=val/part-0.parquet), khong lap cot partition trong file."""
    for keys, group in df.groupby(partition_cols):
        if not isinstance(keys, tuple):
            keys = (keys,)
        part_path = os.path.join(
            base_dir,
            *[f"{col}={val}" for col, val in zip(partition_cols, keys)],
            "part-0.parquet",
        )
        data_df = group.drop(columns=partition_cols).reset_index(drop=True)
        write_athena_parquet(data_df, part_path)


# =============================================================================
# 3. HAM BAO MAT PII (CHUAN APPI NHAT BAN) & DATA QUALITY ENGINE
# =============================================================================
def sha256_salt(val):
    if pd.isna(val) or val is None:
        return None
    return hashlib.sha256(f"{SALT}|{val}".encode("utf-8")).hexdigest()


def mask_phone(val):
    if pd.isna(val) or val is None:
        return None
    s = str(val).strip()
    return f"***-****-{s[-4:]}" if len(s) >= 4 else "***-****-****"


def evaluate_data_quality(df: pd.DataFrame):
    """Mo phong AWS Glue Data Quality (DQDL) + Conditional Router (Passed vs Quarantine)."""
    dup_ids = set(df[df.duplicated(subset=["shipment_id"], keep=False)]["shipment_id"].dropna())

    failed_rules_list = []
    eval_results = []

    for _, row in df.iterrows():
        errors = []
        if pd.isna(row["shipment_id"]) or str(row["shipment_id"]).strip() == "":
            errors.append('IsComplete "shipment_id"')
        elif row["shipment_id"] in dup_ids:
            errors.append('Uniqueness "shipment_id"')

        if pd.isna(row["order_id"]) or str(row["order_id"]).strip() == "":
            errors.append('IsComplete "order_id"')

        if pd.isna(row["carrier_id"]) or str(row["carrier_id"]).strip() == "":
            errors.append('IsComplete "carrier_id"')

        if pd.isna(row["weight_kg"]) or row["weight_kg"] <= 0:
            errors.append('ColumnValues "weight_kg" > 0')

        if pd.isna(row["shipping_fee_jpy"]) or row["shipping_fee_jpy"] < 0:
            errors.append('ColumnValues "shipping_fee_jpy" >= 0')

        if row["service_level"] not in ("STANDARD", "EXPRESS"):
            errors.append('ColumnValues "service_level" in ["STANDARD","EXPRESS"]')

        if pd.notna(row["delivered_at_jst"]) and pd.notna(row["shipped_at_jst"]):
            if row["delivered_at_jst"] < row["shipped_at_jst"]:
                errors.append('CustomSql "delivered_at_jst >= shipped_at_jst"')

        failed_rules_list.append("; ".join(errors) if errors else "")
        eval_results.append("Failed" if errors else "Passed")

    df_out = df.copy()
    df_out["dq_evaluation_result"] = eval_results
    df_out["dq_failed_rules"] = failed_rules_list
    return df_out


# =============================================================================
# 4. CHAY TOAN BO PIPELINE: BRONZE -> SILVER/QUARANTINE -> GOLD
# =============================================================================
def run_pipeline():
    if os.path.exists(S3_OUT_DIR):
        shutil.rmtree(S3_OUT_DIR)
    os.makedirs(S3_OUT_DIR, exist_ok=True)

    print("[1/4] Dang doc du lieu tu 3 nguon (RDS SQL, DynamoDB JSON, S3 CSV)...")
    df_warehouses, df_carriers, df_orders, df_shipments, df_tracking, df_inventory = load_sources()

    # --- TANG BRONZE (CSV tho de so sanh FinOps tren Athena) ---
    print("[2/4] Xuat tang Bronze (CSV tho)...")
    bronze_ship_dir = os.path.join(S3_OUT_DIR, "bronze", "shipments")
    os.makedirs(bronze_ship_dir, exist_ok=True)
    df_shipments.to_csv(os.path.join(bronze_ship_dir, "shipments_raw.csv"), index=False)

    bronze_ord_dir = os.path.join(S3_OUT_DIR, "bronze", "orders")
    os.makedirs(bronze_ord_dir, exist_ok=True)
    df_orders.to_csv(os.path.join(bronze_ord_dir, "orders_raw.csv"), index=False)

    # --- TANG SILVER: CLEANING + UTC->JST + APPI PII HASH/MASK + DATA QUALITY ---
    print("[3/4] Xu ly tang Silver (Clean + UTC->JST + APPI PII Masking + Data Quality)...")
    df_s = df_shipments.copy()
    df_s["service_level"] = df_s["service_level"].astype(str).str.strip().str.upper()
    df_s["recipient_prefecture"] = df_s["recipient_prefecture"].astype(str).str.strip().str.title()

    # Chuyen UTC -> JST (Asia/Tokyo, UTC+9), bo tzinfo de Parquet/Athena doc muot
    df_s["shipped_at_jst"] = (
        pd.to_datetime(df_s["shipped_at"], utc=True)
        .dt.tz_convert("Asia/Tokyo")
        .dt.tz_localize(None)
    )
    df_s["delivered_at_jst"] = (
        pd.to_datetime(df_s["delivered_at"], utc=True)
        .dt.tz_convert("Asia/Tokyo")
        .dt.tz_localize(None)
    )

    # Bao mat PII theo chuan APPI Nhat Ban
    df_s["recipient_name_hash"] = df_s["recipient_name"].apply(sha256_salt)
    df_s["recipient_email_hash"] = df_s["recipient_email"].apply(
        lambda x: sha256_salt(str(x).strip().lower()) if pd.notna(x) else None
    )
    df_s["recipient_phone_masked"] = df_s["recipient_phone"].apply(mask_phone)
    df_s["recipient_address_hash"] = df_s["recipient_address"].apply(sha256_salt)
    df_s["recipient_key"] = df_s.apply(
        lambda r: sha256_salt(f"{r['recipient_email_hash']}|{r['recipient_phone_masked']}"), axis=1
    )
    df_s = df_s.drop(columns=["recipient_name", "recipient_phone", "recipient_email", "recipient_address"])

    # Chay Data Quality & Conditional Router
    df_dq = evaluate_data_quality(df_s)
    df_passed = df_dq[df_dq["dq_evaluation_result"] == "Passed"].drop(
        columns=["dq_evaluation_result", "dq_failed_rules"]
    ).reset_index(drop=True)
    df_failed = df_dq[df_dq["dq_evaluation_result"] == "Failed"].reset_index(drop=True)

    # Ghi Silver (Parquet)
    write_athena_parquet(df_passed, os.path.join(S3_OUT_DIR, "silver", "shipments", "shipments_clean.parquet"))

    # Ghi Quarantine (JSON Lines - Athena JsonSerDe doc truc tiep duoc)
    quarantine_dir = os.path.join(S3_OUT_DIR, "quarantine", "shipments")
    os.makedirs(quarantine_dir, exist_ok=True)
    df_failed_export = df_failed.copy()
    df_failed_export["shipped_at_jst"] = df_failed_export["shipped_at_jst"].astype(str)
    df_failed_export["delivered_at_jst"] = df_failed_export["delivered_at_jst"].astype(str)
    df_failed_export.to_json(
        os.path.join(quarantine_dir, "shipments_quarantine.json"),
        orient="records",
        lines=True,
        force_ascii=False,
    )

    # --- TANG GOLD: STAR SCHEMA (PARQUET + HIVE PARTITIONING) ---
    print("[4/4] Xay dung tang Gold (Star Schema Parquet + Partitioning)...")
    gold_dir = os.path.join(S3_OUT_DIR, "gold")

    # 4.1 Xu ly tracking_events: UTC->JST + khu trung lap (row_number == 1) + pivot
    df_t = df_tracking.copy()
    df_t["event_ts_jst"] = (
        pd.to_datetime(df_t["event_timestamp"], utc=True)
        .dt.tz_convert("Asia/Tokyo")
        .dt.tz_localize(None)
    )
    df_t_dedup = (
        df_t.sort_values("event_ts_jst")
        .drop_duplicates(subset=["shipment_id", "event_status"], keep="first")
    )
    df_t_pivot = (
        df_t_dedup.pivot(index="shipment_id", columns="event_status", values="event_ts_jst")
        .reset_index()
        .rename(columns={
            "PICKED_UP": "picked_up_at_jst",
            "IN_TRANSIT": "in_transit_at_jst",
            "OUT_FOR_DELIVERY": "out_for_delivery_at_jst",
            "DELIVERED": "tracking_delivered_at_jst",
        })
    )

    # 4.2 Chuan hoa order_created_at sang JST
    df_o = df_orders.copy()
    df_o["order_created_at_jst"] = (
        pd.to_datetime(df_o["order_created_at"], utc=True)
        .dt.tz_convert("Asia/Tokyo")
        .dt.tz_localize(None)
    )

    # 4.3 FACT_SHIPMENT_DELIVERY
    df_fact_ship = (
        df_passed
        .merge(df_o, on="order_id", how="inner")
        .merge(df_carriers, on="carrier_id", how="inner")
        .merge(df_t_pivot, on="shipment_id", how="left")
    )

    df_fact_ship["sla_target_hours"] = df_fact_ship.apply(
        lambda r: int(r["sla_hours_express"]) if r["service_level"] == "EXPRESS" else int(r["sla_hours_standard"]),
        axis=1,
    ).astype("int32")

    df_fact_ship["pickup_lead_hours"] = (
        (df_fact_ship["picked_up_at_jst"] - df_fact_ship["order_created_at_jst"]).dt.total_seconds() / 3600.0
    ).round(2)
    df_fact_ship["transit_hours"] = (
        (df_fact_ship["delivered_at_jst"] - df_fact_ship["picked_up_at_jst"]).dt.total_seconds() / 3600.0
    ).round(2)
    df_fact_ship["total_delivery_hours"] = (
        (df_fact_ship["delivered_at_jst"] - df_fact_ship["order_created_at_jst"]).dt.total_seconds() / 3600.0
    ).round(2)
    df_fact_ship["is_sla_met"] = (df_fact_ship["total_delivery_hours"] <= df_fact_ship["sla_target_hours"]).astype(bool)
    df_fact_ship["delay_hours"] = (
        (df_fact_ship["total_delivery_hours"] - df_fact_ship["sla_target_hours"]).clip(lower=0.0).round(2)
    )
    df_fact_ship["date_key"] = df_fact_ship["shipped_at_jst"].dt.strftime("%Y%m%d").astype("int32")
    df_fact_ship["ship_year"] = df_fact_ship["shipped_at_jst"].dt.year.astype("int32")
    df_fact_ship["ship_month"] = df_fact_ship["shipped_at_jst"].dt.month.astype("int32")
    df_fact_ship["weight_kg"] = df_fact_ship["weight_kg"].astype("float64")
    df_fact_ship["order_amount_jpy"] = df_fact_ship["order_amount_jpy"].astype("int64")
    df_fact_ship["shipping_fee_jpy"] = df_fact_ship["shipping_fee_jpy"].astype("int64")

    fact_ship_cols = [
        "shipment_id", "order_id", "date_key", "warehouse_id", "carrier_id", "recipient_key",
        "sales_channel", "payment_method", "service_level",
        "weight_kg", "order_amount_jpy", "shipping_fee_jpy",
        "pickup_lead_hours", "transit_hours", "total_delivery_hours",
        "sla_target_hours", "is_sla_met", "delay_hours",
        "ship_year", "ship_month",
    ]
    write_partitioned_parquet(
        df_fact_ship[fact_ship_cols],
        os.path.join(gold_dir, "fact_shipment_delivery"),
        ["ship_year", "ship_month"],
    )

    # 4.4 FACT_DAILY_INVENTORY
    df_inv = df_inventory.copy()
    df_inv["snapshot_dt"] = pd.to_datetime(df_inv["snapshot_date"])
    df_inv["date_key"] = df_inv["snapshot_dt"].dt.strftime("%Y%m%d").astype("int32")
    df_inv["stock_qty"] = df_inv["stock_qty"].astype("int32")
    df_inv["safety_stock"] = df_inv["safety_stock"].astype("int32")
    df_inv["unit_cost_jpy"] = df_inv["unit_cost_jpy"].astype("int64")
    df_inv["inventory_value_jpy"] = (df_inv["stock_qty"] * df_inv["unit_cost_jpy"]).astype("int64")
    df_inv["is_low_stock"] = (df_inv["stock_qty"] < df_inv["safety_stock"]).astype(bool)
    df_inv["snapshot_year"] = df_inv["snapshot_dt"].dt.year.astype("int32")
    df_inv["snapshot_month"] = df_inv["snapshot_dt"].dt.month.astype("int32")

    fact_inv_cols = [
        "date_key", "warehouse_id", "sku_id",
        "stock_qty", "safety_stock", "inventory_value_jpy", "is_low_stock",
        "snapshot_year", "snapshot_month",
    ]
    write_partitioned_parquet(
        df_inv[fact_inv_cols],
        os.path.join(gold_dir, "fact_daily_inventory"),
        ["snapshot_year", "snapshot_month"],
    )

    # 4.5 5 BANG DIMENSION (PARQUET)
    write_athena_parquet(df_warehouses, os.path.join(gold_dir, "dim_warehouse", "dim_warehouse.parquet"))
    write_athena_parquet(df_carriers, os.path.join(gold_dir, "dim_carrier", "dim_carrier.parquet"))

    df_dim_recipient = (
        df_passed[[
            "recipient_key", "recipient_name_hash", "recipient_phone_masked",
            "recipient_email_hash", "recipient_prefecture", "recipient_address_hash",
        ]]
        .drop_duplicates(subset=["recipient_key"])
        .reset_index(drop=True)
    )
    write_athena_parquet(df_dim_recipient, os.path.join(gold_dir, "dim_recipient", "dim_recipient.parquet"))

    df_dim_product = (
        df_inv[["sku_id", "product_name", "category", "unit_cost_jpy"]]
        .drop_duplicates(subset=["sku_id"])
        .reset_index(drop=True)
    )
    write_athena_parquet(df_dim_product, os.path.join(gold_dir, "dim_product", "dim_product.parquet"))

    all_dates = pd.concat([
        df_passed["shipped_at_jst"].dt.normalize(),
        df_inv["snapshot_dt"].dt.normalize(),
    ]).dropna().drop_duplicates().sort_values().reset_index(drop=True)

    df_dim_date = pd.DataFrame({
        "date_key": all_dates.dt.strftime("%Y%m%d").astype("int32"),
        "full_date": all_dates.dt.strftime("%Y-%m-%d"),
        "year": all_dates.dt.year.astype("int32"),
        "quarter": all_dates.dt.quarter.astype("int32"),
        "month": all_dates.dt.month.astype("int32"),
        "day": all_dates.dt.day.astype("int32"),
        "day_of_week": all_dates.dt.day_name(),
        "is_weekend": all_dates.dt.dayofweek.isin([5, 6]).astype(bool),
    })
    write_athena_parquet(df_dim_date, os.path.join(gold_dir, "dim_date", "dim_date.parquet"))

    # --- IN BAO CAO KET QUA ---
    print("\n================ KET QUA CHAY LOCAL ETL ================")
    print(f"Thu muc dau ra S3: {S3_OUT_DIR}")
    print(f"  - Bronze shipments (CSV):    {len(df_shipments)} ban ghi")
    print(f"  - Silver Passed (Parquet):   {len(df_passed)} ban ghi (da hash/mask PII APPI)")
    print(f"  - Quarantine Failed (JSON):  {len(df_failed)} ban ghi (co kem ly do loi DQ)")
    print(f"  - Tracking dedup:            {len(df_tracking)} -> {len(df_t_dedup)} su kien (da loai {len(df_tracking) - len(df_t_dedup)} trung lap)")
    print(f"  - Gold fact_shipment_delivery: {len(df_fact_ship)} ban ghi (Parquet + Partition)")
    print(f"  - Gold fact_daily_inventory:   {len(df_inv)} ban ghi (Parquet + Partition)")
    print(f"  - Gold 5 bang Dim:           warehouse({len(df_warehouses)}), carrier({len(df_carriers)}), recipient({len(df_dim_recipient)}), product({len(df_dim_product)}), date({len(df_dim_date)})")
    print("========================================================\n")


if __name__ == "__main__":
    run_pipeline()
