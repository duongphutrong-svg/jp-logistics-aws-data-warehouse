"""
Script sinh du lieu mau cho do an:
Japan Omnichannel Fulfillment & Logistics SLA Data Warehouse (AWS)

Chi dung Python Standard Library (khong can pip install).
Tao ra du lieu cho 3 nguon:
  1. RDS MySQL: output/rds_mysql_init.sql (warehouses, carriers, orders, shipments)
  2. DynamoDB:  output/dynamodb_tracking_events.json (tracking_events)
  3. S3 CSV:    output/s3_landing/inventory_snapshots_YYYYMMDD.csv (3 ngay)

Co tinh cai san ~6% du lieu ban trong shipments de demo AWS Glue Data Quality
(Conditional Router -> Passed vs Quarantine).
"""

import csv
import json
import os
import random
from datetime import datetime, timedelta

random.seed(42)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(BASE_DIR, "output")
S3_LANDING_DIR = os.path.join(OUT_DIR, "s3_landing")
os.makedirs(S3_LANDING_DIR, exist_ok=True)

# 1. Master Data: Warehouses & Carriers (Boi canh Nhat Ban)
WAREHOUSES = [
    ("WH-TYO-01", "Tokyo Bay Fulfillment Center", "Kanto", "Tokyo"),
    ("WH-YOK-02", "Yokohama Logistics Hub", "Kanto", "Kanagawa"),
    ("WH-OSA-01", "Osaka Nanko Distribution Center", "Kansai", "Osaka"),
    ("WH-NGO-01", "Nagoya Port Warehouse", "Chubu", "Aichi"),
    ("WH-FUK-01", "Fukuoka Hakata Hub", "Kyushu", "Fukuoka"),
]

CARRIERS = [
    ("CR-YMT", "Yamato Transport", 48, 24),
    ("CR-SGW", "Sagawa Express", 48, 24),
    ("CR-JPP", "Japan Post", 72, 36),
]

PRODUCTS = [
    ("SKU-1001", "Matcha Green Tea Set", "Food & Beverage", 2800),
    ("SKU-1002", "Ceramic Ramen Bowl", "Home & Kitchen", 1900),
    ("SKU-1003", "Noise Cancelling Earbuds", "Electronics", 14500),
    ("SKU-1004", "Thermal Insulated Bottle", "Home & Kitchen", 3200),
    ("SKU-1005", "Skin Care Essence 150ml", "Beauty", 4600),
    ("SKU-1006", "Ergonomic Wireless Mouse", "Electronics", 5400),
    ("SKU-1007", "Organic Cotton T-Shirt", "Apparel", 2200),
    ("SKU-1008", "Portable Power Bank 10000mAh", "Electronics", 3900),
    ("SKU-1009", "Japanese Chef Knife", "Home & Kitchen", 8900),
    ("SKU-1010", "Lightweight Running Shoes", "Apparel", 9800),
]

PREFECTURES = [
    "Tokyo", "Kanagawa", "Saitama", "Chiba",
    "Osaka", "Kyoto", "Hyogo",
    "Aichi", "Shizuoka",
    "Fukuoka", "Kumamoto", "Hokkaido",
]

LAST_NAMES = ["Sato", "Suzuki", "Takahashi", "Tanaka", "Watanabe", "Ito", "Yamamoto", "Nakamura", "Kobayashi", "Kato"]
FIRST_NAMES = ["Haruto", "Yuto", "Sota", "Yui", "Hina", "Aoi", "Ren", "Sakura", "Kaito", "Mei"]
CHANNELS = ["EC_WEB", "EC_APP", "POS_STORE"]
PAYMENTS = ["CREDIT_CARD", "PAYPAY", "KONBINI", "BANK_TRANSFER"]

HUBS_BY_PREF = {
    "Tokyo": "Tokyo Shinagawa Hub",
    "Kanagawa": "Kawasaki Sorting Center",
    "Saitama": "Saitama Base",
    "Chiba": "Chiba Bay Hub",
    "Osaka": "Osaka Central Hub",
    "Kyoto": "Kyoto South Hub",
    "Hyogo": "Kobe Port Hub",
    "Aichi": "Nagoya Gateway",
    "Shizuoka": "Shizuoka Hub",
    "Fukuoka": "Fukuoka Airport Hub",
    "Kumamoto": "Kumamoto Depot",
    "Hokkaido": "Sapporo North Hub",
}


def sql_str(val):
    if val is None:
        return "NULL"
    return "'" + str(val).replace("'", "''") + "'"


def generate_orders_shipments_tracking(num_orders=300):
    orders = []
    shipments = []
    tracking_events = []

    start_date = datetime(2026, 10, 1, 0, 0, 0)  # UTC

    for i in range(1, num_orders + 1):
        order_id = f"ORD-2026-{i:05d}"
        shipment_id = f"SHP-2026-{i:05d}"

        # Thoi gian tao don (UTC) trong 60 ngay: Thang 10 - Thang 11/2026
        offset_minutes = random.randint(0, 60 * 24 * 60)
        order_dt = start_date + timedelta(minutes=offset_minutes)

        channel = random.choice(CHANNELS)
        payment = random.choice(PAYMENTS)
        order_amount = random.randint(20, 350) * 100  # 2,000 - 35,000 JPY

        orders.append({
            "order_id": order_id,
            "order_created_at": order_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "sales_channel": channel,
            "order_amount_jpy": order_amount,
            "payment_method": payment,
        })

        wh = random.choice(WAREHOUSES)
        cr = random.choice(CARRIERS)
        service_level = random.choices(["STANDARD", "EXPRESS"], weights=[0.7, 0.3])[0]
        weight_kg = round(random.uniform(0.3, 18.5), 2)
        base_fee = 650 if service_level == "STANDARD" else 1100
        shipping_fee = base_fee + int(weight_kg * 80)

        # Thoi gian kho ban giao (2 - 14 gio sau order)
        pickup_hours = random.uniform(2, 14)
        shipped_dt = order_dt + timedelta(hours=pickup_hours)

        # Thoi gian giao hang: ~82% dung SLA, ~18% tre SLA
        sla_hours = cr[2] if service_level == "STANDARD" else cr[3]
        if random.random() < 0.82:
            transit_hours = random.uniform(6, max(8, sla_hours - pickup_hours - 1))
        else:
            transit_hours = random.uniform(sla_hours, sla_hours + 36)

        in_transit_dt = shipped_dt + timedelta(hours=transit_hours * 0.35)
        out_for_deliv_dt = shipped_dt + timedelta(hours=transit_hours * 0.80)
        delivered_dt = shipped_dt + timedelta(hours=transit_hours)

        last = random.choice(LAST_NAMES)
        first = random.choice(FIRST_NAMES)
        full_name = f"{last} {first}"
        phone = f"090-{random.randint(1000,9999)}-{random.randint(1000,9999)}"
        email = f"{first.lower()}.{last.lower()}{random.randint(1,99)}@example.jp"
        pref = random.choice(PREFECTURES)
        address = f"{random.randint(1,9)}-{random.randint(1,25)}-{random.randint(1,15)} Chuo-ku, {pref}"

        # Co tinh cai loi ban vao ~6% ban ghi (18 ban ghi / 300) de test Glue Data Quality
        ship_record = {
            "shipment_id": shipment_id,
            "order_id": order_id,
            "warehouse_id": wh[0],
            "carrier_id": cr[0],
            "service_level": service_level,
            "weight_kg": weight_kg,
            "shipping_fee_jpy": shipping_fee,
            "shipped_at": shipped_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "delivered_at": delivered_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "recipient_name": full_name,
            "recipient_phone": phone,
            "recipient_email": email,
            "recipient_prefecture": pref,
            "recipient_address": address,
        }

        if i in (15, 45, 90):
            # Loi 1: weight_kg <= 0
            ship_record["weight_kg"] = -1.5
        elif i in (30, 75, 120):
            # Loi 2: shipping_fee_jpy < 0
            ship_record["shipping_fee_jpy"] = -500
        elif i in (60, 135, 180):
            # Loi 3: delivered_at < shipped_at (vo ly thoi gian)
            ship_record["delivered_at"] = (shipped_dt - timedelta(hours=5)).strftime("%Y-%m-%d %H:%M:%S")
        elif i in (105, 165, 210):
            # Loi 4: service_level khong hop le
            ship_record["service_level"] = "UNKNOWN_TIER"
        elif i in (150, 225, 255):
            # Loi 5: thieu carrier_id (NULL)
            ship_record["carrier_id"] = None
        elif i in (195, 240, 270):
            # Loi nhe (lam sach duoc o Silver): khoang trang thua & chu thuong
            ship_record["service_level"] = f"  {service_level.lower()}  "
            ship_record["recipient_prefecture"] = f" {pref.lower()} "

        shipments.append(ship_record)

        # Sinh su kien tracking cho DynamoDB
        dest_hub = HUBS_BY_PREF.get(pref, "Tokyo Central Hub")
        events = [
            ("PICKED_UP", shipped_dt, wh[1]),
            ("IN_TRANSIT", in_transit_dt, f"{wh[3]} Gateway Hub"),
            ("OUT_FOR_DELIVERY", out_for_deliv_dt, dest_hub),
            ("DELIVERED", delivered_dt, dest_hub),
        ]
        for status, ts, hub in events:
            tracking_events.append({
                "shipment_id": shipment_id,
                "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "event_status": status,
                "hub_location": hub,
                "scanner_device_id": f"SCN-{random.randint(100,999)}",
            })

        # Cai them 10 ban ghi quet ma bi trung lap trang thai (test Window Function row_number)
        if i % 30 == 0:
            tracking_events.append({
                "shipment_id": shipment_id,
                "event_timestamp": (shipped_dt + timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "event_status": "PICKED_UP",
                "hub_location": wh[1],
                "scanner_device_id": f"SCN-{random.randint(100,999)}",
            })

    return orders, shipments, tracking_events


def write_rds_sql(orders, shipments):
    sql_path = os.path.join(OUT_DIR, "rds_mysql_init.sql")
    lines = [
        "-- Khoi tao Database & Du lieu mau cho RDS MySQL",
        "CREATE DATABASE IF NOT EXISTS jp_logistics;",
        "USE jp_logistics;",
        "",
        "DROP TABLE IF EXISTS shipments;",
        "DROP TABLE IF EXISTS orders;",
        "DROP TABLE IF EXISTS carriers;",
        "DROP TABLE IF EXISTS warehouses;",
        "",
        """CREATE TABLE warehouses (
    warehouse_id VARCHAR(20) PRIMARY KEY,
    warehouse_name VARCHAR(100) NOT NULL,
    region VARCHAR(30) NOT NULL,
    prefecture VARCHAR(30) NOT NULL
);""",
        "",
        """CREATE TABLE carriers (
    carrier_id VARCHAR(20) PRIMARY KEY,
    carrier_name VARCHAR(100) NOT NULL,
    sla_hours_standard INT NOT NULL,
    sla_hours_express INT NOT NULL
);""",
        "",
        """CREATE TABLE orders (
    order_id VARCHAR(30) PRIMARY KEY,
    order_created_at DATETIME NOT NULL,
    sales_channel VARCHAR(30) NOT NULL,
    order_amount_jpy BIGINT NOT NULL,
    payment_method VARCHAR(30) NOT NULL
);""",
        "",
        """CREATE TABLE shipments (
    shipment_id VARCHAR(30) PRIMARY KEY,
    order_id VARCHAR(30),
    warehouse_id VARCHAR(20),
    carrier_id VARCHAR(20),
    service_level VARCHAR(30),
    weight_kg DECIMAL(8,2),
    shipping_fee_jpy BIGINT,
    shipped_at DATETIME,
    delivered_at DATETIME,
    recipient_name VARCHAR(100),
    recipient_phone VARCHAR(30),
    recipient_email VARCHAR(100),
    recipient_prefecture VARCHAR(50),
    recipient_address VARCHAR(200)
);""",
        "",
        "-- Insert warehouses",
    ]

    for w in WAREHOUSES:
        lines.append(
            f"INSERT INTO warehouses VALUES ({sql_str(w[0])}, {sql_str(w[1])}, {sql_str(w[2])}, {sql_str(w[3])});"
        )

    lines.append("\n-- Insert carriers")
    for c in CARRIERS:
        lines.append(
            f"INSERT INTO carriers VALUES ({sql_str(c[0])}, {sql_str(c[1])}, {c[2]}, {c[3]});"
        )

    lines.append("\n-- Insert orders")
    for o in orders:
        lines.append(
            f"INSERT INTO orders VALUES ({sql_str(o['order_id'])}, {sql_str(o['order_created_at'])}, "
            f"{sql_str(o['sales_channel'])}, {o['order_amount_jpy']}, {sql_str(o['payment_method'])});"
        )

    lines.append("\n-- Insert shipments (co cai san du lieu ban de test Data Quality)")
    for s in shipments:
        lines.append(
            f"INSERT INTO shipments VALUES ("
            f"{sql_str(s['shipment_id'])}, {sql_str(s['order_id'])}, {sql_str(s['warehouse_id'])}, "
            f"{sql_str(s['carrier_id'])}, {sql_str(s['service_level'])}, {s['weight_kg']}, "
            f"{s['shipping_fee_jpy']}, {sql_str(s['shipped_at'])}, {sql_str(s['delivered_at'])}, "
            f"{sql_str(s['recipient_name'])}, {sql_str(s['recipient_phone'])}, {sql_str(s['recipient_email'])}, "
            f"{sql_str(s['recipient_prefecture'])}, {sql_str(s['recipient_address'])});"
        )

    with open(sql_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    return sql_path


def write_dynamodb_json(tracking_events):
    json_path = os.path.join(OUT_DIR, "dynamodb_tracking_events.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(tracking_events, f, indent=2, ensure_ascii=False)
    return json_path


def write_inventory_csvs():
    dates = ["2026-10-15", "2026-11-01", "2026-11-15"]
    paths = []
    for d in dates:
        fname = f"inventory_snapshots_{d.replace('-', '')}.csv"
        fpath = os.path.join(S3_LANDING_DIR, fname)
        with open(fpath, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "snapshot_date", "warehouse_id", "sku_id", "product_name",
                "category", "stock_qty", "safety_stock", "unit_cost_jpy"
            ])
            for w in WAREHOUSES:
                for p in PRODUCTS:
                    safety = random.randint(20, 50)
                    # ~25% san pham co ton kho thap hon muc an toan
                    if random.random() < 0.25:
                        stock = random.randint(0, safety - 1)
                    else:
                        stock = random.randint(safety, safety + 200)
                    writer.writerow([d, w[0], p[0], p[1], p[2], stock, safety, p[3]])
        paths.append(fpath)
    return paths


if __name__ == "__main__":
    orders, shipments, tracking_events = generate_orders_shipments_tracking(300)
    sql_path = write_rds_sql(orders, shipments)
    ddb_path = write_dynamodb_json(tracking_events)
    csv_paths = write_inventory_csvs()

    print("Sinh du lieu mau thanh cong!")
    print(f"  - RDS MySQL SQL:   {sql_path} ({len(orders)} orders, {len(shipments)} shipments)")
    print(f"  - DynamoDB JSON:   {ddb_path} ({len(tracking_events)} tracking events)")
    print(f"  - S3 Landing CSVs: {len(csv_paths)} files in {S3_LANDING_DIR}")
