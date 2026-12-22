# Japan Omnichannel Fulfillment & Logistics SLA Data Warehouse on AWS

[![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20RDS%20%7C%20DynamoDB%20%7C%20Glue%20%7C%20Athena-FF9900?logo=amazonaws&logoColor=white)](https://aws.amazon.com/)
[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Parquet](https://img.shields.io/badge/Storage-Apache%20Parquet%20(Snappy)-50ABF1)](https://parquet.apache.org/)
[![Data Quality](https://img.shields.io/badge/Data%20Quality-DQDL%20%26%20Quarantine-2ECC71)](#4-data-quality--quarantine-pattern)
[![APPI Compliance](https://img.shields.io/badge/Security-APPI%20PII%20Protection-E74C3C)](#5-security--appi-compliance-個人情報保護)

> **概要 (Japanese Summary):**  
> 日本のEC・物流業界における**配送SLA遵守率・倉庫ボトルネック・在庫アラート**を分析するための、AWSサーバーレス・データ基盤（Medallion Architecture：Bronze / Silver / Quarantine / Gold）の構築プロジェクトです。**個人情報保護法（APPI）**を意識したPIIハッシュ化・マスキング、**Data Quality（異常データ隔離）**、および **Apache Parquet + Hive Partitioning** によるAthenaクエリコスト最適化（FinOps）を実装しています。

---

## 1. Business Context & Analytical KPIs

An omnichannel retail & logistics enterprise in Japan operates fulfillment centers across four major economic regions (**Kanto / Tokyo**, **Kansai / Osaka**, **Chubu / Nagoya**, **Kyushu / Fukuoka**) and partners with major Japanese carriers (**Yamato Transport**, **Sagawa Express**, **Japan Post**).

This Data Warehouse consolidates **multi-source operational data** to answer 6 core business & operational KPIs on **Amazon Athena**:
1. **On-Time Delivery (SLA Rate):** Delivery SLA compliance rate and average delay hours by carrier, region, and service tier (`STANDARD` vs `EXPRESS`).
2. **Fulfillment Bottleneck Analysis:** Stage-by-stage lead time (`Order Created → Picked Up → In Transit → Delivered`) per warehouse.
3. **Revenue & Shipping Cost Ratio (`JPY`):** Monthly gross merchandise value, shipping cost, and shipping-to-revenue ratio by sales channel (`EC_WEB`, `EC_APP`, `POS_STORE`).
4. **Low-Stock Risk Alerting:** Daily identification of SKUs falling below safety stock thresholds (`stock_qty < safety_stock`) across warehouses.
5. **APPI PII Compliance Audit:** Verification that zero raw Personal Identifiable Information (PII) leaks into analytical layers.
6. **Data Quality & Quarantine Monitoring:** Tracking rejected record counts and root-cause rule violations.

---

## 2. System Architecture (End-to-End AWS)

```mermaid
flowchart TD
    subgraph Sources["1. Multi-Source Data Ingestion"]
        RDS["Amazon RDS MySQL (VPC)<br/>orders, shipments, warehouses, carriers"]
        DDB["Amazon DynamoDB (NoSQL)<br/>tracking_events"]
        S3Land["Amazon S3 Landing (CSV)<br/>inventory_snapshots"]
    end

    subgraph SecurityNet["VPC & IAM Security Layer"]
        SG["Security Group (Self-Referencing)<br/>+ VPC Gateway Endpoint (S3)"]
        IAM["IAM Role (Least Privilege)<br/>AWSGlueServiceRole-JPLogistics"]
    end

    subgraph Medallion["2. S3 Data Lake (Medallion Architecture - SSE-S3)"]
        Bronze["Bronze Layer (Raw CSV)<br/>s3://bucket/bronze/"]
        ETL["ETL Pipeline: Clean + UTC to JST<br/>APPI PII Hash/Mask + Data Quality Router<br/>(Local Python Active / Glue PySpark Ready)"]
        Quarantine["Quarantine Layer (JSON Lines)<br/>s3://bucket/quarantine/<br/>15 Failed Records + Audit Reason"]
        Silver["Silver Layer (Cleaned Parquet)<br/>s3://bucket/silver/<br/>285 Passed Records"]
        Gold["Gold Layer (Star Schema Parquet)<br/>s3://bucket/gold/<br/>Hive Partitioned (year / month)"]
    end

    subgraph Analytics["3. Serverless OLAP Analytics"]
        Catalog["AWS Glue Data Catalog<br/>jp_logistics_bronze / jp_logistics_gold"]
        Athena["Amazon Athena<br/>External Tables + MSCK REPAIR + KPI SQL"]
    end

    RDS --> Bronze
    DDB --> Bronze
    S3Land --> Bronze
    SG -.-> RDS
    IAM -.-> Catalog
    Bronze --> ETL
    ETL -->|Failed DQ| Quarantine
    ETL -->|Passed DQ| Silver
    Silver --> Gold
    Bronze --> Catalog
    Quarantine --> Catalog
    Gold --> Catalog
    Catalog --> Athena
```

> **Execution Note:** All AWS cloud resources (**S3**, **IAM**, **VPC Gateway Endpoint**, **RDS MySQL**, **DynamoDB**, **Glue Data Catalog Databases**, **Glue JDBC Connection** verified via *Test Connection*, and **Amazon Athena**) are provisioned and tested live on `ap-southeast-1`. Because newly created AWS accounts may temporarily restrict AWS Glue Job/Crawler execution pending quota approval, this repository provides **both**:
> - **Active Local Python ETL (`local_etl/run_local_etl.py`)**: Executes the full Bronze → Silver/Quarantine → Gold Parquet pipeline locally and syncs to S3 for live Athena querying at zero Glue DPU cost.
> - **Production-Ready AWS Glue Scripts (`glue_scripts/`)**: Ready-to-deploy PySpark (`job_gold_star_schema.py`), Visual ETL Custom Transform (`custom_transform_clean_pii.py`), and DQDL Ruleset (`dqdl_ruleset.txt`).

---

## 3. Data Modeling – Gold Layer Star Schema (OLAP)

All Gold tables are stored in **Apache Parquet (Snappy compression)** with **Hive-style Partitioning** on Fact tables.

```mermaid
erDiagram
    FACT_SHIPMENT_DELIVERY {
        string shipment_id PK
        string order_id
        int date_key FK
        string warehouse_id FK
        string carrier_id FK
        string recipient_key FK
        string sales_channel
        string service_level
        double weight_kg
        bigint order_amount_jpy
        bigint shipping_fee_jpy
        double pickup_lead_hours
        double transit_hours
        double total_delivery_hours
        int sla_target_hours
        boolean is_sla_met
        double delay_hours
        int ship_year "Partition Key"
        int ship_month "Partition Key"
    }

    FACT_DAILY_INVENTORY {
        int date_key FK
        string warehouse_id FK
        string sku_id FK
        int stock_qty
        int safety_stock
        bigint inventory_value_jpy
        boolean is_low_stock
        int snapshot_year "Partition Key"
        int snapshot_month "Partition Key"
    }

    DIM_WAREHOUSE {
        string warehouse_id PK
        string warehouse_name
        string region
        string prefecture
    }

    DIM_CARRIER {
        string carrier_id PK
        string carrier_name
        int sla_hours_standard
        int sla_hours_express
    }

    DIM_RECIPIENT {
        string recipient_key PK
        string recipient_name_hash
        string recipient_phone_masked
        string recipient_email_hash
        string recipient_prefecture
        string recipient_address_hash
    }

    DIM_PRODUCT {
        string sku_id PK
        string product_name
        string category
        bigint unit_cost_jpy
    }

    DIM_DATE {
        int date_key PK
        string full_date
        int year
        int quarter
        int month
        int day
        string day_of_week
        boolean is_weekend
    }

    DIM_WAREHOUSE ||--o{ FACT_SHIPMENT_DELIVERY : "ships_from"
    DIM_CARRIER ||--o{ FACT_SHIPMENT_DELIVERY : "delivered_by"
    DIM_RECIPIENT ||--o{ FACT_SHIPMENT_DELIVERY : "received_by"
    DIM_DATE ||--o{ FACT_SHIPMENT_DELIVERY : "shipped_on"
    DIM_WAREHOUSE ||--o{ FACT_DAILY_INVENTORY : "stored_at"
    DIM_PRODUCT ||--o{ FACT_DAILY_INVENTORY : "tracks"
    DIM_DATE ||--o{ FACT_DAILY_INVENTORY : "recorded_on"
```

---

## 4. Data Quality & Quarantine Pattern

To simulate real-world enterprise data issues, ~6% of synthetic records contain intentional anomalies (negative weight/shipping fee, missing `carrier_id`, `delivered_at < shipped_at`, invalid `service_level`, whitespace/casing noise, and duplicate DynamoDB scan events).

- **Standardization & Deduplication:** Normalizes string casing/whitespace, converts all UTC timestamps to **JST (`Asia/Tokyo`, UTC+9)**, and deduplicates `tracking_events` via `row_number()` (1,210 → 1,200 clean events).
- **Row-Level Data Quality Evaluation (DQDL):**
  - **Passed (`285 / 300` records — 95%):** Routed to `s3://<bucket>/silver/shipments/` (Parquet) and promoted to Gold.
  - **Failed (`15 / 300` records — 5%):** Routed to `s3://<bucket>/quarantine/shipments/` (JSON Lines) with exact violated rules recorded in `dq_failed_rules` for immediate Athena querying and root-cause auditing.

---

## 5. Security & APPI Compliance (個人情報保護)

Designed with Japan's **Act on the Protection of Personal Information (APPI)** and AWS Well-Architected Security Pillar in mind:
- **PII Protection in ETL:** Raw `recipient_name`, `recipient_email`, and `recipient_address` are hashed using **SHA-256 + Salt**; `recipient_phone` is masked to `***-****-XXXX`; all raw PII columns are dropped prior to writing Silver/Gold layers.
- **Storage & Network Security:** S3 *Block All Public Access* + **Versioning** + **SSE-S3** encryption; RDS protected by Security Group self-referencing rule and **VPC Gateway Endpoint for S3**; IAM Role scoped for Glue/S3/DynamoDB/CloudWatch.

---

## 6. FinOps Benchmark (Amazon Athena)

By converting raw CSV into **columnar Apache Parquet (Snappy)** and applying **Hive Partitioning (`ship_year`, `ship_month`)**, Athena performs both **column pruning** and **partition pruning**:

| Query Target | Format & Partitioning | Data Scanned (Athena) | Cost Optimization |
| :--- | :--- | :--- | :--- |
| `jp_logistics_bronze.bronze_shipments_csv` | Raw CSV (No Partition) | **56.51 KB** | Baseline |
| `jp_logistics_gold.fact_shipment_delivery` | Apache Parquet + Partition (`month=11`) | **0.95 KB** | **-98.32% (~59.5x less scanned)** |

> **Data Cleaning & Quality Proof:** Notice that querying Bronze CSV returns 4 uncleaned groups (`UNKNOWN_TIER`, `  standard` with whitespace/lowercase, and invalid rows), whereas querying Gold Parquet returns only 2 clean, standardized tiers (`EXPRESS: 42`, `STANDARD: 108`) after automated normalization and quarantine filtering.

**Athena Benchmark — Bronze CSV (`56.51 KB` scanned):**
![Athena Bronze CSV Scan](docs/screenshots/09_finops_bronze_csv.png)

**Athena Benchmark — Gold Parquet + Partition (`0.95 KB` scanned):**
![Athena Gold Parquet Scan](docs/screenshots/10_finops_gold_parquet.png)

---

## 7. Live AWS Execution & Analytical Results

### Infrastructure & Network Security (S3 Hive Partitions & Glue VPC Connection)
![S3 Medallion Partitions](docs/screenshots/01_s3_medallion_partitions.png)
![AWS Glue JDBC Connection Succeeded](docs/screenshots/02_glue_connection_success.png)

### Data Quality Quarantine & APPI PII Compliance
![Athena Data Quality Quarantine Report](docs/screenshots/08_athena_kpi6_dq_quarantine.png)
![Athena APPI PII Masking Audit](docs/screenshots/07_athena_kpi5_appi_pii.png)

### Business KPIs on Amazon Athena (Gold Layer)
<details>
<summary><b>Click to expand KPI 1–4 Screenshots (SLA Rate, Warehouse Bottleneck, Revenue JPY, Low-Stock Alert)</b></summary>

**KPI 1 — On-Time Delivery (SLA Rate) by Region & Carrier (`2.24 KB` scanned):**
![KPI 1 SLA Rate](docs/screenshots/03_athena_kpi1_sla.png)

**KPI 2 — Warehouse Fulfillment Bottleneck Analysis (`6.49 KB` scanned):**
![KPI 2 Warehouse Bottleneck](docs/screenshots/04_athena_kpi2_bottleneck.png)

**KPI 3 — Monthly Revenue & Shipping Cost Ratio in JPY (`3.37 KB` scanned):**
![KPI 3 Revenue and Shipping Cost](docs/screenshots/05_athena_kpi3_revenue.png)

**KPI 4 — Daily Low-Stock Risk Alerting (`3.25 KB` scanned):**
![KPI 4 Low Stock Risk](docs/screenshots/06_athena_kpi4_inventory.png)

</details>

---

## 8. Repository Structure

```text
jp-logistics-dw/
├── data_generator/
│   ├── generate_data.py              # Generates synthetic Japan logistics data (+6% anomalies)
│   ├── load_rds.py                   # Seeds RDS MySQL tables via PyMySQL
│   └── load_dynamodb.py              # Batch-loads 1,210 tracking events into DynamoDB
├── local_etl/
│   └── run_local_etl.py              # End-to-end Bronze -> Silver/Quarantine -> Gold Parquet ETL
├── glue_scripts/                     # Production-ready AWS Glue scripts & DQDL ruleset
│   ├── custom_transform_clean_pii.py # Glue Visual ETL Custom Transform (UTC->JST & APPI PII)
│   ├── dqdl_ruleset.txt              # AWS Glue Data Quality DQDL rules
│   └── job_gold_star_schema.py       # Glue PySpark Job (Window Fn + Star Schema Parquet)
├── athena_queries/
│   ├── create_external_tables.sql    # Athena DDL (External Tables + MSCK REPAIR TABLE)
│   └── analytics_kpi.sql             # 6 Business/DQ KPIs + FinOps Benchmark queries
├── docs/
│   └── screenshots/                  # Live AWS S3, Glue & Athena execution screenshots
├── GUIDE.md                          # Step-by-step AWS deployment guide
├── requirements.txt
├── LICENSE
├── .gitignore
└── README.md
```

---

## 9. Quick Start (Reproduce Locally & Deploy to AWS S3 + Athena)

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Generate synthetic multi-source data (RDS SQL, DynamoDB JSON, S3 CSVs)
python data_generator/generate_data.py

# 3. Run Medallion ETL (Clean, UTC->JST, APPI PII Hash/Mask, Data Quality, Star Schema Parquet)
python local_etl/run_local_etl.py

# 4. Upload Bronze, Silver, Quarantine, and Gold layers to Amazon S3
aws s3 cp local_etl/s3_output/ s3://<YOUR-BUCKET-NAME>/ --recursive

# 5. In Amazon Athena Query Editor:
#    - Run athena_queries/create_external_tables.sql (replace <YOUR-BUCKET-NAME>)
#    - Run athena_queries/analytics_kpi.sql
```

---

## 10. Future Enhancements
- **Orchestration:** Automate full DAG execution via **AWS Glue Workflow** (or **Amazon MWAA / Airflow**) once account Glue limits are lifted.
- **BI Visualization:** Connect **Amazon QuickSight** to `jp_logistics_gold` for executive SLA & inventory dashboards.
- **Infrastructure as Code (IaC):** Codify S3, IAM, VPC, RDS, DynamoDB, and Glue resources using **Terraform** or **AWS CDK**.
- **Secrets Management:** Store PII hashing salt and RDS credentials in **AWS Secrets Manager** with automated rotation.
