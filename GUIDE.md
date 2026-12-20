# Hướng Dẫn Triển Khai Từng Bước: Japan Logistics & Fulfillment Data Warehouse (AWS)

> **Thư mục dự án:** `D:\DE_COLE\jp-logistics-dw\`
> **Region khuyến nghị:** `ap-northeast-1` (Tokyo) để đúng bối cảnh Nhật Bản, hoặc `ap-southeast-1` (Singapore) theo tài khoản lớp học. **Lưu ý:** Tất cả dịch vụ (S3, RDS, DynamoDB, Glue, Athena) PHẢI nằm cùng 1 Region!

---

## GIAI ĐOẠN 1: Chuẩn bị Hạ tầng & Bảo mật trên AWS (Slide 01, 02, 03, 04)

### Bước 1.1: Tạo Amazon S3 Bucket (Data Lake)
1. Vào **Amazon S3 → Create bucket**.
2. Đặt tên bucket duy nhất toàn cầu, ví dụ: `jp-logistics-dw-<ten-cua-ban>` (ghi nhớ tên này).
3. Giữ nguyên *Block all public access* (bật), bật **Default encryption (SSE-S3 hoặc SSE-KMS)**.
4. Tạo sẵn các thư mục con trong bucket:
   - `landing/inventory/` (chứa file CSV tồn kho đầu vào)
   - `bronze/` (dữ liệu thô từ RDS, DynamoDB, S3)
   - `silver/` (dữ liệu đã làm sạch, mã hóa PII, Passed Data Quality)
   - `quarantine/` (dữ liệu bị Failed Data Quality)
   - `gold/` (Star Schema Parquet)
   - `athena-results/` (nơi lưu kết quả truy vấn Athena)
   - `scripts/` (nơi lưu script Glue nếu cần)

### Bước 1.2: Tạo IAM Role cho AWS Glue
1. Vào **IAM → Roles → Create role**.
2. Trusted entity: **AWS service → Glue**.
3. Gắn các Policy sau:
   - `AWSGlueServiceRole`
   - `AmazonS3FullAccess` *(hoặc giới hạn riêng trên bucket của bạn để đạt chuẩn Least Privilege)*
   - `AmazonDynamoDBReadOnlyAccess`
   - `CloudWatchLogsFullAccess`
4. Đặt tên Role: `AWSGlueServiceRole-JPLogistics`.

### Bước 1.3: Tạo Amazon RDS MySQL (Nguồn 1)
1. Vào **Amazon RDS → Create database**.
2. Chọn **Standard create → MySQL** → Template: **Free tier**.
3. DB instance identifier: `jp-logistics-db`.
4. Master username: `admin` / đặt mật khẩu (ghi nhớ lại).
5. Connectivity:
   - Public access: **Yes** *(để bạn mở DBeaver từ máy tính cá nhân nạp dữ liệu mẫu; trong thực tế production đặt Private Subnet + Bastion Host như Slide 02)*.
   - VPC security group: tạo mới `jp-logistics-rds-sg`.
6. Sau khi RDS ở trạng thái **Available**, vào **EC2 → Security Groups → `jp-logistics-rds-sg` → Edit inbound rules**:
   - Rule 1: `MySQL/Aurora (3306)` từ **My IP** (để DBeaver kết nối).
   - Rule 2 (Bắt buộc cho AWS Glue): `All traffic` từ **chính Security Group `jp-logistics-rds-sg`** (self-referencing rule).
7. **Tạo VPC Endpoint cho S3** (Slide 02 & 05 — bắt buộc khi Glue kết nối RDS trong VPC):
   - Vào **VPC → Endpoints → Create endpoint** → chọn service `com.amazonaws.<region>.s3` loại **Gateway** → chọn VPC của RDS và tích toàn bộ Route Tables.

### Bước 1.4: Tạo Amazon DynamoDB Table (Nguồn 2)
1. Vào **DynamoDB → Tables → Create table**.
2. Table name: `tracking_events`.
3. Partition key: `shipment_id` (String).
4. Sort key: `event_timestamp` (String).
5. Capacity mode: **On-demand** → Create table.

---

## GIAI ĐOẠN 2: Nạp dữ liệu mẫu vào 3 nguồn (Đã tạo sẵn bằng Python)

Dữ liệu mẫu đã được sinh sẵn tại `D:\DE_COLE\jp-logistics-dw\data_generator\output\`:
- `rds_mysql_init.sql` (300 orders, 300 shipments có cài sẵn 15 lỗi nặng + 3 lỗi nhẹ, 5 warehouses, 3 carriers)
- `dynamodb_tracking_events.json` (1,210 tracking events, có 10 bản ghi trùng trạng thái)
- `s3_landing/*.csv` (3 file tồn kho ngày 15/10, 01/11, 15/11/2026)

### Bước 2.1: Nạp dữ liệu vào RDS MySQL bằng DBeaver
1. Mở **DBeaver → New Database Connection → MySQL**.
2. Điền Endpoint của RDS, Port `3306`, User `admin`, Password.
3. Trong tab **Driver properties**, đặt `allowPublicKeyRetrieval = TRUE` (Slide 02).
4. Mở file `data_generator/output/rds_mysql_init.sql` và chạy toàn bộ (**Execute SQL Script**).
5. Kiểm tra nhanh: `SELECT COUNT(*) FROM jp_logistics.shipments;` (phải ra `300`).

### Bước 2.2: Nạp dữ liệu vào DynamoDB
1. Mở PowerShell, đảm bảo đã cấu hình `aws configure` đúng Region và cài `boto3` (`pip install boto3`).
2. Kiểm tra biến `REGION` trong `data_generator/load_dynamodb.py` khớp với Region AWS của bạn.
3. Chạy lệnh:
   ```powershell
   python D:\DE_COLE\jp-logistics-dw\data_generator\load_dynamodb.py
   ```
4. Vào DynamoDB Console → `tracking_events` → **Explore table items** kiểm tra có 1,210 items.

### Bước 2.3: Upload 3 file CSV lên S3 Landing
Chạy AWS CLI (Slide 03):
```powershell
aws s3 cp D:\DE_COLE\jp-logistics-dw\data_generator\output\s3_landing\ s3://<TEN-BUCKET-CUA-BAN>/landing/inventory/ --recursive
```

---

## GIAI ĐOẠN 3: AWS Glue Data Catalog, Connection & Tầng Bronze (Slide 05)

### Bước 3.1: Tạo Glue Database
- Vào **AWS Glue → Data Catalog → Databases → Add database**:
  - Tạo `jp_logistics_bronze`
  - Tạo `jp_logistics_gold`

### Bước 3.2: Tạo Glue JDBC Connection tới RDS MySQL
1. Vào **AWS Glue → Data connections → Create connection**.
2. Data source: **Amazon RDS → MySQL** → chọn DB `jp-logistics-db`.
3. Database name: `jp_logistics`, điền Username/Password.
4. Đặt tên connection: `conn-rds-jp-logistics` → bấm **Test connection** (chọn IAM Role `AWSGlueServiceRole-JPLogistics`) đảm bảo báo **Success**.

### Bước 3.3: Tạo Glue Crawlers cho 3 nguồn
Tạo 3 Crawler (hoặc gom chung) trỏ vào database `jp_logistics_bronze` với tiền tố bảng (Table name prefix) là `bronze_`:
1. `crawler-rds-bronze`: Source JDBC `conn-rds-jp-logistics`, Include path `jp_logistics/%` → tạo ra `bronze_orders`, `bronze_shipments`, `bronze_warehouses`, `bronze_carriers`.
2. `crawler-ddb-bronze`: Source DynamoDB table `tracking_events` → tạo ra `bronze_tracking_events`.
3. `crawler-s3-inventory`: Source S3 `s3://<TEN-BUCKET>/landing/inventory/` → tạo ra `bronze_inventory_snapshots`.

Chạy cả 3 Crawler và kiểm tra trong `jp_logistics_bronze` đã đủ 6 bảng.

---

## GIAI ĐOẠN 4: Glue Visual ETL – Làm sạch, Mã hóa PII & Glue Data Quality (Slide 06, 07, 09)

Tạo Job tên `job-silver-shipments-dq` bằng **AWS Glue → Visual ETL**:

1. **Node 1 (Source):** `AWS Glue Data Catalog` → Database `jp_logistics_bronze`, Table `bronze_shipments`.
2. **Node 2 (Transform):** `Custom Transform` → Mở file `glue_scripts/custom_transform_clean_pii.py`, copy hàm `MyTransform` dán vào.
   - *Tác dụng:* Làm sạch chuỗi, đổi múi giờ `UTC → JST`, hash SHA-256 & masking toàn bộ thông tin PII (`recipient_name`, `email`, `phone`, `address`) theo chuẩn APPI Nhật Bản.
3. **Node 3 (Transform):** `SelectFromCollection` → chọn output `CustomTransform0`.
4. **Node 4 (Transform — Trọng tâm Slide 09):** `Evaluate Data Quality`:
   - Copy nội dung file `glue_scripts/dqdl_ruleset.txt` dán vào **Ruleset editor**.
   - Ở phần **Data quality transform output**: tích **Original data** + bật **Add new columns to indicate data quality errors**.
   - Ở phần **Data quality actions**: tích **Publish results to Amazon CloudWatch**, chọn *Continue job* (để tách nhánh bằng Conditional Router).
5. **Node 5 (Transform):** `SelectFromCollection` (chọn `rowLevelOutcomes`).
6. **Node 6 (Transform):** `Conditional Router`:
   - Tạo Group mới tên `Passed`: điều kiện `DataQualityEvaluationResult` `matches` `Passed`.
7. **Nhánh Passed (về Silver):**
   - Nối từ `Passed` → `Change Schema` (tích **Drop** các cột `DataQualityRulesPass`, `DataQualityRulesFail`, `DataQualityRulesSkip`, `DataQualityEvaluationResult`).
   - Nối tới **Target: Amazon S3** → đường dẫn `s3://<TEN-BUCKET>/silver/shipments/`, Format: **Parquet**, Compression: **Snappy**.
8. **Nhánh Failed (`default_group` về Quarantine):**
   - Nối từ `default_group` → `Change Schema` (giữ lại cột `DataQualityRulesFail` để biết lý do lỗi).
   - Nối tới **Target: Amazon S3** → đường dẫn `s3://<TEN-BUCKET>/quarantine/shipments/`, Format: **JSON**.
9. Vào tab **Job details**:
   - IAM Role: `AWSGlueServiceRole-JPLogistics`
   - Worker type: `G.1X`, Number of workers: `2` (tiết kiệm chi phí)
   - Job bookmark: **Enable**
10. **Save & Run**! Sau khi chạy xong, kiểm tra S3:
    - `silver/shipments/` phải chứa **285 bản ghi sạch** (Parquet).
    - `quarantine/shipments/` phải chứa **15 bản ghi lỗi** kèm rõ lý do lỗi ở cột `DataQualityRulesFail`!

---

## GIAI ĐOẠN 5: Tầng Gold (Star Schema Parquet) & AWS Glue Workflow (Slide 07, 08, 09)

### Bước 5.1: Tạo Job `job-gold-star-schema`
1. Vào **AWS Glue → ETL jobs → Script editor → Spark**.
2. Copy toàn bộ nội dung file `glue_scripts/job_gold_star_schema.py` dán vào.
3. Tab **Job details**:
   - Name: `job-gold-star-schema`, IAM Role: `AWSGlueServiceRole-JPLogistics`, Workers: `2 x G.1X`.
   - Kéo xuống **Advanced properties → Job parameters**, thêm 2 tham số:
     - `--BUCKET_NAME` = `<TEN-BUCKET-CUA-BAN>`
     - `--CATALOG_DB` = `jp_logistics_bronze`
4. **Save & Run**. Kiểm tra `s3://<TEN-BUCKET>/gold/` đã sinh đủ 2 bảng Fact (có thư mục partition `ship_year=2026/ship_month=10`, `11`) và 5 bảng Dim.

### Bước 5.2: Tạo Crawler cho tầng Gold
- Tạo Crawler `crawler-gold-dw` quét `s3://<TEN-BUCKET>/gold/` đổ vào database `jp_logistics_gold`. Chạy để tạo 7 bảng Star Schema.

### Bước 5.3: Ghép toàn bộ vào AWS Glue Workflow (Slide 08)
1. Vào **AWS Glue → Workflows (orchestration) → Add workflow**, đặt tên `wf-jp-logistics-dw`.
2. Thêm **Start Trigger** (`Schedule` — ví dụ chạy Daily 02:00 JST, hoặc `On-demand` khi demo).
3. Nối Start Trigger chạy **song song** 3 crawler nguồn: `crawler-rds-bronze`, `crawler-ddb-bronze`, `crawler-s3-inventory`.
4. Thêm **Event Trigger** (chọn **Start after ALL watched events** khi cả 3 crawler thành công) → kích hoạt `job-silver-shipments-dq`.
5. Thêm **Event Trigger** (`job-silver-shipments-dq` succeeded) → kích hoạt `job-gold-star-schema`.
6. Thêm **Event Trigger** (`job-gold-star-schema` succeeded) → kích hoạt `crawler-gold-dw`.
7. Bấm **Run workflow** và chụp ảnh sơ đồ DAG xanh toàn bộ để đưa vào slide báo cáo & GitHub!

---

## GIAI ĐOẠN 6: Truy vấn Amazon Athena, FinOps & Dọn tài nguyên (Slide 03, 09)

### Bước 6.1: Chạy phân tích KPI trên Amazon Athena
1. Vào **Amazon Athena → Settings → Manage** → chọn Query result location: `s3://<TEN-BUCKET>/athena-results/`.
2. Chọn Database `jp_logistics_gold`.
3. Mở file `athena_queries/analytics_kpi.sql` và chạy lần lượt 5 câu truy vấn KPI.
4. Chụp ảnh **Data scanned** của câu FinOps Benchmark (truy vấn Parquet + Partition) so với truy vấn tương tự trên bảng CSV để làm bằng chứng tối ưu chi phí cho nhà tuyển dụng Nhật.

### Bước 6.2: Lưu ý tiết kiệm chi phí AWS sau khi demo xong
> **Quan trọng:** RDS tính tiền theo giờ nếu vượt Free Tier và Public IPv4 có phí nhẹ (~$0.005/giờ). Sau khi làm xong & chụp ảnh báo cáo, nhớ **Stop/Delete RDS instance**, tắt Schedule Trigger trên Glue Workflow để tránh phát sinh chi phí không mong muốn.
