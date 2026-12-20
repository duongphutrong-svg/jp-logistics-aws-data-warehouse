"""
Doan code dung cho node 'Custom Transform' trong AWS Glue Visual ETL
(Buoc lam sach + Chuyen mui gio UTC -> JST + Bao mat PII theo chuan APPI Nhat Ban).

Huong dan dung trong Glue Visual ETL:
  - Keo node: Transform -> Custom Transform
  - Dan ham `MyTransform` ben duoi vao o Code.
  - Noi output cua Custom Transform vao node `Evaluate Data Quality`.
"""

from pyspark.sql import functions as F
from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection


def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    df = dfc.select(list(dfc.keys())[0]).toDF()

    # Salt bao mat (trong thuc te nen lay tu AWS Secrets Manager)
    SALT = "jp_logistics_appi_2026_salt"

    df_cleaned = (
        df
        # 1. Lam sach chuoi (cat khoang trang, chuan hoa hoa/thuong)
        .withColumn("service_level", F.upper(F.trim(F.col("service_level"))))
        .withColumn("recipient_prefecture", F.initcap(F.trim(F.col("recipient_prefecture"))))
        # 2. Chuyen mui gio tu UTC sang JST (Asia/Tokyo, UTC+9)
        .withColumn("shipped_at_jst", F.from_utc_timestamp(F.to_timestamp("shipped_at"), "Asia/Tokyo"))
        .withColumn("delivered_at_jst", F.from_utc_timestamp(F.to_timestamp("delivered_at"), "Asia/Tokyo"))
        # 3. Bao mat PII (Tuan thu luat APPI Nhat Ban): Hash SHA-256 & Masking
        .withColumn("recipient_name_hash", F.sha2(F.concat_ws("|", F.lit(SALT), F.col("recipient_name")), 256))
        .withColumn("recipient_email_hash", F.sha2(F.concat_ws("|", F.lit(SALT), F.lower(F.trim(F.col("recipient_email")))), 256))
        .withColumn(
            "recipient_phone_masked",
            F.concat(F.lit("***-****-"), F.substring(F.col("recipient_phone"), -4, 4))
        )
        .withColumn("recipient_address_hash", F.sha2(F.concat_ws("|", F.lit(SALT), F.col("recipient_address")), 256))
        # Tao surrogate key cho dim_recipient
        .withColumn("recipient_key", F.sha2(F.concat_ws("|", F.col("recipient_email_hash"), F.col("recipient_phone_masked")), 256))
        # 4. Xoa cac cot PII goc truoc khi day sang Silver/Gold
        .drop("recipient_name", "recipient_phone", "recipient_email", "recipient_address")
    )

    dyf_out = DynamicFrame.fromDF(df_cleaned, glueContext, "cleaned_shipments")
    return DynamicFrameCollection({"CustomTransform0": dyf_out}, glueContext)
