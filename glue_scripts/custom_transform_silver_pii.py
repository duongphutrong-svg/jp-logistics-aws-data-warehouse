"""
Doan code Custom Transform dung trong AWS Glue Visual ETL (Job Silver: shipments).
Tac dung:
  1. Lam sach chuoi (TRIM, UPPER cho service_level; TRIM, INITCAP cho recipient_prefecture)
  2. Chuyen mui gio tu UTC -> JST (Asia/Tokyo, UTC+9)
  3. Bao ve PII theo chuan APPI Nhat Ban:
       - SHA-256 hash cho recipient_name & recipient_email (kem salt)
       - Masking giu 4 so cuoi cho recipient_phone (***-****-1234)
       - Ma hoa/Hash recipient_address (hoac chi giu prefecture o tang phan tich)
  4. Drop cac cot PII goc truoc khi day qua Evaluate Data Quality & ghi xuong Silver.

Cach dung:
  Trong Glue Visual ETL -> Add node -> Transform -> Custom Transform
  Dan ham `MyTransform` ben duoi vao o Code.
"""


def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    from pyspark.sql import functions as F
    from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection

    df = dfc.select(list(dfc.keys())[0]).toDF()

    PII_SALT = "jp_logistics_appi_salt_2026"

    df_clean = (
        df
        # 1. Chuan hoa chuoi
        .withColumn("service_level", F.upper(F.trim(F.col("service_level"))))
        .withColumn("recipient_prefecture", F.initcap(F.trim(F.col("recipient_prefecture"))))
        # 2. Chuyen UTC -> JST (UTC+9)
        .withColumn("shipped_at_jst", F.from_utc_timestamp(F.to_timestamp("shipped_at"), "Asia/Tokyo"))
        .withColumn("delivered_at_jst", F.from_utc_timestamp(F.to_timestamp("delivered_at"), "Asia/Tokyo"))
        # 3. Bao ve PII (APPI Compliance)
        .withColumn("recipient_key", F.sha2(F.concat_ws("|", F.col("recipient_email"), F.lit(PII_SALT)), 256))
        .withColumn("recipient_name_hash", F.sha2(F.concat_ws("|", F.col("recipient_name"), F.lit(PII_SALT)), 256))
        .withColumn("recipient_email_hash", F.sha2(F.concat_ws("|", F.col("recipient_email"), F.lit(PII_SALT)), 256))
        .withColumn(
            "recipient_phone_masked",
            F.concat(F.lit("***-****-"), F.substring(F.col("recipient_phone"), -4, 4))
        )
        .withColumn("recipient_address_hash", F.sha2(F.concat_ws("|", F.col("recipient_address"), F.lit(PII_SALT)), 256))
        # 4. Xoa cot PII goc
        .drop("recipient_name", "recipient_phone", "recipient_email", "recipient_address")
    )

    dyf_out = DynamicFrame.fromDF(df_clean, glueContext, "shipments_cleaned_pii_masked")
    return DynamicFrameCollection({"CustomTransform0": dyf_out}, glueContext)
