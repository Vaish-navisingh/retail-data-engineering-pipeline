import hashlib
import json
import os
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, LongType

BUCKET = os.getenv("S3_BUCKET_NAME", "retail-data-engineering-lake-2026")
REGION = os.getenv("AWS_REGION", "ap-southeast-2")
PREFIX = "landing/shopify/orders/"
TABLE = "bronze.bronze.shopify_orders"
AUDIT = "bronze.bronze.ingestion_audit"


def main():
    s3 = boto3.client(
        "s3", region_name=REGION,
        config=Config(retries={"max_attempts": 5, "mode": "standard"})
    )
    spark = (
        SparkSession.builder.appName("Recover-Shopify-Orders-Bronze")
        .master("local[*]")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.bronze", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.bronze.type", "hadoop")
        .config("spark.sql.catalog.bronze.warehouse", f"s3a://{BUCKET}/bronze/warehouse")
        .config("spark.sql.catalog.bronze.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint.region", REGION)
        .getOrCreate()
    )

    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS bronze.bronze")
        paginator = s3.get_paginator("list_objects_v2")
        objects = []
        for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
            for obj in page.get("Contents", []):
                if obj["Key"].lower().endswith(".json"):
                    objects.append(obj)
        objects.sort(key=lambda x: x["Key"])
        if not objects:
            raise RuntimeError(f"No Shopify order JSON files found under s3://{BUCKET}/{PREFIX}")

        enriched_records = []
        audit_rows = []
        for obj in objects:
            key = obj["Key"]
            uri = f"s3://{BUCKET}/{key}"
            body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            checksum = hashlib.sha256(body).hexdigest()
            payload = json.loads(body)
            records = payload.get("records", []) if isinstance(payload, dict) else payload
            if not isinstance(records, list) or not all(isinstance(r, dict) for r in records):
                raise ValueError(f"Unsupported Shopify orders JSON structure: {key}")

            for record in records:
                row = dict(record)
                row["source_system"] = "shopify"
                row["source_file"] = uri
                row["source_sha256"] = checksum
                row["_source_last_modified"] = obj["LastModified"].isoformat()
                enriched_records.append(row)

            audit_rows.append({
                "source_file": uri,
                "source_system": "shopify",
                "entity": "shopify_orders",
                "source_sha256": checksum,
                "raw_count": len(records),
                "record_count": len({str(r.get("id")) for r in records if r.get("id") not in (None, "")}),
                "invalid_count": sum(1 for r in records if r.get("id") in (None, "")),
                "duplicate_count": len(records) - len({str(r.get("id")) for r in records if r.get("id") not in (None, "")}) - sum(1 for r in records if r.get("id") in (None, "")),
                "quarantined_count": (
                    sum(1 for r in records if r.get("id") in (None, ""))
                    + len(records)
                    - len({str(r.get("id")) for r in records if r.get("id") not in (None, "")})
                    - sum(1 for r in records if r.get("id") in (None, ""))
                ),
                "watermark_field": "updatedAt",
                "watermark_value": max((str(r.get("updatedAt")) for r in records if r.get("updatedAt")), default=""),
                "source_last_modified": obj["LastModified"].isoformat(),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "status": "SUCCESS",
                "error_message": ""
            })
            print(f"Read {key}: {len(records)} records")

        if enriched_records:
            json_lines = [json.dumps(r, separators=(",", ":")) for r in enriched_records]
            source_df = spark.read.json(spark.sparkContext.parallelize(json_lines))
            source_df = source_df.withColumn("ingested_at", F.current_timestamp())

            # Keep exactly the columns already present in the verified Iceberg table.
            target_columns = [
                "createdAt", "displayFinancialStatus", "displayFulfillmentStatus",
                "id", "lineItems", "name", "processedAt", "totalPriceSet",
                "updatedAt", "source_system", "source_file", "source_sha256", "ingested_at"
            ]
            for col_name in target_columns:
                if col_name not in source_df.columns:
                    source_df = source_df.withColumn(col_name, F.lit(None).cast("string"))
            source_df = source_df.select(*target_columns, "_source_last_modified")

            # Choose one row per Shopify order ID, preferring newest update and then newest source object.
            window = Window.partitionBy("id").orderBy(
                F.col("updatedAt").desc_nulls_last(),
                F.col("_source_last_modified").desc_nulls_last(),
                F.col("source_file").desc()
            )
            source_df = (
                source_df.withColumn("_rn", F.row_number().over(window))
                .filter(F.col("_rn") == 1)
                .drop("_rn", "_source_last_modified")
            )
            source_df.createOrReplaceTempView("shopify_orders_recovery_source")
            spark.sql(f"""
                MERGE INTO {TABLE} AS target
                USING shopify_orders_recovery_source AS source
                ON target.id = source.id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
            print("Merged deduplicated Shopify Orders into Bronze Iceberg.")
        else:
            print("No non-empty Shopify order files; table data unchanged.")

        audit_schema = StructType([
            StructField("source_file", StringType(), False),
            StructField("source_system", StringType(), True),
            StructField("entity", StringType(), True),
            StructField("source_sha256", StringType(), True),
            StructField("raw_count", LongType(), True),
            StructField("record_count", LongType(), True),
            StructField("invalid_count", LongType(), True),
            StructField("duplicate_count", LongType(), True),
            StructField("quarantined_count", LongType(), True),
            StructField("watermark_field", StringType(), True),
            StructField("watermark_value", StringType(), True),
            StructField("source_last_modified", StringType(), True),
            StructField("ingested_at", StringType(), True),
            StructField("status", StringType(), True),
            StructField("error_message", StringType(), True),
        ])
        audit_df = spark.createDataFrame(audit_rows, schema=audit_schema)
        audit_df.createOrReplaceTempView("shopify_orders_recovery_audit")
        spark.sql(f"""
            MERGE INTO {AUDIT} AS target
            USING shopify_orders_recovery_audit AS source
            ON target.source_file = source.source_file
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"Upserted audit rows for {len(audit_rows)} Shopify order files.")
        print("Shopify Orders targeted recovery completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
