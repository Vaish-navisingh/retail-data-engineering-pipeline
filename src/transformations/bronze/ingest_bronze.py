
import argparse
import hashlib
import json
import os
import sys
import traceback

from datetime import datetime, timezone
from typing import Optional

import boto3
from botocore.config import Config

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    ArrayType,
    MapType,
    NullType,
    StringType,
    LongType
)


# ============================================================
# CONFIGURATION
# ============================================================

BUCKET = os.getenv(
    "S3_BUCKET_NAME",
    "retail-data-engineering-lake-2026"
)

REGION = os.getenv(
    "AWS_REGION",
    "ap-southeast-2"
)

SOURCES = {
    "sondahub_orders": "landing/file_drops/sondahub/orders/",
    "sondahub_inventory": "landing/file_drops/sondahub/inventory/",
    "shopify_customers": "landing/shopify/customers/",
    "shopify_inventory": "landing/shopify/inventory/",
    "shopify_orders": "landing/shopify/orders/",
    "shopify_products": "landing/shopify/products/",
}

REQUIRED_FIELDS = {
    "sondahub_orders": [
        "id", "customer_id", "status", "total"
    ],
    "sondahub_inventory": [
        "id", "product_id", "warehouse_id", "on_hand"
    ],
    "shopify_customers": [
        "id"
    ],
    "shopify_inventory": [
        "product_id", "variant_id", "inventory_item_id"
    ],
    "shopify_orders": [
        "id"
    ],
    "shopify_products": [
        "id", "title"
    ],
}

DEDUPLICATION_KEYS = {
    "sondahub_orders": ["id"],
    "sondahub_inventory": ["id"],
    "shopify_customers": ["id"],
    "shopify_inventory": ["inventory_item_id"],
    "shopify_orders": ["id"],
    "shopify_products": ["id"],
}

WATERMARK_FIELDS = {
    "sondahub_orders": "updated_at",
    "sondahub_inventory": "updated_at",
    "shopify_customers": "updatedAt",
    "shopify_inventory": None,
    "shopify_orders": "updatedAt",
    "shopify_products": "updatedAt",
}

AUDIT_TABLE = "bronze.bronze.ingestion_audit"

# ============================================================
# SPARK SESSION
# ============================================================

def create_spark_session():

    return (
        SparkSession.builder
        .appName("Retail-Bronze-Ingestion")
        .master("local[2]")

        # ICEBERG CONFIGURATION
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        .config(
            "spark.sql.catalog.bronze",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.bronze.type",
            "hadoop"
        )
        .config(
            "spark.sql.catalog.bronze.warehouse",
            f"s3a://{BUCKET}/bronze/warehouse"
        )
        .config(
            "spark.sql.catalog.bronze.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
        )

        # AWS CREDENTIALS
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            REGION
        )
        
        # MEMORY AND PARALLELISM
        .config(
            "spark.sql.shuffle.partitions",
            "8"
        )
        .config(
            "spark.default.parallelism",
            "2"
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true"
        )

        .getOrCreate()
    )


# ============================================================
# S3 CLIENT
# ============================================================

def create_s3_client():

    config = Config(
        retries={
            "max_attempts": 5,
            "mode": "standard"
        }
    )

    return boto3.client(
        "s3",
        region_name=REGION,
        config=config
    )


# ============================================================
# SCHEMA HANDLING
# ============================================================

def replace_null_types(data_type):

    if isinstance(data_type, NullType):
        return StringType()

    if isinstance(data_type, StructType):

        return StructType([
            StructField(
                field.name,
                replace_null_types(field.dataType),
                field.nullable,
                field.metadata
            )
            for field in data_type.fields
        ])

    if isinstance(data_type, ArrayType):

        return ArrayType(
            replace_null_types(data_type.elementType),
            data_type.containsNull
        )

    if isinstance(data_type, MapType):

        return MapType(
            replace_null_types(data_type.keyType),
            replace_null_types(data_type.valueType),
            data_type.valueContainsNull
        )

    return data_type


# ============================================================
# S3 FILE DISCOVERY
# ============================================================

def get_s3_files(s3_client, prefix):

    paginator = s3_client.get_paginator(
        "list_objects_v2"
    )

    files = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):

        for item in page.get("Contents", []):

            if item["Key"].lower().endswith(".json"):

                files.append({
                    "key": item["Key"],
                    "last_modified": item["LastModified"]
                })

    return sorted(
        files,
        key=lambda item: item["key"]
    )


# ============================================================
# SOURCE FILE READING
# ============================================================

def read_source_file(s3_client, key):

    response = s3_client.get_object(
        Bucket=BUCKET,
        Key=key
    )

    content = response["Body"].read()

    checksum = hashlib.sha256(
        content
    ).hexdigest()

    payload = json.loads(content)

    if isinstance(payload, dict):

        records = payload.get("records", [])

    elif isinstance(payload, list):

        records = payload

    else:

        raise ValueError(
            f"Unsupported JSON structure: {key}"
        )

    if not isinstance(records, list):

        raise ValueError(
            f"'records' must be an array: {key}"
        )

    if not all(
        isinstance(record, dict)
        for record in records
    ):

        raise ValueError(
            f"Non-object record found: {key}"
        )

    return records, checksum


# ============================================================
# TABLE UTILITIES
# ============================================================

def table_exists(spark, table_name):

    return spark.catalog.tableExists(
        table_name
    )


def get_existing_audit(spark):

    if not table_exists(spark, AUDIT_TABLE):
        return {}

    rows = (
        spark.table(AUDIT_TABLE)
        .select(
            "source_file",
            "source_sha256",
            "status"
        )
        .collect()
    )

    return {
        row["source_file"]: row["source_sha256"]
        for row in rows
        if row["status"] == "SUCCESS"
    }


# ============================================================
# CLEAR EXISTING ROWS FOR ONE SOURCE FILE
# ============================================================

def clear_existing_source_rows(
    spark,
    table_name,
    source_uri
):

    if table_exists(spark, table_name):

        escaped_source_uri = source_uri.replace(
            "'",
            "''"
        )

        spark.sql(
            f"""
            DELETE FROM {table_name}
            WHERE source_file = '{escaped_source_uri}'
            """
        )


# ============================================================
# WRITE DATAFRAME TO ICEBERG
# ============================================================

def write_dataframe(
    spark,
    dataframe,
    table_name,
    source_uri
):

    if not table_exists(spark, table_name):

        (
            dataframe.writeTo(table_name)
            .tableProperty("format-version", "2")
            .create()
        )

    else:

        clear_existing_source_rows(
            spark,
            table_name,
            source_uri
        )

        if dataframe.limit(1).count() > 0:

            (
                dataframe.writeTo(table_name)
                .append()
            )


# ============================================================
# VALIDATION
# ============================================================

def validate_records(dataframe, source_name):

    required_fields = REQUIRED_FIELDS[source_name]

    missing_columns = [
        field
        for field in required_fields
        if field not in dataframe.columns
    ]

    if missing_columns:

        raise ValueError(
            f"Schema validation failed for {source_name}. "
            f"Missing fields: {missing_columns}"
        )

    invalid_condition = None

    for field in required_fields:

        condition = (
            F.col(field).isNull()
            | (
                F.trim(
                    F.col(field).cast("string")
                ) == ""
            )
        )

        invalid_condition = (
            condition
            if invalid_condition is None
            else invalid_condition | condition
        )

    valid_df = dataframe.filter(
        ~invalid_condition
    )

    rejected_df = dataframe.filter(
        invalid_condition
    )

    return valid_df, rejected_df


# ============================================================
# DEDUPLICATION
# ============================================================

def deduplicate_records(dataframe, source_name):

    dedup_keys = DEDUPLICATION_KEYS[source_name]

    if "updated_at" in dataframe.columns:

        ordering = F.col(
            "updated_at"
        ).desc_nulls_last()

    elif "updatedAt" in dataframe.columns:

        ordering = F.col(
            "updatedAt"
        ).desc_nulls_last()

    else:

        ordering = F.to_json(
            F.struct(*[
                F.col(column)
                for column in sorted(dataframe.columns)
            ])
        ).asc()

    window_spec = (
        Window
        .partitionBy(*dedup_keys)
        .orderBy(
            ordering,
            F.to_json(
                F.struct(*[
                    F.col(column)
                    for column in sorted(dataframe.columns)
                ])
            ).asc()
        )
    )

    ranked_df = dataframe.withColumn(
        "_duplicate_rank",
        F.row_number().over(window_spec)
    )

    clean_df = (
        ranked_df
        .filter(F.col("_duplicate_rank") == 1)
        .drop("_duplicate_rank")
    )

    duplicate_df = (
        ranked_df
        .filter(F.col("_duplicate_rank") > 1)
        .drop("_duplicate_rank")
    )

    return clean_df, duplicate_df


# ============================================================
# WATERMARK TRACKING
# ============================================================

def get_watermark(
    dataframe,
    source_name,
    last_modified
):

    watermark_field = WATERMARK_FIELDS[source_name]

    if watermark_field is None:

        return (
            "S3_LastModified",
            last_modified.isoformat()
        )

    if watermark_field not in dataframe.columns:

        raise ValueError(
            f"Watermark field {watermark_field} "
            f"missing in {source_name}"
        )

    result = (
        dataframe
        .select(
            F.max(
                F.col(watermark_field).cast("string")
            ).alias("max_watermark")
        )
        .first()
    )

    watermark_value = result["max_watermark"]

    return (
        watermark_field,
        watermark_value
    )


# ============================================================
# AUDIT TABLE
# ============================================================

def write_audit(
    spark,
    source_uri,
    source_system,
    entity,
    checksum,
    raw_count,
    clean_count,
    invalid_count,
    duplicate_count,
    watermark_field,
    watermark_value,
    source_last_modified,
    status,
    error_message=""
):

    audit_row = [{
        "source_file": source_uri,
        "source_system": source_system,
        "entity": entity,
        "source_sha256": checksum,
        "raw_count": raw_count,
        "record_count": clean_count,
        "invalid_count": invalid_count,
        "duplicate_count": duplicate_count,
        "quarantined_count": invalid_count + duplicate_count,
        "watermark_field": watermark_field or "",
        "watermark_value": watermark_value or "",
        "source_last_modified": source_last_modified or "",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "status": status,
        "error_message": error_message[:2000]
    }]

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
        StructField("error_message", StringType(), True)
    ])

    audit_df = spark.createDataFrame(
        audit_row,
        schema=audit_schema
    )

    if not table_exists(spark, AUDIT_TABLE):

        (
            audit_df.writeTo(AUDIT_TABLE)
            .tableProperty("format-version", "2")
            .create()
        )

    else:

        clear_existing_source_rows(
            spark,
            AUDIT_TABLE,
            source_uri
        )

        (
            audit_df.writeTo(AUDIT_TABLE)
            .append()
        )


# ============================================================
# MAIN INGESTION
# ============================================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--write",
        action="store_true",
        help="Write Bronze Iceberg tables to AWS S3"
    )

    args = parser.parse_args()

    mode = "WRITE" if args.write else "DRY RUN"

    print("=" * 65)
    print("RETAIL BRONZE INGESTION")
    print("Mode:", mode)
    print("Bucket:", BUCKET)
    print("Region:", REGION)
    print("=" * 65)

    s3_client = create_s3_client()

    spark = create_spark_session()

    total_records = 0
    total_invalid = 0
    total_duplicates = 0
    total_files = 0
    empty_files = 0
    failed_files = 0
    skipped_files = 0

    try:

        if args.write:

            spark.sql(
                "CREATE NAMESPACE IF NOT EXISTS bronze.bronze"
            )

            existing_audit = get_existing_audit(
                spark
            )

        else:

            existing_audit = {}

        for table_name, prefix in SOURCES.items():

            print("\n" + "=" * 55)
            print("TABLE:", table_name)
            print("PREFIX:", prefix)

            files = get_s3_files(
                s3_client,
                prefix
            )

            print("Files found:", len(files))

            for file_info in files:

                key = file_info["key"]
                last_modified = file_info["last_modified"]

                source_uri = (
                    f"s3://{BUCKET}/{key}"
                )

                source_system = (
                    "sondahub"
                    if "sondahub" in table_name
                    else "shopify"
                )

                total_files += 1

                print("\nProcessing:", key)

                checksum = ""
                raw_count = 0
                clean_count = 0
                invalid_count = 0
                duplicate_count = 0
                watermark_field = ""
                watermark_value = ""

                try:

                    records, checksum = read_source_file(
                        s3_client,
                        key
                    )

                    if (
                        args.write
                        and existing_audit.get(source_uri) == checksum
                    ):

                        print(
                            "UNCHANGED - skipped:",
                            key
                        )

                        skipped_files += 1
                        continue

                    raw_count = len(records)

                    print("Raw records:", raw_count)

                    # Handle empty source files.
                    if raw_count == 0:

                        empty_files += 1

                        print("EMPTY FILE")

                        if args.write:

                            clear_existing_source_rows(
                                spark,
                                f"bronze.bronze.{table_name}",
                                source_uri
                            )

                            clear_existing_source_rows(
                                spark,
                                f"bronze.bronze.quarantine_{table_name}",
                                source_uri
                            )

                            write_audit(
                                spark,
                                source_uri,
                                source_system,
                                table_name,
                                checksum,
                                0, 0, 0, 0,
                                "",
                                "",
                                last_modified.isoformat(),
                                "SUCCESS"
                            )

                        continue

                    json_rdd = (
                        spark.sparkContext.parallelize(
                            [
                                json.dumps(record)
                                for record in records
                            ]
                        )
                    )

                    dataframe = spark.read.json(
                        json_rdd
                    )

                    fixed_schema = replace_null_types(
                        dataframe.schema
                    )

                    dataframe = spark.read.schema(
                        fixed_schema
                    ).json(
                        dataframe.toJSON()
                    )

                    raw_count = dataframe.count()

                    # Validate source records.
                    valid_df, rejected_df = validate_records(
                        dataframe,
                        table_name
                    )

                    valid_count = valid_df.count()
                    invalid_count = rejected_df.count()

                    # Deduplicate valid records.
                    clean_df, duplicate_df = deduplicate_records(
                        valid_df,
                        table_name
                    )

                    duplicate_count = duplicate_df.count()
                    clean_count = clean_df.count()

                    total_invalid += invalid_count
                    total_duplicates += duplicate_count
                    total_records += clean_count

                    # Calculate source watermark.
                    watermark_field, watermark_value = get_watermark(
                        dataframe,
                        table_name,
                        last_modified
                    )

                    print("Valid records:", valid_count)
                    print("Invalid records:", invalid_count)
                    print("Duplicate records:", duplicate_count)
                    print("Clean records:", clean_count)
                    print("Watermark field:", watermark_field)
                    print("Watermark value:", watermark_value)

                    # Build quarantine records.
                    invalid_quarantine = (
                        rejected_df.withColumn(
                            "rejection_reason",
                            F.lit(
                                "MISSING_OR_NULL_REQUIRED_FIELD"
                            )
                        )
                    )

                    duplicate_quarantine = (
                        duplicate_df.withColumn(
                            "rejection_reason",
                            F.lit(
                                "DUPLICATE_BUSINESS_KEY"
                            )
                        )
                    )

                    quarantine_df = (
                        invalid_quarantine
                        .unionByName(
                            duplicate_quarantine
                        )
                    )

                    quarantine_df = (
                        quarantine_df
                        .withColumn(
                            "source_system",
                            F.lit(source_system)
                        )
                        .withColumn(
                            "source_file",
                            F.lit(source_uri)
                        )
                        .withColumn(
                            "source_sha256",
                            F.lit(checksum)
                        )
                        .withColumn(
                            "ingested_at",
                            F.current_timestamp()
                        )
                    )

                    quarantine_count = (
                        quarantine_df.count()
                    )

                    # Prepare clean Bronze records.
                    bronze_df = (
                        clean_df
                        .withColumn(
                            "source_system",
                            F.lit(source_system)
                        )
                        .withColumn(
                            "source_file",
                            F.lit(source_uri)
                        )
                        .withColumn(
                            "source_sha256",
                            F.lit(checksum)
                        )
                        .withColumn(
                            "ingested_at",
                            F.current_timestamp()
                        )
                    )

                    if args.write:

                        write_dataframe(
                            spark,
                            bronze_df,
                            f"bronze.bronze.{table_name}",
                            source_uri
                        )

                        # Replace quarantine rows for this source file.
                        write_dataframe(
                            spark,
                            quarantine_df,
                            f"bronze.bronze.quarantine_{table_name}",
                            source_uri
                        )

                        write_audit(
                            spark,
                            source_uri,
                            source_system,
                            table_name,
                            checksum,
                            raw_count,
                            clean_count,
                            invalid_count,
                            duplicate_count,
                            watermark_field,
                            watermark_value,
                            last_modified.isoformat(),
                            "SUCCESS"
                        )

                        print(
                            "BRONZE WRITE SUCCESS:",
                            table_name
                        )

                    else:

                        print(
                            "DRY RUN - no S3 writes performed"
                        )

                    print(
                        "File completed:",
                        key
                    )

                except Exception as error:

                    failed_files += 1

                    error_message = str(error)

                    print(
                        "FILE FAILED:",
                        key
                    )

                    print(
                        "ERROR:",
                        error_message
                    )

                    traceback.print_exc()

                    if args.write:

                        try:

                            write_audit(
                                spark,
                                source_uri,
                                source_system,
                                table_name,
                                checksum,
                                raw_count,
                                clean_count,
                                invalid_count,
                                duplicate_count,
                                watermark_field,
                                watermark_value,
                                last_modified.isoformat(),
                                "FAILED",
                                error_message
                            )

                        except Exception:

                            print(
                                "FAILED TO WRITE ERROR AUDIT:",
                                key
                            )

                            traceback.print_exc()

        print("\n" + "=" * 65)
        print("BRONZE INGESTION SUMMARY")
        print("Mode:", mode)
        print("Files processed:", total_files)
        print("Empty files:", empty_files)
        print("Skipped unchanged files:", skipped_files)
        print("Clean records:", total_records)
        print("Invalid records:", total_invalid)
        print("Duplicate records:", total_duplicates)
        print(
            "Total quarantined:",
            total_invalid + total_duplicates
        )
        print("Failed files:", failed_files)
        print("=" * 65)

        if failed_files > 0:
            sys.exit(1)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
