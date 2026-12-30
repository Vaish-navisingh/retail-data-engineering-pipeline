
import argparse
import sys
import traceback
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)


# ============================================================
# CONFIGURATION
# ============================================================

BUCKET = "retail-data-engineering-lake-2026"
REGION = "ap-southeast-2"

BRONZE_WAREHOUSE = (
    f"s3a://{BUCKET}/bronze/warehouse"
)

SILVER_WAREHOUSE = (
    f"s3a://{BUCKET}/silver/warehouse"
)

SILVER_AUDIT_TABLE = (
    "silver.silver.transformation_audit"
)

SOURCES = {
    "sondahub_orders": {
        "keys": ["id"],
        "timestamps": [
            "created_at", "updated_at", "placed_at",
            "paid_at", "shipped_at", "delivered_at"
        ],
        "decimals": [
            "subtotal", "shipping", "tax",
            "discount", "total"
        ],
        "integers": [],
        "non_negative": [
            "subtotal", "shipping", "tax",
            "discount", "total"
        ],
        "required": [
            "id", "customer_id", "status", "total"
        ]
    },

    "sondahub_inventory": {
        "keys": ["id"],
        "timestamps": [
            "created_at", "updated_at", "counted_at"
        ],
        "decimals": [],
        "integers": [
            "on_hand", "reserved", "reorder_point"
        ],
        "non_negative": [
            "on_hand", "reserved", "reorder_point"
        ],
        "required": [
            "id", "product_id", "warehouse_id", "on_hand"
        ]
    },

    "shopify_customers": {
        "keys": ["id"],
        "timestamps": ["createdAt", "updatedAt"],
        "decimals": [],
        "integers": ["numberOfOrders"],
        "non_negative": ["numberOfOrders"],
        "required": ["id"]
    },

    "shopify_inventory": {
        "keys": ["inventory_item_id"],
        "timestamps": [],
        "decimals": [],
        "integers": [
            "available_quantity", "on_hand_quantity"
        ],
        "non_negative": [
            "available_quantity", "on_hand_quantity"
        ],
        "required": [
            "product_id", "variant_id", "inventory_item_id"
        ]
    },

    "shopify_orders": {
        "keys": ["id"],
        "timestamps": [
            "createdAt", "updatedAt", "processedAt"
        ],
        "decimals": [],
        "integers": [],
        "non_negative": [],
        "required": ["id"]
    },

    "shopify_products": {
        "keys": ["id"],
        "timestamps": ["createdAt", "updatedAt"],
        "decimals": [],
        "integers": [],
        "non_negative": [],
        "required": ["id", "title"]
    }
}


# ============================================================
# SPARK SESSION
# ============================================================

def create_spark_session():

    return (
        SparkSession.builder
        .appName("Retail-Silver-Transformation")
        .master("local[*]")

        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )

        # BRONZE CATALOG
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
            BRONZE_WAREHOUSE
        )
        .config(
            "spark.sql.catalog.bronze.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
        )

        # SILVER CATALOG
        .config(
            "spark.sql.catalog.silver",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.silver.type",
            "hadoop"
        )
        .config(
            "spark.sql.catalog.silver.warehouse",
            SILVER_WAREHOUSE
        )
        .config(
            "spark.sql.catalog.silver.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
        )

        # AWS CONFIGURATION
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            REGION
        )

        .getOrCreate()
    )


# ============================================================
# TABLE UTILITIES
# ============================================================

def table_exists(spark, table_name):

    return spark.catalog.tableExists(table_name)




def write_dataframe(
    spark,
    dataframe,
    table_name,
    source_uri
):
    """
    Idempotently merge source records into an Iceberg Silver table.

    localCheckpoint materializes the transformed source DataFrame
    and truncates its Bronze-table lineage before MERGE.
    """

    if not table_exists(spark, table_name):
        (
            dataframe.writeTo(table_name)
            .tableProperty("format-version", "2")
            .create()
        )

        print(f"Created Silver table: {table_name}")
        return

    table_entity = table_name.rsplit(".", 1)[-1]

    if table_entity.startswith("quarantine_"):
        source_name = table_entity[len("quarantine_"):]
    else:
        source_name = table_entity

    if source_name not in SOURCES:
        raise ValueError(
            f"Missing source configuration: {source_name}"
        )

    keys = SOURCES[source_name]["keys"]

    for key in keys:
        if key not in dataframe.columns:
            raise ValueError(
                f"Merge key '{key}' missing in {table_name}"
            )

    if "source_file" not in dataframe.columns:
        raise ValueError(
            f"source_file column missing in {table_name}"
        )

    view_name = "silver_source_updates"

    materialized_df = None

    try:
        # Break the original Bronze-table query lineage.
        materialized_df = dataframe.localCheckpoint(eager=True)

        materialized_df.createOrReplaceTempView(view_name)

        merge_conditions = [
            f"t.`{key}` = s.`{key}`"
            for key in keys
        ]

        merge_conditions.append(
            "t.`source_file` = s.`source_file`"
        )

        merge_condition = " AND ".join(merge_conditions)

        merge_sql = f"""
            MERGE INTO {table_name} AS t
            USING {view_name} AS s
            ON {merge_condition}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """

        spark.sql(merge_sql)

        print(f"Successfully merged: {table_name}")

    finally:
        spark.catalog.dropTempView(view_name)

        if materialized_df is not None:
            materialized_df.unpersist(blocking=False)

# ============================================================
# DATA STANDARDIZATION
# ============================================================

def standardize_dataframe(dataframe, config):

    result = dataframe

    invalid_cast_condition = F.lit(False)

    numeric_fields = (
        config["decimals"] + config["integers"]
    )

    # Detect invalid numeric values BEFORE casting.
    for column in numeric_fields:

        if column in result.columns:

            original = F.col(column)

            if column in config["decimals"]:
                target_type = "decimal(18,2)"
            else:
                target_type = "long"

            casted = original.cast(target_type)

            invalid_value = (
                original.isNotNull()
                & (
                    F.trim(original.cast("string")) != ""
                )
                & casted.isNull()
            )

            invalid_cast_condition = (
                invalid_cast_condition | invalid_value
            )

            result = result.withColumn(
                column,
                casted
            )

    # Timestamp conversion.
    for column in config["timestamps"]:

        if column in result.columns:

            result = result.withColumn(
                column,
                F.to_timestamp(F.col(column))
            )

    # Store cast validation result.
    result = result.withColumn(
        "_silver_invalid_cast",
        invalid_cast_condition
    )

    return result


# ============================================================
# DATA QUALITY VALIDATION
# ============================================================

def validate_silver_records(dataframe, config):

    required_fields = config["required"]

    missing_fields = [
        field
        for field in required_fields
        if field not in dataframe.columns
    ]

    if missing_fields:

        raise ValueError(
            f"Missing required columns: {missing_fields}"
        )

    invalid_condition = F.col("_silver_invalid_cast")

    # Required fields cannot be null or empty.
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
            invalid_condition | condition
        )

    # Negative values are invalid.
    for field in config["non_negative"]:

        if field in dataframe.columns:

            condition = (
                F.col(field).isNotNull()
                & (F.col(field) < 0)
            )

            invalid_condition = (
                invalid_condition | condition
            )

    valid_df = (
        dataframe
        .filter(~invalid_condition)
        .drop("_silver_invalid_cast")
    )

    rejected_df = (
        dataframe
        .filter(invalid_condition)
        .drop("_silver_invalid_cast")
    )

    return valid_df, rejected_df


# ============================================================
# DEDUPLICATION
# ============================================================

def deduplicate_silver(dataframe, config):

    keys = config["keys"]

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
        .partitionBy(*keys)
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

    ranked = dataframe.withColumn(
        "_silver_rank",
        F.row_number().over(window_spec)
    )

    clean_df = (
        ranked
        .filter(F.col("_silver_rank") == 1)
        .drop("_silver_rank")
    )

    duplicate_df = (
        ranked
        .filter(F.col("_silver_rank") > 1)
        .drop("_silver_rank")
    )

    return clean_df, duplicate_df


# ============================================================
# AUDIT
# ============================================================

def write_audit(
    spark,
    source_uri,
    entity,
    raw_count,
    clean_count,
    invalid_count,
    duplicate_count,
    status,
    error_message=""
):

    audit_schema = StructType([
        StructField("source_file", StringType(), False),
        StructField("entity", StringType(), True),
        StructField("raw_count", LongType(), True),
        StructField("clean_count", LongType(), True),
        StructField("invalid_count", LongType(), True),
        StructField("duplicate_count", LongType(), True),
        StructField("quarantined_count", LongType(), True),
        StructField("processed_at", StringType(), True),
        StructField("status", StringType(), True),
        StructField("error_message", StringType(), True)
    ])

    audit_row = [{
        "source_file": source_uri,
        "entity": entity,
        "raw_count": raw_count,
        "clean_count": clean_count,
        "invalid_count": invalid_count,
        "duplicate_count": duplicate_count,
        "quarantined_count": (
            invalid_count + duplicate_count
        ),
        "processed_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": status,
        "error_message": error_message[:2000]
    }]

    audit_df = spark.createDataFrame(
        audit_row,
        schema=audit_schema
    )

    if not table_exists(spark, SILVER_AUDIT_TABLE):

        (
            audit_df.writeTo(SILVER_AUDIT_TABLE)
            .tableProperty("format-version", "2")
            .create()
        )

    else:

        # Append audit history.
        # Do not overwrite existing audit records.
        (
            audit_df.writeTo(SILVER_AUDIT_TABLE)
            .append()
        )


# ============================================================
# MAIN
# ============================================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--write",
        action="store_true",
        help="Write Silver Iceberg tables to AWS S3"
    )

    args = parser.parse_args()

    mode = "WRITE" if args.write else "DRY RUN"

    print("=" * 65)
    print("RETAIL SILVER TRANSFORMATION")
    print("Mode:", mode)
    print("=" * 65)

    spark = create_spark_session()

    total_raw = 0
    total_clean = 0
    total_invalid = 0
    total_duplicates = 0
    failed_sources = 0

    try:

        if args.write:

            spark.sql(
                "CREATE NAMESPACE IF NOT EXISTS silver.silver"
            )

        for entity, config in SOURCES.items():

            source_table = (
                f"bronze.bronze.{entity}"
            )

            silver_table = (
                f"silver.silver.{entity}"
            )

            quarantine_table = (
                f"silver.silver.quarantine_{entity}"
            )

            print("\n" + "=" * 55)
            print("SOURCE:", source_table)

            if not table_exists(spark, source_table):

                print(
                    "SOURCE TABLE NOT FOUND - skipped:",
                    source_table
                )

                failed_sources += 1
                continue

            try:

                bronze_df = spark.table(
                    source_table
                )

                source_files = [
                    row["source_file"]
                    for row in (
                        bronze_df
                        .select("source_file")
                        .distinct()
                        .collect()
                    )
                ]

                for source_uri in source_files:

                    print("\nProcessing:", source_uri)

                    source_df = bronze_df.filter(
                        F.col("source_file") == source_uri
                    )

                    raw_count = source_df.count()

                    total_raw += raw_count

                    # Standardization.
                    standardized_df = standardize_dataframe(
                        source_df,
                        config
                    )

                    # Validation.
                    valid_df, rejected_df = (
                        validate_silver_records(
                            standardized_df,
                            config
                        )
                    )

                    invalid_count = rejected_df.count()

                    # Deduplication.
                    clean_df, duplicate_df = (
                        deduplicate_silver(
                            valid_df,
                            config
                        )
                    )

                    duplicate_count = duplicate_df.count()

                    clean_count = clean_df.count()

                    total_invalid += invalid_count
                    total_duplicates += duplicate_count
                    total_clean += clean_count

                    # Invalid records quarantine.
                    invalid_quarantine = (
                        rejected_df.withColumn(
                            "rejection_reason",
                            F.lit(
                                "SILVER_DATA_QUALITY_FAILURE"
                            )
                        )
                    )

                    # Duplicate records quarantine.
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
                        quarantine_df.withColumn(
                            "silver_processed_at",
                            F.current_timestamp()
                        )
                    )

                    clean_df = (
                        clean_df.withColumn(
                            "silver_processed_at",
                            F.current_timestamp()
                        )
                    )

                    print("Raw records:", raw_count)
                    print("Invalid records:", invalid_count)
                    print("Duplicate records:", duplicate_count)
                    print("Clean records:", clean_count)

                    if args.write:

                        # Write clean Silver records.
                        write_dataframe(
                            spark,
                            clean_df,
                            silver_table,
                            source_uri
                        )

                        # Write rejected records.
                        write_dataframe(
                            spark,
                            quarantine_df,
                            quarantine_table,
                            source_uri
                        )

                        # Append audit record.
                        write_audit(
                            spark,
                            source_uri,
                            entity,
                            raw_count,
                            clean_count,
                            invalid_count,
                            duplicate_count,
                            "SUCCESS"
                        )

                        print(
                            "SILVER WRITE SUCCESS:",
                            entity
                        )

                    else:

                        print(
                            "DRY RUN - no S3 writes performed"
                        )

            except Exception as error:

                failed_sources += 1

                print(
                    "SILVER SOURCE FAILED:",
                    entity,
                    str(error)
                )

                traceback.print_exc()

        print("\n" + "=" * 65)
        print("SILVER TRANSFORMATION SUMMARY")
        print("Mode:", mode)
        print("Raw records:", total_raw)
        print("Clean records:", total_clean)
        print("Invalid records:", total_invalid)
        print("Duplicate records:", total_duplicates)

        print(
            "Total quarantined:",
            total_invalid + total_duplicates
        )

        print("Failed sources:", failed_sources)
        print("=" * 65)

        if failed_sources > 0:
            sys.exit(1)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
