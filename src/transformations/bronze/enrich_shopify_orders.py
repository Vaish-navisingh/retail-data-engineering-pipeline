from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, to_json, coalesce, array

BUCKET = "retail-data-engineering-lake-2026"
REGION = "ap-southeast-2"

LANDING_FILE = (
    f"s3a://{BUCKET}/landing/shopify/orders/"
    "orders_20261229_081427.json"
)

BRONZE_TABLE = "bronze.bronze.shopify_orders"
SILVER_TABLE = "silver.silver.shopify_orders"

DISCOUNT_COLUMNS = {
    "discountCodes": "ARRAY<STRING>",
    "discountApplications_json": "STRING",
    "customerOrderIndex": "BIGINT",
    "customerJourneyReady": "BOOLEAN",
    "discount_source_file": "STRING",
}


def create_spark():
    return (
        SparkSession.builder
        .appName("Enrich-Shopify-Orders-Bronze-Silver")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        .config(
            "spark.sql.catalog.bronze",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config("spark.sql.catalog.bronze.type", "hadoop")
        .config(
            "spark.sql.catalog.bronze.warehouse",
            f"s3a://{BUCKET}/bronze/warehouse"
        )
        .config(
            "spark.sql.catalog.silver",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config("spark.sql.catalog.silver.type", "hadoop")
        .config(
            "spark.sql.catalog.silver.warehouse",
            f"s3a://{BUCKET}/silver/warehouse"
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def add_missing_columns(spark, table_name):
    existing = set(spark.table(table_name).columns)

    missing = {
        name: dtype
        for name, dtype in DISCOUNT_COLUMNS.items()
        if name not in existing
    }

    if missing:
        definitions = ", ".join(
            f"`{name}` {dtype}"
            for name, dtype in missing.items()
        )

        spark.sql(
            f"ALTER TABLE {table_name} ADD COLUMNS ({definitions})"
        )

        print(f"Added columns to {table_name}: {list(missing)}")
    else:
        print(f"All enrichment columns already exist in {table_name}")


def validate_target(spark, table_name):
    df = spark.table(table_name)

    total = df.count()
    distinct_ids = df.select("id").distinct().count()

    if total != 7 or distinct_ids != 7:
        raise RuntimeError(
            f"{table_name}: expected 7 rows and 7 distinct IDs; "
            f"found rows={total}, distinct_ids={distinct_ids}. "
            "Stopping without enrichment."
        )

    print(f"{table_name}: {total} rows, {distinct_ids} distinct IDs")


def main():
    spark = create_spark()

    try:
        spark.sparkContext.setLogLevel("WARN")

        # Read the newly extracted Shopify orders.
        landing = (
            spark.read
            .option("multiLine", "true")
            .json(LANDING_FILE)
        )

        incoming = (
            landing
            .select(explode(col("records")).alias("r"))
            .select(
                col("r.id").alias("id"),
                coalesce(
                    col("r.discountCodes"),
                    array()
                ).alias("discountCodes"),
                to_json(
                    col("r.discountApplications")
                ).alias("discountApplications_json"),
                col(
                    "r.customerJourneySummary.customerOrderIndex"
                ).cast("long").alias("customerOrderIndex"),
                col(
                    "r.customerJourneySummary.ready"
                ).cast("boolean").alias("customerJourneyReady"),
            )
            .withColumn(
                "discount_source_file",
                # Preserve the exact source of the enrichment.
                __import__("pyspark").sql.functions.lit(LANDING_FILE)
            )
        )

        incoming_count = incoming.count()
        incoming_distinct = incoming.select("id").distinct().count()

        if incoming_count != 7 or incoming_distinct != 7:
            raise RuntimeError(
                f"Incoming file validation failed: rows={incoming_count}, "
                f"distinct IDs={incoming_distinct}"
            )

        print(f"Incoming enrichment records: {incoming_count}")

        incoming.createOrReplaceTempView("shopify_discount_updates")

        # Validate all incoming IDs already exist in Bronze.
        bronze_ids = spark.table(BRONZE_TABLE).select("id").distinct()

        missing_bronze = (
            incoming.select("id")
            .join(bronze_ids, "id", "left_anti")
            .count()
        )

        if missing_bronze:
            raise RuntimeError(
                f"{missing_bronze} incoming IDs are missing in Bronze. "
                "No enrichment performed."
            )

        validate_target(spark, BRONZE_TABLE)
        validate_target(spark, SILVER_TABLE)

        # Additive Iceberg schema evolution.
        add_missing_columns(spark, BRONZE_TABLE)

        # Update only the five enrichment fields. Original order fields
        # and source_file lineage remain unchanged.
        spark.sql(f"""
            MERGE INTO {BRONZE_TABLE} AS target
            USING shopify_discount_updates AS source
            ON target.id = source.id
            WHEN MATCHED THEN UPDATE SET
                target.discountCodes = source.discountCodes,
                target.discountApplications_json =
                    source.discountApplications_json,
                target.customerOrderIndex = source.customerOrderIndex,
                target.customerJourneyReady =
                    source.customerJourneyReady,
                target.discount_source_file =
                    source.discount_source_file
        """)

        print("Bronze discount enrichment completed.")

        # Build Silver update source from the enriched Bronze table.
        # This retains the original source_file used by Silver MERGE.
        bronze_updates = (
            spark.table(BRONZE_TABLE)
            .select(
                "id",
                "source_file",
                "discountCodes",
                "discountApplications_json",
                "customerOrderIndex",
                "customerJourneyReady",
                "discount_source_file",
            )
        )

        silver_ids = (
            spark.table(SILVER_TABLE)
            .select("id", "source_file")
        )

        missing_silver = (
            bronze_updates
            .select("id", "source_file")
            .join(
                silver_ids,
                ["id", "source_file"],
                "left_anti"
            )
            .count()
        )

        if missing_silver:
            raise RuntimeError(
                f"{missing_silver} Bronze order records do not have "
                "matching Silver records. Silver enrichment stopped."
            )

        add_missing_columns(spark, SILVER_TABLE)

        bronze_updates.createOrReplaceTempView(
            "shopify_silver_discount_updates"
        )

        spark.sql(f"""
            MERGE INTO {SILVER_TABLE} AS target
            USING shopify_silver_discount_updates AS source
            ON target.id = source.id
               AND target.source_file = source.source_file
            WHEN MATCHED THEN UPDATE SET
                target.discountCodes = source.discountCodes,
                target.discountApplications_json =
                    source.discountApplications_json,
                target.customerOrderIndex = source.customerOrderIndex,
                target.customerJourneyReady =
                    source.customerJourneyReady,
                target.discount_source_file =
                    source.discount_source_file
        """)

        print("Silver discount enrichment completed.")

        # Final verification.
        for table_name in [BRONZE_TABLE, SILVER_TABLE]:
            df = spark.table(table_name)

            total = df.count()
            distinct_ids = df.select("id").distinct().count()

            print(f"\n--- {table_name} verification ---")
            print(f"Total rows: {total}")
            print(f"Distinct order IDs: {distinct_ids}")

            if total != 7 or distinct_ids != 7:
                raise RuntimeError(
                    f"Unexpected row count after enrichment in {table_name}"
                )

            df.select(
                "name",
                "discountCodes",
                "discountApplications_json",
                "customerOrderIndex",
                "customerJourneyReady",
                "discount_source_file",
            ).orderBy("name").show(20, truncate=False)

        print("\nSUCCESS: Bronze and Silver enrichment verified.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
