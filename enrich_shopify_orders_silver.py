from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, explode, to_json, coalesce, array, lit
)

BUCKET = "retail-data-engineering-lake-2026"
LANDING_FILE = (
    f"s3a://{BUCKET}/landing/shopify/orders/"
    "orders_20261229_081427.json"
)

SILVER_TABLE = "silver.silver.shopify_orders"


def main():
    spark = (
        SparkSession.builder
        .appName("Fix-Silver-Shopify-Discount-Enrichment")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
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

    try:
        spark.sparkContext.setLogLevel("WARN")

        # Read the landing file directly.
        landing = (
            spark.read
            .option("multiLine", "true")
            .json(LANDING_FILE)
        )

        updates = (
            landing
            .select(explode(col("records")).alias("r"))
            .select(
                col("r.id").alias("id"),
                coalesce(
                    col("r.discountCodes"), array()
                ).alias("discountCodes"),
                to_json(
                    col("r.discountApplications")
                ).alias("discountApplications_json"),
                col(
                    "r.customerJourneySummary.customerOrderIndex"
                ).cast("long").alias("customerOrderIndex"),
                col(
                    "r.customerJourneySummary.ready"
                ).alias("customerJourneyReady"),
                lit(LANDING_FILE).alias("discount_source_file")
            )
        )

        if updates.count() != 7:
            raise RuntimeError("Expected exactly 7 incoming records.")

        if updates.select("id").distinct().count() != 7:
            raise RuntimeError("Incoming order IDs are not unique.")

        target = spark.table(SILVER_TABLE)

        if target.count() != 7 or target.select("id").distinct().count() != 7:
            raise RuntimeError("Silver target does not contain exactly 7 unique orders.")

        missing = (
            updates.select("id")
            .join(target.select("id"), "id", "left_anti")
            .count()
        )

        if missing:
            raise RuntimeError(f"{missing} order IDs missing from Silver.")

        updates.createOrReplaceTempView("silver_discount_updates")

        spark.sql(f"""
            MERGE INTO {SILVER_TABLE} AS target
            USING silver_discount_updates AS source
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

        # Verify persisted Silver data.
        result = spark.table(SILVER_TABLE)

        total = result.count()
        distinct_ids = result.select("id").distinct().count()

        print(f"Silver total orders: {total}")
        print(f"Silver distinct IDs: {distinct_ids}")

        result.select(
            "name",
            "discountCodes",
            "discountApplications_json",
            "customerOrderIndex",
            "customerJourneyReady"
        ).orderBy("name").show(20, truncate=False)

        if total != 7 or distinct_ids != 7:
            raise RuntimeError("Silver verification failed.")

        print("SUCCESS: Silver discount enrichment verified.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
