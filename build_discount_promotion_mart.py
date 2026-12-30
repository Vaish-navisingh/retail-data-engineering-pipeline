from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, coalesce, from_json, get_json_object,
    lit, size, transform, when, to_timestamp
)

BUCKET = "retail-data-engineering-lake-2026"
GOLD_TABLE = "gold.gold.discount_promotion_mart"

EDGE_SCHEMA = """
ARRAY<STRUCT<
    node:STRUCT<
        __typename:STRING,
        allocationMethod:STRING,
        targetSelection:STRING,
        targetType:STRING,
        title:STRING
    >
>>
"""


def main():
    spark = (
        SparkSession.builder
        .appName("Build-Discount-Promotion-Mart")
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
            "spark.sql.catalog.gold",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config("spark.sql.catalog.gold.type", "hadoop")
        .config(
            "spark.sql.catalog.gold.warehouse",
            f"s3a://{BUCKET}/gold/warehouse"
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

        silver = spark.table("silver.silver.shopify_orders")

        # JSON format is {"edges": [...]}; parse the edges array directly.
        parsed_edges = from_json(
            get_json_object(
                col("discountApplications_json"),
                "$.edges"
            ),
            EDGE_SCHEMA
        )

        mart = (
            silver
            .withColumn("_applications", parsed_edges)
            .withColumn(
                "discount_application_count",
                when(
                    col("_applications").isNull(),
                    lit(0)
                ).otherwise(size(col("_applications")))
            )
            .withColumn(
                "discount_application_types",
                transform(
                    col("_applications"),
                    lambda x: x["node"]["__typename"]
                )
            )
            .withColumn(
                "discounted_order",
                (
                    (size(col("discountCodes")) > 0) |
                    (col("discount_application_count") > 0)
                )
            )
            .select(
                col("id").alias("order_id"),
                col("name").alias("order_name"),
                to_timestamp(col("createdAt")).alias("order_created_at"),
                col("customerOrderIndex").alias("customer_order_index"),
                col("discountCodes").alias("discount_codes"),
                col("discount_application_count"),
                col("discount_application_types"),
                col("discountApplications_json").alias(
                    "discount_applications_json"
                ),
                col("totalPriceSet.shopMoney.amount")
                    .cast("decimal(18,2)").alias("order_total"),
                col("totalPriceSet.shopMoney.currencyCode")
                    .alias("currency"),
                col("discounted_order"),
                lit(False).alias("campaign_attribution_available"),
                col("discount_source_file")
            )
        )

        total_input = mart.count()
        distinct_ids = mart.select("order_id").distinct().count()

        if total_input != 7 or distinct_ids != 7:
            raise RuntimeError(
                f"Input validation failed: total={total_input}, "
                f"distinct IDs={distinct_ids}"
            )

        # Replace only the new Discount & Promotion Mart.
        mart.writeTo(GOLD_TABLE).using("iceberg").createOrReplace()

        # Read back from the Gold Iceberg table.
        result = spark.table(GOLD_TABLE)

        total = result.count()
        discounted = result.filter(
            col("discounted_order") == True
        ).count()
        non_discounted = result.filter(
            col("discounted_order") == False
        ).count()

        print("\nDISCOUNT & PROMOTION MART VERIFICATION")
        print("--------------------------------------")
        print(f"Gold table: {GOLD_TABLE}")
        print(f"Total orders: {total}")
        print(f"Discounted orders: {discounted}")
        print(f"Non-discounted orders: {non_discounted}")

        result.select(
            "order_name",
            "discount_codes",
            "discount_application_count",
            "discount_application_types",
            "discounted_order",
            "order_total",
            "currency"
        ).orderBy("order_name").show(20, truncate=False)

        if total != 7 or discounted != 3 or non_discounted != 4:
            raise RuntimeError("Gold mart verification failed.")

        print("SUCCESS: Discount & Promotion Mart created and verified.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
