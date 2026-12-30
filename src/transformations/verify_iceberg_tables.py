
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BUCKET = "retail-data-engineering-lake-2026"
REGION = "ap-southeast-2"

TABLES = {
    "BRONZE": [
        "bronze.bronze.sondahub_orders",
        "bronze.bronze.sondahub_inventory",
        "bronze.bronze.shopify_customers",
        "bronze.bronze.shopify_inventory",
        "bronze.bronze.shopify_orders",
        "bronze.bronze.shopify_products",
        "bronze.bronze.kafka_clickstream_events",
        "bronze.bronze.kafka_order_events",
        "bronze.bronze.kafka_payment_events",
        "bronze.bronze.kafka_inventory_events",
        "bronze.bronze.ingestion_audit",
    ],
    "SILVER": [
        "silver.silver.sondahub_orders",
        "silver.silver.sondahub_inventory",
        "silver.silver.shopify_customers",
        "silver.silver.shopify_inventory",
        "silver.silver.shopify_orders",
        "silver.silver.shopify_products",
        "silver.silver.quarantine_sondahub_orders",
        "silver.silver.quarantine_sondahub_inventory",
        "silver.silver.quarantine_shopify_customers",
        "silver.silver.quarantine_shopify_inventory",
        "silver.silver.quarantine_shopify_orders",
        "silver.silver.quarantine_shopify_products",
        "silver.silver.transformation_audit",
    ],
    "GOLD": [
        "gold.gold.sales_mart",
        "gold.gold.customer_mart",
        "gold.gold.inventory_mart",
        "gold.gold.discount_promotion_mart",
    ],
}


def create_spark_session():
    builder = (
        SparkSession.builder
        .appName("Retail-Iceberg-Read-Only-Verification")
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", REGION)
    )

    warehouses = {
        "bronze": f"s3a://{BUCKET}/bronze/warehouse",
        "silver": f"s3a://{BUCKET}/silver/warehouse",
        "gold": f"s3a://{BUCKET}/gold/warehouse",
    }

    for catalog, warehouse in warehouses.items():
        builder = (
            builder
            .config(
                f"spark.sql.catalog.{catalog}",
                "org.apache.iceberg.spark.SparkCatalog",
            )
            .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
            .config(
                f"spark.sql.catalog.{catalog}.warehouse",
                warehouse,
            )
            .config(
                f"spark.sql.catalog.{catalog}.io-impl",
                "org.apache.iceberg.hadoop.HadoopFileIO",
            )
        )

    return builder.getOrCreate()


def main():
    spark = create_spark_session()
    failures = []
    total_tables = 0
    total_records = 0

    try:
        print("=" * 70)
        print("RETAIL ICEBERG READ-ONLY VERIFICATION")
        print("AWS S3:", BUCKET)
        print("=" * 70)

        for layer, tables in TABLES.items():
            print(f"\n========== {layer} ==========")

            for table in tables:
                try:
                    count = spark.table(table).count()
                    total_tables += 1
                    total_records += count

                    print(f"PASS | {table} | Records: {count}")

                except Exception as error:
                    failures.append(table)
                    print(f"FAIL | {table} | {str(error)[:500]}")

        print("\n========== DISCOUNT PROMOTION VALIDATION ==========")

        try:
            discount_mart = spark.table(
                "gold.gold.discount_promotion_mart"
            )

            total = discount_mart.count()

            discounted = discount_mart.filter(
                col("discounted_order") == True
            ).count()

            non_discounted = discount_mart.filter(
                col("discounted_order") == False
            ).count()

            print("Total orders:", total)
            print("Discounted orders:", discounted)
            print("Non-discounted orders:", non_discounted)

            if (total, discounted, non_discounted) != (7, 3, 4):
                raise RuntimeError(
                    "Discount Promotion Mart record validation failed."
                )

            print("PASS | Discount Promotion Mart record validation")

        except Exception as error:
            failures.append("discount_promotion_mart_record_validation")
            print("FAIL |", str(error)[:500])

        print("\n" + "=" * 70)
        print("VERIFICATION SUMMARY")
        print("Tables verified:", total_tables)
        print("Total records:", total_records)
        print("Failed checks:", len(failures))

        if failures:
            print("Failed checks:")
            for item in failures:
                print(item)

            raise RuntimeError("Iceberg verification failed.")

        print("STATUS: ALL TABLES VERIFIED SUCCESSFULLY")
        print("MODE: READ ONLY - NO TABLES WRITTEN")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
