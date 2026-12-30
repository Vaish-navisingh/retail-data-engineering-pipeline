from pyspark.sql import SparkSession

BUCKET = "retail-data-engineering-lake-2026"

spark = (
    SparkSession.builder
    .appName("Inspect-Silver-Shopify-Orders")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.silver", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.silver.type", "hadoop")
    .config(
        "spark.sql.catalog.silver.warehouse",
        f"s3a://{BUCKET}/silver/warehouse"
    )
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    table_name = "silver.silver.shopify_orders"

    print("\n--- SILVER SHOPIFY ORDERS SCHEMA ---")
    spark.table(table_name).printSchema()

    print("\n--- SILVER SHOPIFY ORDERS COUNT ---")
    print("Rows:", spark.table(table_name).count())

    print("\n--- EXISTING ORDER METADATA ---")
    spark.table(table_name).select(
        "id",
        "name",
        "updatedAt",
        "source_file"
    ).orderBy("name").show(20, truncate=False)

finally:
    spark.stop()