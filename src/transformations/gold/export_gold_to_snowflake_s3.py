from pyspark.sql import SparkSession

BUCKET = "s3a://retail-data-engineering-lake-2026/snowflake/exports"

TABLES = [
    "gold.gold.sales_mart",
    "gold.gold.customer_mart",
    "gold.gold.inventory_mart",
    "gold.gold.discount_promotion_mart",
]

spark = (
    SparkSession.builder
    .appName("Retail-Gold-To-Snowflake-Export")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .config("spark.sql.catalog.gold", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.gold.type", "hadoop")
    .config(
        "spark.sql.catalog.gold.warehouse",
        "s3a://retail-data-engineering-lake-2026/gold/warehouse"
    )
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    )
    .config("spark.hadoop.fs.s3a.endpoint.region", "ap-southeast-2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    for table in TABLES:
        table_name = table.split(".")[-1]
        destination = f"{BUCKET}/{table_name}/"

        print(f"\nReading Iceberg table: {table}")

        df = spark.table(table)
        count = df.count()

        print(f"Records: {count}")
        print(f"Columns: {df.columns}")
        print(f"Export destination: {destination}")

        (
            df.write
            .mode("overwrite")
            .parquet(destination)
        )

        print(f"SUCCESS: {table_name} exported to S3")

    print("\nALL FOUR GOLD TABLES EXPORTED SUCCESSFULLY.")

finally:
    spark.stop()
