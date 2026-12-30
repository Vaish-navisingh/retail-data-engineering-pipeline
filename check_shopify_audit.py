
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BUCKET = "retail-data-engineering-lake-2026"

spark = (
    SparkSession.builder
    .appName("Check-Shopify-Bronze-Audit")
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
        "spark.sql.catalog.bronze.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    )
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .getOrCreate()
)

try:
    audit = spark.table("bronze.bronze.ingestion_audit")

    audit.filter(
        col("source_file").contains("orders_20261229_081427.json")
    ).show(truncate=False)

finally:
    spark.stop()
