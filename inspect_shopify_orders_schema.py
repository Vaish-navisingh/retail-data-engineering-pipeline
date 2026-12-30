
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, col

BUCKET = "retail-data-engineering-lake-2026"
FILE = (
    f"s3a://{BUCKET}/landing/shopify/orders/"
    "orders_20261229_081427.json"
)

spark = (
    SparkSession.builder
    .appName("Inspect-Shopify-Orders-Schema")
    .config("spark.sql.catalog.bronze",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.bronze.type", "hadoop")
    .config("spark.sql.catalog.bronze.warehouse",
            f"s3a://{BUCKET}/bronze/warehouse")
    .config(
        "spark.sql.catalog.bronze.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    )
    .getOrCreate()
)

try:
    raw = spark.read.option("multiline", "true").json(FILE)
    records = raw.select(explode(col("records")).alias("record")).select("record.*")

    print("\n========== INFERRED SHOPIFY ORDERS SCHEMA ==========")
    records.printSchema()

    print("\n========== RECORD COUNT ==========")
    print(records.count())

finally:
    spark.stop()
