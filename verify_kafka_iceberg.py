from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Verify-Kafka-Iceberg")
    .config("spark.sql.catalog.bronze", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.bronze.type", "hadoop")
    .config(
        "spark.sql.catalog.bronze.warehouse",
        "s3a://retail-data-engineering-lake-2026/bronze/warehouse"
    )
    .config(
        "spark.sql.catalog.bronze.io-impl",
        "org.apache.iceberg.hadoop.HadoopFileIO"
    )
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    )
    .getOrCreate()
)

try:
    spark.sql("""
        SELECT COUNT(*) AS total_records
        FROM bronze.bronze.kafka_inventory_events
    """).show()
finally:
    spark.stop()
