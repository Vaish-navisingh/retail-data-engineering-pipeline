
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

BUCKET = os.getenv(
    "S3_BUCKET_NAME",
    "retail-data-engineering-lake-2026"
)

REGION = os.getenv("AWS_REGION", "ap-southeast-2")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "retail-kafka:9092"
)

TOPICS = {
    "clickstream_events": "kafka_clickstream_events",
    "order_events": "kafka_order_events",
    "payment_events": "kafka_payment_events",
    "inventory_events": "kafka_inventory_events",
}


def create_spark_session():
    return (
        SparkSession.builder
        .appName("Retail-Kafka-Bronze-Ingestion")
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
            "spark.sql.catalog.bronze.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", REGION)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def create_bronze_tables(spark, active_topics):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS bronze.bronze")

    for table_name in active_topics.values():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS bronze.bronze.{table_name} (
                kafka_key STRING,
                raw_event STRING,
                kafka_topic STRING,
                kafka_partition INT,
                kafka_offset BIGINT,
                kafka_timestamp TIMESTAMP,
                ingested_at TIMESTAMP
            )
            USING iceberg
            TBLPROPERTIES ('format-version' = '2')
        """)


def start_topic_stream(spark, topic, table_name):

    checkpoint_path = (
        f"s3a://{BUCKET}/bronze/checkpoints/kafka/{topic}"
    )

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
    )

    bronze_stream = kafka_stream.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_event"),
        col("topic").alias("kafka_topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at")
    )

    query = (
        bronze_stream.writeStream
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="60 seconds")
        .toTable(f"bronze.bronze.{table_name}")
    )

    print(f"Started Kafka topic: {topic} -> {table_name}")

    return query


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        requested_topics = os.getenv(
            "KAFKA_TOPICS", "inventory_events"
        ).strip()

        selected_topics = [
            topic.strip()
            for topic in requested_topics.split(",")
            if topic.strip()
        ]

        invalid_topics = [
            topic for topic in selected_topics
            if topic not in TOPICS
        ]

        if invalid_topics:
            raise ValueError(
                f"Invalid Kafka topics: {invalid_topics}"
            )

        active_topics = {
            topic: TOPICS[topic]
            for topic in selected_topics
        }

        create_bronze_tables(spark, active_topics)

        queries = [
            start_topic_stream(spark, topic, table_name)
            for topic, table_name in active_topics.items()
        ]

        print("\nSelected Kafka Bronze streams are running.")

        spark.streams.awaitAnyTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
