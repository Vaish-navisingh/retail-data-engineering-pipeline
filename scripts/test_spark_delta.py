from pathlib import Path
from pyspark.sql import SparkSession
import os

DELTA_PATH = "/tmp/retail_delta_test"
IVY_PATH = "/tmp/ivy"
os.makedirs(IVY_PATH, exist_ok=True)

builder = (
    SparkSession.builder
    .appName("Retail-Spark-Delta-Test")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.jars.ivy", IVY_PATH)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.jars.packages", "io.delta:delta-spark_4.3_2.13:4.5.0")
    
)

spark = builder.getOrCreate()

try:
    data = [
        (101, "Laptop", 55000.0),
        (102, "Mobile", 25000.0),
        (103, "Headphones", 3000.0)
    ]

    df = spark.createDataFrame(
        data, ["product_id", "product_name", "price"]
    )

    df.write.format("delta").mode("overwrite").save(DELTA_PATH)

    result = spark.read.format("delta").load(DELTA_PATH)

    result.show()

    count = result.count()
    print("Verified records:", count)

    assert count == 3, "Record count mismatch!"

    print("SUCCESS: Spark + Delta integration verified!")

finally:
    spark.stop()