
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


# ============================================================
# CONFIGURATION
# ============================================================

BUCKET = "retail-data-engineering-lake-2026"
REGION = "ap-southeast-2"

SILVER_WAREHOUSE = (
    f"s3a://{BUCKET}/silver/warehouse"
)

GOLD_WAREHOUSE = (
    f"s3a://{BUCKET}/gold/warehouse"
)

SILVER_CATALOG = "silver"
GOLD_CATALOG = "gold"


# ============================================================
# SPARK SESSION
# ============================================================

def create_spark_session():

    return (
        SparkSession.builder
        .appName("Retail-Gold-Marts")
        .master("local[*]")

        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )

        .config(
            "spark.sql.catalog.silver",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.silver.type",
            "hadoop"
        )
        .config(
            "spark.sql.catalog.silver.warehouse",
            SILVER_WAREHOUSE
        )
        .config(
            "spark.sql.catalog.silver.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
        )

        .config(
            "spark.sql.catalog.gold",
            "org.apache.iceberg.spark.SparkCatalog"
        )
        .config(
            "spark.sql.catalog.gold.type",
            "hadoop"
        )
        .config(
            "spark.sql.catalog.gold.warehouse",
            GOLD_WAREHOUSE
        )
        .config(
            "spark.sql.catalog.gold.io-impl",
            "org.apache.iceberg.hadoop.HadoopFileIO"
        )

        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            REGION
        )

        .getOrCreate()
    )


# ============================================================
# TABLE WRITER
# ============================================================

def write_gold_table(spark, dataframe, table_name):

    if spark.catalog.tableExists(table_name):

        (
            dataframe.writeTo(table_name)
            .overwrite(F.lit(True))
        )

        print("Gold table refreshed:", table_name)

    else:

        (
            dataframe.writeTo(table_name)
            .tableProperty("format-version", "2")
            .create()
        )

        print("Gold table created:", table_name)

    count = spark.table(table_name).count()

    print("Verified records:", count)

    return count


# ============================================================
# SALES MART
# ============================================================

def build_sales_mart(spark):

    print("\nBuilding Sales Mart...")

    # SondaHub orders
    sondahub = spark.table(
        "silver.silver.sondahub_orders"
    )

    sondahub_sales = sondahub.select(
        F.lit("sondahub").alias("source_system"),
        F.col("id").cast("string").alias("order_id"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.coalesce(
            F.col("placed_at"),
            F.col("created_at")
        ).alias("order_date"),
        F.col("status").alias("order_status"),
        F.col("total").cast(DecimalType(18, 2)).alias("revenue"),
        F.col("currency").alias("currency")
    )

    # Shopify orders
    shopify = spark.table(
        "silver.silver.shopify_orders"
    )

    shopify_sales = shopify.select(
        F.lit("shopify").alias("source_system"),
        F.col("id").cast("string").alias("order_id"),
        F.lit(None).cast("string").alias("customer_id"),
        F.coalesce(
            F.col("processedAt"),
            F.col("createdAt")
        ).alias("order_date"),
        F.coalesce(
            F.col("displayFinancialStatus"),
            F.col("displayFulfillmentStatus")
        ).alias("order_status"),
        F.col(
            "totalPriceSet.shopMoney.amount"
        ).cast(DecimalType(18, 2)).alias("revenue"),
        F.col(
            "totalPriceSet.shopMoney.currencyCode"
        ).alias("currency")
    )

    sales_df = (
        sondahub_sales
        .unionByName(shopify_sales)
        .withColumn(
            "gold_processed_at",
            F.current_timestamp()
        )
    )

    return write_gold_table(
        spark,
        sales_df,
        "gold.gold.sales_mart"
    )


# ============================================================
# CUSTOMER MART
# ============================================================

def build_customer_mart(spark):

    print("\nBuilding Customer Mart...")

    # SondaHub customer metrics from orders
    sondahub_orders = spark.table(
        "silver.silver.sondahub_orders"
    )

    sondahub_customers = (
        sondahub_orders
        .groupBy(
            F.col("customer_id").cast("string"),
            F.col("currency")
        )
        .agg(
            F.sum("total").cast(
                DecimalType(18, 2)
            ).alias("total_spend"),

            F.countDistinct("id").cast("long").alias(
                "total_orders"
            )
        )
        .select(
            F.lit("sondahub").alias("source_system"),
            F.col("customer_id"),
            F.lit(None).cast("string").alias("customer_name"),
            F.lit(None).cast("string").alias("email"),
            F.col("total_spend"),
            F.col("total_orders"),
            F.when(
                F.col("total_orders") > 0,
                F.col("total_spend") / F.col("total_orders")
            ).otherwise(
                F.lit(0)
            ).cast(DecimalType(18, 2)).alias(
                "average_order_value"
            ),
            F.col("currency")
        )
    )

    # Shopify customer metrics from customer records
    shopify_customers = spark.table(
        "silver.silver.shopify_customers"
    )

    shopify_customer_metrics = (
        shopify_customers
        .select(
            F.lit("shopify").alias("source_system"),
            F.col("id").cast("string").alias("customer_id"),
            F.concat_ws(
                " ",
                F.col("firstName"),
                F.col("lastName")
            ).alias("customer_name"),
            F.col("email"),
            F.col(
                "amountSpent.amount"
            ).cast(DecimalType(18, 2)).alias("total_spend"),
            F.col("numberOfOrders").cast("long").alias(
                "total_orders"
            ),
            F.lit(None).cast(
                DecimalType(18, 2)
            ).alias("average_order_value"),
            F.col(
                "amountSpent.currencyCode"
            ).alias("currency")
        )
        .withColumn(
            "average_order_value",
            F.when(
                F.col("total_orders") > 0,
                F.col("total_spend") / F.col("total_orders")
            ).otherwise(
                F.lit(0)
            ).cast(DecimalType(18, 2))
        )
    )

    customer_df = (
        sondahub_customers
        .unionByName(shopify_customer_metrics)
        .withColumn(
            "gold_processed_at",
            F.current_timestamp()
        )
    )

    return write_gold_table(
        spark,
        customer_df,
        "gold.gold.customer_mart"
    )


# ============================================================
# INVENTORY MART
# ============================================================

def build_inventory_mart(spark):

    print("\nBuilding Inventory Mart...")

    # SondaHub inventory
    sondahub = spark.table(
        "silver.silver.sondahub_inventory"
    )

    sondahub_inventory = sondahub.select(
        F.lit("sondahub").alias("source_system"),
        F.col("id").cast("string").alias("inventory_id"),
        F.col("product_id").cast("string").alias("product_id"),
        F.lit(None).cast("string").alias("product_title"),
        F.col("warehouse_id").cast("string").alias("location_id"),
        F.col("on_hand").cast("long").alias("on_hand_quantity"),
        F.col("reserved").cast("long").alias("reserved_quantity"),
        (
            F.col("on_hand") - F.col("reserved")
        ).cast("long").alias("available_quantity"),
        F.col("reorder_point").cast("long").alias("reorder_point")
    )

    # Shopify inventory
    shopify = spark.table(
        "silver.silver.shopify_inventory"
    )

    shopify_inventory = shopify.select(
        F.lit("shopify").alias("source_system"),
        F.col("inventory_item_id").cast("string").alias(
            "inventory_id"
        ),
        F.col("product_id").cast("string").alias("product_id"),
        F.col("product_title"),
        F.col("location_id"),
        F.col("on_hand_quantity").cast("long").alias(
            "on_hand_quantity"
        ),
        F.lit(None).cast("long").alias("reserved_quantity"),
        F.col("available_quantity").cast("long").alias(
            "available_quantity"
        ),
        F.lit(None).cast("long").alias("reorder_point")
    )

    inventory_df = (
        sondahub_inventory
        .unionByName(shopify_inventory)
        .withColumn(
            "stock_status",
            F.when(
                F.col("reorder_point").isNull(),
                F.lit("REORDER_POINT_NOT_CONFIGURED")
            )
            .when(
                F.col("available_quantity") <= F.col("reorder_point"),
                F.lit("REORDER_REQUIRED")
            )
            .otherwise(
                F.lit("STOCK_AVAILABLE")
            )
        )
        .withColumn(
            "gold_processed_at",
            F.current_timestamp()
        )
    )

    return write_gold_table(
        spark,
        inventory_df,
        "gold.gold.inventory_mart"
    )


# ============================================================
# MAIN
# ============================================================

def main():

    spark = create_spark_session()

    try:

        spark.sql(
            "CREATE NAMESPACE IF NOT EXISTS gold.gold"
        )

        print("=" * 65)
        print("RETAIL GOLD MART TRANSFORMATION")
        print("=" * 65)

        sales_count = build_sales_mart(spark)

        customer_count = build_customer_mart(spark)

        inventory_count = build_inventory_mart(spark)

        print("\n" + "=" * 65)
        print("GOLD TRANSFORMATION SUMMARY")
        print("Sales Mart records:", sales_count)
        print("Customer Mart records:", customer_count)
        print("Inventory Mart records:", inventory_count)
        print("Campaign Mart: PENDING - campaign source unavailable")
        print("Status: SUCCESS")
        print("=" * 65)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
