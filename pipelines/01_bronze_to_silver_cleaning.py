from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, TimestampType

# Initialize Spark Session (Required for standalone .py files)
spark = SparkSession.builder \
    .appName("BronzeToSilverCleaning") \
    .getOrCreate()

# -------------------------------------------------------------------------
# CONFIGURATION
# -------------------------------------------------------------------------
STORAGE_ACCOUNT_NAME = "stecommercelakehouse01"
BRONZE_BASE_PATH = f"abfss://bronze@{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
SILVER_BASE_PATH = f"abfss://silver@{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
CATALOG_SCHEMA_PREFIX = "dbw_ecommerce_lakehouse_01.silver"

def deduplicate_and_save(df, primary_key, table_name):
    """Deduplicates data based on ingestion timestamp and saves as Delta."""
    window_spec = Window.partitionBy(primary_key).orderBy(F.col("_ingested_ts").desc())
    
    (
        df
        .withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .drop("rn", "_ingested_ts")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{SILVER_BASE_PATH}/{table_name}")
    )
    print(f"✔ Saved & Deduplicated: Silver {table_name.capitalize()} Delta Table")

# -------------------------------------------------------------------------
# 1. CUSTOMERS
# -------------------------------------------------------------------------
print("Processing Customers...")
df_cust = spark.read.format("parquet").load(f"{BRONZE_BASE_PATH}/customers/")

df_cust_prep = (
    df_cust
    .withColumn("_ingested_ts", F.col("_ingested_at").cast(TimestampType()))
    .withColumn("full_name", F.trim(F.col("full_name")))
    .withColumn("first_name", F.split(F.col("full_name"), " ").getItem(0))
    .withColumn("last_name", F.expr("substring(full_name, length(first_name) + 2)"))
    .withColumn("email", F.lower(F.trim(F.col("email"))))
    .withColumn("phone_number", F.trim(F.col("phone_number")))
    .withColumn("city", F.trim(F.col("city")))
    .withColumn("country", F.trim(F.col("country")))
    .withColumn("loyalty_tier", F.upper(F.trim(F.col("loyalty_tier"))))
    .withColumn("signup_channel", F.upper(F.trim(F.col("signup_channel"))))
    .withColumn("_processed_at", F.current_timestamp())
)
deduplicate_and_save(df_cust_prep, "customer_id", "customers")

# -------------------------------------------------------------------------
# 2. PRODUCTS
# -------------------------------------------------------------------------
print("Processing Products...")
df_prod = spark.read.format("parquet").load(f"{BRONZE_BASE_PATH}/products/")

df_prod_prep = (
    df_prod
    .withColumn("_ingested_ts", F.col("_ingested_at").cast(TimestampType()))
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("product_name", F.trim(F.col("product_name")))
    .withColumn("category", F.trim(F.col("category")))
    .withColumn("brand", F.trim(F.col("brand")))
    .withColumn("cost_price", F.col("cost_price").cast(DoubleType()))
    .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
    .withColumn("_processed_at", F.current_timestamp())
)
deduplicate_and_save(df_prod_prep, "product_id", "products")

# -------------------------------------------------------------------------
# 3. ORDERS
# -------------------------------------------------------------------------
print("Processing Orders...")
df_orders = spark.read.format("parquet").load(f"{BRONZE_BASE_PATH}/orders/")

df_orders_prep = (
    df_orders
    .withColumn("_ingested_ts", F.col("_ingested_at").cast(TimestampType()))
    .withColumn("order_id", F.trim(F.col("order_id")))
    .withColumn("order_status", F.upper(F.trim(F.col("order_status"))))
    .withColumn("order_source", F.upper(F.trim(F.col("order_source"))))
    .withColumn("subtotal_amount", F.col("subtotal_amount").cast(DoubleType()))
    .withColumn("discount_amount", F.col("discount_amount").cast(DoubleType()))
    .withColumn("tax_amount", F.col("tax_amount").cast(DoubleType()))
    .withColumn("shipping_cost", F.col("shipping_cost").cast(DoubleType()))
    .withColumn("total_amount", F.col("total_amount").cast(DoubleType()))
    .withColumn("shipping_city", F.trim(F.col("shipping_city")))
    .withColumn("_processed_at", F.current_timestamp())
)
deduplicate_and_save(df_orders_prep, "order_id", "orders")

# -------------------------------------------------------------------------
# 4. ORDER ITEMS
# -------------------------------------------------------------------------
print("Processing Order Items...")
df_items = spark.read.format("parquet").load(f"{BRONZE_BASE_PATH}/order_items/")

df_items_prep = (
    df_items
    .withColumn("_ingested_ts", F.col("_ingested_at").cast(TimestampType()))
    .withColumn("order_id", F.trim(F.col("order_id")))
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
    .withColumn("item_discount", F.col("item_discount").cast(DoubleType()))
    .withColumn("subtotal", F.col("subtotal").cast(DoubleType()))
    .withColumn("_processed_at", F.current_timestamp())
)
deduplicate_and_save(df_items_prep, "item_id", "order_items")

# -------------------------------------------------------------------------
# 5. PAYMENTS
# -------------------------------------------------------------------------
print("Processing Payments...")
df_pay = spark.read.format("parquet").load(f"{BRONZE_BASE_PATH}/payments/")

df_pay_prep = (
    df_pay
    .withColumn("_ingested_ts", F.col("_ingested_at").cast(TimestampType()))
    .withColumn("payment_id", F.trim(F.col("payment_id")))
    .withColumn("order_id", F.trim(F.col("order_id")))
    .withColumn("payment_method", F.upper(F.trim(F.col("payment_method"))))
    .withColumn("payment_status", F.upper(F.trim(F.col("payment_status"))))
    .withColumn("transaction_reference", F.trim(F.col("transaction_reference")))
    .withColumn("amount", F.col("amount").cast(DoubleType()))
    .withColumn("_processed_at", F.current_timestamp())
)
deduplicate_and_save(df_pay_prep, "payment_id", "payments")

# ==============================================================================
# DELTA LAKE OPTIMIZATION & MAINTENANCE
# ==============================================================================
print("\n🚀 Starting Delta Lake optimization...")

# 1. OPTIMIZE with Z-ORDER for faster queries
print("Optimizing fact tables with Z-ORDER...")
spark.sql(f"OPTIMIZE {CATALOG_SCHEMA_PREFIX}.orders ZORDER BY (customer_id, created_at)")
spark.sql(f"OPTIMIZE {CATALOG_SCHEMA_PREFIX}.order_items ZORDER BY (order_id, product_id)")
spark.sql(f"OPTIMIZE {CATALOG_SCHEMA_PREFIX}.payments ZORDER BY (order_id, payment_timestamp)")

# 2. VACUUM to remove old files (saves storage costs)
print("Vacuuming old files to save storage costs...")
spark.sql(f"VACUUM {CATALOG_SCHEMA_PREFIX}.orders RETAIN 168 HOURS")
spark.sql(f"VACUUM {CATALOG_SCHEMA_PREFIX}.order_items RETAIN 168 HOURS")
spark.sql(f"VACUUM {CATALOG_SCHEMA_PREFIX}.payments RETAIN 168 HOURS")

print("\n✅ Delta Lake optimization complete!")
print("   - Queries will now run faster")
print("   - Storage costs reduced")
print("   - 7-day time travel history preserved")