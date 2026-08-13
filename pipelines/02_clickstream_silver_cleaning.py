from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

# ==============================================================================
# 1. CONFIGURATION & SECRETS
# ==============================================================================
print(" Fetching secure configurations...")

STORAGE_ACCOUNT_NAME = "stecommercelakehouse01" 
BRONZE_BASE_PATH = f"abfss://bronze@{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
SILVER_BASE_PATH = f"abfss://silver@{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
CATALOG = "dbw_ecommerce_lakehouse_01"
SCHEMA = "silver"

print("✅ Secrets loaded successfully!")

# ==============================================================================
# 2. DEFINE EXPLICIT SCHEMA FOR NESTED JSON
# ==============================================================================
clickstream_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("session_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("search_term", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("attribution", StructType([
        StructField("utm_source", StringType(), True),
        StructField("utm_medium", StringType(), True),
        StructField("utm_campaign", StringType(), True)
    ])),
    StructField("device", StructType([
        StructField("platform", StringType(), True),
        StructField("os_version", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("user_agent", StringType(), True)
    ])),
    StructField("location", StructType([
        StructField("country", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lon", DoubleType(), True)
    ]))
])

# ==============================================================================
# 3. READ BRONZE, PARSE JSON, AND FLATTEN
# ==============================================================================
print(" Reading Bronze clickstream data...")

df_silver = (
    spark.read.format("delta").load(f"{BRONZE_BASE_PATH}/clickstream")
    .withColumn("parsed", F.from_json(F.col("json_payload"), clickstream_schema))
    .select(
        F.col("parsed.event_id"),
        F.col("parsed.customer_id"),
        F.col("parsed.session_id"),
        F.col("parsed.event_type"),
        F.col("parsed.product_id"),
        F.col("parsed.search_term"),
        F.col("parsed.event_timestamp").cast(TimestampType()).alias("event_timestamp"),
        F.col("parsed.attribution.utm_source"),
        F.col("parsed.attribution.utm_medium"),
        F.col("parsed.attribution.utm_campaign"),
        F.col("parsed.device.platform"),
        F.col("parsed.device.os_version"),
        F.col("parsed.location.country"),
        F.col("kafka_timestamp").alias("ingestion_timestamp"),
        F.col("partition"),
        F.col("offset"),
        F.current_timestamp().alias("processed_at")
    )
)

# ==============================================================================
# 4. HANDLE THE 5% DUPLICATE event_id EDGE CASE
# ==============================================================================
# Keep first occurrence based on ingestion time to ensure idempotency
print("🔄 Deduplicating clickstream events...")

window_spec = Window.partitionBy("event_id").orderBy(F.col("ingestion_timestamp").asc())

df_deduped = (
    df_silver
    .withColumn("rn", F.row_number().over(window_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# ==============================================================================
# 5. WRITE TO SILVER AS DELTA TABLE
# ==============================================================================
print("💾 Writing to Silver Delta table...")

(
    df_deduped.write
    .format("delta")
    .mode("overwrite")  # Use 'append' for continuous streaming; 'overwrite' safe for batch testing
    .option("mergeSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.clickstream_events")
)

print("✅ Clickstream data successfully parsed, deduplicated, and landed in Silver!")

# ==============================================================================
# 6. VALIDATION & QUALITY CHECKS
# ==============================================================================
print("\n🔍 Running validation checks...")

# Check that files exist in storage
file_count = len(dbutils.fs.ls(f"{SILVER_BASE_PATH}/clickstream_events/"))
print(f"   - Delta files in storage: {file_count}")

# Read back and preview
df_preview = spark.table(f"{CATALOG}.{SCHEMA}.clickstream_events")
print(f"   - Sample rows:")
df_preview.show(5, truncate=False)

# Verify deduplication effectiveness
total_rows = df_preview.count()
unique_events = df_preview.select("event_id").distinct().count()
dup_rate = ((total_rows - unique_events) / total_rows * 100) if total_rows > 0 else 0

print(f"\n📊 Deduplication Report:")
print(f"   - Total Rows: {total_rows}")
print(f"   - Unique Events: {unique_events}")
print(f"   - Duplicate Rate: {dup_rate:.2f}%")

if dup_rate == 0:
    print("   ✅ Perfect! No duplicates detected.")
else:
    print(f"   ⚠️ Warning: {dup_rate:.2f}% duplicate rate found.")