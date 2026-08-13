from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, TimestampType

# ==============================================================================
# 1. CONFIGURATION & SECRETS
# ==============================================================================
print("🔐 Fetching secure configurations...")

# Fetch secrets from Databricks Secret Scope
EVENT_HUB_NAMESPACE = "evh-ecommerce-ns-01.servicebus.windows.net:9093"
EVENT_HUB_NAME = "clickstream"
EH_CONN_STR = dbutils.secrets.get(scope="ecommerce-secrets", key="event-hub-conn")

BRONZE_BASE_PATH = "abfss://bronze@stecommercelakehouse01.dfs.core.windows.net"
CATALOG = "dbw_ecommerce_lakehouse_01"
SCHEMA = "bronze"

print("✅ Secrets loaded successfully!")

# ==============================================================================
# 2. KAFKA / EVENT HUBS CONFIGURATION
# ==============================================================================
kafka_options = {
    "kafka.bootstrap.servers": EVENT_HUB_NAMESPACE,
    "subscribe": EVENT_HUB_NAME,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        f'org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="$ConnectionString" password="{EH_CONN_STR}";'
    ),
    "startingOffsets": "earliest",
    "failOnDataLoss": "false",
    "maxOffsetsPerTrigger": "10000",
    "kafka.request.timeout.ms": "60000"
}

print(f"📡 Kafka options configured for Event Hub: {EVENT_HUB_NAME}")

# ==============================================================================
# 3. STREAMING PIPELINE
# ==============================================================================
try:
    # Read stream from Event Hubs
    raw_stream = spark.readStream.format("kafka").options(**kafka_options).load()
    
    print(" Raw stream schema:")
    raw_stream.printSchema()
    
    # Parse and structure the JSON payload
    structured_stream = (
        raw_stream
        .selectExpr(
            "CAST(value AS STRING) as json_payload", 
            "timestamp as kafka_timestamp", 
            "partition", 
            "offset"
        )
        .withColumn("_ingested_at", F.current_timestamp())
    )
    
    # Write to Delta Lake Bronze layer with checkpointing
    query = (
        structured_stream
        .writeStream
        .format("delta")
        .option("checkpointLocation", f"{BRONZE_BASE_PATH}/_checkpoints/clickstream")
        .outputMode("append")
        .trigger(availableNow=True)  # Micro-batch: process all available data then stop
        .start(f"{BRONZE_BASE_PATH}/clickstream")
    )
    
    # Wait for the micro-batch to complete
    query.awaitTermination()
    
    # Register the Bronze table in Unity Catalog for discoverability
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.clickstream_raw
        USING DELTA
        LOCATION '{BRONZE_BASE_PATH}/clickstream'
    """)
    
    print("✅ Streaming batch complete!")
    print(f"   - Data written to: {BRONZE_BASE_PATH}/clickstream")
    print(f"   - Table registered: {CATALOG}.{SCHEMA}.clickstream_raw")
    print(f"   - Checkpoint location: {BRONZE_BASE_PATH}/_checkpoints/clickstream")

except Exception as e:
    print(f"❌ Streaming pipeline failed: {e}")
    raise