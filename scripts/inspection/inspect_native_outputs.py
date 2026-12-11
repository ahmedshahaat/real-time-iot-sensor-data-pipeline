from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2] / "data" / "native_final_clean"
spark = (
    SparkSession.builder
    .appName("InspectCleanIoTSensorOutputs")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

bronze = spark.read.parquet(str(ROOT / "bronze"))
print("=== BRONZE ===")
bronze.agg(
    F.count("*").alias("rows"),
    F.min("offset").alias("first_offset"),
    F.max("offset").alias("last_offset"),
    F.countDistinct(F.struct("partition", "offset")).alias("distinct_kafka_positions"),
).show(truncate=False)

silver = spark.read.parquet(str(ROOT / "silver"))
print("=== SILVER ===")
silver.agg(
    F.count("*").alias("rows"),
    F.countDistinct("ingest_id").alias("distinct_ingest_ids"),
    F.sum(F.col("speed_was_clamped").cast("long")).alias("negative_noise_clamped"),
    F.min("speed_m_s").alias("minimum_clean_speed_m_s"),
    F.min("event_time_utc").alias("first_event_time_utc"),
    F.max("event_time_utc").alias("last_event_time_utc"),
).show(truncate=False)

gold = spark.read.parquet(str(ROOT / "gold"))
print("=== GOLD ===")
gold.agg(
    F.count("*").alias("rows"),
    F.sum(F.col("speed_was_clamped").cast("long")).alias("negative_noise_clamped"),
).show(truncate=False)

quarantine = spark.read.parquet(str(ROOT / "quarantine"))
print("=== QUARANTINE ===")
quarantine.groupBy("quality_reason").count().orderBy(
    F.desc("count"), "quality_reason"
).show(50, truncate=False)

spark.stop()