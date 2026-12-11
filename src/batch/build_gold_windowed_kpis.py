from pathlib import Path

from pyspark.sql import SparkSession, functions as F

PROJECT_DIR = Path(__file__).resolve().parents[2]
OUTPUT_ROOT = PROJECT_DIR / "data" / "native_final_clean"
SILVER_PATH = OUTPUT_ROOT / "silver"
GOLD_WINDOWED_PATH = OUTPUT_ROOT / "gold_windowed"

spark = (
    SparkSession.builder
    .appName("BuildIoTWindowedJourneyKPIs")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.parquet(str(SILVER_PATH))

windowed_kpis = (
    silver
    .groupBy(
        "replay_id",
        "site_id",
        "vehicle_id",
        "journey_id",
        F.window(F.col("event_time_utc"), "1 second").alias("event_window"),
    )
    .agg(
        F.count("*").alias("events_in_window"),
        F.avg("acceleration_rms_m_s2").alias("avg_acceleration_rms_m_s2"),
        F.max("acceleration_rms_m_s2").alias("max_acceleration_rms_m_s2"),
        F.max("acceleration_peak_abs_m_s2").alias(
            "max_acceleration_peak_abs_m_s2"
        ),
        F.stddev_samp("acceleration_rms_m_s2").alias(
            "stddev_acceleration_rms_m_s2"
        ),
        F.avg("speed_m_s").alias("avg_speed_m_s"),
        F.max("speed_m_s").alias("max_speed_m_s"),
        F.min("distance_m").alias("min_distance_m"),
        F.max("distance_m").alias("max_distance_m"),
        F.min("sample_index").alias("first_sample_index"),
        F.max("sample_index").alias("last_sample_index"),
        F.sum(F.col("speed_was_clamped").cast("long")).alias(
            "clamped_speed_samples"
        ),
    )
    .select(
        "replay_id",
        "site_id",
        "vehicle_id",
        "journey_id",
        F.col("event_window.start").alias("window_start_utc"),
        F.col("event_window.end").alias("window_end_utc"),
        "events_in_window",
        "avg_acceleration_rms_m_s2",
        "max_acceleration_rms_m_s2",
        "max_acceleration_peak_abs_m_s2",
        "stddev_acceleration_rms_m_s2",
        "avg_speed_m_s",
        "max_speed_m_s",
        "min_distance_m",
        "max_distance_m",
        "first_sample_index",
        "last_sample_index",
        "clamped_speed_samples",
    )
)
windowed_kpis = windowed_kpis.persist()

(
    windowed_kpis.write
    .mode("overwrite")
    .parquet(str(GOLD_WINDOWED_PATH))
)

result_count = windowed_kpis.count()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold windowed output: {GOLD_WINDOWED_PATH}")
print(f"One-second KPI rows: {result_count}")
windowed_kpis.orderBy("replay_id", "window_start_utc").show(
    20, truncate=False
)

windowed_kpis.unpersist()
spark.stop()