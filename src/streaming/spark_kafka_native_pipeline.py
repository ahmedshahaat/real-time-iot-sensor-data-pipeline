import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


PROJECT_DIR = Path(__file__).resolve().parents[2]
OUTPUT_ROOT = PROJECT_DIR / "data" / "native_final_clean"
CHECKPOINT_ROOT = PROJECT_DIR / "checkpoints" / "spark_native_final_clean"
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

ACCELERATION_FIELDS = [
    "left_vz",
    "right_vz",
    "left_vx",
    "right_vx",
    "left_vy",
    "right_vy",
]

ACCELERATION_SCHEMA = StructType(
    [StructField(field, DoubleType(), True) for field in ACCELERATION_FIELDS]
)

EVENT_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType(), True),
        StructField("event_id", StringType(), True),
        StructField("replay_id", StringType(), True),
        StructField("ingest_id", StringType(), True),
        StructField("site_id", StringType(), True),
        StructField("source_file", StringType(), True),
        StructField("vehicle_id", StringType(), True),
        StructField("journey_id", StringType(), True),
        StructField("sample_index", LongType(), True),
        StructField("event_time_unix_s", DoubleType(), True),
        StructField("relative_time_s", DoubleType(), True),
        StructField("acceleration_m_s2", ACCELERATION_SCHEMA, True),
        StructField("speed_m_s", DoubleType(), True),
        StructField("distance_m", DoubleType(), True),
    ]
)

SPEED_NEGATIVE_TOLERANCE_M_S = 0.05
spark = (
    SparkSession.builder
    .appName("IoTSensorNativeKafkaPipeline")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def quality_reason():
    reason = F.when(
        F.col("event").isNull(),
        F.lit("invalid_json_or_schema"),
    )

    required_fields = [
        ("event.schema_version", "missing_schema_version"),
        ("event.event_id", "missing_event_id"),
        ("event.replay_id", "missing_replay_id"),
        ("event.ingest_id", "missing_ingest_id"),
        ("event.site_id", "missing_site_id"),
        ("event.source_file", "missing_source_file"),
        ("event.vehicle_id", "missing_vehicle_id"),
        ("event.journey_id", "missing_journey_id"),
        ("event.sample_index", "missing_sample_index"),
        ("event.event_time_unix_s", "missing_event_time"),
        ("event.relative_time_s", "missing_relative_time"),
        ("event.speed_m_s", "missing_speed"),
        ("event.distance_m", "missing_distance"),
    ]

    for field_path, message in required_fields:
        reason = reason.when(
            F.col(field_path).isNull(),
            F.lit(message),
        )

    for field in ACCELERATION_FIELDS:
        value = F.col(f"event.acceleration_m_s2.{field}")
        reason = reason.when(
            value.isNull() | F.isnan(value),
            F.lit(f"missing_or_nan_acceleration_{field}"),
        )

    numeric_fields = [
        "event.event_time_unix_s",
        "event.relative_time_s",
        "event.speed_m_s",
        "event.distance_m",
    ]
    for field_path in numeric_fields:
        reason = reason.when(
            F.isnan(F.col(field_path)),
            F.lit(f"nan_{field_path.rsplit('.', 1)[-1]}"),
        )

    reason = reason.when(
        F.col("event.schema_version") != 1,
        F.lit("unsupported_schema_version"),
    )
    reason = reason.when(
        F.col("event.event_time_unix_s") <= 0,
        F.lit("invalid_event_time"),
    )
    reason = reason.when(
        F.col("event.speed_m_s") < -SPEED_NEGATIVE_TOLERANCE_M_S,
        F.lit("speed_below_negative_tolerance"),
    )
    return reason


def start_parquet_query(dataframe, zone_name):
    output_path = OUTPUT_ROOT / zone_name
    checkpoint_path = CHECKPOINT_ROOT / zone_name

    return (
        dataframe.writeStream
        .queryName(f"iot_{zone_name}")
        .format("parquet")
        .outputMode("append")
        .option("path", str(output_path))
        .option("checkpointLocation", str(checkpoint_path))
        .trigger(processingTime="1 second")
        .start()
    )


def main():
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "sensor.raw")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "10000")
        .load()
    )

    raw = kafka_stream.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("event_json"),
    )

    parsed = (
        raw
        .withColumn("event", F.from_json(F.col("event_json"), EVENT_SCHEMA))
        .withColumn("quality_reason", quality_reason())
    )

    rejected = parsed.filter(F.col("quality_reason").isNotNull()).select(
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "kafka_key",
        "event_json",
        "quality_reason",
    )
    accepted = parsed.filter(F.col("quality_reason").isNull())

    event_time_us = (
        F.col("event.event_time_unix_s") * F.lit(1_000_000)
    ).cast("long")

    flat_columns = [
        F.col("event.schema_version").alias("schema_version"),
        F.col("event.event_id").alias("event_id"),
        F.col("event.replay_id").alias("replay_id"),
        F.col("event.ingest_id").alias("ingest_id"),
        F.col("event.site_id").alias("site_id"),
        F.col("event.source_file").alias("source_file"),
        F.col("event.vehicle_id").alias("vehicle_id"),
        F.col("event.journey_id").alias("journey_id"),
        F.col("event.sample_index").alias("sample_index"),
        F.col("event.event_time_unix_s").alias("event_time_unix_s"),
        F.timestamp_micros(event_time_us).alias("event_time_utc"),
        F.col("event.relative_time_s").alias("relative_time_s"),
    ]
    for field in ACCELERATION_FIELDS:
        flat_columns.append(
            F.col(f"event.acceleration_m_s2.{field}").alias(field)
        )
    flat_columns.extend(
        [
            F.col("event.speed_m_s").alias("speed_m_s_observed"),
            F.greatest(F.col("event.speed_m_s"), F.lit(0.0)).alias("speed_m_s"),
            (F.col("event.speed_m_s") < 0).alias("speed_was_clamped"),
            F.col("event.distance_m").alias("distance_m"),
        ]
    )

    clean_base = accepted.select(*flat_columns)
    sum_of_squares = sum(
        [F.pow(F.col(field), 2) for field in ACCELERATION_FIELDS],
        F.lit(0.0),
    )
    clean = (
        clean_base
        .withColumn(
            "acceleration_rms_m_s2",
            F.sqrt(sum_of_squares / F.lit(len(ACCELERATION_FIELDS))),
        )
        .withColumn(
            "acceleration_peak_abs_m_s2",
            F.greatest(
                *[F.abs(F.col(field)) for field in ACCELERATION_FIELDS]
            ),
        )
    )

    # Gold contains event-level KPIs; journey-level rollups can be added later.
    gold = clean.select(
        "event_id",
        "replay_id",
        "site_id",
        "vehicle_id",
        "journey_id",
        "sample_index",
        "event_time_utc",
        "acceleration_rms_m_s2",
        "acceleration_peak_abs_m_s2",
        "speed_m_s_observed",
        "speed_m_s",
        "speed_was_clamped",
        "distance_m",
    )

    queries = []
    try:
        queries.append(start_parquet_query(raw, "bronze"))
        queries.append(start_parquet_query(clean, "silver"))
        queries.append(start_parquet_query(gold, "gold"))
        queries.append(start_parquet_query(rejected, "quarantine"))

        print("Spark native pipeline is running.")
        print("Kafka topic: sensor.raw")
        print(f"Parquet output: {OUTPUT_ROOT}")
        print("Streams: bronze, silver, gold, quarantine")
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping Spark pipeline...")
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()