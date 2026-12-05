"""Spark Structured Streaming job: Kafka -> Iceberg (bronze, silver, quarantine, gold).

Started by spark/submit.sh inside the spark container. Four streaming queries share
one Spark application; each has its own checkpoint, so each restarts exactly where
it stopped (Iceberg commits + Kafka offsets in the checkpoint = exactly-once).
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from wikistream import transform

KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "wiki.recentchange.raw")
CHECKPOINTS = os.environ.get("CHECKPOINT_DIR", "/checkpoints")
TRIGGER = os.environ.get("TRIGGER_INTERVAL", "30 seconds")
WATERMARK = os.environ.get("WATERMARK_DELAY", "3 minutes")
NS = "lake.wiki"

# Streaming commits every 30 s: keep the metadata from growing without bound.
TABLE_PROPS = """
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '100'
"""

DDL = [
    f"CREATE NAMESPACE IF NOT EXISTS {NS}",
    f"""CREATE TABLE IF NOT EXISTS {NS}.bronze_events (
        kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP,
        kafka_key STRING, payload STRING)
      USING iceberg PARTITIONED BY (days(kafka_timestamp)) TBLPROPERTIES ({TABLE_PROPS})""",
    f"""CREATE TABLE IF NOT EXISTS {NS}.silver_changes (
        event_id STRING, event_time TIMESTAMP, wiki STRING, domain STRING,
        change_type STRING, namespace INT, title STRING, page_url STRING,
        user_name STRING, is_bot BOOLEAN, is_minor BOOLEAN, is_patrolled BOOLEAN,
        length_old BIGINT, length_new BIGINT, bytes_delta BIGINT,
        revision_old BIGINT, revision_new BIGINT, comment STRING,
        log_type STRING, log_action STRING,
        kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP)
      USING iceberg PARTITIONED BY (days(event_time)) TBLPROPERTIES ({TABLE_PROPS})""",
    f"""CREATE TABLE IF NOT EXISTS {NS}.quarantine (
        dq_error STRING, event_id STRING, event_time TIMESTAMP,
        kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP, payload STRING)
      USING iceberg PARTITIONED BY (days(kafka_timestamp)) TBLPROPERTIES ({TABLE_PROPS})""",
    f"""CREATE TABLE IF NOT EXISTS {NS}.gold_wiki_activity_1m (
        window_start TIMESTAMP, window_end TIMESTAMP, wiki STRING,
        changes BIGINT, edits BIGINT, new_pages BIGINT, bot_edits BIGINT,
        human_edits BIGINT, editors BIGINT, bytes_added BIGINT, bytes_removed BIGINT)
      USING iceberg PARTITIONED BY (days(window_start)) TBLPROPERTIES ({TABLE_PROPS})""",
]


def write(df, table: str, name: str):
    return (
        df.writeStream.format("iceberg")
        .outputMode("append")
        .trigger(processingTime=TRIGGER)
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .option("fanout-enabled", "true")  # rows of several partitions in one micro-batch
        .queryName(name)
        .toTable(f"{NS}.{table}")
    )


def main() -> None:
    spark = SparkSession.builder.appName("wikistream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for statement in DDL:
        spark.sql(statement)

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 100_000)  # bounded catch-up after downtime
        .option("failOnDataLoss", "false")  # Kafka retention may expire unread data
        .load()
    )

    checked = transform.with_quality(transform.parse(kafka))
    # One watermark for both stateful steps: events later than this are dropped.
    # - deduplication: reconnections replay a few events with the same event id;
    # - gold: a 1-minute window is written once the watermark passes its end.
    silver = (
        transform.to_silver(checked)
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    gold = transform.wiki_activity_1m(silver)

    write(transform.to_bronze(kafka), "bronze_events", "bronze")
    write(silver, "silver_changes", "silver")
    write(transform.to_quarantine(checked), "quarantine", "quarantine")
    write(gold, "gold_wiki_activity_1m", "gold")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
