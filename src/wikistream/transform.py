"""Spark transformations, shared by the streaming job and the tests.

Every function takes and returns a DataFrame and works the same on a batch or a
streaming DataFrame, so the logic is unit-tested without Kafka.

    Kafka (raw JSON)
      ├─> bronze_events        raw payload + Kafka metadata, nothing dropped
      └─> parse -> quality check
            ├─> quarantine     rejected events + reason
            └─> silver_changes typed, deduplicated changes
                  └─> gold_wiki_activity_1m   per wiki, per minute
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Subset of https://schema.wikimedia.org/#!/primary/jsonschema/mediawiki/recentchange
RECENTCHANGE_SCHEMA = StructType(
    [
        StructField(
            "meta",
            StructType(
                [
                    StructField("id", StringType()),
                    StructField("dt", StringType()),
                    StructField("domain", StringType()),
                    StructField("uri", StringType()),
                ]
            ),
        ),
        StructField("id", LongType()),
        StructField("type", StringType()),
        StructField("namespace", IntegerType()),
        StructField("title", StringType()),
        StructField("comment", StringType()),
        StructField("timestamp", LongType()),
        StructField("user", StringType()),
        StructField("bot", BooleanType()),
        StructField("minor", BooleanType()),
        StructField("patrolled", BooleanType()),
        StructField(
            "length", StructType([StructField("old", LongType()), StructField("new", LongType())])
        ),
        StructField(
            "revision",
            StructType([StructField("old", LongType()), StructField("new", LongType())]),
        ),
        StructField("server_name", StringType()),
        StructField("wiki", StringType()),
        StructField("log_type", StringType()),
        StructField("log_action", StringType()),
    ]
)

CHANGE_TYPES = ("edit", "new", "log", "categorize", "external")
EDIT_TYPES = ("edit", "new")


def kafka_columns() -> list[Column]:
    return [
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    ]


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Keep the payload as received: bronze can always be replayed into silver."""
    return kafka_df.select(
        *kafka_columns(),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload"),
    )


def parse(kafka_df: DataFrame) -> DataFrame:
    """Parse the JSON payload into typed columns (unparseable payloads give nulls)."""
    payload = F.col("value").cast("string")
    rc = F.from_json(payload, RECENTCHANGE_SCHEMA)
    event_time = F.coalesce(
        F.col("rc.meta.dt").cast("timestamp"), F.timestamp_seconds(F.col("rc.timestamp"))
    )
    length_old, length_new = F.col("rc.length.old"), F.col("rc.length.new")
    return kafka_df.select(*kafka_columns(), payload.alias("payload"), rc.alias("rc")).select(
        F.col("rc.meta.id").alias("event_id"),
        event_time.alias("event_time"),
        F.col("rc.wiki").alias("wiki"),
        F.col("rc.meta.domain").alias("domain"),
        F.col("rc.type").alias("change_type"),
        F.col("rc.namespace").alias("namespace"),
        F.col("rc.title").alias("title"),
        F.col("rc.meta.uri").alias("page_url"),
        F.col("rc.user").alias("user_name"),
        F.col("rc.bot").alias("is_bot"),
        F.col("rc.minor").alias("is_minor"),
        F.col("rc.patrolled").alias("is_patrolled"),
        length_old.alias("length_old"),
        length_new.alias("length_new"),
        F.when(length_new.isNotNull(), length_new - F.coalesce(length_old, F.lit(0))).alias(
            "bytes_delta"
        ),
        F.col("rc.revision.old").alias("revision_old"),
        F.col("rc.revision.new").alias("revision_new"),
        F.col("rc.comment").alias("comment"),
        F.col("rc.log_type").alias("log_type"),
        F.col("rc.log_action").alias("log_action"),
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "payload",
    )


def quality_error() -> Column:
    """First failed rule for an event, or null when it is valid."""
    return (
        F.when(F.col("event_id").isNull(), "unparseable_or_missing_id")
        .when(F.col("domain") == "canary", "canary_event")  # Wikimedia monitoring events
        .when(F.col("event_time").isNull(), "missing_event_time")
        .when(F.col("wiki").isNull(), "missing_wiki")
        .when(~F.col("change_type").isin(*CHANGE_TYPES), "unknown_change_type")
        .when(F.col("change_type").isin(*EDIT_TYPES) & F.col("is_bot").isNull(), "missing_bot_flag")
    )


def with_quality(parsed: DataFrame) -> DataFrame:
    return parsed.withColumn("dq_error", quality_error())


def to_silver(checked: DataFrame) -> DataFrame:
    return checked.where(F.col("dq_error").isNull()).drop("dq_error", "payload")


def to_quarantine(checked: DataFrame) -> DataFrame:
    return checked.where(F.col("dq_error").isNotNull()).select(
        "dq_error", "event_id", "event_time", "kafka_partition", "kafka_offset",
        "kafka_timestamp", "payload",
    )  # fmt: skip


def wiki_activity_1m(silver: DataFrame) -> DataFrame:
    """Activity per wiki and per 1-minute event-time window."""
    is_edit = F.col("change_type").isin(*EDIT_TYPES)
    delta = F.col("bytes_delta")
    return (
        silver.groupBy(F.window("event_time", "1 minute").alias("w"), "wiki")
        .agg(
            F.count(F.lit(1)).alias("changes"),
            F.sum(is_edit.cast("int")).alias("edits"),
            F.sum((F.col("change_type") == "new").cast("int")).alias("new_pages"),
            F.sum((is_edit & F.col("is_bot")).cast("int")).alias("bot_edits"),
            F.approx_count_distinct("user_name").alias("editors"),
            F.sum(F.when(delta > 0, delta).otherwise(0)).alias("bytes_added"),
            F.sum(F.when(delta < 0, -delta).otherwise(0)).alias("bytes_removed"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "wiki",
            "changes",
            "edits",
            "new_pages",
            "bot_edits",
            (F.col("edits") - F.col("bot_edits")).alias("human_edits"),
            "editors",
            "bytes_added",
            "bytes_removed",
        )
    )
