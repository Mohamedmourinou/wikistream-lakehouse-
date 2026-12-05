"""Iceberg table maintenance: the streaming job commits every 30 s, which leaves many
small files and snapshots. Run it periodically, while the stream keeps writing:

    docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=1g spark \
        /opt/wikistream/spark/submit.sh spark/maintenance.py

(a separate container: a second JVM inside the streaming container could exceed its
memory limit)

- rewrite_data_files: compacts small files (bin-pack) into ~128 MB files;
- rewrite_manifests: merges the manifest files listing those data files;
- expire_snapshots: forgets snapshots older than 1 hour (keeps the last 50),
  so the files they alone reference can be deleted;
- remove_orphan_files: deletes files no snapshot references (failed writes), older
  than 1 day so an in-flight commit is never touched.

Compaction commits concurrently with the stream: Iceberg's optimistic concurrency
retries the loser, and partial-progress commits each partition group on its own.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

TABLES = ["bronze_events", "silver_changes", "quarantine", "gold_wiki_activity_1m"]
NS = "lake.wiki"


def file_stats(spark: SparkSession, table: str) -> tuple[int, float]:
    row = spark.sql(
        f"SELECT count(*) AS n, coalesce(avg(file_size_in_bytes), 0) AS avg_size "
        f"FROM {NS}.{table}.files"
    ).first()
    return row.n, row.avg_size / 1024 / 1024


def main() -> None:
    spark = SparkSession.builder.appName("wikistream-maintenance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    now = datetime.now(timezone.utc)
    expire_before = (now - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    orphans_before = (now - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")

    for table in TABLES:
        name = f"{NS}.{table}"
        files_before, size_before = file_stats(spark, table)
        rewrite = spark.sql(
            f"""CALL lake.system.rewrite_data_files(
                table => '{name}',
                options => map(
                    'min-input-files', '5',
                    'target-file-size-bytes', '134217728',
                    'partial-progress.enabled', 'true'))"""
        ).first()
        spark.sql(f"CALL lake.system.rewrite_manifests(table => '{name}')")
        expired = spark.sql(
            f"""CALL lake.system.expire_snapshots(
                table => '{name}',
                older_than => TIMESTAMP '{expire_before}',
                retain_last => 50)"""
        ).first()
        orphans = spark.sql(
            # prefix_listing: list files with Iceberg's S3FileIO, not a Hadoop FileSystem.
            f"""CALL lake.system.remove_orphan_files(
                table => '{name}',
                older_than => TIMESTAMP '{orphans_before}',
                prefix_listing => true)"""
        ).count()
        files_after, size_after = file_stats(spark, table)
        print(
            f"{table}: files {files_before} -> {files_after} "
            f"(avg {size_before:.2f} -> {size_after:.2f} MB), "
            f"rewritten {rewrite.rewritten_data_files_count} -> {rewrite.added_data_files_count}, "
            f"expired data files {expired.deleted_data_files_count}, orphans removed {orphans}",
            flush=True,
        )
    spark.stop()


if __name__ == "__main__":
    main()
