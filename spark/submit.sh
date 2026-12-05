#!/bin/sh
# spark-submit with the Kafka + Iceberg packages and the "lake" Iceberg REST catalog.
# Usage: spark/submit.sh <script.py> [args...]
set -eu

SPARK_VERSION=4.1.4
ICEBERG_VERSION=1.12.0

exec /opt/spark/bin/spark-submit \
  --master "local[${SPARK_CORES:-4}]" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1536m}" \
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION},org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:${ICEBERG_VERSION},org.apache.iceberg:iceberg-aws-bundle:${ICEBERG_VERSION}" \
  --conf spark.jars.ivy=/ivy \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.defaultCatalog=lake \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=rest \
  --conf "spark.sql.catalog.lake.uri=${ICEBERG_REST_URI}" \
  --conf spark.sql.catalog.lake.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf "spark.sql.catalog.lake.s3.endpoint=${S3_ENDPOINT}" \
  --conf spark.sql.catalog.lake.s3.path-style-access=true \
  --conf spark.sql.catalog.lake.client.region=us-east-1 \
  "$@"
