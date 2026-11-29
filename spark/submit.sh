#!/usr/bin/env bash
# Lance un job Spark avec les paquets Hudi, S3A (MinIO) et Kafka.
# Usage : submit.sh /opt/adia11/spark/jobs/<job>.py [arguments du job]
set -euo pipefail

JOB="$1"
shift || true

PACKAGES="org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,\
org.apache.hadoop:hadoop-aws:3.3.4,\
com.amazonaws:aws-java-sdk-bundle:1.12.262,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

exec spark-submit \
  --master "${SPARK_MASTER:-local[2]}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" \
  --packages "${PACKAGES}" \
  --conf spark.jars.ivy=/home/airflow/.ivy2 \
  "${JOB}" "$@"
