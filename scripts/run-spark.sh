#!/usr/bin/env bash
set -e

# Compose:  SPARK_CONTAINER=spark-master SPARK_MASTER_URL=spark://spark-master:7077
# Terraform: SPARK_CONTAINER=spark-master-tf SPARK_MASTER_URL=spark://spark-master-tf:7077
SPARK_CONTAINER="${SPARK_CONTAINER:-spark-master}"
SPARK_MASTER_URL="${SPARK_MASTER_URL:-spark://spark-master:7077}"

# Official spark image user has passwd home /nonexistent; Ivy needs a writable user.home for --packages.
# HOME=/tmp is not enough — pass -Duser.home via SPARK_SUBMIT_OPTS.
# Full path: docker exec does not run the image entrypoint, so PATH may omit /opt/spark/bin.
docker exec -it \
  -e SPARK_SUBMIT_OPTS="-Duser.home=/tmp" \
  -w /opt/spark-app \
  "$SPARK_CONTAINER" /opt/spark/bin/spark-submit \
  --master "$SPARK_MASTER_URL" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 \
  /opt/spark-app/streaming_job.py
