import json
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct, when, count, sum as spark_sum,
    desc
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, BooleanType
)

import redis

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
# "latest" only sees messages after the query starts; use "earliest" for local dev so
# producer can run before Spark. Override with SPARK_KAFKA_STARTING_OFFSETS=latest if needed.
STARTING_OFFSETS = os.environ.get("SPARK_KAFKA_STARTING_OFFSETS", "earliest")

schema = StructType([
    StructField("payment_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("status", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("country", StringType(), True)
])

spark = (
    SparkSession.builder
    .appName("payment-streaming-dashboard")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "raw-payments")
    .option("startingOffsets", STARTING_OFFSETS)
    .load()
)

payments = (
    raw_df
    .selectExpr("CAST(value AS STRING) as json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
    .withColumn(
        "is_suspicious",
        when((col("amount") > 2000) | (col("status") == "DECLINED"), True).otherwise(False)
    )
    .withColumnRenamed("timestamp", "event_time")
)

processed_events = (
    payments.select(
        to_json(
            struct(
                "payment_id",
                "user_id",
                "merchant",
                "amount",
                "currency",
                "event_time",
                "status",
                "payment_method",
                "country",
                "is_suspicious"
            )
        ).alias("value")
    )
)

processed_query = (
    processed_events.writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("topic", "processed-payments")
    .option("checkpointLocation", "/tmp/checkpoints/processed-payments")
    .outputMode("append")
    .start()
)

def write_batch_to_redis(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    print(f"[redis] batch {batch_id}: writing to {REDIS_HOST}:{REDIS_PORT}")

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()

    batch_df.cache()

    totals = batch_df.agg(
        spark_sum("amount").alias("volume"),
        count("*").alias("count"),
        spark_sum(when(col("status") == "APPROVED", 1).otherwise(0)).alias("approved"),
        spark_sum(when(col("status") == "DECLINED", 1).otherwise(0)).alias("declined"),
        spark_sum(when(col("is_suspicious") == True, 1).otherwise(0)).alias("suspicious")
    ).collect()[0]

    pipe.hincrbyfloat("payment_stats", "total_volume", float(totals["volume"] or 0))
    pipe.hincrby("payment_stats", "total_count", int(totals["count"] or 0))
    pipe.hincrby("payment_stats", "approved_count", int(totals["approved"] or 0))
    pipe.hincrby("payment_stats", "declined_count", int(totals["declined"] or 0))
    pipe.hincrby("payment_stats", "suspicious_count", int(totals["suspicious"] or 0))

    user_rows = batch_df.groupBy("user_id").agg(spark_sum("amount").alias("total")).collect()
    for row in user_rows:
        pipe.zincrby("user_totals", float(row["total"]), row["user_id"])

    merchant_rows = batch_df.groupBy("merchant").agg(spark_sum("amount").alias("total")).collect()
    for row in merchant_rows:
        pipe.zincrby("merchant_totals", float(row["total"]), row["merchant"])

    recent_rows = (
        batch_df
        .orderBy(desc("event_time"))
        .limit(20)
        .toJSON()
        .collect()
    )
    for row_json in recent_rows:
        pipe.lpush("recent_transactions", row_json)
    pipe.ltrim("recent_transactions", 0, 99)

    pipe.execute()

    stats = r.hgetall("payment_stats")
    payload = {
        "totalVolume": float(stats.get("total_volume", 0)),
        "totalCount": int(stats.get("total_count", 0)),
        "approvedCount": int(stats.get("approved_count", 0)),
        "declinedCount": int(stats.get("declined_count", 0)),
        "suspiciousCount": int(stats.get("suspicious_count", 0))
    }

    r.publish("dashboard_updates", json.dumps(payload))
    batch_df.unpersist()

redis_query = (
    payments.writeStream
    .foreachBatch(write_batch_to_redis)
    .outputMode("update")
    .option("checkpointLocation", "/tmp/checkpoints/redis-aggregates")
    .start()
)

spark.streams.awaitAnyTermination()