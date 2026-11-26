from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

import sys

WATERMARK = sys.argv[1] if len(sys.argv) > 1 else "10 seconds"

spark = (
    SparkSession.builder
    .appName(f"WatermarkExperiment-{WATERMARK}")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

spark.conf.set("spark.sql.session.timeZone", "Africa/Algiers")

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    raw.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
    .filter(col("event_ts").isNotNull())
)

checkins = parsed.filter(col("eventType") == "check-in")

counts = (
    checkins
    .withWatermark("event_ts", WATERMARK)
    .groupBy(
        window(col("event_ts"), "1 minute"),
        col("department")
    )
    .count()
)

query = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        f"./checkpoint/watermark_{WATERMARK.replace(' ', '_')}"
    )
    .start()
)

query.awaitTermination()
