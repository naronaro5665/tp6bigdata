

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    date_format
)
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType
)


WINDOW_DURATION = "2 minutes"
SLIDE_DURATION = "1 minute"
WATERMARK = "30 seconds"
TRIGGER = None
tag = (
    WINDOW_DURATION.replace(" ", "")
    + "_"
    + str(SLIDE_DURATION).replace(" ", "")
    + "_"
    + WATERMARK.replace(" ", "")
    + "_"
    + str(TRIGGER).replace(" ", "")
)

print(
    "CONFIG:",
    WINDOW_DURATION,
    SLIDE_DURATION,
    WATERMARK,
    TRIGGER,
    "| tag:",
    tag
)

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("TP06-CampusEventsStreaming")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Algeria local time
spark.conf.set(
    "spark.sql.session.timeZone",
    "Africa/Algiers"
)

# ============================================================
# KAFKA SOURCE
# ============================================================

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "latest")
    .load()
)

# ============================================================
# JSON SCHEMA
# ============================================================

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

# ============================================================
# PARSE JSON AND CONVERT EVENT TIME
# ============================================================

events = (
    raw
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("event"))
    .select("event.*")
    .withColumn(
        "event_ts",
        to_timestamp(col("eventTime"))
    )
    .filter(col("event_ts").isNotNull())
)

# ============================================================
# CHECK-IN EVENTS
# ============================================================

checkins = events.filter(
    col("eventType") == "check-in"
)

# ============================================================
# TASK 3: WINDOWED AGGREGATION
# ============================================================

checkins_watermarked = checkins.withWatermark(
    "event_ts",
    WATERMARK
)

# Tumbling window if SLIDE_DURATION is None
if SLIDE_DURATION is None:

    counts = (
        checkins_watermarked
        .groupBy(
            window(
                col("event_ts"),
                WINDOW_DURATION
            ),
            col("department")
        )
        .count()
    )

# Sliding window if SLIDE_DURATION is specified
else:

    counts = (
        checkins_watermarked
        .groupBy(
            window(
                col("event_ts"),
                WINDOW_DURATION,
                SLIDE_DURATION
            ),
            col("department")
        )
        .count()
    )

# ============================================================
# TASK 3 + TASK 4: STREAMING QUERY
# ============================================================

w = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        f"./checkpoint/counts_{tag}"
    )
)

# Trigger interval experiment
if TRIGGER:
    w = w.trigger(
        processingTime=TRIGGER
    )

w.start()

# ============================================================
# TASK 5: LATE CHECK-INS AFTER 08:15 (ALGERIA TIME)
# ============================================================

late = (
    checkins
    .withColumn(
        "local_time",
        date_format(col("event_ts"), "HH:mm:ss")
    )
    .filter(
        col("local_time") > "08:15:00"
    )
    .select(
        "studentId",
        "department",
        "eventTime",
        "local_time"
    )
)

late_query = (
    late.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "./checkpoint/late-checkins"
    )
    .start()
)

# ============================================================
# KEEP STREAMING APPLICATION RUNNING
# ============================================================

spark.streams.awaitAnyTermination()
