from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, date_format
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1) جلسة Spark
spark = (
    SparkSession.builder
    .appName("CampusRealTimeAnalytics")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "Africa/Algiers")

# 2) شكل الرسالة (schema) نحدده مسبقًا
schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

# 3) القراءة من Kafka
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "campus-events")
    .option("startingOffsets", "earliest")
    .load()
)

# 4) من bytes إلى نص ثم إلى أعمدة
json_events = raw.selectExpr("CAST(value AS STRING) AS json")

parsed = (
    json_events
    .select(from_json(col("json"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp(col("eventTime")))
    .filter(col("event_ts").isNotNull())
)

# 5) نحتفظ بأحداث check-in فقط
checkins = parsed.filter(col("eventType") == "check-in")

# 6) عدّ check-in لكل قسم في نافذة دقيقة (حسب event time)
counts = (
    checkins
    .withWatermark("event_ts", "30 seconds")
    .groupBy(
        window(col("event_ts"), "1 minute"),
        col("department")
    )
    .count()
)

# 7) الإخراج إلى الشاشة مع checkpoint
query = (
    counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/campus-events")
    .start()
)


# ---- Task 5: check-in بعد 08:15 بتوقيت الجزائر ----
late_checkins = (
    checkins
    .withColumn("local_time", date_format(col("event_ts"), "HH:mm:ss"))
    .filter(col("local_time") > "08:15:00")
    .select("studentId", "department", "eventTime", "local_time")
)

late_query = (
    late_checkins.writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/late-checkins")
    .start()
)

spark.streams.awaitAnyTermination()
