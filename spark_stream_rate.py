
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.streaming import StreamingQueryListener


# Listener لعرض معدل معالجة Spark
class RateListener(StreamingQueryListener):

    def onQueryStarted(self, event):
        print("Spark rate measurement started")

    def onQueryProgress(self, event):
        p = event.progress
        print(
            f"\n[RATE] Batch: {p.batchId} | "
            f"Input rows: {p.numInputRows} | "
            f"Input rate: {p.inputRowsPerSecond:.2f} events/sec | "
            f"Processing rate: {p.processedRowsPerSecond:.2f} events/sec",
            flush=True
        )

    def onQueryTerminated(self, event):
        print("Spark rate measurement terminated")


spark = (
    SparkSession.builder
    .appName("CampusRateMeasurement")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "Africa/Algiers")

spark.streams.addListener(RateListener())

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
    .withWatermark("event_ts", "30 seconds")
    .groupBy(
        window(col("event_ts"), "1 minute"),
        col("department")
    )
    .count()
)

query = (
    counts.writeStream
    .queryName("rate_measurement")
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "./checkpoint/rate_counts_100")
    .start()
)

query.awaitTermination()
