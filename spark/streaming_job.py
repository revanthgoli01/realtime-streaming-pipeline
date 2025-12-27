from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count
from pyspark.sql.types import StructType, StringType, IntegerType, LongType
import redis

spark = (
    SparkSession.builder
    .appName("RealTimeClickstream")
    .getOrCreate()
)

schema = StructType() \
    .add("event_id", StringType()) \
    .add("user_id", IntegerType()) \
    .add("page", StringType()) \
    .add("timestamp", LongType())

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "clickstream")
    .option("startingOffsets", "latest")
    .load()
)

parsed = (
    df.select(from_json(col("value").cast("string"), schema).alias("data"))
      .select("data.*")
      .withColumn("event_time", (col("timestamp") / 1000).cast("timestamp"))
)

agg = (
    parsed
    .withWatermark("event_time", "2 minutes")
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("page")
    )
    .agg(count("*").alias("hits"))
)

def write_to_redis(batch_df, batch_id):
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    for row in batch_df.collect():
        key = f"{row['page']}:{row['window']['start']}"
        r.set(key, row["hits"])

query = (
    agg.writeStream
    .foreachBatch(write_to_redis)
    .outputMode("update")
    .option("checkpointLocation", "/tmp/checkpoints")
    .start()
)

query.awaitTermination()
