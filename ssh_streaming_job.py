from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType

# 1) Spark session
spark = (
    SparkSession.builder
    .appName("SSHStreamingPipeline")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 2) Schema for JSON coming from Kafka
event_schema = (
    StructType()
    .add("raw_message", StringType())
    .add("ingest_source", StringType())
    .add("ingest_time", StringType())
)

# 3) Read from Kafka topic ssh_logs
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "ssh_logs")
    .option("startingOffsets", "earliest")
    .load()
)

# value is bytes -> string -> JSON -> columns
json_df = kafka_df.select(
    from_json(col("value").cast("string"), event_schema).alias("data")
)

events = json_df.select("data.*")

# 4) Write to console for debugging
console_query = (
    events.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", False)
    .start()
)

# 5) Persist streaming data to Parquet (storage/ssh_stream)
parquet_query = (
    events.writeStream
    .format("parquet")
    .outputMode("append")
    .option("checkpointLocation", "storage/checkpoints/ssh_stream")
    .option("path", "storage/ssh_stream")
    .start()
)

console_query.awaitTermination()

