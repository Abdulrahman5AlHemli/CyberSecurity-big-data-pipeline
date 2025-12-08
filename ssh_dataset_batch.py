from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LOG_PATH = "data/ssh_dataset/Linux_2k.log"
OUTPUT_PATH = "storage/ssh_linux2k_batch"

spark = (
    SparkSession.builder
    .appName("SSH Linux_2k batch ingest")
    .getOrCreate()
)

# 1) Read raw log file as a DataFrame (one column: value)
raw_df = spark.read.text(LOG_PATH).withColumnRenamed("value", "raw_message")

# Example line:
# Jun 15 16:16:02 combo sshd(pam_unix)[10999]: authentication failure; logname= uid=0 euid=0 tty=NODEVssh ruser= rhost=218.188.2.4  user=root
#
# month  day time      host  program                     message
# Jun    15  16:16:02  combo sshd(pam_unix)[10999]:      authentication failure; ...

pattern = r"^(\w{3})\s+(\d{1,2})\s+(\d{2}:\d{2}:\d{2})\s+(\S+)\s+(\S+?):\s+(.*)$"

parsed = (
    raw_df
    .withColumn("month",    F.regexp_extract("raw_message", pattern, 1))
    .withColumn("day",      F.regexp_extract("raw_message", pattern, 2))
    .withColumn("time",     F.regexp_extract("raw_message", pattern, 3))
    .withColumn("hostname", F.regexp_extract("raw_message", pattern, 4))
    .withColumn("program",  F.regexp_extract("raw_message", pattern, 5))
    .withColumn("message",  F.regexp_extract("raw_message", pattern, 6))
)
# ❗ important: remove malformed / non-log lines
parsed = parsed.filter(F.col("month") != "")

# Build a proper timestamp (assume some dummy year like 2025 – doesn’t matter for the project)
parsed = parsed.withColumn(
    "event_time",
    F.to_timestamp(
        F.concat_ws(" ", F.lit("2025"), "month", "day", "time"),
        "yyyy MMM d HH:mm:ss",
    ),
)

# Extract source IP (rhost=1.2.3.4)
ip_pattern = r"rhost=([\d\.]+)"
parsed = parsed.withColumn("src_ip", F.regexp_extract("message", ip_pattern, 1))

# Extract username (user=name)
user_pattern = r"user=([^\s]+)"
parsed = parsed.withColumn("username", F.regexp_extract("message", user_pattern, 1))

# Outcome: rough classification based on message
parsed = parsed.withColumn(
    "outcome",
    F.when(F.lower(F.col("message")).contains("authentication failure"), F.lit("failed"))
     .when(F.lower(F.col("message")).contains("session opened"), F.lit("success"))
     .when(F.lower(F.col("message")).contains("session closed"), F.lit("closed"))
     .otherwise(F.lit(None))
)




# Add a generic event_type + ingest metadata so it matches the “pipeline style”
parsed = (
    parsed
    .withColumn("event_type", F.lit("linux_auth"))
    .withColumn("ingest_source", F.lit("Linux_2k_dataset"))
    .withColumn("ingest_time", F.current_timestamp())
)

# Select and order columns nicely
final_cols = [
    "event_type",
    "event_time",
    "hostname",
    "program",
    "username",
    "src_ip",
    "outcome",
    "message",
    "raw_message",
    "ingest_source",
    "ingest_time",
]

final_df = parsed.select(*final_cols)

# 2) Write to Parquet (this is the real “product” of Option A)
final_df.write.mode("overwrite").parquet(OUTPUT_PATH)

spark.stop()

