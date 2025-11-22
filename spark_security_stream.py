from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    count,
    lit,
    when
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType
)

# ==============================
# Spark Session
# ==============================
spark = (
    SparkSession.builder
        .appName("CyberSecurityStream")
        .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "Asia/Riyadh")

# ==============================
# Persistent Storage Root
# ==============================
PERSIST_ROOT = "storage"

ENRICHED_PATH = f"{PERSIST_ROOT}/enriched_events"
BRUTE_PATH    = f"{PERSIST_ROOT}/bruteforce_alerts"
SUSP_PATH     = f"{PERSIST_ROOT}/suspicious_login"
SUDO_PATH     = f"{PERSIST_ROOT}/risky_sudo"

# ==============================
# Kafka Source & Schema
# ==============================
security_schema = StructType([
    StructField("event_id",     StringType(), True),
    StructField("event_type",   StringType(), True),
    StructField("username",     StringType(), True),
    StructField("ip_address",   StringType(), True),
    StructField("hostname",     StringType(), True),
    StructField("source_app",   StringType(), True),
    StructField("status",       StringType(), True),
    StructField("message",      StringType(), True),
    StructField("timestamp",    StringType(), True),   # ISO string
    StructField("geo_country",  StringType(), True),
    StructField("geo_city",     StringType(), True),
    StructField("severity",     StringType(), True),
    StructField("command",      StringType(), True),
    StructField("file_path",    StringType(), True),
    StructField("access_type",  StringType(), True),
])

kafka_bootstrap_servers = "localhost:9092"
kafka_topic = "security_logs"

raw_kafka_df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "latest")
        .load()
)

parsed_events = (
    raw_kafka_df
        .select(from_json(col("value").cast("string"), security_schema).alias("data"))
        .select("data.*")
)

# Convert timestamp string -> proper timestamp column "event_time"
enriched_events_df = (
    parsed_events
        .withColumn("event_time", to_timestamp(col("timestamp")))
)

# ==============================
# Detection Logic
# ==============================

# 1) Suspicious logins (failed login for root/admin/privileged users)
suspicious_login = (
    enriched_events_df
        .filter(
            (col("event_type") == "failed_login") &
            (col("username").isin("root", "admin", "service", "dbuser"))
        )
        .select(
            col("event_id"),
            col("username"),
            col("ip_address"),
            col("hostname"),
            col("severity"),
            col("event_time"),
            lit("suspicious_login").alias("alert_type")
        )
)

# 2) Brute-force detection with WATERMARK (IMPORTANT FIX)
failed_logins = (
    enriched_events_df
        .filter(col("event_type") == "failed_login")
        .withWatermark("event_time", "10 minutes")
)

bruteforce_alerts = (
    failed_logins
        .groupBy(
            window(col("event_time"), "5 minutes"),
            col("ip_address"),
            col("username")
        )
        .agg(count("*").alias("failure_count"))
        .filter(col("failure_count") >= 5)
        .select(
            col("ip_address"),
            col("username"),
            col("failure_count"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            lit("possible_bruteforce").alias("alert_type")
        )
)

# 3) Risky sudo / dangerous commands
dangerous_commands = [
    "rm -rf /var/log/*",
    "iptables -F",
    "passwd root",
    "useradd hacker"
]

risky_sudo = (
    enriched_events_df
        .filter(col("event_type") == "sudo_command")
        .withColumn(
            "is_dangerous",
            when(col("command").isin(dangerous_commands), lit(True)).otherwise(lit(False))
        )
        .filter(col("is_dangerous") == True)
        .select(
            col("event_id"),
            col("username"),
            col("ip_address"),
            col("hostname"),
            col("command"),
            col("severity"),
            col("event_time"),
            lit("suspicious_activity").alias("alert_type")
        )
)

# ==============================
# Console Outputs (for demo)
# ==============================

events_console = (
    enriched_events_df
        .select(
            "event_id",
            "event_type",
            "username",
            "ip_address",
            "hostname",
            "source_app",
            "status",
            "message",
            "timestamp",
            "geo_country",
            "geo_city",
            "severity",
            "command",
            "file_path",
            "access_type",
            "event_time"
        )
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .start()
)

alert_events = suspicious_login.unionByName(risky_sudo, allowMissingColumns=True)

alerts_console = (
    alert_events
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .start()
)

bruteforce_console = (
    bruteforce_alerts
        .writeStream
        .outputMode("append")   # now allowed because of watermark
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .start()
)

# ==============================
# Persistent Storage Sinks
# ==============================

# 1) Store all enriched events
enriched_storage = (
    enriched_events_df
        .writeStream
        .format("parquet")
        .option("path", ENRICHED_PATH)
        .option("checkpointLocation", f"{ENRICHED_PATH}/_checkpoint")
        .outputMode("append")
        .start()
)

# 2) Store brute-force alerts
bruteforce_storage = (
    bruteforce_alerts
        .writeStream
        .format("parquet")
        .option("path", BRUTE_PATH)
        .option("checkpointLocation", f"{BRUTE_PATH}/_checkpoint")
        .outputMode("append")   # also OK now
        .start()
)

# 3) Store suspicious login alerts
suspicious_storage = (
    suspicious_login
        .writeStream
        .format("parquet")
        .option("path", SUSP_PATH)
        .option("checkpointLocation", f"{SUSP_PATH}/_checkpoint")
        .outputMode("append")
        .start()
)

# 4) Store risky sudo alerts
sudo_storage = (
    risky_sudo
        .writeStream
        .format("parquet")
        .option("path", SUDO_PATH)
        .option("checkpointLocation", f"{SUDO_PATH}/_checkpoint")
        .outputMode("append")
        .start()
)

# ==============================
# Keep Streaming Queries Alive
# ==============================
spark.streams.awaitAnyTermination()

