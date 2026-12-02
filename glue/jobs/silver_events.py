"""Normalize Bronze app events (JSONL) into a deduplicated Silver Parquet table."""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType


args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

source_path = args["SOURCE_PATH"].rstrip("/") + "/"
target_path = args["TARGET_PATH"].rstrip("/") + "/"

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_name", StringType(), True),
    StructField("anonymous_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("properties", StructType([
        StructField("lead_id", StringType(), True),
        StructField("form_version", StringType(), True),
    ]), True),
    StructField("event_ts", LongType(), True),
    StructField("page_url", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("context", StructType([
        StructField("page_url", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("userAgent", StringType(), True),
    ]), True),
])

raw = (
    spark.read.schema(schema)
    .option("recursiveFileLookup", "true")
    .json(source_path)
    .withColumn("_source_file", F.input_file_name())
)

event_time_v2 = F.coalesce(
    F.try_to_timestamp(F.col("timestamp"), F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSX")),
    F.try_to_timestamp(F.col("timestamp"), F.lit("yyyy-MM-dd'T'HH:mm:ssX")),
    F.try_to_timestamp(F.col("timestamp"), F.lit("yyyy-MM-dd'T'HH:mm:ss")),
)
event_time_v1 = F.expr("timestamp_millis(event_ts)")

normalized = raw.select(
    F.trim("event_id").alias("event_id"),
    F.lower(F.trim("event_name")).alias("event_name"),
    F.trim("anonymous_id").alias("anonymous_id"),
    F.trim("session_id").alias("session_id"),
    F.upper(F.trim(F.col("properties.lead_id"))).alias("lead_id"),
    F.coalesce(F.col("page_url"), F.col("context.page_url")).alias("page_url"),
    F.coalesce(F.col("referrer"), F.col("context.referrer")).alias("referrer"),
    F.coalesce(F.col("user_agent"), F.col("context.userAgent")).alias("user_agent"),
    F.coalesce(event_time_v2, event_time_v1).alias("event_time_utc"),
    F.regexp_extract("_source_file", r"ingest_month=(\d{4}-\d{2})", 1).alias("ingest_month"),
    F.col("_source_file"),
).filter(F.col("event_id").isNotNull() & F.col("event_time_utc").isNotNull())

dedupe = Window.partitionBy("event_id").orderBy(
    F.col("event_time_utc").desc(), F.col("_source_file").desc()
)
silver = (
    normalized.withColumn("_rn", F.row_number().over(dedupe))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

if silver.limit(1).count() == 0:
    raise ValueError("Silver events is empty after parsing")

silver.write.mode("overwrite").format("parquet").save(target_path)
print(f"Silver events written to {target_path}; rows={silver.count()}")
job.commit()