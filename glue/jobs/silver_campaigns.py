"""Clean and deduplicate Bronze marketing campaigns."""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F


args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

source_path = args["SOURCE_PATH"].rstrip("/") + "/"
target_path = args["TARGET_PATH"].rstrip("/") + "/"
raw = spark.read.option("header", "true").csv(source_path).withColumn(
    "_source_file", F.input_file_name()
)
required = {"campaign_id", "campaign_name", "channel"}
missing = required.difference(raw.columns)
if missing:
    raise ValueError(f"Campaigns missing columns: {sorted(missing)}")

clean = (
    raw.withColumn("campaign_id", F.lower(F.trim("campaign_id")))
    .withColumn("campaign_name", F.trim("campaign_name"))
    .withColumn("channel", F.lower(F.trim("channel")))
    .withColumn("_tokens", F.split(F.col("campaign_name"), r"\s*\|\s*"))
    .withColumn("_media_token", F.lower(F.regexp_replace(F.element_at("_tokens", 2), r"[^a-z]", "")))
    .withColumn("_search_token", F.lower(F.regexp_replace(F.element_at("_tokens", 3), r"[^a-z]", "")))
    .withColumn(
        "media_type",
        F.when(F.col("_media_token").isin("brand", "branded"), "branded")
        .when(F.col("_media_token").isin("nonbrand", "nonbranded"), "non_branded"),
    )
    .withColumn(
        "search_type",
        F.when(F.col("_search_token").isin("brand"), "brand")
        .when(F.col("_search_token").isin("generic", "gen"), "generic")
        .when(F.col("_search_token").isin("competitor", "comp"), "competitor"),
    )
    .filter(F.col("campaign_id").isNotNull() & F.col("campaign_name").isNotNull())
)

dedupe = Window.partitionBy("campaign_id").orderBy(F.col("_source_file").desc())
silver = (
    clean.withColumn("_rn", F.row_number().over(dedupe))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_tokens", "_media_token", "_search_token")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

if silver.limit(1).count() == 0:
    raise ValueError("Silver campaigns is empty after cleaning")

silver.write.mode("overwrite").format("parquet").save(target_path)
print(f"Silver campaigns written to {target_path}; rows={silver.count()}")
job.commit()
