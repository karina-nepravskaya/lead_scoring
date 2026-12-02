"""Clean either the courses or country_groups reference CSV into Parquet."""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F


args = getResolvedOptions(
    sys.argv, ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH", "REFERENCE_NAME"]
)
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

reference_name = args["REFERENCE_NAME"].lower()
if reference_name not in {"courses", "country_groups"}:
    raise ValueError("REFERENCE_NAME must be courses or country_groups")
source_path = args["SOURCE_PATH"].rstrip("/")
target_path = args["TARGET_PATH"].rstrip("/") + "/"

raw = spark.read.option("header", "true").csv(source_path).withColumn(
    "_source_file", F.input_file_name()
)

if reference_name == "courses":
    required = {"course_id", "course_code", "display_name", "list_price_usd"}
    missing = required.difference(raw.columns)
    if missing:
        raise ValueError(f"Courses missing columns: {sorted(missing)}")
    clean = (
        raw.withColumn("course_id", F.upper(F.trim("course_id")))
        .withColumn("course_code", F.trim("course_code"))
        .withColumn("display_name", F.trim("display_name"))
        .withColumn(
            "list_price_usd",
            F.regexp_replace(F.col("list_price_usd"), r"[^0-9.]", "").cast("decimal(12,2)"),
        )
    )
    key = "course_id"
else:
    required = {"iso2", "country_name", "country_group"}
    missing = required.difference(raw.columns)
    if missing:
        raise ValueError(f"Country groups missing columns: {sorted(missing)}")
    clean = (
        raw.withColumn("iso2", F.upper(F.trim("iso2")))
        .withColumn("country_name", F.trim("country_name"))
        .withColumn("country_group", F.trim("country_group"))
    )
    key = "iso2"

dedupe = Window.partitionBy(key).orderBy(F.col("_source_file").desc())
silver = (
    clean.filter(F.col(key).isNotNull())
    .withColumn("_rn", F.row_number().over(dedupe))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

if silver.limit(1).count() == 0:
    raise ValueError(f"Silver {reference_name} is empty after cleaning")

silver.write.mode("overwrite").format("parquet").save(target_path)
print(f"Silver {reference_name} written to {target_path}; rows={silver.count()}")
job.commit()
