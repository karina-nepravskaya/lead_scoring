"""Normalize Bronze payment attempts and refunds into Silver Parquet."""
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
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

source_path = args["SOURCE_PATH"].rstrip("/") + "/"
target_path = args["TARGET_PATH"].rstrip("/") + "/"

raw = (
    spark.read.option("header", "true").option("multiLine", "true")
    .option("quote", '"').option("escape", '"').csv(source_path)
    .withColumn("_source_file", F.input_file_name())
)
required = {
    "payment_id", "lead_ref", "email", "course_id", "amount", "currency",
    "status", "original_payment_id", "created_at",
}
missing = required.difference(raw.columns)
if missing:
    raise ValueError(f"Payments missing columns: {sorted(missing)}")

digits = F.regexp_extract(F.upper(F.trim("lead_ref")), r"^L?-?0*([0-9]+)$", 1)
clean = (
    raw.withColumn("payment_id", F.upper(F.trim("payment_id")))
    .withColumn("lead_id", F.when(digits != "", F.concat(F.lit("L"), F.lpad(digits, 7, "0"))))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("course_id", F.upper(F.trim("course_id")))
    .withColumn("currency", F.upper(F.trim("currency")))
    .withColumn("status", F.lower(F.trim("status")))
    .withColumn("original_payment_id", F.upper(F.trim("original_payment_id")))
    .withColumn(
        "amount",
        F.regexp_replace(F.col("amount"), r"[^0-9.-]", "").cast("decimal(12,2)"),
    )
    .withColumn(
        "payment_time_utc",
        F.coalesce(
            F.try_to_timestamp(F.col("created_at"), F.lit("yyyy-MM-dd'T'HH:mm:ssX")),
            F.try_to_timestamp(F.col("created_at"), F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSX")),
            F.try_to_timestamp(F.col("created_at"), F.lit("yyyy-MM-dd HH:mm:ss")),
        ),
    )
    .filter(F.col("payment_id").isNotNull() & F.col("payment_time_utc").isNotNull())
)

dedupe = Window.partitionBy("payment_id").orderBy(
    F.col("payment_time_utc").desc(), F.col("_source_file").desc()
)
silver = (
    clean.withColumn("_rn", F.row_number().over(dedupe))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "lead_ref", "created_at")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

if silver.limit(1).count() == 0:
    raise ValueError("Silver payments is empty after cleaning")

silver.write.mode("overwrite").format("parquet").save(target_path)
print(f"Silver payments written to {target_path}; rows={silver.count()}")
job.commit()
