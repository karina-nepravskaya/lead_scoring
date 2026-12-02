"""Build the model-ready Gold lead table from the project's Silver Parquet tables."""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F


PARAMETERS = [
    "JOB_NAME",
    "LEADS_PATH",
    "EVENTS_PATH",
    "PAYMENTS_PATH",
    "CAMPAIGNS_PATH",
    "COURSES_PATH",
    "COUNTRY_GROUPS_PATH",
    "TARGET_PATH",
]
args = getResolvedOptions(sys.argv, PARAMETERS)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)


def s3_path(argument_name):
    return args[argument_name].rstrip("/") + "/"


leads_path = s3_path("LEADS_PATH")
events_path = s3_path("EVENTS_PATH")
payments_path = s3_path("PAYMENTS_PATH")
campaigns_path = s3_path("CAMPAIGNS_PATH")
courses_path = s3_path("COURSES_PATH")
country_groups_path = s3_path("COUNTRY_GROUPS_PATH")
target_path = s3_path("TARGET_PATH")

leads_raw = spark.read.parquet(leads_path)
events = spark.read.parquet(events_path)
payments = spark.read.parquet(payments_path)
campaigns = spark.read.parquet(campaigns_path)
courses = spark.read.parquet(courses_path)
country_groups = spark.read.parquet(country_groups_path)

required_lead_columns = {
    "lead_id", "created_at", "email", "first_name", "program", "quoted_price",
    "country", "work_exp", "education", "preferred_start_date",
}
missing = required_lead_columns.difference(leads_raw.columns)
if missing:
    raise ValueError(f"Silver CRM is missing columns: {sorted(missing)}")

required_event_columns = {
    "event_id", "event_name", "session_id", "lead_id", "event_time_utc",
    "page_url", "user_agent",
}
missing = required_event_columns.difference(events.columns)
if missing:
    raise ValueError(f"Silver events is missing columns: {sorted(missing)}")

required_payment_columns = {
    "payment_id", "lead_id", "status", "original_payment_id", "payment_time_utc",
}
missing = required_payment_columns.difference(payments.columns)
if missing:
    raise ValueError(f"Silver payments is missing columns: {sorted(missing)}")

required_campaign_columns = {"campaign_id", "media_type", "search_type"}
missing = required_campaign_columns.difference(campaigns.columns)
if missing:
    raise ValueError(f"Silver campaigns is missing columns: {sorted(missing)}")

required_course_columns = {"course_id", "course_code", "display_name"}
missing = required_course_columns.difference(courses.columns)
if missing:
    raise ValueError(f"Silver courses is missing columns: {sorted(missing)}")

required_country_columns = {"iso2", "country_group"}
missing = required_country_columns.difference(country_groups.columns)
if missing:
    raise ValueError(f"Silver country_groups is missing columns: {sorted(missing)}")

# Defensive CRM contract: one latest, non-test record per lead.
leads = (
    leads_raw
    .withColumn("lead_id", F.upper(F.trim("lead_id")))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("created_at", F.col("created_at").cast("timestamp"))
    .withColumn("preferred_start_date", F.col("preferred_start_date").cast("date"))
    .withColumn("program", F.upper(F.trim("program")))
    .withColumn("country", F.upper(F.trim("country")))
    .filter(F.col("lead_id").isNotNull())
    .filter(
        ~(
            F.lower(F.col("email")).rlike(r"@(example\.com|test\.com)$")
            | F.lower(F.coalesce(F.col("first_name"), F.lit(""))).isin("test", "qa")
        )
    )
)

duplicate_leads = (
    leads.groupBy("lead_id").count().filter(F.col("count") > 1).limit(1).count()
)
if duplicate_leads:
    raise ValueError("Silver CRM contract violation: lead_id is not unique")

# Map all documented CRM program spellings to the canonical course code.
def course_key(column):
    return F.regexp_replace(F.upper(F.trim(column)), r"[^A-Z0-9]", "")


program_key = course_key(
    F.regexp_replace(F.col("program"), r"(?i)\s+CERTIFICATE$", "")
)
course_aliases = (
    courses.select(
        F.col("course_code"),
        F.explode(
            F.array(
                course_key(F.col("course_id")),
                course_key(F.col("course_code")),
                course_key(F.col("display_name")),
            )
        ).alias("_course_key"),
    )
    .filter(F.col("_course_key") != "")
    .dropDuplicates(["_course_key"])
)

# Find the first page_view for the session that submitted the lead form.
submit_window = Window.partitionBy("lead_id").orderBy(
    F.col("event_time_utc").asc(), F.col("event_id").asc()
)
submissions = (
    events.filter(
        (F.col("event_name") == "lead_form_submit")
        & F.col("lead_id").isNotNull()
        & F.col("session_id").isNotNull()
    )
    .withColumn("_rn", F.row_number().over(submit_window))
    .filter(F.col("_rn") == 1)
    .select("lead_id", "session_id")
)

landing_window = Window.partitionBy("session_id").orderBy(
    F.col("event_time_utc").asc(), F.col("event_id").asc()
)
landings = (
    events.filter((F.col("event_name") == "page_view") & F.col("session_id").isNotNull())
    .withColumn("_rn", F.row_number().over(landing_window))
    .filter(F.col("_rn") == 1)
    .select("session_id", "page_url", "user_agent")
)

attribution = (
    submissions.join(landings, on="session_id", how="left")
    .withColumn("_query", F.expr("parse_url(page_url, 'QUERY')"))
    .withColumn("_utm_source", F.lower(F.expr("parse_url(page_url, 'QUERY', 'utm_source')")))
    .withColumn("_utm_medium", F.lower(F.expr("parse_url(page_url, 'QUERY', 'utm_medium')")))
    .withColumn("campaign_id", F.lower(F.expr("parse_url(page_url, 'QUERY', 'utm_campaign')")))
    .withColumn("_gclid", F.expr("parse_url(page_url, 'QUERY', 'gclid')"))
    .withColumn(
        "traffic_source",
        F.when(F.col("_utm_medium") == "email", "email")
        .when(F.col("_utm_medium") == "referral", "referral")
        .when(F.col("_utm_source").isin("facebook", "fb", "instagram", "ig"), "facebook")
        .when(F.col("_utm_source") == "linkedin", "linkedin")
        .when(
            F.col("_gclid").isNotNull()
            | ((F.col("_utm_source") == "google") & F.col("_utm_medium").isin("cpc", "ppc")),
            "paid_search",
        )
        .when(F.col("_query").isNull(), "organic")
    )
    .withColumn(
        "device",
        F.when(
            F.lower(F.coalesce(F.col("user_agent"), F.lit(""))).contains("ipad")
            | (
                F.lower(F.coalesce(F.col("user_agent"), F.lit(""))).contains("android")
                & ~F.lower(F.coalesce(F.col("user_agent"), F.lit(""))).contains("mobile")
            ),
            "tablet",
        )
        .when(
            F.lower(F.coalesce(F.col("user_agent"), F.lit(""))).contains("iphone")
            | F.lower(F.coalesce(F.col("user_agent"), F.lit(""))).contains("mobile"),
            "mobile",
        )
        .otherwise("desktop"),
    )
    .select("lead_id", "campaign_id", "traffic_source", "device")
)

campaign_dim = campaigns.select(
    F.lower(F.trim("campaign_id")).alias("campaign_id"),
    F.col("media_type"),
    F.col("search_type"),
)

# Resolve country spelling variants to ISO-2, then use the reference dimension.
country_key = F.regexp_replace(
    F.translate(
        F.upper(F.trim(F.col("country"))),
        "ÁÉÍÓÚÜÑÇ",
        "AEIOUUNC",
    ),
    r"[^A-Z0-9]",
    "",
)
country_iso = (
    F.when(country_key.isin("US", "USA", "UNITEDSTATES"), "US")
    .when(country_key.isin("GB", "UK", "ENGLAND", "GREATBRITAIN", "UNITEDKINGDOM"), "GB")
    .when(country_key.isin("DE", "GERMANY", "DEUTSCHLAND"), "DE")
    .when(country_key.isin("FR", "FRANCE"), "FR")
    .when(country_key.isin("PL", "POLAND", "POLSKA"), "PL")
    .when(country_key.isin("ES", "SPAIN", "ESPANA"), "ES")
    .when(country_key.isin("NL", "NETHERLANDS", "THENETHERLANDS", "HOLLAND"), "NL")
    .when(country_key.isin("IN", "IND", "INDIA"), "IN")
    .when(country_key.isin("JP", "JAPAN"), "JP")
    .when(country_key.isin("SG", "SINGAPORE"), "SG")
    .when(country_key.isin("AU", "AUS", "AUSTRALIA"), "AU")
    .when(country_key.isin("BR", "BRAZIL", "BRASIL"), "BR")
    .when(country_key.isin("MX", "MEXICO"), "MX")
    .when(country_key.isin("ZA", "SOUTHAFRICA", "RSA"), "ZA")
)
country_dim = country_groups.select(
    F.upper(F.trim("iso2")).alias("country_iso2"),
    F.col("country_group").alias("country_group"),
)

# Normalize free-text work experience and education for the model contract.
work_text = F.lower(F.trim(F.coalesce(F.col("work_exp"), F.lit(""))))
first_year = F.regexp_extract(work_text, r"(\d+)", 1).cast("int")
work_bucket = (
    F.when(work_text.rlike(r"^<\s*2"), "0-2")
    .when(work_text.rlike(r"^>\s*15"), "16+")
    .when(first_year.between(0, 2), "0-2")
    .when(first_year.between(3, 5), "3-5")
    .when(first_year.between(6, 10), "6-10")
    .when(first_year.between(11, 15), "11-15")
    .when(first_year >= 16, "16+")
)

education_text = F.regexp_replace(
    F.lower(F.trim(F.coalesce(F.col("education"), F.lit("")))),
    r"[^a-z]",
    "",
)
education_level = (
    F.when(education_text.isin("highschool", "hs", "secondary"), "High school")
    .when(education_text.isin("bachelor", "bachelors", "bsc", "ba"), "Bachelor")
    .when(education_text.isin("master", "masters", "msc", "mba"), "Master")
    .when(education_text.isin("phd", "doctorate"), "PhD")
)

lead_order = Window.partitionBy("email").orderBy(
    F.col("created_at").asc(), F.col("lead_id").asc()
)
lead_features = (
    leads.withColumn("_course_key", program_key)
    .join(course_aliases, on="_course_key", how="left")
    .drop("_course_key")
    .withColumn("lead_created_date", F.to_date("created_at"))
    .withColumn("price", F.col("quoted_price").cast("decimal(12,2)"))
    .withColumn("work_experience", work_bucket)
    .withColumn("education_level", education_level)
    .withColumn("_country_iso2", country_iso)
    .join(country_dim, F.col("_country_iso2") == F.col("country_iso2"), "left")
    .drop("_country_iso2", "country_iso2")
    .withColumn("country_group", F.coalesce(F.col("country_group"), F.lit("Other")))
    .withColumn("days_to_course_start", F.datediff("preferred_start_date", "lead_created_date"))
    .withColumn("_lead_number", F.row_number().over(lead_order))
    .withColumn(
        "lead_number",
        F.when(F.col("email").isNotNull() & (F.col("email") != ""), F.col("_lead_number")),
    )
    .join(attribution, on="lead_id", how="left")
    .join(campaign_dim, on="campaign_id", how="left")
)

# A successful payment within [lead creation, creation + 120 days] enrolls a lead,
# unless a refund row points to that payment through original_payment_id.
refund_payment_ids = (
    payments.filter(
        (F.lower(F.col("status")) == "refunded")
        & F.col("original_payment_id").isNotNull()
        & (F.trim(F.col("original_payment_id")) != "")
    )
    .select(F.upper(F.trim("original_payment_id")).alias("payment_id"))
    .distinct()
)
eligible_payments = (
    payments.filter(F.lower(F.col("status")).isin("paid", "succeeded"))
    .withColumn("payment_id", F.upper(F.trim("payment_id")))
    .join(refund_payment_ids, on="payment_id", how="left_anti")
)

lead_times = leads.select("lead_id", "created_at").alias("l")
payments_alias = eligible_payments.alias("p")
enrolled_ids = (
    lead_times.join(
        payments_alias,
        (F.col("p.lead_id") == F.col("l.lead_id"))
        & (F.col("p.payment_time_utc") >= F.col("l.created_at"))
        & (F.col("p.payment_time_utc") <= F.col("l.created_at") + F.expr("INTERVAL 120 DAYS")),
        "inner",
    )
    .select(F.col("l.lead_id").alias("lead_id"))
    .distinct()
    .withColumn("enrolled", F.lit(1))
)

gold = (
    lead_features.join(enrolled_ids, on="lead_id", how="left")
    .withColumn("enrolled", F.coalesce(F.col("enrolled"), F.lit(0)).cast("int"))
    .select(
        "lead_id",
        "lead_created_date",
        "course_code",
        "price",
        "traffic_source",
        "device",
        "work_experience",
        "education_level",
        "media_type",
        "country_group",
        "search_type",
        "days_to_course_start",
        "lead_number",
        "enrolled",
    )
    .withColumnRenamed("course_code", "course")
)

# Fail rather than silently publish an incomplete Gold model table.
summary = gold.agg(
    F.count("*").alias("rows"),
    F.sum(F.when(F.col("lead_created_date").isNull(), 1).otherwise(0)).alias("missing_created_date"),
    F.sum(F.when(F.col("course").isNull(), 1).otherwise(0)).alias("unmapped_course"),
    F.sum(F.when(F.col("traffic_source").isNull(), 1).otherwise(0)).alias("unmapped_attribution"),
).first()

if summary["rows"] == 0:
    raise ValueError("Gold lead features is empty")
if summary["missing_created_date"] or summary["unmapped_course"] or summary["unmapped_attribution"]:
    raise ValueError(
        "Gold quality gate failed: "
        f"missing_created_date={summary['missing_created_date']}, "
        f"unmapped_course={summary['unmapped_course']}, "
        f"unmapped_attribution={summary['unmapped_attribution']}"
    )

if gold.groupBy("lead_id").count().filter(F.col("count") > 1).limit(1).count():
    raise ValueError("Gold quality gate failed: lead_id is not unique")

gold = gold.withColumn("_gold_processed_at", F.current_timestamp())
gold.write.mode("overwrite").format("parquet").save(target_path)
print(f"Gold lead features written to {target_path}; rows={summary['rows']}")
print(
    "enrolled_rate="
    f"{gold.agg(F.avg(F.col('enrolled').cast('double')).alias('rate')).first()['rate']:.4f}"
)
job.commit()
