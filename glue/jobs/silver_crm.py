import sys
from datetime import datetime

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

source_path = args["SOURCE_PATH"].rstrip("/") + "/"
target_path = args["TARGET_PATH"].rstrip("/") + "/"

# В сырых CSV все поля читаем строками:
# форматы дат, цены и категорий пока неоднородны.
raw = (
    spark.read
    .option("header", "true")
    .option("multiLine", "true")
    .option("quote", '"')
    .option("escape", '"')
    .csv(source_path)
)


raw = raw.withColumn("_source_file", F.input_file_name())
# Сохраняем путь файла для аудита и отладки.

# Нормализуем имена колонок: например, "Lead ID" -> "lead_id".
for old_name in raw.columns:
    new_name = (
        old_name.strip().lower().replace(' ', '_').replace('-', '_')
    )

    if old_name != new_name:
        raw = raw.withColumnRanamed(old_name, new_name)

# Убираем пробелы вокруг строк и превращаем пустые строки в NULL.
for column_name in raw.columns:
    if column_name != "_source_file":
        raw = raw.withColumn(
            column_name,
            F.when(
                F.trim(F.col(column_name)) == "",
                F.lit(None),
            ).otherwise(F.trim(F.col(column_name))),
        )

# Проверяем минимальный контракт входа.
#this came from documentation
required = {
    "lead_id",
    "created_at",
    "updated_at",
    "email",
    "program",
    "quoted_price",
    "country",
    "work_exp",
    "education",
    "preferred_start_date",
}

missing = required.difference(set(raw.columns))
if missing:
    raise ValueError(f"CRM is missing required columns: {sorted(missing)}")

# Чистим идентификаторы и категориальные поля.
clean = (
    raw
    .withColumn("lead_id", F.upper(F.trim("lead_id")))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("program", F.upper(F.trim("program")))
    .withColumn("country", F.upper(F.trim("country")))
    .withColumn("education", F.lower(F.trim("education")))
)

# Исключаем синтетические тестовые записи.
clean = clean.filter(
    ~(
        F.lower(F.col("email")).rlike("@(example\\.com|test\\.com)$")
        | F.lower(F.coalesce(F.col("first_name"), F.lit(""))).isin("test", "qa")
    )
)

# Приводим несколько вариантов цены к decimal.
# Примеры: "USD 2900", "$3,200.00", "3200".
price_without_symbols = F.regexp_replace(
    F.col("quoted_price"),
    r"[^0-9.]",
    "",
)
clean = clean.withColumn(
    "quoted_price",
    F.when(
        price_without_symbols != "",
        price_without_symbols.cast("decimal(12,2)"),
    ).otherwise(F.lit(None).cast("decimal(12,2)")),
)

# Даты в исходниках встречаются в нескольких форматах.
# Сначала пробуем обычный timestamp и ISO-8601.
clean = (
    clean
    .withColumn(
        "_updated_ts",
        F.coalesce(
            F.to_timestamp("updated_at", "yyyy-MM-dd HH:mm:ss"),
            F.to_timestamp("updated_at", "yyyy-MM-dd'T'HH:mm:ssX"),
            F.to_timestamp("updated_at", "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
            F.to_timestamp("updated_at", "yyyy-MM-dd'T'HH:mm:ss"),
        ),
    )
    .withColumn(
        "created_at",
        F.coalesce(
            F.to_timestamp("created_at", "yyyy-MM-dd HH:mm:ss"),
            F.to_timestamp("created_at", "yyyy-MM-dd'T'HH:mm:ssX"),
            F.to_timestamp("created_at", "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
            F.to_timestamp("created_at", "yyyy-MM-dd'T'HH:mm:ss"),
        ),
    )
    .withColumn(
        "preferred_start_date",
        F.coalesce(
            F.to_date("preferred_start_date", "yyyy-MM-dd"),
            F.to_date("preferred_start_date", "dd.MM.yyyy"),
            F.to_date("preferred_start_date", "MM.dd.yyyy"),
        ),
    )
)

# work_exp оставляем исходным значением и добавляем нормализованную категорию.
work_exp_text = F.lower(F.coalesce(F.col("work_exp"), F.lit("")))
clean = clean.withColumn(
    "work_exp_bucket",
    F.when(work_exp_text.rlike(r"^(0|1|2)(\\s|$|-|years?)"), "0-2")
    .when(work_exp_text.rlike(r"^(3|4|5)(\\s|$|-|years?)"), "3-5")
    .when(work_exp_text.rlike(r"^(6|7|8|9|10)(\\s|$|-|years?)"), "6-10")
    .when(work_exp_text.rlike(r"^(11|12|13|14|15)(\\s|$|-|years?)"), "11-15")
    .when(work_exp_text.rlike(r"^(1[6-9]|[2-9][0-9])"), "16+")
    .otherwise(None),
)

# Для первой версии удаляем строки без ключа или валидных дат обновления.
clean = clean.filter(
    F.col("lead_id").isNotNull()
    & F.col("_updated_ts").isNotNull()
)

# В экспортных файлах один lead может встречаться несколько раз.
# Оставляем версию с самым поздним updated_at.
window = Window.partitionBy("lead_id").orderBy(
    F.col("_updated_ts").desc(),
    F.col("_source_file").desc(),
)
silver = (
    clean
    .withColumn("_row_number", F.row_number().over(window))
    .filter(F.col("_row_number") == 1)
    .drop("_row_number", "_updated_ts")
    .withColumn("_silver_processed_at", F.current_timestamp())
)

# Простые контрольные условия: пустой результат — ошибка, дубли ключа — ошибка.
if silver.limit(1).count() == 0:
    raise ValueError("Silver CRM is empty after cleaning")

duplicates = (
    silver.groupBy("lead_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count()
)
if duplicates:
    raise ValueError("Silver CRM contains duplicate lead_id values")

(
    silver.write
    .mode("overwrite")
    .format("parquet")
    .save(target_path)
)

print(f"Silver CRM written to {target_path}")
print(f"Rows written: {silver.count()}")

job.commit()