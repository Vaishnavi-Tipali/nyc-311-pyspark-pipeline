# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Project 1: Large-Scale Data Pipeline with PySpark (NYC 311 service requests)

# COMMAND ----------

from pyspark.sql import functions as FS
from pyspark.sql.window import Window

# COMMAND ----------

# Creates a storage folder (volume). Upload your raw files into it.
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.pipeline")
BASE = "/Volumes/workspace/default/pipeline"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.pipeline")
BASE = "/Volumes/workspace/default/pipeline"
# 1. EXTRACT: read CSV and JSON. All columns stay as text until cleaning.
COLS = ["unique_key", "created_date", "closed_date", "agency",
        "complaint_type", "borough", "status"]

def select_cols(df):
    # A column missing from a file becomes null instead of crashing
    return df.select([F.col(c).cast("string").alias(c) if c in df.columns
                      else F.lit(None).cast("string").alias(c) for c in COLS])

csv_df = (spark.read.option("header", True).option("multiLine", True)
          .option("escape", '"').csv(f"{BASE}/requests.csv"))
json_df = spark.read.option("multiLine", True).json(f"{BASE}/requests.json")

raw = select_cols(csv_df).unionByName(select_cols(json_df))
raw_count = raw.count()
print("Raw rows:", raw_count)

# COMMAND ----------

# Data quality report, used after each step
def quality_report(df, step):
    total = df.count()
    nulls = df.select([F.count(F.when(F.col(c).isNull(), 1)).alias(c)
                       for c in df.columns]).first().asDict()
    dup_keys = total - df.select("unique_key").distinct().count()
    print(f"--- {step} ---")
    print("rows:", total, "| extra rows with a repeated key:", dup_keys)
    print("nulls:", nulls)

quality_report(raw, "After read")

# COMMAND ----------

# 2. TRANSFORM: fix types, standardise text, handle nulls
typed = (raw
    .withColumn("created_ts", F.expr("try_cast(created_date as timestamp)"))
    .withColumn("closed_ts", F.expr("try_cast(closed_date as timestamp)"))
    .withColumn("borough", F.upper(F.trim("borough")))
    .withColumn("complaint_type", F.initcap(F.trim("complaint_type")))
    .fillna({"borough": "UNSPECIFIED", "status": "Unknown"}))

# Bad record = missing key, agency or created date, or closed before created
is_bad = (F.col("unique_key").isNull() | F.col("agency").isNull()
          | F.col("created_ts").isNull()
          | F.coalesce(F.col("closed_ts") < F.col("created_ts"), F.lit(False)))

bad = typed.filter(is_bad)
good = typed.filter(~is_bad)

# COMMAND ----------

# Remove duplicates: keep one row per key, preferring the one with a closed date
w = Window.partitionBy("unique_key").orderBy(
    F.col("closed_ts").desc_nulls_last(), F.col("status"))
clean = (good.withColumn("rn", F.row_number().over(w))
         .filter("rn = 1")
         .drop("rn", "created_date", "closed_date")
         .withColumn("resolution_hours", F.round(
             (F.unix_timestamp("closed_ts") - F.unix_timestamp("created_ts")) / 3600, 2))
         .withColumn("year", F.year("created_ts"))
         .withColumn("month", F.month("created_ts")))

quality_report(clean, "After cleaning")
clean_count, bad_count = clean.count(), bad.count()
print(f"raw={raw_count} clean={clean_count} bad={bad_count} "
      f"duplicates_removed={raw_count - clean_count - bad_count}")
assert clean_count > 0, "No clean rows: check the input files"
assert clean.select("unique_key").distinct().count() == clean_count, "Duplicate keys remain"

# COMMAND ----------

bad.select(
    F.count(F.when(F.col("unique_key").isNull(), 1)).alias("missing_id"),
    F.count(F.when(F.col("agency").isNull(), 1)).alias("missing_agency"),
    F.count(F.when(F.col("created_ts").isNull(), 1)).alias("invalid_created_date"),
    F.count(F.when(F.col("closed_ts") < F.col("created_ts"), 1)).alias("closed_before_created")
).show()

# COMMAND ----------

# 3. LOAD: partitioned Parquet. Bad rows are saved separately for checking.
clean.write.mode("overwrite").partitionBy("year", "month").parquet(f"{BASE}/output/requests")
bad.write.mode("overwrite").parquet(f"{BASE}/output/bad_records")

# COMMAND ----------

# 4. ANALYSE with Spark SQL: join and group by
result = spark.read.parquet(f"{BASE}/output/requests")
result.createOrReplaceTempView("requests")

agencies = spark.createDataFrame([
    ("NYPD", "Police"), ("HPD", "Housing"), ("DSNY", "Sanitation"),
    ("DOT", "Transportation"), ("DEP", "Environment")], ["agency", "department"])
agencies.createOrReplaceTempView("agencies")

spark.sql("""
    SELECT COALESCE(a.department, 'Other') AS department,
           COUNT(*) AS total_requests,
           ROUND(AVG(r.resolution_hours), 2) AS avg_resolution_hours
    FROM requests r
    LEFT JOIN agencies a ON r.agency = a.agency
    GROUP BY COALESCE(a.department, 'Other')
    ORDER BY total_requests DESC
""").show()

spark.sql("""
    SELECT borough, complaint_type, COUNT(*) AS total
    FROM requests
    GROUP BY borough, complaint_type
    ORDER BY total DESC
    LIMIT 10
""").show(truncate=False)

# COMMAND ----------

# Partition pruning: look for PartitionFilters in the plan
result.filter("month = 1").explain()

# COMMAND ----------

