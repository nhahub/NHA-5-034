# Databricks notebook source
import pandas as pd
from jobspy import scrape_jobs

SEARCH_TERMS = [
    "data analyst",
    "junior data analyst",
    "business analyst",
    "business intelligence analyst",
    "BI analyst",
    "BI developer",
    "Power BI developer",
    "reporting analyst",
    "SQL analyst",
    "SQL developer",
    "data scientist",
    "junior data scientist",
    "data engineer",
    "analytics engineer",
    "machine learning engineer",
    "AI engineer",
    "Python data analyst",
    "ETL developer"
]

all_jobs = []

for term in SEARCH_TERMS:
    print(f"Searching for: {term}")

    jobs = scrape_jobs(
        site_name=["linkedin", "indeed", "bayt"],
        search_term=term,
        location="Egypt",
        results_wanted=100,
        country_indeed="Egypt",
        hours_old=24,
        verbose=1
    )

    if jobs is not None and not jobs.empty:
        all_jobs.append(jobs)

jobs_df = pd.concat(all_jobs, ignore_index=True) if all_jobs else pd.DataFrame()

# COMMAND ----------

from pyspark.sql import functions as F

# Turn into a Spark table only if it isn't one already
if not hasattr(jobs_df, "toPandas"):
    jobs_df = spark.createDataFrame(jobs_df.astype({"date_posted": "string"}))

# Store date_posted as text so the type never changes between runs
jobs_df = jobs_df.withColumn("date_posted", F.col("date_posted").cast("string"))

jobs_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("Final_Project.Layer_Bronze.jobs")