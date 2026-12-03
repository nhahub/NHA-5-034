# Databricks notebook source
# Databricks notebook setup
%pip install beautifulsoup4


# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType, ArrayType
)
from pyspark.sql import Row

import requests
import json
import re
import time
from bs4 import BeautifulSoup
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse


# COMMAND ----------

BRONZE_TABLE = "final_project.layer_bronze.jobs"
SILVER_TABLE = "Final_Project.Layer_silver.jobs"

bronze_df = spark.table(BRONZE_TABLE)

print("Bronze columns:", bronze_df.columns)
bronze_df.printSchema()
display(bronze_df.limit(10))


# COMMAND ----------

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9"
}

def clean_page_text(value):
    if value is None:
        return None
    if isinstance(value, list):
        value = " ".join(map(str, value))
    text = BeautifulSoup(str(value), "html.parser").get_text(" ", strip=True)
    text = re.sub(r"\s+", " ", text).strip()
    if text.casefold() in {"", "none", "null", "nan", "n/a", "no description", "not available"}:
        return None
    return text

def find_job_postings(obj):
    found = []
    if isinstance(obj, dict):
        types = obj.get("@type", [])
        if not isinstance(types, list):
            types = [types]
        if "JobPosting" in types:
            found.append(obj)
        for value in obj.values():
            found.extend(find_job_postings(value))
    elif isinstance(obj, list):
        for value in obj:
            found.extend(find_job_postings(value))
    return found

def scrape_job_url(url):
    result = {"job_url": url, "scraped_description": None,
              "scraped_remote": None, "scraped_work_type": None,
              "url_scrape_status": "missing_url"}
    if not url or not str(url).startswith(("http://", "https://")):
        return result
    try:
        response = requests.get(url, headers=HEADERS, timeout=18, allow_redirects=True)
        if response.status_code != 200:
            result["url_scrape_status"] = f"http_{response.status_code}"
            return result
        soup = BeautifulSoup(response.text, "html.parser")
        postings = []
        for script in soup.find_all("script", type="application/ld+json"):
            raw = script.string or script.get_text()
            if raw:
                try:
                    postings.extend(find_job_postings(json.loads(raw)))
                except (json.JSONDecodeError, TypeError):
                    pass
        for posting in postings:
            if not result["scraped_description"]:
                result["scraped_description"] = clean_page_text(posting.get("description"))
            job_location_type = str(posting.get("jobLocationType", "")).upper()
            if "TELECOMMUTE" in job_location_type:
                result["scraped_remote"] = True
                result["scraped_work_type"] = "Remote"
        if not result["scraped_description"]:
            meta = (soup.find("meta", attrs={"name": "description"}) or
                    soup.find("meta", attrs={"property": "og:description"}))
            if meta:
                result["scraped_description"] = clean_page_text(meta.get("content"))
        if not result["scraped_description"]:
            for selector in ["[class*='job-description']", "[id*='job-description']",
                             "[class*='description']", "[id*='description']"]:
                node = soup.select_one(selector)
                if node:
                    candidate = clean_page_text(node.get_text(" ", strip=True))
                    if candidate and len(candidate) >= 100:
                        result["scraped_description"] = candidate
                        break
        evidence = (soup.get_text(" ", strip=True) + " " + (result["scraped_description"] or "")).lower()
        if result["scraped_remote"] is None:
            if re.search(r"\b(remote|fully remote|work from home|work remotely)\b", evidence):
                result["scraped_remote"], result["scraped_work_type"] = True, "Remote"
            elif re.search(r"\bhybrid\b", evidence):
                result["scraped_remote"], result["scraped_work_type"] = False, "Hybrid"
            elif re.search(r"\b(on[- ]site|onsite|in[- ]office)\b", evidence):
                result["scraped_remote"], result["scraped_work_type"] = False, "Onsite"
        result["url_scrape_status"] = "description_found" if result["scraped_description"] else "page_opened_description_not_found"
    except requests.RequestException as exc:
        result["url_scrape_status"] = "request_error: " + type(exc).__name__
    return result


# COMMAND ----------

# Scrape only distinct URLs with missing/placeholder descriptions.
missing_desc = (
    F.col("description").isNull() |
    F.lower(F.trim(F.col("description"))).isin(
        "", "unknown", "no description", "not available", "not provided", "null", "none", "nan"
    )
)
urls = [r["job_url"] for r in (
    bronze_df.filter(missing_desc & F.col("job_url").isNotNull())
             .select("job_url").distinct().collect()
)]
print("Unique URLs to scrape:", len(urls))

scrape_results = []
with ThreadPoolExecutor(max_workers=3) as pool:
    futures = [pool.submit(scrape_job_url, url) for url in urls]
    for future in as_completed(futures):
        scrape_results.append(future.result())

scrape_schema = StructType([
    StructField("job_url", StringType(), True),
    StructField("scraped_description", StringType(), True),
    StructField("scraped_remote", BooleanType(), True),
    StructField("scraped_work_type", StringType(), True),
    StructField("url_scrape_status", StringType(), True)
])
scrape_df = spark.createDataFrame([Row(**x) for x in scrape_results], schema=scrape_schema)


# COMMAND ----------

bronze_clean = bronze_df.withColumn(
    "_description_missing",
    F.col("description").isNull() | F.lower(F.trim(F.col("description"))).isin(
        "", "unknown", "no description", "not available", "not provided", "null", "none", "nan"
    )
)

silver_df = bronze_clean.join(scrape_df, on="job_url", how="left")
silver_df = silver_df.withColumn(
    "description",
    F.when(~F.col("_description_missing"), F.col("description"))
     .otherwise(F.col("scraped_description"))
).withColumn(
    "url_scrape_status",
    F.coalesce(F.col("url_scrape_status"), F.lit("not_scraped_existing_description"))
).drop("_description_missing", "scraped_description")


# COMMAND ----------


SKILL_KEYWORDS = [
    # Programming
    "Python", "R", "R Programming", "Java", "C++",
    "Scala", "JavaScript",

    # Python Libraries
    "Pandas", "NumPy", "SciPy", "Matplotlib",
    "Seaborn", "Plotly", "Scikit-learn",
    "TensorFlow", "PyTorch", "Keras", "Statsmodels",

    # SQL & Databases
    "SQL", "T-SQL", "PL/SQL", "PostgreSQL",
    "MySQL", "SQL Server", "SQLite", "Oracle",
    "MongoDB", "BigQuery", "Snowflake",

    # BI & Visualization
    "Power BI", "Tableau", "Looker",
    "Looker Studio", "Qlik Sense", "Excel",
    "Advanced Excel", "Power Query", "DAX",
    "SSRS", "SSIS", "SSAS", "PowerPoint",

    # Data Analysis
    "Data Analysis", "Data Analytics",
    "Data Cleaning", "Data Wrangling",
    "Exploratory Data Analysis", "EDA",
    "Data Mining", "Data Visualization",
    "Statistical Analysis", "Statistics",
    "Hypothesis Testing", "A/B Testing",
    "Regression Analysis", "Data Modeling",
    "Data Storytelling",

    # Data Engineering
    "ETL", "ELT", "Apache Spark", "PySpark",
    "Databricks", "Delta Lake", "Airflow",
    "dbt", "Hadoop", "Kafka",
    "Azure Data Factory", "AWS Glue",
    "Data Pipelines", "Data Warehousing",
    "Data Integration",

    # Cloud
    "AWS", "Azure", "Google Cloud",
    "Amazon S3",

    # Machine Learning & AI
    "Machine Learning", "Deep Learning",
    "Natural Language Processing", "NLP",
    "Computer Vision", "Predictive Modeling",
    "Classification", "Clustering",
    "XGBoost",

    # Other Tools
    "Git", "GitHub", "Jupyter Notebook",
    "Streamlit", "REST API"
]

desc_lower = F.lower(F.coalesce(F.col("description"), F.lit("")))
skill_exprs = [
    F.when(F.instr(desc_lower, skill.lower()) > 0, F.lit(skill))
    for skill in SKILL_KEYWORDS
]
found_skills = F.filter(F.array(*skill_exprs), lambda x: x.isNotNull())
silver_df = silver_df.withColumn("skills", found_skills)


# COMMAND ----------

desc_lower = F.lower(F.coalesce(F.col("description"), F.lit("")))
inferred_type = (
    F.when(desc_lower.rlike(r"\b(hybrid|partially remote)\b"), "Hybrid")
     .when(desc_lower.rlike(r"\b(remote|fully remote|work from home|work remotely)\b"), "Remote")
     .when(desc_lower.rlike(r"\b(on[- ]site|onsite|in[- ]office|office based)\b"), "Onsite")
)
silver_df = silver_df.withColumn(
    "work_from_home_type",
    F.coalesce(F.col("work_from_home_type"), F.col("scraped_work_type"), inferred_type)
)
silver_df = silver_df.withColumn(
    "is_remote",
    F.coalesce(F.col("is_remote"), F.col("scraped_remote"),
               F.when(F.col("work_from_home_type") == "Remote", F.lit(True)),
               F.when(F.col("work_from_home_type").isin("Hybrid", "Onsite"), F.lit(False)),
               F.lit(False))
)
silver_df = silver_df.withColumn(
    "remote_classification_status",
    F.when(F.col("work_from_home_type").isin("Remote", "Hybrid", "Onsite"), "Evidence found")
     .when(F.col("scraped_remote").isNotNull(), "Evidence found")
     .otherwise("Unknown")
).withColumn(
    "work_from_home_type",
    F.coalesce(F.col("work_from_home_type"), F.lit("Unknown"))
)


# COMMAND ----------

silver_df = silver_df.withColumn(
    "description",
    F.when(F.col("description").isNull() | (F.trim(F.col("description")) == ""),
           F.lit("Description unavailable from source"))
     .otherwise(F.col("description"))
).withColumn(
    "skills",
    F.coalesce(F.col("skills"), F.from_json(F.lit("[]"), "array<string>"))
).withColumn(
    "has_description",
    F.col("description") != "Description unavailable from source"
).withColumn(
    "description_status",
    F.when(F.col("has_description"), "Available").otherwise("Unavailable")
).withColumn(
    "skills_status",
    F.when(F.size("skills") > 0, "Extracted").otherwise("No skills found")
)


# COMMAND ----------

# Clean placeholder strings in string columns without changing real text.
missing_values = ["", "nan", "none", "null", "n/a", "na", "unknown", "not available", "not provided", "undefined"]
for name, dtype in silver_df.dtypes:
    if dtype == "string":
        silver_df = silver_df.withColumn(
            name,
            F.when(F.lower(F.trim(F.col(name))).isin(missing_values), None)
             .otherwise(F.trim(F.col(name)))
        )

silver_df = silver_df.filter(F.col("title").isNotNull())
silver_df = silver_df.withColumn(
    "_dedup_key",
    F.when(F.col("id").isNotNull(), F.concat_ws("||", F.coalesce(F.col("site"), F.lit("")), F.col("id")))
     .when(F.col("job_url").isNotNull(), F.lower(F.regexp_replace(F.col("job_url"), "/+$", "")))
     .otherwise(F.concat(F.lit("no_key_"), F.monotonically_increasing_id().cast("string")))
)
win = Window.partitionBy("_dedup_key").orderBy(F.col("date_posted").desc_nulls_last())
silver_df = (silver_df.withColumn("_rn", F.row_number().over(win))
             .filter(F.col("_rn") == 1).drop("_rn", "_dedup_key", "scraped_remote", "scraped_work_type"))


# COMMAND ----------

print("Rows:", silver_df.count())
print("NULL descriptions:", silver_df.filter(F.col("description").isNull()).count())
print("NULL skills arrays:", silver_df.filter(F.col("skills").isNull()).count())
print("Empty skills arrays:", silver_df.filter(F.size("skills") == 0).count())
print("NULL is_remote:", silver_df.filter(F.col("is_remote").isNull()).count())
print("Unknown remote classifications:", silver_df.filter(F.col("remote_classification_status") == "Unknown").count())

display(silver_df.select("title", "company", "job_url", "description", "skills", "is_remote",
                         "work_from_home_type").limit(30))

silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)
print("Saved Silver table:", SILVER_TABLE)
