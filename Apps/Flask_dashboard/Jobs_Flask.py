# Databricks notebook source
# pip install flask ngrok

# COMMAND ----------

df = spark.read.table('final_project.layer_silver.jobs').toPandas()

# COMMAND ----------

pip install google-auth requests

# COMMAND ----------

import os
os.environ["GOOGLE_CLIENT_ID"] = "161792846225-osuhi0q9p8qvbmh07nu55r9jk32o5599.apps.googleusercontent.com"
os.environ["SECRET_KEY"] = "put-any-long-random-text-here-8f3k2j9d"

# COMMAND ----------

import os
os.environ.pop("ALLOWED_EMAILS", None)

# COMMAND ----------

# MAGIC %pip install transformers accelerate torch
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import os

os.environ["SMTP_USER"] = "skillradar764@gmail.com"
os.environ["SMTP_PASS"] = "zfld vfup auxi xnep"

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS final_project.layer_silver.app_data")

import os
print(os.path.isdir("/Volumes/final_project/layer_silver/app_data"))

# COMMAND ----------

from flask import Flask, render_template_string, request, session, redirect, jsonify
from google.oauth2 import id_token
from google.auth.transport import requests as google_requests
import os
from pyngrok import ngrok
import pandas as pd
import numpy as np
import json
import time
import re
import smtplib
import threading
import uuid
from datetime import timedelta
from email.message import EmailMessage
from html import escape as h_escape

app = Flask(__name__)

# ---- Google sign-in settings ----
# Set these in a cell BEFORE this one:
#   os.environ["GOOGLE_CLIENT_ID"] = "xxxx.apps.googleusercontent.com"
#   os.environ["SECRET_KEY"] = "long-random-string"   (keep it the same between runs)
GOOGLE_CLIENT_ID = os.environ.get("GOOGLE_CLIENT_ID", "")
app.secret_key = os.environ.get("SECRET_KEY", "change-me-in-production")
app.permanent_session_lifetime = timedelta(days=30)   # stay signed in for 30 days

# ---- Email sending (Gmail App Password, NOT your normal password) ----
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASS = os.environ.get("SMTP_PASS", "")

# ---- Permanent storage (Unity Catalog Volume, survives cluster restarts) ----
# Create it once:  CREATE VOLUME IF NOT EXISTS Final_Project.Layer_Bronze.app_data
# Then check the exact path in the Catalog explorer and edit BASE if it differs.
BASE = "/Volumes/final_project/layer_silver/app_data/"
try:
    spark.sql("CREATE VOLUME IF NOT EXISTS final_project.layer_silver.app_data")
except Exception as e:
    print("Could not create the volume:", e)
if not os.path.isdir(BASE):
    print("WARNING: Volume not found, using /tmp instead. Data is lost when the cluster restarts.")
    BASE = "/tmp/skill_radar/"
    os.makedirs(BASE, exist_ok=True)

# ---- Alert settings ----
ALERTS_FILE = BASE + "job_alerts.json"
SEEN_FILE = BASE + "seen_jobs.json"
CHECK_EVERY = 30 * 60               # seconds between checks (use 300 while testing)
ALERT_USE_AI_SKILLS = True          # False = match only skills found in title/description (more precise)

# ---- Skill extraction ----
# Skills are detected from each job's title and description, on top of the Silver "skills" column.
SKILL_KEYWORDS = {
    "Python": ["python"], "SQL": ["sql"], "Java": ["java"], "JavaScript": ["javascript"],
    "TypeScript": ["typescript"], "C++": ["c++"], "C#": ["c#"], "PHP": ["php"],
    "Ruby": ["ruby"], "Swift": ["swift"], "Kotlin": ["kotlin"], "Scala": ["scala"],
    "MATLAB": ["matlab"], "Golang": ["golang"], "Bash": ["bash", "shell scripting"],
    "React": ["react", "react.js", "reactjs"], "Angular": ["angular"], "Vue": ["vue", "vue.js"],
    "Node.js": ["node.js", "nodejs"], "Django": ["django"], "Flask": ["flask"],
    "FastAPI": ["fastapi"], "Spring": ["spring boot", "spring framework"], ".NET": [".net"],
    "HTML": ["html", "html5"], "CSS": ["css", "css3"], "REST APIs": ["rest api", "rest apis", "restful"],
    "GraphQL": ["graphql"], "Git": ["git", "github", "gitlab"], "Docker": ["docker"],
    "Kubernetes": ["kubernetes", "k8s"], "CI/CD": ["ci/cd", "jenkins"], "Linux": ["linux"],
    "AWS": ["aws", "amazon web services"], "Azure": ["azure"], "GCP": ["gcp", "google cloud"],
    "Excel": ["excel"], "Power BI": ["power bi", "powerbi"], "Tableau": ["tableau"],
    "Looker": ["looker"], "Pandas": ["pandas"], "NumPy": ["numpy"],
    "Scikit-learn": ["scikit-learn", "sklearn"], "TensorFlow": ["tensorflow"],
    "PyTorch": ["pytorch"], "Keras": ["keras"], "Machine Learning": ["machine learning"],
    "Deep Learning": ["deep learning"], "NLP": ["nlp", "natural language processing"],
    "Computer Vision": ["computer vision"], "Generative AI": ["generative ai", "genai", "llm", "llms"],
    "Statistics": ["statistics", "statistical"], "Data Analysis": ["data analysis", "data analytics"],
    "Data Visualization": ["data visualization", "data visualisation"],
    "ETL": ["etl"], "Data Modeling": ["data modeling", "data modelling"],
    "Spark": ["spark", "pyspark"], "Hadoop": ["hadoop"], "Airflow": ["airflow"], "Kafka": ["kafka"],
    "Snowflake": ["snowflake"], "BigQuery": ["bigquery"], "Databricks": ["databricks"],
    "MongoDB": ["mongodb"], "PostgreSQL": ["postgresql", "postgres"], "MySQL": ["mysql"],
    "Redis": ["redis"], "Agile": ["agile"], "Scrum": ["scrum"], "Jira": ["jira"],
    "Project Management": ["project management"], "Communication": ["communication skills"],
    "Leadership": ["leadership"], "Problem Solving": ["problem solving", "problem-solving"],
    "Cybersecurity": ["cybersecurity", "cyber security"], "SAP": ["sap"],
    "Salesforce": ["salesforce"], "Figma": ["figma"], "UI/UX": ["ui/ux", "ux design", "ui design"],
    "SEO": ["seo"], "Accounting": ["accounting"], "Customer Service": ["customer service"],
    "Marketing": ["digital marketing", "marketing"], "Sales": ["b2b sales", "sales"],
    "Arabic": ["arabic"], "English": ["english"],
}

# Silver uses some different skill names. This maps them to the names used here,
# so the same skill never shows up twice in the lists.
SKILL_CANON = {
    "apache spark": "Spark", "pyspark": "Spark",
    "natural language processing": "NLP",
    "google cloud": "GCP",
    "rest api": "REST APIs",
    "data analytics": "Data Analysis",
    "statistical analysis": "Statistics",
    "github": "Git",
}

_SKILL_PATTERNS = [
    (name, re.compile(r"(?<![a-z0-9+#])(?:" + "|".join(re.escape(a) for a in aliases) + r")(?![a-z0-9+#])"))
    for name, aliases in SKILL_KEYWORDS.items()
]
_JUNK = {"", "unknown", "none", "nan", "n/a", "null"}


def _merge_skills(existing, text):
    found = []
    if existing is not None and not (isinstance(existing, float) and existing != existing):
        for part in re.sub(r"[\[\]'\"]", "", str(existing)).split(","):
            part = part.strip()
            if part.lower() in _JUNK:
                continue
            part = SKILL_CANON.get(part.lower(), part)
            if part.lower() not in [f.lower() for f in found]:
                found.append(part)
    for name, pattern in _SKILL_PATTERNS:
        if name.lower() not in [f.lower() for f in found] and pattern.search(text):
            found.append(name)
    return ", ".join(found)


# ---- City grouping (so "Cairo, Egypt", "القاهرة, C, Egypt", "Heliopolis, Cairo" are one city) ----
CITY_RULES = [
    ("10th of Ramadan", ["10th of ramadan", "العاشر من رمضان"]),
    ("Alexandria", ["alexandria", "الإسكندرية", "الاسكندرية"]),
    ("Giza", ["giza", "jizah", "الجيزة", "6th of october", "sheikh zayed", "zayed", "6 أكتوبر", "السادس من أكتوبر",
              "dokki", "mohandessin", "haram"]),
    ("Cairo", ["cairo", "القاهرة", "heliopolis", "maadi", "nasr city", "new cairo", "obour", "shorouk",
               "helwan", "mokattam", "tagamoa", "التجمع", "مدينة نصر", "المعادي", "مصر الجديدة"]),
]


def normalize_city(location):
    loc = str(location or "").strip().lower()
    if not loc:
        return ""
    for city, aliases in CITY_RULES:
        if any(a in loc for a in aliases):
            return city
    first = str(location).split(",")[0].strip()
    return first


# ---- AI skill extraction from job titles (free, runs on your cluster) ----
# Needs once, in a cell at the TOP of the notebook (it restarts Python):
#   %pip install transformers accelerate torch
#   dbutils.library.restartPython()
from transformers import pipeline

SKILL_NAMES = list(SKILL_KEYWORDS.keys())
_NAME_LOOKUP = {n.lower(): n for n in SKILL_NAMES}
CACHE_FILE = BASE + "title_skills_cache.json"

# Small free model. Use "Qwen/Qwen2.5-0.5B-Instruct" for more speed, or a 3B model for better answers.
llm = pipeline("text-generation", model="Qwen/Qwen2.5-1.5B-Instruct", device_map="auto")


def skills_from_title(title):
    messages = [
        {"role": "system", "content": "You list the skills a job usually requires. "
         "Reply ONLY with a comma-separated list chosen from the allowed skills. No explanations."},
        {"role": "user", "content": f"Allowed skills: {', '.join(SKILL_NAMES)}\n\n"
         f"Job title: {title}\n\nPick the 3 to 8 most relevant skills."},
    ]
    reply = llm(messages, max_new_tokens=60, do_sample=False)[0]["generated_text"][-1]["content"]
    picked = []
    for part in reply.split(","):
        name = _NAME_LOOKUP.get(part.strip().strip(".").lower())
        if name and name not in picked:
            picked.append(name)
    return picked


# Load the cache and only ask the model about titles it hasn't seen before
try:
    with open(CACHE_FILE) as f:
        title_cache = json.load(f)
except Exception:
    title_cache = {}


def _add_model_skills(existing, title):
    have = [s.strip() for s in str(existing).split(",") if s.strip()]
    lower = {s.lower() for s in have}
    for s in title_cache.get(title.strip(), []):
        if s.lower() not in lower:
            have.append(s)
            lower.add(s.lower())
    return ", ".join(have)


# ---- Load the jobs from the Silver table ----
# Change the table name if yours is different (it must match SILVER_TABLE in your Silver code).
JOBS_TABLE = "Final_Project.Layer_Silver.jobs"


def _skills_to_text(v):
    """Silver stores skills as an array. Turn it into 'Python, SQL' text."""
    if isinstance(v, (list, tuple, np.ndarray)):
        return ", ".join(str(x) for x in v)
    return "" if v is None else str(v)


def build_jobs():
    """Reads the jobs table and returns a list of job dicts. Safe to call again and again."""
    df = spark.table(JOBS_TABLE).toPandas()
    df = df.drop_duplicates(subset="job_url").reset_index(drop=True)

    # Make sure every column the dashboard uses exists (some sites don't return all of them)
    for _col in ['site', 'job_url', 'title', 'company', 'location', 'date_posted',
                 'is_remote', 'company_url', 'skills', 'work_from_home_type']:
        if _col not in df.columns:
            df[_col] = ""

    df["skills"] = df["skills"].map(_skills_to_text)

    _text = df["title"].fillna("").astype(str)
    if "description" in df.columns:
        _text = _text + " " + df["description"].fillna("").astype(str).replace(
            "Description unavailable from source", "")
    df["skills"] = [_merge_skills(old, t.lower()) for old, t in zip(df["skills"], _text)]
    df["skills_core"] = df["skills"]   # skills found in the text itself, without the AI guesses

    # Ask the model only about titles it hasn't seen before
    new_titles = [t for t in df["title"].fillna("").astype(str).str.strip().unique()
                  if t and t not in title_cache]
    if new_titles:
        print(f"Asking the model about {len(new_titles)} new titles...")
    for i, t in enumerate(new_titles, 1):
        try:
            title_cache[t] = skills_from_title(t)
        except Exception as e:
            print("Failed on:", t, e)
        if i % 50 == 0:
            print(i, "done")
            with open(CACHE_FILE, "w") as f:
                json.dump(title_cache, f)
    with open(CACHE_FILE, "w") as f:
        json.dump(title_cache, f)

    df["skills"] = [_add_model_skills(s, t) for s, t in zip(df["skills"], df["title"].fillna("").astype(str))]
    df["city"] = [normalize_city(l) for l in df["location"].fillna("").astype(str)]

    df = df[['site', 'job_url', 'title', 'company',
             'location', 'date_posted', 'is_remote',
             'company_url', 'skills', 'work_from_home_type', 'city', 'skills_core']].copy()

    # Clean data for JSON
    return df.fillna("").astype(str).to_dict(orient="records")


data = build_jobs()
print(f"Loaded {len(data)} jobs from {JOBS_TABLE}.")

HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Skill Radar</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='8' fill='%230f766e'/%3E%3Ccircle cx='16' cy='16' r='9' fill='none' stroke='white' stroke-width='2'/%3E%3Ccircle cx='16' cy='16' r='3' fill='white'/%3E%3C/svg%3E">
<link href="https://fonts.googleapis.com/css2?family=Manrope:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>
:root {
    --brand: #0f766e;
    --brand-hover: #115e59;
    --brand-soft: #e6f4f2;
    --brand-text: #0f5f58;
    --bg: #f6f8fb;
    --surface: #ffffff;
    --surface-2: #f8fafc;
    --text: #0f172a;
    --muted: #5b6b80;
    --border: #e2e8f0;
    --row-hover: #f1f6f9;
    --link: #0b5f8a;
    --shadow: 0 1px 2px rgba(15,23,42,.04);
    --ok-bg: #dcf3e6;
    --ok-text: #166a3c;
    --neutral-bg: #eef2f6;
    --neutral-text: #475569;
    --bar: #0f766e;
}
[data-theme="dark"] {
    --brand: #2bb3a6;
    --brand-hover: #3cc7ba;
    --brand-soft: #12302f;
    --brand-text: #7fe0d5;
    --bg: #0b1220;
    --surface: #111a2b;
    --surface-2: #152033;
    --text: #e6ecf5;
    --muted: #8fa0b8;
    --border: #1f2b42;
    --row-hover: #16233a;
    --link: #7cc4ee;
    --shadow: 0 1px 2px rgba(0,0,0,.3), 0 4px 16px rgba(0,0,0,.25);
    --ok-bg: #12351f;
    --ok-text: #86e0a8;
    --neutral-bg: #1c283d;
    --neutral-text: #b4c1d6;
    --bar: #2bb3a6;
}
* { box-sizing: border-box; }
body {
    margin: 0;
    font-family: Manrope, -apple-system, "Segoe UI", Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
    -webkit-font-smoothing: antialiased;
}
:focus-visible { outline: 2px solid var(--brand); outline-offset: 2px; }

/* Top bar */
.topbar {
    background: var(--surface);
    border-bottom: 1px solid var(--border);
    position: sticky; top: 0; z-index: 10;
}
.topbar-inner {
    max-width: 1440px; margin: 0 auto; padding: 12px 28px;
    display: flex; align-items: center; justify-content: space-between; gap: 16px;
}
.brand { display: flex; align-items: center; gap: 12px; }
.logo { width: 36px; height: 36px; border-radius: 10px; background: var(--brand); display: grid; place-items: center; }
.brand-name { font-size: 20px; font-weight: 800; letter-spacing: -.02em; margin: 0; }
.brand-tag { color: var(--muted); font-size: 13px; margin: 0; }
.icon-btn {
    width: 40px; height: 40px; padding: 0; border-radius: 10px;
    background: var(--surface-2); border: 1px solid var(--border);
    color: var(--text); font-size: 16px; cursor: pointer;
}
.icon-btn:hover { background: var(--neutral-bg); }

.container { max-width: 1440px; margin: 0 auto; padding: 32px 28px 24px; }

.top-actions { display: flex; align-items: center; gap: 12px; }
.user { display: flex; align-items: center; gap: 10px; padding-right: 14px; margin-right: 2px; border-right: 1px solid var(--border); }
.user img, .avatar { width: 34px; height: 34px; border-radius: 50%; object-fit: cover; background: var(--brand-soft); color: var(--brand-text); display: grid; place-items: center; font-weight: 800; }
.user-meta { display: flex; flex-direction: column; line-height: 1.25; }
.user-meta b { font-size: 13px; }
.user-meta span { font-size: 12px; color: var(--muted); }
.signout { font-size: 13px; font-weight: 600; color: var(--text); text-decoration: none; padding: 9px 14px; border: 1px solid var(--border); border-radius: 8px; }
.signout:hover { background: var(--neutral-bg); }
@media (max-width: 700px) { .user-meta { display: none; } .user { padding-right: 10px; } }

.skills-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 16px; flex-wrap: wrap; }
.skills-head h3 { margin: 0 0 2px; font-size: 16px; font-weight: 700; }
.skills-head p { margin: 0; color: var(--muted); font-size: 13px; max-width: 560px; }
.toggle { display: flex; align-items: center; gap: 8px; font-size: 13px; font-weight: 600; cursor: pointer; white-space: nowrap; }
.toggle input { width: auto; accent-color: var(--brand); }
.skill-input { display: flex; gap: 10px; margin-top: 16px; }
.chips.mine { margin-top: 14px; gap: 8px; min-height: 30px; }
.chip.mine { display: inline-flex; align-items: center; gap: 6px; padding: 5px 6px 5px 11px; font-size: 13px; }
.chip.mine button { padding: 0; width: 20px; height: 20px; border-radius: 50%; background: transparent; color: var(--brand-text); border: none; font-size: 15px; line-height: 1; }
.chip.mine button:hover { background: color-mix(in srgb, var(--brand) 25%, transparent); }
[data-theme="dark"] .chip.mine button:not(.reset) { color: var(--brand-text); }
.chip.hit { background: var(--brand); color: #fff; }
[data-theme="dark"] .chip.hit { color: #06201e; }
.hint { color: var(--muted); font-size: 13px; }
.suggest { position: relative; flex: 1; }
.suggest-list { display: none; position: absolute; top: calc(100% + 6px); left: 0; right: 0; z-index: 8; background: var(--surface); border: 1px solid var(--border); border-radius: 10px; box-shadow: 0 8px 24px rgba(15,23,42,.14); max-height: 280px; overflow-y: auto; padding: 4px; }
.suggest-item { display: flex; justify-content: space-between; gap: 12px; padding: 9px 12px; border-radius: 7px; font-size: 14px; font-weight: 600; cursor: pointer; }
.suggest-item span { color: var(--muted); font-size: 12px; font-weight: 500; }
.suggest-item:hover, .suggest-item.active { background: var(--row-hover); }
.popular { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; margin-top: 12px; }
[data-theme] button.chip.pick { background: transparent; color: var(--text); border: 1px dashed var(--border); padding: 4px 10px; font-size: 12px; font-weight: 600; }
[data-theme] button.chip.pick:hover { background: var(--brand-soft); color: var(--brand-text); border-color: var(--brand); }

/* Job alerts */
.alert-form { display: grid; grid-template-columns: 1fr 1fr auto auto; gap: 12px; align-items: center; margin-top: 14px; }
.alert-item { display: flex; justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap; padding: 12px 14px; border: 1px solid var(--border); border-radius: 9px; background: var(--surface-2); margin-top: 10px; }
.alert-item .chips { gap: 6px; }
.alert-meta { color: var(--muted); font-size: 12.5px; font-weight: 600; margin-top: 6px; }
.alert-actions { display: flex; gap: 8px; }
.alert-actions button { padding: 6px 12px; font-size: 13px; }
.alert-msg { margin-top: 12px; font-size: 13px; font-weight: 600; min-height: 18px; }
.alert-msg.ok { color: var(--ok-text); }
.alert-msg.err { color: #c0392b; }
@media (max-width: 900px) { .alert-form { grid-template-columns: 1fr 1fr; } }
@media (max-width: 550px) { .alert-form { grid-template-columns: 1fr; } }

/* Intro */
.intro h1 { font-size: 30px; font-weight: 800; letter-spacing: -.025em; margin: 0 0 6px; }
.intro p { color: var(--muted); margin: 0; max-width: 620px; }

/* Stats strip */
.stats {
    display: grid; grid-template-columns: repeat(4, 1fr);
    background: var(--surface); border: 1px solid var(--border);
    border-radius: 10px; box-shadow: var(--shadow); margin: 24px 0;
}
.stat { padding: 20px 24px; border-left: 1px solid var(--border); }
.stat:first-child { border-left: none; }
.stat p { margin: 0; color: var(--muted); font-size: 13px; font-weight: 600; }
.stat h2 { margin: 4px 0 0; font-size: 30px; font-weight: 800; letter-spacing: -.03em; font-variant-numeric: tabular-nums; }
.stat.accent h2 { color: var(--brand); }

/* Filters */
.panel {
    background: var(--surface); border: 1px solid var(--border);
    border-radius: 10px; padding: 18px; box-shadow: var(--shadow); margin-bottom: 24px;
}
.filters { display: grid; grid-template-columns: 2fr 1fr 1fr 1fr; gap: 12px; }
input, select {
    width: 100%; padding: 11px 13px; font: inherit; font-size: 14px;
    border: 1px solid var(--border); border-radius: 9px;
    background: var(--surface); color: var(--text); outline: none;
}
input:focus, select:focus { border-color: var(--brand); box-shadow: 0 0 0 3px color-mix(in srgb, var(--brand) 22%, transparent); }
.actions { display: flex; flex-wrap: wrap; gap: 10px; margin-top: 14px; }
button {
    cursor: pointer; border: 1px solid transparent; border-radius: 9px;
    padding: 10px 16px; background: var(--brand); color: #fff;
    font: inherit; font-size: 14px; font-weight: 600;
}
[data-theme="dark"] button:not(.icon-btn):not(.reset) { color: #06201e; }
button:hover { background: var(--brand-hover); }
.reset { background: var(--surface); color: var(--text); border-color: var(--border); }
.reset:hover { background: var(--neutral-bg); }

/* Insights */
.insights { display: grid; grid-template-columns: 1fr 1fr; gap: 24px; margin-bottom: 24px; }
.insight {
    background: var(--surface); border: 1px solid var(--border);
    border-radius: 10px; padding: 22px; box-shadow: var(--shadow);
}
.insight h3 { margin: 0 0 4px; font-size: 16px; font-weight: 700; }
.insight .sub { color: var(--muted); font-size: 13px; margin: 0 0 18px; }
.bar-row { display: grid; grid-template-columns: 150px 1fr 40px; align-items: center; gap: 12px; margin-bottom: 11px; font-size: 13px; }
.bar-label { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; font-weight: 600; }
.bar-track { background: var(--neutral-bg); height: 8px; border-radius: 4px; overflow: hidden; }
.bar-fill { height: 100%; border-radius: 4px; background: var(--bar); transition: width .4s ease; }
.bar-count { color: var(--muted); text-align: right; font-weight: 700; font-variant-numeric: tabular-nums; }
.no-data { color: var(--muted); font-size: 13px; }

/* Table */
.table-panel {
    background: var(--surface); border: 1px solid var(--border);
    border-radius: 10px; overflow: hidden; box-shadow: var(--shadow);
}
.table-header { padding: 18px 22px; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; }
.table-header h2 { font-size: 18px; font-weight: 700; margin: 0; }
.table-tools { display: flex; align-items: center; gap: 14px; color: var(--muted); font-size: 13px; }
.table-tools select { width: auto; padding: 7px 10px; }
.result-pill { background: var(--brand-soft); color: var(--brand-text); padding: 5px 12px; border-radius: 99px; font-weight: 700; font-size: 12px; }
.table-scroll { overflow-x: auto; max-height: 680px; border-top: 1px solid var(--border); }
table { width: 100%; border-collapse: collapse; min-width: 1100px; }
thead { position: sticky; top: 0; z-index: 2; background: var(--surface-2); }
tbody tr:nth-child(even) td { background: color-mix(in srgb, var(--surface-2) 55%, transparent); }
th {
    padding: 13px 16px; font-size: 12.5px; font-weight: 700; color: var(--muted);
    text-align: left; white-space: nowrap; border-bottom: 1px solid var(--border); user-select: none;
}
th.sortable { cursor: pointer; }
th.sortable:hover, th.sorted { color: var(--brand); }
th i { font-style: normal; font-size: 10px; margin-left: 4px; }
td { padding: 14px 16px; font-size: 13.5px; border-top: 1px solid var(--border); max-width: 270px; overflow-wrap: anywhere; vertical-align: middle; }
tbody tr:first-child td { border-top: none; }
tbody tr:hover td { background: var(--row-hover); }
.job-title { color: var(--link); font-weight: 700; text-decoration: none; }
.job-title:hover { text-decoration: underline; }
.company-name { font-weight: 600; }
a.ext { color: var(--link); font-weight: 600; text-decoration: none; }
a.ext:hover { text-decoration: underline; }
.badge { display: inline-block; padding: 4px 10px; border-radius: 6px; font-size: 12px; font-weight: 700; white-space: nowrap; }
.badge.remote { background: var(--ok-bg); color: var(--ok-text); }
.badge.other { background: var(--neutral-bg); color: var(--neutral-text); }
.chips { display: flex; flex-wrap: wrap; gap: 5px; }
.chip { background: var(--brand-soft); color: var(--brand-text); padding: 3px 9px; border-radius: 6px; font-size: 12px; font-weight: 600; white-space: nowrap; }
.chip.more { background: var(--neutral-bg); color: var(--neutral-text); }
.pagination { padding: 16px; display: flex; align-items: center; justify-content: center; gap: 16px; border-top: 1px solid var(--border); }
.pagination span { color: var(--muted); font-size: 13px; font-weight: 600; }
.pagination button { background: var(--surface); color: var(--text); border-color: var(--border); }
.pagination button:hover:not(:disabled) { background: var(--neutral-bg); }
[data-theme="dark"] .pagination button { color: var(--text); }
.pagination button:disabled { opacity: .4; cursor: not-allowed; }
.empty { text-align: center; padding: 56px 20px; color: var(--muted); }
.empty h3 { color: var(--text); margin: 0 0 4px; }
footer { text-align: center; padding: 24px; color: var(--muted); font-size: 13px; }

@media (max-width: 1000px) { .insights { grid-template-columns: 1fr; } }
@media (max-width: 900px) {
    .stats { grid-template-columns: repeat(2, 1fr); }
    .stat:nth-child(3) { border-left: none; }
    .stat:nth-child(n+3) { border-top: 1px solid var(--border); }
    .filters { grid-template-columns: 1fr 1fr; }
}
@media (max-width: 550px) {
    .filters { grid-template-columns: 1fr; }
    .container { padding: 20px 14px; }
    .topbar-inner { padding: 12px 14px; }
    .brand-tag { display: none; }
    .intro h1 { font-size: 24px; }
    .bar-row { grid-template-columns: 100px 1fr 34px; }
}
@media (prefers-reduced-motion: reduce) { * { transition: none !important; } }
</style>
</head>
<body>

<header class="topbar">
    <div class="topbar-inner">
        <div class="brand">
            <div class="logo">
                <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2" stroke-linecap="round" aria-hidden="true">
                    <circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="4.5"/><circle cx="12" cy="12" r="1" fill="#fff"/><path d="M12 12l6-6"/>
                </svg>
            </div>
            <div>
                <h1 class="brand-name">Skill Radar</h1>
                <p class="brand-tag">Job market skills analytics</p>
            </div>
        </div>
        <div class="top-actions">
            <div class="user">
                {% if user.picture %}<img src="{{ user.picture }}" alt="" referrerpolicy="no-referrer">{% else %}<span class="avatar">{{ user.name[:1] }}</span>{% endif %}
                <div class="user-meta"><b>{{ user.name }}</b><span>{{ user.email }}</span></div>
            </div>
            <a class="signout" href="/logout">Sign out</a>
            <button class="icon-btn" id="themeBtn" onclick="toggleTheme()" aria-label="Toggle theme">🌙</button>
        </div>
    </div>
</header>

<main class="container">

    <section class="intro">
        <h1>See which skills employers want</h1>
        <p>Search live job listings, filter by site, location and work type, and spot the skills and companies that show up most.</p>
    </section>

    <section class="stats">
        <div class="stat"><p>Total jobs</p><h2 id="totalJobs">0</h2></div>
        <div class="stat accent"><p>Matching your filters</p><h2 id="filteredJobs">0</h2></div>
        <div class="stat"><p>Companies hiring</p><h2 id="companies">0</h2></div>
        <div class="stat"><p>Remote jobs</p><h2 id="remoteJobs">0</h2></div>
    </section>

    <section class="panel skills-panel">
        <div class="skills-head">
            <div>
                <h3>My skills</h3>
                <p>Pick the skills you have from the list. Skill Radar finds jobs that ask for them and ranks the best matches first.</p>
            </div>
            <label class="toggle"><input type="checkbox" id="matchOnly" checked> Only show jobs that match my skills</label>
        </div>
        <div class="skill-input">
            <div class="suggest">
                <input type="text" id="skillInput" placeholder="Search skills and pick one from the list" autocomplete="off" role="combobox" aria-expanded="false" aria-label="Search skills">
                <div class="suggest-list" id="suggestList" role="listbox"></div>
            </div>
        </div>
        <div class="popular" id="popularSkills"></div>
        <div class="chips mine" id="mySkills"></div>
    </section>

    <section class="panel">
        <div class="skills-head">
            <div>
                <h3>Job alerts</h3>
                <p>Pick the skills, location and work type you want. When a new job that fits is posted, we email it to <b>{{ user.email }}</b>. You only get new jobs, never the ones already listed.</p>
            </div>
        </div>
        <div class="skill-input">
            <div class="suggest">
                <input type="text" id="alertSkillInput" placeholder="Search skills for your alert and pick from the list" autocomplete="off" role="combobox" aria-expanded="false" aria-label="Alert skills">
                <div class="suggest-list" id="alertSuggest" role="listbox"></div>
            </div>
        </div>
        <div class="chips mine" id="alertPending"></div>
        <div class="alert-form">
            <select id="alertLocation" aria-label="Alert location"><option value="">Any location</option></select>
            <select id="alertMode" aria-label="Skill matching">
                <option value="any">Job has any of my skills</option>
                <option value="all">Job has all of my skills</option>
            </select>
            <label class="toggle"><input type="checkbox" id="alertRemote"> Remote only</label>
            <button onclick="createAlert()">Create alert</button>
        </div>
        <div class="actions">
            <button class="reset" onclick="alertFromMySkills()">Use my skills above</button>
        </div>
        <div class="alert-msg" id="alertMsg" role="status"></div>
        <div id="alertList"></div>
    </section>

    <section class="panel">
        <div class="filters">
            <input type="text" id="search" placeholder="Search by title, company or skill" aria-label="Search jobs">
            <select id="siteFilter" aria-label="Site"><option value="">All sites</option></select>
            <select id="locationFilter" aria-label="Location"><option value="">All locations</option></select>
            <select id="remoteFilter" aria-label="Job type">
                <option value="">All job types</option>
                <option value="remote">Remote</option>
                <option value="onsite">On-site / other</option>
            </select>
        </div>
        <div class="actions">
            <button onclick="resetFilters()" class="reset">Reset filters</button>
        </div>
    </section>

    <section class="insights">
        <div class="insight">
            <h3>Most in-demand skills</h3>
            <p class="sub">Skills mentioned most across matching jobs</p>
            <div id="topSkills"></div>
        </div>
        <div class="insight">
            <h3>Top hiring companies</h3>
            <p class="sub">Companies with the most matching jobs</p>
            <div id="topCompanies"></div>
        </div>
    </section>

    <section class="table-panel">
        <div class="table-header">
            <h2>Job listings</h2>
            <div class="table-tools">
                <label>Rows per page
                    <select id="pageSizeSelect">
                        <option value="10">10</option>
                        <option value="20" selected>20</option>
                        <option value="50">50</option>
                        <option value="100">100</option>
                    </select>
                </label>
                <span class="result-pill" id="resultCount">0 results</span>
            </div>
        </div>
        <div class="table-scroll">
            <table>
                <thead>
                    <tr>
                        <th class="sortable" data-col="title">Job title <i></i></th>
                        <th class="sortable" data-col="_match">Match <i></i></th>
                        <th class="sortable" data-col="company">Company <i></i></th>
                        <th class="sortable" data-col="location">Location <i></i></th>
                        <th class="sortable" data-col="site">Site <i></i></th>
                        <th class="sortable" data-col="date_posted">Date posted <i></i></th>
                        <th>Remote</th>
                        <th>Work type</th>
                        <th>Skills</th>
                        <th>Company link</th>
                    </tr>
                </thead>
                <tbody id="jobsTable"></tbody>
            </table>
            <div id="empty" class="empty" style="display:none">
                <h3>No jobs found</h3>
                <p>Try a different search or clear a filter.</p>
            </div>
        </div>
        <div class="pagination">
            <button id="prev" onclick="changePage(-1)">Previous</button>
            <span id="pageInfo">Page 1</span>
            <button id="next" onclick="changePage(1)">Next</button>
        </div>
    </section>

</main>

<footer>Skill Radar</footer>

<script>
// Data from Flask
const allJobs = {{ jobs | tojson }};

let filteredJobs = [...allJobs];
let currentPage = 1;
let pageSize = 20;
let sortColumn = "";
let sortAscending = true;
let mySkills = {{ my_skills | tojson }};
let alerts = {{ alerts | tojson }};

// ---------- Helpers ----------
const isUrl = u => /^https?:/i.test(String(u || ""));

function isRemoteJob(job) {
    return String(job.is_remote).toLowerCase() === "true" ||
           String(job.work_from_home_type).toLowerCase().includes("remote");
}

function parseSkills(value) {
    return String(value || "").replace(/[\[\]'"]/g, "").split(",").map(s => s.trim())
        .filter(s => s && !["unknown", "none", "nan", "n/a", "null"].includes(s.toLowerCase()));
}

// ---------- My skills and matching ----------
const norm = s => String(s).toLowerCase().trim();
const escRe = s => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

function computeMatches() {
    allJobs.forEach(job => {
        const hay = norm(job.title) + " , " + parseSkills(job.skills).map(norm).join(" , ");
        job._matched = mySkills.filter(skill => {
            const re = new RegExp("(^|[^a-z0-9+#])" + escRe(norm(skill)) + "($|[^a-z0-9+#])");
            return re.test(hay);
        });
        job._match = job._matched.length;
    });
}

function renderMySkills() {
    renderPopular();
    const box = document.getElementById("mySkills");
    box.innerHTML = "";
    if (!mySkills.length) {
        const p = document.createElement("span");
        p.className = "hint";
        p.textContent = "No skills yet. Search above or tap a popular skill to see matching jobs.";
        box.appendChild(p);
        return;
    }
    mySkills.forEach((skill, i) => {
        const chip = document.createElement("span");
        chip.className = "chip mine";
        chip.textContent = skill;
        const x = document.createElement("button");
        x.textContent = "×";
        x.setAttribute("aria-label", "Remove " + skill);
        x.onclick = () => { mySkills.splice(i, 1); skillsChanged(); };
        chip.appendChild(x);
        box.appendChild(chip);
    });
}

function skillsChanged() {
    fetch("/api/skills", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ skills: mySkills })
    }).catch(() => {});
    computeMatches();
    renderMySkills();
    applyFilters();
}

// Every skill that appears in the jobs data, grouped case-insensitively, most common first
const catalog = (() => {
    const map = {};
    allJobs.forEach(j => parseSkills(j.skills).forEach(sk => {
        const k = norm(sk);
        if (!k) return;
        const e = map[k] || (map[k] = { count: 0, forms: {} });
        e.count++;
        e.forms[sk] = (e.forms[sk] || 0) + 1;
    }));
    return Object.values(map)
        .map(e => ({ label: Object.entries(e.forms).sort((a, b) => b[1] - a[1])[0][0], count: e.count }))
        .sort((a, b) => b.count - a.count);
})();

let suggestIdx = -1;
let suggestItems = [];

function hideSuggest() {
    document.getElementById("suggestList").style.display = "none";
    document.getElementById("skillInput").setAttribute("aria-expanded", "false");
    suggestIdx = -1;
}

function showSuggest() {
    const q = norm(document.getElementById("skillInput").value);
    const have = new Set(mySkills.map(norm));
    suggestItems = catalog
        .filter(c => !have.has(norm(c.label)) && (!q || norm(c.label).includes(q)))
        .sort((a, b) => (norm(b.label).startsWith(q) - norm(a.label).startsWith(q)) || b.count - a.count)
        .slice(0, 8);
    const list = document.getElementById("suggestList");
    list.innerHTML = "";
    if (!suggestItems.length) {
        const d = document.createElement("div");
        d.className = "suggest-item";
        d.style.cursor = "default";
        d.textContent = q ? "No matching skill. Try another spelling." : "No more skills to add.";
        list.appendChild(d);
    }
    suggestItems.forEach((c, i) => {
        const d = document.createElement("div");
        d.className = "suggest-item" + (i === suggestIdx ? " active" : "");
        d.setAttribute("role", "option");
        d.textContent = c.label;
        const n = document.createElement("span");
        n.textContent = c.count.toLocaleString() + " jobs";
        d.appendChild(n);
        d.addEventListener("mousedown", e => { e.preventDefault(); addSkill(c.label); });
        list.appendChild(d);
    });
    list.style.display = "block";
    document.getElementById("skillInput").setAttribute("aria-expanded", "true");
}

function addSkill(label) {
    if (mySkills.length < 30 && !mySkills.some(m => norm(m) === norm(label))) mySkills.push(label);
    document.getElementById("skillInput").value = "";
    hideSuggest();
    skillsChanged();
}

function renderPopular() {
    const box = document.getElementById("popularSkills");
    box.innerHTML = "";
    const have = new Set(mySkills.map(norm));
    const top = catalog.filter(c => !have.has(norm(c.label))).slice(0, 12);
    if (!top.length) return;
    const lab = document.createElement("span");
    lab.className = "hint";
    lab.textContent = "Popular:";
    box.appendChild(lab);
    top.forEach(c => {
        const b = document.createElement("button");
        b.className = "chip pick";
        b.textContent = "+ " + c.label;
        b.onclick = () => addSkill(c.label);
        box.appendChild(b);
    });
}

// ---------- Job alerts ----------
let alertSkills = [];
let aIdx = -1;
let aItems = [];

function setAlertMsg(text, ok) {
    const el = document.getElementById("alertMsg");
    el.textContent = text || "";
    el.className = "alert-msg" + (text ? (ok ? " ok" : " err") : "");
}

function hideAlertSuggest() {
    document.getElementById("alertSuggest").style.display = "none";
    document.getElementById("alertSkillInput").setAttribute("aria-expanded", "false");
    aIdx = -1;
}

function showAlertSuggest() {
    const q = norm(document.getElementById("alertSkillInput").value);
    const have = new Set(alertSkills.map(norm));
    aItems = catalog
        .filter(c => !have.has(norm(c.label)) && (!q || norm(c.label).includes(q)))
        .sort((a, b) => (norm(b.label).startsWith(q) - norm(a.label).startsWith(q)) || b.count - a.count)
        .slice(0, 8);
    const list = document.getElementById("alertSuggest");
    list.innerHTML = "";
    if (!aItems.length) {
        const d = document.createElement("div");
        d.className = "suggest-item";
        d.style.cursor = "default";
        d.textContent = q ? "No matching skill. Try another spelling." : "No more skills to add.";
        list.appendChild(d);
    }
    aItems.forEach((c, i) => {
        const d = document.createElement("div");
        d.className = "suggest-item" + (i === aIdx ? " active" : "");
        d.setAttribute("role", "option");
        d.textContent = c.label;
        const n = document.createElement("span");
        n.textContent = c.count.toLocaleString() + " jobs";
        d.appendChild(n);
        d.addEventListener("mousedown", e => { e.preventDefault(); addAlertSkill(c.label); });
        list.appendChild(d);
    });
    list.style.display = "block";
    document.getElementById("alertSkillInput").setAttribute("aria-expanded", "true");
}

function addAlertSkill(label) {
    if (alertSkills.length < 10 && !alertSkills.some(s => norm(s) === norm(label))) alertSkills.push(label);
    document.getElementById("alertSkillInput").value = "";
    hideAlertSuggest();
    renderPending();
}

function renderPending() {
    const box = document.getElementById("alertPending");
    box.innerHTML = "";
    if (!alertSkills.length) {
        const p = document.createElement("span");
        p.className = "hint";
        p.textContent = "No skills picked for this alert yet.";
        box.appendChild(p);
        return;
    }
    alertSkills.forEach((skill, i) => {
        const chip = document.createElement("span");
        chip.className = "chip mine";
        chip.textContent = skill;
        const x = document.createElement("button");
        x.textContent = "×";
        x.setAttribute("aria-label", "Remove " + skill);
        x.onclick = () => { alertSkills.splice(i, 1); renderPending(); };
        chip.appendChild(x);
        box.appendChild(chip);
    });
}

function alertFromMySkills() {
    alertSkills = mySkills.slice(0, 10);
    renderPending();
}

// Alert locations are stored as "city:Cairo" (a whole city, all its areas)
// or "loc:Heliopolis, Cairo, Egypt" (one exact location). Old alerts just have "Cairo".
function prettyLocation(v) {
    if (!v) return "Any location";
    if (v.startsWith("loc:")) return v.slice(4);
    if (v.startsWith("city:")) return v.slice(5) + " (all areas)";
    return v + " (all areas)";
}

function renderAlerts() {
    const box = document.getElementById("alertList");
    box.innerHTML = "";
    if (!alerts.length) return;
    alerts.forEach(a => {
        const item = document.createElement("div");
        item.className = "alert-item";

        const left = document.createElement("div");
        const chips = document.createElement("div");
        chips.className = "chips";
        a.skills.forEach(s => {
            const c = document.createElement("span");
            c.className = "chip";
            c.textContent = s;
            chips.appendChild(c);
        });
        const meta = document.createElement("div");
        meta.className = "alert-meta";
        meta.textContent = [
            a.match_all ? "All skills" : "Any skill",
            prettyLocation(a.location),
            a.remote ? "Remote only" : "Any work type"
        ].join(" · ");
        left.append(chips, meta);

        const acts = document.createElement("div");
        acts.className = "alert-actions";
        const test = document.createElement("button");
        test.className = "reset";
        test.textContent = "Send test email";
        test.onclick = async () => {
            setAlertMsg("Sending test email...", true);
            try {
                const r = await fetch("/api/alerts/" + a.id + "/test", { method: "POST" });
                const j = await r.json().catch(() => ({}));
                if (r.ok) setAlertMsg("Test email sent with " + j.sent + " current job(s). Check your inbox and spam.", true);
                else setAlertMsg(j.error || "Could not send the test email.", false);
            } catch (e) { setAlertMsg("Could not reach the server.", false); }
        };
        const del = document.createElement("button");
        del.className = "reset";
        del.textContent = "Delete";
        del.onclick = async () => {
            try {
                const r = await fetch("/api/alerts/" + a.id, { method: "DELETE" });
                const j = await r.json();
                alerts = j.alerts || [];
                renderAlerts();
                setAlertMsg("Alert deleted.", true);
            } catch (e) { setAlertMsg("Could not delete the alert.", false); }
        };
        acts.append(test, del);

        item.append(left, acts);
        box.appendChild(item);
    });
}

async function createAlert() {
    if (!alertSkills.length) { setAlertMsg("Pick at least one skill first.", false); return; }
    try {
        const r = await fetch("/api/alerts", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                skills: alertSkills,
                location: document.getElementById("alertLocation").value,
                remote: document.getElementById("alertRemote").checked,
                match_all: document.getElementById("alertMode").value === "all"
            })
        });
        const j = await r.json().catch(() => ({}));
        if (!r.ok) { setAlertMsg(j.error || "Could not create the alert.", false); return; }
        alerts = j.alerts || [];
        alertSkills = [];
        renderPending();
        renderAlerts();
        setAlertMsg("Alert created. We will email you when a new matching job appears.", true);
    } catch (e) { setAlertMsg("Could not reach the server.", false); }
}

function initAlerts() {
    const sel = document.getElementById("alertLocation");

    // Group 1: whole cities (include all the areas inside them)
    const cities = [...new Set(allJobs.map(j => j.city).filter(Boolean))].sort();
    const g1 = document.createElement("optgroup");
    g1.label = "Cities (includes nearby areas)";
    cities.forEach(c => g1.appendChild(new Option(c, "city:" + c)));

    // Group 2: every exact location found in the jobs (same list as the main filter)
    const locs = [...new Set(allJobs.map(j => j.location).filter(Boolean))].sort();
    const g2 = document.createElement("optgroup");
    g2.label = "Exact locations";
    locs.forEach(l => g2.appendChild(new Option(l, "loc:" + l)));

    if (cities.length) sel.appendChild(g1);
    if (locs.length) sel.appendChild(g2);

    renderPending();
    renderAlerts();
}

// ---------- Theme ----------
function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    document.getElementById("themeBtn").textContent = theme === "dark" ? "☀️" : "🌙";
}

function toggleTheme() {
    const next = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
    applyTheme(next);
    try { localStorage.setItem("theme", next); } catch (e) {}
}

function initTheme() {
    let saved = null;
    try { saved = localStorage.getItem("theme"); } catch (e) {}
    const prefersDark = window.matchMedia("(prefers-color-scheme: dark)").matches;
    applyTheme(saved || (prefersDark ? "dark" : "light"));
}

// ---------- Filters ----------
function populateFilters() {
    const siteFilter = document.getElementById("siteFilter");
    const locationFilter = document.getElementById("locationFilter");
    const sites = [...new Set(allJobs.map(j => j.site).filter(Boolean))].sort();
    const locations = [...new Set(allJobs.map(j => j.location).filter(Boolean))].sort();
    sites.forEach(v => siteFilter.add(new Option(v, v)));
    locations.forEach(v => locationFilter.add(new Option(v, v)));
}

// ---------- Animated numbers ----------
function animateNumber(el, target) {
    const from = parseInt(el.dataset.value || "0", 10);
    el.dataset.value = target;
    const start = performance.now();
    function tick(now) {
        const p = Math.min((now - start) / 450, 1);
        const eased = 1 - Math.pow(1 - p, 3);
        el.textContent = Math.round(from + (target - from) * eased).toLocaleString();
        if (p < 1) requestAnimationFrame(tick);
    }
    requestAnimationFrame(tick);
}

// ---------- Statistics ----------
function updateStats() {
    animateNumber(document.getElementById("totalJobs"), allJobs.length);
    animateNumber(document.getElementById("filteredJobs"), filteredJobs.length);
    animateNumber(document.getElementById("companies"),
        new Set(filteredJobs.map(j => j.company).filter(Boolean)).size);
    animateNumber(document.getElementById("remoteJobs"),
        filteredJobs.filter(j => String(j.is_remote).toLowerCase() === "true").length);
    document.getElementById("resultCount").textContent = filteredJobs.length.toLocaleString() + " results";
}

// ---------- Insights ----------
function topCounts(values, limit) {
    const counts = {};
    values.forEach(v => { counts[v] = (counts[v] || 0) + 1; });
    return Object.entries(counts).sort((a, b) => b[1] - a[1]).slice(0, limit);
}

function renderBars(containerId, entries) {
    const box = document.getElementById(containerId);
    box.innerHTML = "";
    if (!entries.length) {
        const p = document.createElement("p");
        p.className = "no-data";
        p.textContent = "No data for the current filters.";
        box.appendChild(p);
        return;
    }
    const max = entries[0][1];
    entries.forEach(([label, count]) => {
        const row = document.createElement("div");
        row.className = "bar-row";
        const name = document.createElement("div");
        name.className = "bar-label";
        name.textContent = label;
        name.title = label;
        const track = document.createElement("div");
        track.className = "bar-track";
        const fill = document.createElement("div");
        fill.className = "bar-fill";
        fill.style.width = (count / max * 100) + "%";
        track.appendChild(fill);
        const num = document.createElement("div");
        num.className = "bar-count";
        num.textContent = count;
        row.append(name, track, num);
        box.appendChild(row);
    });
}

function updateInsights() {
    renderBars("topCompanies", topCounts(filteredJobs.map(j => j.company).filter(Boolean), 8));
    renderBars("topSkills", topCounts(filteredJobs.flatMap(j => parseSkills(j.skills)), 8));
}

// ---------- Search and filters ----------
function applyFilters() {
    const search = document.getElementById("search").value.toLowerCase();
    const site = document.getElementById("siteFilter").value;
    const location = document.getElementById("locationFilter").value;
    const remote = document.getElementById("remoteFilter").value;
    const matchOnly = document.getElementById("matchOnly").checked && mySkills.length > 0;

    filteredJobs = allJobs.filter(job => {
        const searchable = Object.values(job).join(" ").toLowerCase();
        const jobIsRemote = isRemoteJob(job);
        return searchable.includes(search) &&
            (!matchOnly || job._match > 0) &&
            (!site || job.site === site) &&
            (!location || job.location === location) &&
            (!remote || (remote === "remote" && jobIsRemote) || (remote === "onsite" && !jobIsRemote));
    });

    if (sortColumn) sortList();
    else if (mySkills.length) filteredJobs.sort((a, b) => b._match - a._match);
    currentPage = 1;
    updateStats();
    updateInsights();
    renderTable();
}

// ---------- Render table ----------
function makeCell(value) {
    const td = document.createElement("td");
    td.textContent = value || "-";
    return td;
}

function renderTable() {
    const start = (currentPage - 1) * pageSize;
    const pageJobs = filteredJobs.slice(start, start + pageSize);
    const tbody = document.getElementById("jobsTable");
    tbody.innerHTML = "";
    document.getElementById("empty").style.display = pageJobs.length ? "none" : "block";

    pageJobs.forEach(job => {
        const tr = document.createElement("tr");

        const titleTd = document.createElement("td");
        const titleLink = document.createElement("a");
        titleLink.className = "job-title";
        titleLink.textContent = job.title || "View job";
        if (isUrl(job.job_url)) {
            titleLink.href = job.job_url;
            titleLink.target = "_blank";
            titleLink.rel = "noopener noreferrer";
        }
        titleTd.appendChild(titleLink);
        tr.appendChild(titleTd);

        const matchTd = document.createElement("td");
        if (mySkills.length) {
            const mb = document.createElement("span");
            mb.className = "badge " + (job._match ? "remote" : "other");
            mb.textContent = job._match + " of " + mySkills.length;
            mb.title = job._matched.join(", ") || "No matching skills";
            matchTd.appendChild(mb);
        } else {
            matchTd.textContent = "-";
        }
        tr.appendChild(matchTd);

        const companyNameTd = makeCell(job.company);
        companyNameTd.className = "company-name";
        tr.appendChild(companyNameTd);

        tr.appendChild(makeCell(job.location));
        tr.appendChild(makeCell(job.site));
        tr.appendChild(makeCell(job.date_posted));

        const remoteTd = document.createElement("td");
        const remoteBadge = document.createElement("span");
        const remote = String(job.is_remote).toLowerCase() === "true";
        remoteBadge.className = "badge " + (remote ? "remote" : "other");
        remoteBadge.textContent = remote ? "Remote" : "Other";
        remoteTd.appendChild(remoteBadge);
        tr.appendChild(remoteTd);

        tr.appendChild(makeCell(job.work_from_home_type));

        const skillsTd = document.createElement("td");
        const matchedSet = new Set((job._matched || []).map(norm));
        const skills = parseSkills(job.skills).sort((a, b) => matchedSet.has(norm(b)) - matchedSet.has(norm(a)));
        if (skills.length) {
            const wrap = document.createElement("div");
            wrap.className = "chips";
            skills.slice(0, 4).forEach(s => {
                const chip = document.createElement("span");
                chip.className = "chip" + (matchedSet.has(norm(s)) ? " hit" : "");
                chip.textContent = s;
                wrap.appendChild(chip);
            });
            if (skills.length > 4) {
                const more = document.createElement("span");
                more.className = "chip more";
                more.textContent = "+" + (skills.length - 4);
                more.title = skills.slice(4).join(", ");
                wrap.appendChild(more);
            }
            skillsTd.appendChild(wrap);
        } else {
            skillsTd.textContent = "-";
        }
        tr.appendChild(skillsTd);

        const companyTd = document.createElement("td");
        if (isUrl(job.company_url)) {
            const link = document.createElement("a");
            link.className = "ext";
            link.href = job.company_url;
            link.target = "_blank";
            link.rel = "noopener noreferrer";
            link.textContent = "Visit company ↗";
            companyTd.appendChild(link);
        } else {
            companyTd.textContent = "-";
        }
        tr.appendChild(companyTd);
        tbody.appendChild(tr);
    });

    const totalPages = Math.max(1, Math.ceil(filteredJobs.length / pageSize));
    document.getElementById("pageInfo").textContent = "Page " + currentPage + " of " + totalPages;
    document.getElementById("prev").disabled = currentPage === 1;
    document.getElementById("next").disabled = currentPage >= totalPages;
}

// ---------- Pagination ----------
function changePage(direction) {
    const totalPages = Math.max(1, Math.ceil(filteredJobs.length / pageSize));
    currentPage = Math.max(1, Math.min(totalPages, currentPage + direction));
    renderTable();
    document.querySelector(".table-scroll").scrollTop = 0;
}

// ---------- Sorting ----------
function sortList() {
    filteredJobs.sort((a, b) => {
        if (sortColumn === "_match") return sortAscending ? a._match - b._match : b._match - a._match;
        const x = String(a[sortColumn] || "").toLowerCase();
        const y = String(b[sortColumn] || "").toLowerCase();
        return sortAscending ? x.localeCompare(y) : y.localeCompare(x);
    });
}

function updateSortIndicators() {
    document.querySelectorAll("th.sortable").forEach(th => {
        const active = th.dataset.col === sortColumn;
        th.classList.toggle("sorted", active);
        th.querySelector("i").textContent = active ? (sortAscending ? "▲" : "▼") : "↕";
    });
}

function sortData(column) {
    if (sortColumn === column) {
        sortAscending = !sortAscending;
    } else {
        sortColumn = column;
        sortAscending = true;
    }
    sortList();
    currentPage = 1;
    updateSortIndicators();
    renderTable();
}

// ---------- Reset ----------
function resetFilters() {
    document.getElementById("search").value = "";
    document.getElementById("siteFilter").value = "";
    document.getElementById("locationFilter").value = "";
    document.getElementById("remoteFilter").value = "";
    applyFilters();
}

// ---------- Events ----------
let searchTimer;
document.getElementById("search").addEventListener("input", () => {
    clearTimeout(searchTimer);
    searchTimer = setTimeout(applyFilters, 200);
});
document.getElementById("siteFilter").addEventListener("change", applyFilters);
document.getElementById("locationFilter").addEventListener("change", applyFilters);
document.getElementById("remoteFilter").addEventListener("change", applyFilters);
document.getElementById("matchOnly").addEventListener("change", applyFilters);
const skillInput = document.getElementById("skillInput");
skillInput.addEventListener("input", () => { suggestIdx = -1; showSuggest(); });
skillInput.addEventListener("focus", showSuggest);
skillInput.addEventListener("blur", hideSuggest);
skillInput.addEventListener("keydown", e => {
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        if (document.getElementById("suggestList").style.display !== "block") showSuggest();
        const n = suggestItems.length;
        if (!n) return;
        suggestIdx = (suggestIdx + (e.key === "ArrowDown" ? 1 : -1) + n) % n;
        showSuggest();
    } else if (e.key === "Enter") {
        e.preventDefault();
        const pick = suggestItems[suggestIdx >= 0 ? suggestIdx : 0];
        if (pick && (suggestIdx >= 0 || skillInput.value.trim())) addSkill(pick.label);
    } else if (e.key === "Escape") {
        hideSuggest();
    }
});
const alertSkillInput = document.getElementById("alertSkillInput");
alertSkillInput.addEventListener("input", () => { aIdx = -1; showAlertSuggest(); });
alertSkillInput.addEventListener("focus", showAlertSuggest);
alertSkillInput.addEventListener("blur", hideAlertSuggest);
alertSkillInput.addEventListener("keydown", e => {
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        if (document.getElementById("alertSuggest").style.display !== "block") showAlertSuggest();
        const n = aItems.length;
        if (!n) return;
        aIdx = (aIdx + (e.key === "ArrowDown" ? 1 : -1) + n) % n;
        showAlertSuggest();
    } else if (e.key === "Enter") {
        e.preventDefault();
        const pick = aItems[aIdx >= 0 ? aIdx : 0];
        if (pick && (aIdx >= 0 || alertSkillInput.value.trim())) addAlertSkill(pick.label);
    } else if (e.key === "Escape") {
        hideAlertSuggest();
    }
});
document.getElementById("pageSizeSelect").addEventListener("change", e => {
    pageSize = parseInt(e.target.value, 10);
    currentPage = 1;
    renderTable();
});
document.querySelectorAll("th.sortable").forEach(th => {
    th.addEventListener("click", () => sortData(th.dataset.col));
});

// ---------- Start ----------
initTheme();
populateFilters();
computeMatches();
renderMySkills();
initAlerts();
updateSortIndicators();
applyFilters();
</script>

</body>
</html>
"""

LOGIN_HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Sign in | Skill Radar</title>
<link href="https://fonts.googleapis.com/css2?family=Manrope:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<script src="https://accounts.google.com/gsi/client" async defer></script>
<style>
* { box-sizing: border-box; }
body { margin: 0; font-family: Manrope, -apple-system, "Segoe UI", Arial, sans-serif; color: #0f172a; background: #fff; min-height: 100vh; display: grid; grid-template-columns: 1.1fr 1fr; -webkit-font-smoothing: antialiased; }
.hero { background: #0a1f33; color: #e6f0f7; padding: 56px 64px; display: flex; flex-direction: column; justify-content: space-between; position: relative; overflow: hidden; }
.brand { display: flex; align-items: center; gap: 12px; font-weight: 800; font-size: 20px; letter-spacing: -.02em; position: relative; z-index: 1; }
.logo { width: 36px; height: 36px; border-radius: 10px; background: #0f766e; display: grid; place-items: center; }
.hero h1 { font-size: 40px; line-height: 1.15; letter-spacing: -.03em; margin: 0 0 14px; font-weight: 800; max-width: 460px; position: relative; z-index: 1; }
.hero p { color: #9db4c7; max-width: 440px; margin: 0; font-size: 16px; position: relative; z-index: 1; }
.hero small { color: #6f8aa0; position: relative; z-index: 1; }
.radar { position: absolute; right: -180px; bottom: -180px; width: 620px; height: 620px; opacity: .55; }
.panel { display: grid; place-items: center; padding: 40px 24px; background: #f5f7fa; }
.card { width: 100%; max-width: 400px; background: #fff; border: 1px solid #e2e8f0; border-radius: 12px; padding: 36px; box-shadow: 0 1px 2px rgba(15,23,42,.05), 0 8px 24px rgba(15,23,42,.06); }
.card h2 { margin: 0 0 6px; font-size: 24px; letter-spacing: -.02em; }
.card p { margin: 0 0 26px; color: #5b6b80; font-size: 14px; }
#gbtn { display: flex; justify-content: center; min-height: 44px; }
.note { margin-top: 22px; font-size: 12.5px; color: #64748b; text-align: center; }
.error { background: #fdecec; color: #9b1c1c; border-radius: 8px; padding: 10px 12px; font-size: 13px; margin-bottom: 16px; display: none; }
.setup { background: #fff7e6; color: #8a5a00; border-radius: 8px; padding: 12px 14px; font-size: 13px; }
@media (max-width: 860px) { body { grid-template-columns: 1fr; } .hero { padding: 32px 24px; gap: 28px; } .hero h1 { font-size: 28px; } .hero small, .radar { display: none; } }
</style>
</head>
<body>
<section class="hero">
    <div class="brand">
        <div class="logo"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="4.5"/><circle cx="12" cy="12" r="1" fill="#fff"/><path d="M12 12l6-6"/></svg></div>
        Skill Radar
    </div>
    <div>
        <h1>Know which skills the job market is asking for.</h1>
        <p>Search thousands of live listings and see the skills and companies that show up most.</p>
    </div>
    <small>Skill Radar</small>
    <svg class="radar" viewBox="0 0 600 600" fill="none" stroke="#2bb3a6" stroke-width="1.5"><circle cx="300" cy="300" r="290"/><circle cx="300" cy="300" r="210"/><circle cx="300" cy="300" r="130"/><circle cx="300" cy="300" r="50"/><path d="M300 10v580M10 300h580"/></svg>
</section>
<section class="panel">
    <div class="card">
        <h2>Sign in</h2>
        <p>Use your Google account to open the dashboard.</p>
        <div class="error" id="err"></div>
        {% if client_id %}
        <div id="gbtn"></div>
        {% else %}
        <div class="setup">Google sign-in is not set up yet. Set the <b>GOOGLE_CLIENT_ID</b> environment variable and restart the app.</div>
        {% endif %}
        <div class="note">We only read your name, email and profile photo.</div>
    </div>
</section>
{% if client_id %}
<script>
function showError(m) { const e = document.getElementById("err"); e.textContent = m; e.style.display = "block"; }
async function onCredential(resp) {
    try {
        const r = await fetch("/auth/google", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ credential: resp.credential })
        });
        if (r.ok) { location.href = "/"; return; }
        const j = await r.json().catch(() => ({}));
        showError(j.error || "Sign-in failed. Please try again.");
    } catch (e) { showError("Could not reach the server. Please try again."); }
}
window.onload = () => {
    google.accounts.id.initialize({ client_id: {{ client_id | tojson }}, callback: onCredential });
    google.accounts.id.renderButton(document.getElementById("gbtn"),
        { theme: "outline", size: "large", text: "continue_with", shape: "rectangular", width: 328 });
};
</script>
{% endif %}
</body>
</html>
"""


# ---------------- Storage helpers ----------------
_file_lock = threading.Lock()


def _read(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def _write(path, obj):
    with open(path, "w") as f:
        json.dump(obj, f)


SKILLS_FILE = BASE + "user_skills.json"


def load_skills(email):
    try:
        with open(SKILLS_FILE) as f:
            return json.load(f).get(email.lower(), [])
    except Exception:
        return []


def save_skills(email, skills):
    with _file_lock:
        try:
            with open(SKILLS_FILE) as f:
                store = json.load(f)
        except Exception:
            store = {}
        store[email.lower()] = skills
        with open(SKILLS_FILE, "w") as f:
            json.dump(store, f)


def load_alerts(email):
    with _file_lock:
        return _read(ALERTS_FILE, {}).get(email.lower(), [])


# ---------------- Job alerts ----------------
def job_key(job):
    return job["job_url"] or f"{job['title']}|{job['company']}"


def is_remote(job):
    return job["is_remote"].lower() == "true" or "remote" in job["work_from_home_type"].lower()


def location_ok(alert_loc, job):
    """Alert locations look like 'city:Cairo' (whole city), 'loc:Heliopolis, Cairo, Egypt' (exact),
    or just 'Cairo' (old alerts, treated as a whole city)."""
    if not alert_loc:
        return True
    if alert_loc.startswith("loc:"):
        return alert_loc[4:].strip().lower() == job.get("location", "").strip().lower()
    if alert_loc.startswith("city:"):
        return alert_loc[5:] == job.get("city", "")
    return alert_loc == job.get("city", "")


def match_alert(job, alert):
    """Returns the list of matched skills if the job fits the alert, otherwise None."""
    skills_text = job["skills"] if ALERT_USE_AI_SKILLS else job.get("skills_core", job["skills"])
    hay = (job["title"] + " , " + skills_text).lower()
    hits = [s for s in alert["skills"]
            if re.search(r"(?<![a-z0-9+#])" + re.escape(s.lower()) + r"(?![a-z0-9+#])", hay)]
    if not hits:
        return None
    if alert.get("match_all") and len(hits) < len(alert["skills"]):
        return None
    if not location_ok(alert.get("location", ""), job):
        return None
    if alert.get("remote") and not is_remote(job):
        return None
    return hits


def send_email(to, items, subject=None):
    """items = list of (job, matched_skills). Sends one email with all of them."""
    if not (SMTP_USER and SMTP_PASS):
        raise RuntimeError("SMTP_USER / SMTP_PASS are not set")
    msg = EmailMessage()
    msg["Subject"] = subject or f"Skill Radar: {len(items)} new job(s) match your alerts"
    msg["From"] = f"Skill Radar <{SMTP_USER}>"
    msg["To"] = to

    text_parts, rows = [], []
    for job, hits in items[:30]:
        where = ", ".join(x for x in [job["company"], job["location"]] if x) or "n/a"
        skills = ", ".join(sorted(hits))
        link = job["job_url"] if job["job_url"].lower().startswith("http") else ""
        text_parts.append(f"- {job['title']}\n  {where}\n  Matches: {skills}\n  {link}")
        title_html = h_escape(job["title"] or "Job")
        if link:
            title_html = (f'<a href="{h_escape(link)}" style="color:#0b5f8a;font-weight:700;'
                          f'text-decoration:none">{title_html}</a>')
        rows.append(
            '<tr><td style="padding:12px 0;border-bottom:1px solid #e2e8f0">'
            f'{title_html}<br>'
            f'<span style="color:#5b6b80;font-size:13px">{h_escape(where)}</span><br>'
            f'<span style="color:#0f766e;font-size:12px;font-weight:600">Matches: {h_escape(skills)}</span>'
            '</td></tr>'
        )
    extra = len(items) - 30
    if extra > 0:
        text_parts.append(f"...and {extra} more on the dashboard.")
        rows.append(f'<tr><td style="padding:12px 0;color:#5b6b80">...and {extra} more on the dashboard.</td></tr>')

    footer_text = ("\n\nYou are receiving this because you created a job alert on Skill Radar. "
                   "Delete the alert in the dashboard to stop these emails.")
    msg.set_content("Jobs matching your alerts:\n\n" + "\n\n".join(text_parts) + footer_text)
    msg.add_alternative(
        '<div style="font-family:Arial,sans-serif;max-width:560px;margin:auto;color:#0f172a">'
        '<h2 style="margin:0 0 4px">Skill Radar</h2>'
        '<p style="color:#5b6b80;margin:0 0 12px">Jobs matching your alerts:</p>'
        f'<table style="width:100%;border-collapse:collapse">{"".join(rows)}</table>'
        '<p style="color:#8a97a8;font-size:12px;margin-top:20px">You are receiving this because you created '
        'a job alert on Skill Radar. Delete the alert in the dashboard to stop these emails.</p>'
        '</div>',
        subtype="html",
    )
    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as s:
        s.login(SMTP_USER, SMTP_PASS.replace(" ", ""))
        s.send_message(msg)


def check_alerts():
    """Reload the jobs, find the ones never seen before, and email whoever has a matching alert."""
    global data
    new_data = build_jobs()
    seen = set(_read(SEEN_FILE, []))
    fresh = [j for j in new_data if job_key(j) not in seen]
    data = new_data
    print(f"Alert check: {len(new_data)} jobs, {len(fresh)} new.")

    if fresh:
        with _file_lock:
            store = _read(ALERTS_FILE, {})
        for email, user_alerts in store.items():
            found = {}
            for job in fresh:
                for alert in user_alerts:
                    hits = match_alert(job, alert)
                    if hits:
                        found.setdefault(job_key(job), (job, set()))[1].update(hits)
            if found:
                try:
                    send_email(email, list(found.values()))
                    print(f"Emailed {email}: {len(found)} new job(s)")
                except Exception as e:
                    print("Email failed:", email, e)

    _write(SEEN_FILE, list(seen | {job_key(j) for j in new_data}))


def alert_loop():
    while True:
        time.sleep(CHECK_EVERY)
        try:
            check_alerts()
        except Exception as e:
            print("Alert check failed:", e)


@app.route("/")
def home():
    user = session.get("user")
    if not user:
        return render_template_string(LOGIN_HTML, client_id=GOOGLE_CLIENT_ID)
    return render_template_string(
        HTML, jobs=data, user=user,
        my_skills=load_skills(user["email"]),
        alerts=load_alerts(user["email"]),
    )


@app.route("/auth/google", methods=["POST"])
def auth_google():
    credential = (request.get_json(silent=True) or {}).get("credential", "")
    try:
        info = id_token.verify_oauth2_token(
            credential, google_requests.Request(), GOOGLE_CLIENT_ID
        )
    except Exception:
        return jsonify(error="Invalid Google sign-in. Please try again."), 401

    if not info.get("email_verified"):
        return jsonify(error="Your Google email is not verified."), 403

    # Optional: restrict access to specific emails, e.g. ALLOWED_EMAILS="a@x.com,b@y.com"
    allowed = [e.strip().lower() for e in os.environ.get("ALLOWED_EMAILS", "").split(",") if e.strip()]
    if allowed and info["email"].lower() not in allowed:
        return jsonify(error="This account does not have access."), 403

    session.permanent = True   # keeps the login for 30 days (see permanent_session_lifetime)
    session["user"] = {
        "name": info.get("name") or info["email"],
        "email": info["email"],
        "picture": info.get("picture", ""),
    }
    return jsonify(ok=True)


@app.route("/api/skills", methods=["POST"])
def api_skills():
    user = session.get("user")
    if not user:
        return jsonify(error="Not signed in."), 401
    raw = (request.get_json(silent=True) or {}).get("skills", [])
    clean, seen = [], set()
    for item in raw if isinstance(raw, list) else []:
        skill = str(item).strip()[:40]
        if skill and skill.lower() not in seen:
            seen.add(skill.lower())
            clean.append(skill)
    clean = clean[:30]
    save_skills(user["email"], clean)
    return jsonify(skills=clean)


@app.route("/api/alerts", methods=["POST"])
def api_alerts_create():
    user = session.get("user")
    if not user:
        return jsonify(error="Not signed in."), 401
    email = user["email"].lower()
    body = request.get_json(silent=True) or {}

    raw = body.get("skills", [])
    skills, seen = [], set()
    for item in raw if isinstance(raw, list) else []:
        s = str(item).strip()[:40]
        if s and s.lower() not in seen:
            seen.add(s.lower())
            skills.append(s)
    skills = skills[:10]
    if not skills:
        return jsonify(error="Pick at least one skill."), 400

    with _file_lock:
        store = _read(ALERTS_FILE, {})
        mine = store.get(email, [])
        if len(mine) >= 20:
            return jsonify(error="Alert limit reached (20). Delete one first."), 400
        mine.append({
            "id": uuid.uuid4().hex[:8],
            "skills": skills,
            "location": str(body.get("location", ""))[:160],
            "remote": bool(body.get("remote")),
            "match_all": bool(body.get("match_all")),
        })
        store[email] = mine
        _write(ALERTS_FILE, store)
    return jsonify(alerts=mine)


@app.route("/api/alerts/<alert_id>", methods=["DELETE"])
def api_alert_delete(alert_id):
    user = session.get("user")
    if not user:
        return jsonify(error="Not signed in."), 401
    email = user["email"].lower()
    with _file_lock:
        store = _read(ALERTS_FILE, {})
        store[email] = [a for a in store.get(email, []) if a["id"] != alert_id]
        _write(ALERTS_FILE, store)
        return jsonify(alerts=store[email])


@app.route("/api/alerts/<alert_id>/test", methods=["POST"])
def api_alert_test(alert_id):
    """Sends the user a sample email with up to 5 jobs that match this alert right now."""
    user = session.get("user")
    if not user:
        return jsonify(error="Not signed in."), 401
    email = user["email"].lower()
    alert = next((a for a in load_alerts(email) if a["id"] == alert_id), None)
    if not alert:
        return jsonify(error="Alert not found."), 404
    items = []
    for job in data:
        hits = match_alert(job, alert)
        if hits:
            items.append((job, set(hits)))
            if len(items) >= 5:
                break
    if not items:
        return jsonify(error="No current jobs match this alert yet, so there is nothing to send."), 404
    try:
        send_email(email, items, subject="Skill Radar test: jobs that match your alert")
    except Exception as e:
        return jsonify(error=f"Could not send the email: {e}"), 500
    return jsonify(ok=True, sent=len(items))


@app.route("/logout")
def logout():
    session.clear()
    return redirect("/")


if __name__ == "__main__":

    # First run: treat every job that already exists as "seen", so nobody gets flooded.
    if not os.path.exists(SEEN_FILE):
        _write(SEEN_FILE, [job_key(j) for j in data])
    threading.Thread(target=alert_loop, daemon=True).start()

    # The ngrok token is already saved on this cluster. If ngrok ever says "not authenticated",
    # run this once in a separate cell (never paste the token into code you share):
    #ngrok.set_auth_token("3Mpk1qUHeJ9893iO0QaMPVuHokq_7HnCFQdn65mo4yRhAxVgH")
    ngrok.kill()
    time.sleep(3)

    public_url = ngrok.connect(5000).public_url

    print("Jobs Dashboard is running!")
    print("Public URL:", public_url)

    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False,
        use_reloader=False
    )