# SkillRadar 🎯
### Smart Job Discovery & Skills Analytics Platform for Egypt

**Discover opportunities. Understand the market. Build the right skills.**

SkillRadar is an end-to-end data engineering platform designed to collect, process, and analyze technology job postings in Egypt. It transforms raw job listings into structured market insights, helping job seekers discover relevant opportunities and understand the skills employers are looking for.

The platform combines automated job scraping, Databricks-based data processing, skills extraction, AI-powered suggestions, an interactive web application, and business intelligence dashboards.
----
<!-- PROJECT HERO IMAGE -->

<p align="center">   <img src="images/Infographics.png" alt="SkillRadar Project Preview" width="100%"> </p>
---
### Live Demo
[https://verbalize-sincerity-vocalist.ngrok-free.dev/](https://verbalize-sincerity-vocalist.ngrok-free.dev/)
---
### Telegram Bot
[https://t.me/SkillRadar14](https://t.me/SkillRadar14)
---
## 🚀 Key Features

- **Automated Job Scraping:** Collects technology job postings from LinkedIn, Indeed, and Bayt across 18 data-related search terms.
- **Data Engineering Pipeline:** Processes raw job data through Bronze, Silver, and Gold layers using the Medallion Architecture.
- **Data Cleaning & Enrichment:** Handles missing descriptions, extracts skills, classifies work arrangements, and removes duplicate postings.
- **Job Market Analytics:** Provides insights into in-demand skills, hiring companies, locations, seniority levels, job categories, and data quality.
- **Smart Job Matching:** Ranks job opportunities based on users' saved skills.
- **AI-Powered Skill Suggestions:** Uses Qwen2.5-1.5B-Instruct to suggest relevant skills based on job titles.
- **Interactive Web Dashboard:** Includes Google Sign-In, search, filtering, sorting, pagination, charts, and light/dark themes.
- **Personalized Email Alerts:** Notifies users about matching opportunities based on skills, location, and remote-work preferences.
- **Telegram Integration:** Publishes collected job opportunities to a Telegram chat.
- **Power BI Analytics:** Visualizes job market trends and hiring insights through interactive dashboards.

---

## 🏗️ System Architecture

SkillRadar follows the **Medallion Architecture** to ensure structured data processing and analytics.

```mermaid
flowchart TD
    A[LinkedIn / Indeed / Bayt] --> B[Bronze Layer]
    B --> C[Silver Layer]
    C --> D[Gold Layer]
    C --> E[Flask Web Application]
    D --> F[Power BI Dashboard]
    E --> G[Job Matching]
    E --> H[Email Alerts]
    C --> I[Telegram Bot]
    E --> J[AI Skill Suggestions]
```

### Data Pipeline

| Layer | Description |
|---|---|
| Bronze | Stores raw scraped job postings |
| Silver | Cleans, enriches, extracts skills, and removes duplicates |
| Gold | Provides structured analytical tables and SQL views for reporting |

---

## 🛠️ Technology Stack

| Category | Technologies |
|---|---|
| Data Platform | Databricks, Unity Catalog, Delta Lake |
| Data Processing | PySpark, Pandas, SQL |
| Web Scraping | JobSpy, Requests, BeautifulSoup |
| AI & NLP | Hugging Face Transformers, Qwen2.5 |
| Backend | Python, Flask |
| Frontend | HTML, CSS, JavaScript |
| Authentication | Google OAuth |
| Business Intelligence | Microsoft Power BI |
| Notifications | Gmail SMTP, Telegram Bot API |
| Tunneling | ngrok |

---

## 🖥️ Web Application Preview

SkillRadar provides an interactive web dashboard for discovering job opportunities, managing skills, and receiving personalized job alerts.

### Home Page

![SkillRadar Home Page](images/web-home.jpeg)

### Job Search & Filtering

![Job Search & Filtering](images/job-search.jpeg)

### My Skills & Job Matching

![My Skills & Job Matching](images/skill-matching.jpeg)

### Email Alerts

!![Email Alerts](images/Email%20Alert.jpeg)

---

## 📊 Power BI Dashboard

The Power BI dashboard transforms processed job-market data into actionable insights about the Egyptian technology job market.

### Market Overview

![Market Overview](images/Market%20overview.jpeg)
git add README.md
### Skills Demand Analysis

![Skills Analysis](images/skills.jpeg)

---

## 📂 Project Structure

| File | Description |
|---|---|
| `Jobs_Bronze.py` | Scrapes job postings and stores raw data |
| `Jobs_Silver.py` | Cleans, enriches, and deduplicates job data |
| `Gold_Queries.dbquery.ipynb` | Creates Gold analytical tables and SQL views |
| `Jobs_Gold.py` | Selects and prepares analytical data from Silver |
| `Jobs_Flask.py` | Runs the web dashboard, API, and email alerts |
| `Jobs_Telegram.py` | Publishes job listings to Telegram |

Runtime JSON files are generated for user skills, alerts, processed jobs, and AI suggestion caching. They should not be committed to the repository.

---

## 📊 Data Model

### Main Tables

| Table | Layer | Description |
|---|---|---|
| `jobs` | Bronze | Raw scraped job postings |
| `jobs` | Silver | Cleaned and enriched job postings |
| `jobs_fact` | Gold | Job-level analytical data |
| `jobs_skills_fact` | Gold | Job-to-skill analytical data |

### Analytics Views

- Job Market Overview
- Job Trends Analysis
- Skills Demand
- Skills by Job
- Skills by Location
- Company Analysis
- Location Analysis
- Seniority Analysis
- Remote Work Analysis
- Source Trends
- Data Quality
- Duplicate Analysis
- Top Job Titles
- Skill Combinations

---

## ⚙️ Getting Started

### Prerequisites

- Databricks workspace with Unity Catalog
- Google OAuth Client ID
- Gmail account with an App Password
- ngrok account and authentication token
- Telegram Bot Token and Chat ID (optional)

### 1. Create Databricks Catalog and Schemas

```sql
CREATE CATALOG IF NOT EXISTS Final_Project;

CREATE SCHEMA IF NOT EXISTS Final_Project.Layer_Bronze;
CREATE SCHEMA IF NOT EXISTS Final_Project.Layer_Silver;
CREATE SCHEMA IF NOT EXISTS Final_Project.Layer_Gold;
```

### 2. Install Dependencies

Run in the first notebook cell:

```python
%pip install python-jobspy beautifulsoup4 requests flask pyngrok google-auth transformers accelerate torch

dbutils.library.restartPython()
```

### 3. Configure Credentials

Store credentials securely using Databricks Secrets.

Example:

```python
import os

os.environ["GOOGLE_CLIENT_ID"] = dbutils.secrets.get(
    "skill-radar", "google-client-id"
)

os.environ["SECRET_KEY"] = dbutils.secrets.get(
    "skill-radar", "flask-secret-key"
)

os.environ["SMTP_USER"] = dbutils.secrets.get(
    "skill-radar", "smtp-user"
)

os.environ["SMTP_PASS"] = dbutils.secrets.get(
    "skill-radar", "smtp-pass"
)
```

Required environment variables:

| Variable | Required | Purpose |
|---|---|---|
| `GOOGLE_CLIENT_ID` | Yes | Google authentication |
| `SECRET_KEY` | Yes | Flask session security |
| `SMTP_USER` | For alerts | Email sender |
| `SMTP_PASS` | For alerts | Gmail App Password |
| `ALLOWED_EMAILS` | No | Optional authorized user list |

Telegram credentials should also be stored securely using Databricks Secrets rather than hardcoded values.

### 4. Run the Pipeline

Execute the following components in order:

1. `Jobs_Bronze.py`
2. `Jobs_Silver.py`
3. `Gold_Queries.dbquery.ipynb`
4. `Jobs_Flask.py`
5. `Jobs_Telegram.py` (optional)

The Flask application prints a public ngrok URL that can be used to access the dashboard.

**Note:** Configure the Google OAuth client's authorized origins and redirect URIs according to the deployed application URL.

---

## 🔔 How Email Alerts Work

1. Existing job postings are initially marked as seen.
2. The application checks for new jobs every 30 minutes.
3. User alert preferences are matched against available jobs.
4. Matching opportunities are grouped into an email containing up to 30 jobs.

The checking interval can be modified using `CHECK_EVERY` in `Jobs_Flask.py`.

AI-based skill matching can be disabled using:

```python
ALERT_USE_AI_SKILLS = False
```

**Important:** The Flask application does not scrape jobs independently. New postings become available after the Bronze and Silver pipeline runs again.

---

## 🔌 API Endpoints

All `/api` routes require an authenticated session.

| Method | Endpoint | Description |
|---|---|---|
| GET | `/` | Dashboard or sign-in page |
| POST | `/auth/google` | Google authentication |
| POST | `/api/skills` | Save user skills |
| POST | `/api/alerts` | Create an email alert |
| DELETE | `/api/alerts/<id>` | Delete an alert |
| POST | `/api/alerts/<id>/test` | Send a test email |
| GET | `/logout` | Sign out |

---

## ⚠️ Known Limitations

- Bronze overwrites its table on each run, retaining only the latest 24-hour scraping results.
- Skill extraction currently uses substring matching, which can produce false positives for short skill names.
- AI-generated skill suggestions are estimates based on job titles and may not always reflect actual job requirements.
- Telegram currently sends all jobs in the Silver table on each run.
- The application depends on the Databricks cluster and ngrok tunnel being active.

---

## 🔐 Security & Privacy

- Never commit API tokens, passwords, or secret keys.
- Keep `.env` files and sensitive runtime data out of version control.
- Do not commit `user_skills.json` or `job_alerts.json`, as they may contain personal information.
- Use Databricks Secrets for credentials.

Recommended `.gitignore` entries:

```gitignore
.env
*.env
user_skills.json
job_alerts.json
seen_jobs.json
title_skills_cache.json
__pycache__/
.venv/
```

---

## 👥 Team & Contributors

SkillRadar was developed as a collaborative Data Engineering project as part of the **Digital Egypt Pioneers Initiative (DEPI)**.

---

**SkillRadar — Turning Job Market Data into Career Opportunities.**
