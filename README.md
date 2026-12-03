# Skill Radar

**Job market skills analytics for Egypt.**

Skill Radar collects data and tech job postings, cleans them on Databricks, extracts the skills each job asks for, and presents the results in a web dashboard with email alerts. Jobs can also be pushed to a Telegram chat.

## Features

- **Job scraping** from LinkedIn, Indeed and Bayt for 18 data-related search terms (postings from the last 24 hours)
- **Data cleaning and enrichment:** fills in missing descriptions, extracts skills, classifies jobs as Remote, Hybrid or Onsite, and removes duplicates
- **Analytics views** covering skills demand, companies, locations, seniority, job categories and data quality
- **Web dashboard (Flask)**
  - Google sign-in
  - Search, filtering, sorting and pagination
  - "My skills" matching that ranks the best-fitting jobs first
  - Charts of the most in-demand skills and top hiring companies
  - Light and dark themes
- **Email job alerts** by skill, location and remote preference
- **AI skill suggestions** from job titles using `Qwen/Qwen2.5-1.5B-Instruct`
- **Telegram posting** of job listings

## Architecture

The pipeline follows the medallion (Bronze, Silver, Gold) pattern.

```mermaid
flowchart LR
    A[LinkedIn / Indeed / Bayt] --> B[Bronze<br/>raw jobs]
    B --> C[Silver<br/>cleaned + skills]
    C --> D[Gold<br/>SQL views]
    C --> E[Flask dashboard]
    E --> F[Email alerts]
    C --> G[Telegram]
```

## Tech Stack

| Area | Tools |
|---|---|
| Platform | Databricks, Delta Lake, Unity Catalog |
| Processing | PySpark, pandas, SQL |
| Scraping | JobSpy, Requests, BeautifulSoup |
| AI | Hugging Face Transformers (Qwen 2.5) |
| Web | Flask, HTML/CSS/JavaScript, ngrok |
| Integrations | Google Sign-In, Gmail SMTP, Telegram Bot API |

## Project Structure

| File | Description |
|---|---|
| `Jobs_Bronze.py` | Scrapes jobs and saves them to the Bronze table |
| `Jobs_Silver.py` | Cleans, enriches and deduplicates the data |
| `Gold_Queries.dbquery.ipynb` | SQL that creates the Gold tables and analytics views |
| `Jobs_Gold.py` | Selects the main columns from Silver into a DataFrame (does not save it) |
| `Jobs_Flask.py` | Dashboard, API and email alerts |
| `Jobs_Telegram.py` | Sends the jobs in the Silver table to a Telegram chat |
| `user_skills.json` | Saved skills per user (runtime data) |
| `job_alerts.json` | Saved alerts per user (runtime data) |
| `seen_jobs.json` | Jobs already processed by the alert checker (runtime data) |
| `title_skills_cache.json` | Cached AI skill suggestions per job title |

## Getting Started

### Prerequisites

- A Databricks workspace with Unity Catalog
- A Google OAuth Client ID (Web application)
- A Gmail account with an [App Password](https://myaccount.google.com/apppasswords)
- An [ngrok](https://ngrok.com/) account and auth token
- A Telegram bot token and chat ID (only for Telegram posting)

### 1. Create the catalog and schemas

```sql
CREATE CATALOG IF NOT EXISTS Final_Project;
CREATE SCHEMA IF NOT EXISTS Final_Project.Layer_Bronze;
CREATE SCHEMA IF NOT EXISTS Final_Project.Layer_Silver;
CREATE SCHEMA IF NOT EXISTS Final_Project.Layer_Gold;
```

### 2. Install dependencies

Run this in the first cell of each notebook, or install the packages on the cluster:

```python
%pip install python-jobspy beautifulsoup4 requests flask pyngrok google-auth transformers accelerate torch
dbutils.library.restartPython()
```

### 3. Configure secrets

Store credentials in [Databricks secrets](https://docs.databricks.com/en/security/secrets/index.html), not in the code. After creating a scope (here named `skill-radar`), load the values **after** any Python restart:

```python
import os

os.environ["GOOGLE_CLIENT_ID"] = dbutils.secrets.get("skill-radar", "google-client-id")
os.environ["SECRET_KEY"]       = dbutils.secrets.get("skill-radar", "flask-secret-key")
os.environ["SMTP_USER"]        = dbutils.secrets.get("skill-radar", "smtp-user")
os.environ["SMTP_PASS"]        = dbutils.secrets.get("skill-radar", "smtp-pass")
```

| Variable | Required | Purpose |
|---|---|---|
| `GOOGLE_CLIENT_ID` | Yes | Google sign-in |
| `SECRET_KEY` | Yes | Signs user sessions; use a long random value |
| `SMTP_USER` | For alerts | Sender Gmail address |
| `SMTP_PASS` | For alerts | Gmail App Password |
| `ALLOWED_EMAILS` | No | Comma-separated list of accounts allowed to sign in. If unset, any verified Google account can sign in |

Set the ngrok token once on the cluster:

```python
from pyngrok import ngrok
ngrok.set_auth_token(dbutils.secrets.get("skill-radar", "ngrok-token"))
```

For Telegram, replace the hardcoded `bot_token` and `chat_id` in `Jobs_Telegram.py`:

```python
bot_token = dbutils.secrets.get("skill-radar", "telegram-bot-token")
chat_id   = dbutils.secrets.get("skill-radar", "telegram-chat-id")
```

### 4. Run the pipeline

Run in this order:

1. `Jobs_Bronze.py`
2. `Jobs_Silver.py`
3. `Gold_Queries.dbquery.ipynb` (in the Databricks SQL editor)
4. `Jobs_Flask.py`, then open the **Public URL** it prints
5. `Jobs_Telegram.py` (optional)

In the Google Cloud console, add that public URL to the OAuth client's **Authorized JavaScript origins**, or sign-in will fail.

## Data Model

| Table / View | Layer | Content |
|---|---|---|
| `layer_bronze.jobs` | Bronze | Raw scraped postings |
| `layer_silver.jobs` | Silver | Cleaned jobs with skills and work type |
| `layer_gold.jobs_fact` | Gold | One row per job URL with city, seniority and category |
| `layer_gold.jobs_skills_fact` | Gold | One row per job and skill |

Other Gold views: `job_market_overview`, `job_trends_analysis`, `top_job_titles`, `remote_analysis`, `location_analysis`, `company_analysis`, `source_analysis`, `remote_companies`, `seniority_analysis`, `title_by_location`, `remote_by_title`, `source_trends`, `duplicate_analysis`, `data_quality`, `skills_demand`, `skills_by_job`, `skill_combinations`, `skills_by_location`.

## How Alerts Work

1. On first run, all existing jobs are marked as seen.
2. Every 30 minutes the app reloads the Silver table and looks for new jobs.
3. Users whose alerts match receive one email listing up to 30 jobs.

Change the interval with `CHECK_EVERY` in `Jobs_Flask.py`. Set `ALERT_USE_AI_SKILLS = False` to ignore AI-suggested skills when matching.

The app does not scrape by itself. New jobs appear only after Bronze and Silver run again, for example as a scheduled Databricks Job.

## API Endpoints

All `/api` routes require a signed-in session.

| Method | Route | Description |
|---|---|---|
| GET | `/` | Dashboard or sign-in page |
| POST | `/auth/google` | Verify Google sign-in |
| POST | `/api/skills` | Save the user's skills (max 30) |
| POST | `/api/alerts` | Create an alert (max 20 per user, 10 skills each) |
| DELETE | `/api/alerts/<id>` | Delete an alert |
| POST | `/api/alerts/<id>/test` | Send a test email |
| GET | `/logout` | Sign out |

## Known Limitations

- Bronze overwrites its table on each run, so only the latest 24-hour scrape is kept.
- Silver matches skills by plain substring, so short names such as `R`, `EDA` or `Git` produce false positives.
- AI-suggested skills are guesses from the job title and may not appear in the posting.
- `Jobs_Telegram.py` sends every job in the table on each run, including ones sent before.
- The Gold `CREATE TABLE` statements define tables that the project does not populate.
- The ngrok tunnel and Flask server run on the cluster, so the dashboard is offline when the cluster stops.

## Security and Privacy

- Never commit tokens, passwords or secret keys.
- Do not commit `user_skills.json` or `job_alerts.json`, because they contain users' email addresses.

Suggested `.gitignore`:

```
user_skills.json
job_alerts.json
seen_jobs.json
```
