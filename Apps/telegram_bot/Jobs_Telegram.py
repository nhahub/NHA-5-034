# Databricks notebook source
df = spark.read.table('final_project.layer_silver.jobs').toPandas()

# COMMAND ----------

df.columns

# COMMAND ----------

bot_token = '9000352625:AAHaApaOxgzEMv2b_k5ly9v0v9Dokbv_dWo'
chat_id = '-1005635986810'


import requests
import time

url = f'https://api.telegram.org/bot{bot_token}/sendMessage'

for _, row in df.iterrows():
    time.sleep(5)

    message = f"""
💼 *{row['title']}*
🏢 Company: {row['company']}
📍 Location: {row['location']}
📅 Posted: {row['date_posted']}
🔗 [Apply Here]({row['job_url']})

🌐 Source: {row['site']}
"""

    response = requests.post(
        url,
        data={
            'chat_id': chat_id,
            'text': message,
            'parse_mode': 'Markdown',
            'disable_web_page_preview': True
        }
    )

