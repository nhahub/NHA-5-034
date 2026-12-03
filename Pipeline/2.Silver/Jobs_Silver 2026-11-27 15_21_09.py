# Databricks notebook source
df = spark.read.table('final_project.layer_bronze.jobs').toPandas()
df

# COMMAND ----------

df = df[['site', 'job_url', 'title', 'company',
       'location', 'date_posted', 'is_remote', 'company_url', 'skills', 'work_from_home_type']]

# COMMAND ----------

jobs_df = spark.createDataFrame(df)

jobs_df.write.format("delta").mode("overwrite").saveAsTable("Final_Project.Layer_silver.jobs")