# Databricks notebook source
silver_df = spark.table(
    "Final_Project.Layer_silver.jobs"
)

gold_df = silver_df.select(
    "id",
    "site",
    "title",
    "company",
    "location",
    "job_url",
    "description",
    "skills",
    "is_remote",
    "work_from_home_type",
    "date_posted",
    "job_type"
)