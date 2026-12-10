# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS dv_sandbox_user_anastasia_lukina.default.dim_calendar_ejemplo (
# MAGIC     id_date INT PRIMARY KEY,
# MAGIC     full_date DATE,
# MAGIC     day_of_week INT,
# MAGIC     day_name VARCHAR(20),
# MAGIC     day_name_short VARCHAR(5),
# MAGIC     total_hours_day INT,
# MAGIC     day_of_month INT,
# MAGIC     day_of_year INT,
# MAGIC     week_of_month INT,
# MAGIC     week_of_year INT,
# MAGIC     is_weekend INT,
# MAGIC     month_name VARCHAR(20),
# MAGIC     month_name_short VARCHAR(5),
# MAGIC     month_of_year INT,
# MAGIC     quarter INT,
# MAGIC     year INT
# MAGIC ) 
