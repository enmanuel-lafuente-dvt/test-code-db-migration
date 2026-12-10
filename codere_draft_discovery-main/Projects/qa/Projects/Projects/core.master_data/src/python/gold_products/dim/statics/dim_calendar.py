# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, BooleanType, DateType
from datetime import datetime
from utils.logs import Log
from utils import functions_util

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/corporate/{notebook_name}" 
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino 
DST_SCHEMA= "corporate" # Esquema de destino
DST_TABLE = "dim_calendar"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ###Temporary Function

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMPORARY FUNCTION total_hours_day (data_date DATE) 
# MAGIC RETURNS INT 
# MAGIC RETURN
# MAGIC   CASE 
# MAGIC     WHEN MONTH(data_date) NOT IN (3, 10) THEN 24
# MAGIC     WHEN MONTH(data_date) = 3 AND DAY(data_date) = DAY(DATE_SUB(LAST_DAY(data_date), DAYOFWEEK(LAST_DAY(data_date)) - 1)) THEN 23
# MAGIC     WHEN MONTH(data_date) = 10 AND DAY(data_date) = DAY(DATE_SUB(LAST_DAY(data_date), DAYOFWEEK(LAST_DAY(data_date)) - 1)) THEN 25
# MAGIC     ELSE 24
# MAGIC   END;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------


try:
    log.info(f"START CREATE DATAFRAME")

    data = spark.sql("""
        SELECT 
            CAST(DATE_FORMAT(date, 'yyyyMMdd') AS INT) AS id_date, --Convierte la fecha a un formato entero compacto (yyyyMMdd)
            date AS full_date, --Mantiene la fecha original completa
            DAYOFWEEK(date) AS day_of_week, --Número del día de la semana (1-7) el 1 es el Domingo
            DATE_FORMAT(date, 'EEEE') AS day_name, --Nombre completo del día (ej. "Monday")
            DATE_FORMAT(date, 'EEE') AS day_name_short, --Nombre corto del día (ej. "Mon")
            total_hours_day(date) as total_hours_day,
            DAY(date) AS day_of_month,--Día del mes (1-31)
            DAYOFYEAR(date) AS day_of_year,--Día del año (1-366)
            cast(CEIL(DAY(date) / 7) as INT) AS week_of_month,--Semana del mes (redondeando hacia arriba)
            WEEKOFYEAR(date) AS week_of_year,--Semana del año
            CASE WHEN DAYOFWEEK(date) IN (1,7) THEN 'True' ELSE 'False' END AS is_weekend, -- Marca si es fin de semana (sábado/domingo)
            DATE_FORMAT(date, 'MMMM') AS month_name,-- Nombre completo del mes
            DATE_FORMAT(date, 'MMM') AS month_name_short,--Nombre corto del mes
            MONTH(date) AS month_of_year,--Número del mes (1-12)
            QUARTER(date) AS quarter, --Trimestre del año
            YEAR(date) AS year --Año
        FROM (
                SELECT date_add('1990-12-31', t4*10000 + t3*1000 + t2*100 + t1*10 + t0) AS date
                FROM 
                (SELECT 0 AS t0 UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) t0,
                (SELECT 0 AS t1 UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) t1,
                (SELECT 0 AS t2 UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) t2,
                (SELECT 0 AS t3 UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9) t3,
                (SELECT 0 AS t4 UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) t4
            ) AS dates
        WHERE date BETWEEN '1990-12-31' AND '2100-12-31'
        """) 

    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    data.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(DST_FULL_TABLE_NAME)

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
