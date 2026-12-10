# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from datetime import datetime
from utils.logs import Log
from utils import functions_util

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="config" # Esquema de destino
DST_TABLE = "system_root"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/static/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
    schema = StructType([
        StructField("src_system_id", IntegerType(), True),
        StructField("src_system_name", StringType(), True),
        StructField("old_src_system_id", IntegerType(), True),
        StructField("src_system_change_date", TimestampType(), True),
        StructField("src_system_cd", StringType(), True),
        StructField("src_system_dyn_css_id", StringType(), True),
        StructField("bbdd_user_service", StringType(), True),
        StructField("src_system_dyn_cdr_id", StringType(), True),
        StructField("src_system_time_zone", StringType(), True)
    ])

    data = [
        (1, 'Valencia', None, None, 'VAL_BGT', '62E670FA-0366-E411-9401-0050569B444D', 'Valencia_UserService', 'C68B33C3-937C-E511-9426-005056AB1B85', 'Europe/Paris'),
        (2, 'PaisVasco', None, None, 'VIC_BGT', '3D6108E9-0F66-E411-9401-0050569B444D', 'Victoria_UserService', 'C954FCBB-937C-E511-9426-005056AB1B85', 'Europe/Paris'),
        (3, 'Madrid', 3, datetime.strptime('2019-11-18T07:00:00.000', '%Y-%m-%dT%H:%M:%S.%f'), 'MAD_BGT', '639DB932-12B2-E411-9405-0050568965B0', 'Madrid_UserService', 'D1EF5207-9219-E511-941F-005056AB1B85', 'Europe/Paris'),
        (4, 'Online', 3, None, 'ONLINE_BGT', '2ABEED12-F08C-E911-A96C-000D3A389769', 'Online_UserService', None, 'Europe/Paris'),
        (13, 'Playtech Mexico Online', 3, None, 'MX_PLAYTECH', 'B13CC2E3-FD3D-EB11-A813-000D3A2C5992', None, None, 'America/Mexico_City')
    ]

    df = spark.createDataFrame(data, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    df.write \
    .mode("overwrite") \
    .saveAsTable(f"{DST_FULL_TABLE_NAME}")

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
