# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from utils.logs import Log
from utils import functions_util, functions_delta
from pyspark.sql import functions as F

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
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/bgt/viena/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos 
SRC_CATALOG= f"{CATALOG_PREFIX}bronze_bgt_viena"  # Catálogo de destino
SRC_SCHEMA= "codere" # Esquema de destino
SRC_TABLE = "hist_mapping_countrys"  # Nombre de tabla destino
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_bgt_viena"  # Catálogo de destino
DST_SCHEMA= "codere" # Esquema de destino
DST_TABLE = "hist_mapping_countrys"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    log.info(f"START READING DATA FROM {SRC_FULL_TABLE_NAME}")
    df_silver = spark.table(SRC_FULL_TABLE_NAME)

    log.info(f"START WRITE DATA TO {DST_FULL_TABLE_NAME}")
    df_silver.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(DST_FULL_TABLE_NAME)
    
    log.info(f"{df_silver.count()} records")
    log.info(f"TABLE COMPLETED")
except Exception as ex:
    log.error(f"ERROR IN WRITE {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

log.close()
