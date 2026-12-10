# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

# Recogemos los argumentos del padre, si tiene padre
#Default ""
dbutils.widgets.text("LOG_FILENAME",'')
dbutils.widgets.text("LOG_PATH",'')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

# COMMAND ----------

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver/aadd/bgt/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Get Widgets

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    #Source
    SRC_CATALOG = f"{CATALOG_PREFIX}"+dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA = dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE = dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME =  f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"
    log.info(f"SRC_FULL_TABLE_NAME: {SRC_FULL_TABLE_NAME}")

    #Config Checkpoint
    SCHEMA_CHECKPOINT= "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Check Last Execution Mode In Raw

# COMMAND ----------


#We check the execution mode to know if is Full or Incremental

try:
    log.info(f"GET EXECUTION MODE")
    query = f"SELECT load_type as execution_mode  FROM {SRC_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{SRC_TABLE}' AND schema_name = '{SRC_SCHEMA}'"
    log.info(f"QUERY: {query}")
    last_execution_mode = (
        spark.sql(f"SELECT load_type as execution_mode  FROM {SRC_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{SRC_TABLE}' AND schema_name = '{SRC_SCHEMA}'")
        .first()
    )["execution_mode"]
    #display(last_execution_mode_df)
    #execution_mode = last_execution_mode_df["execution_mode"]
    dbutils.jobs.taskValues.set(key="last_execution_mode", value=last_execution_mode)
    log.info(f"LAST EXECUTION MODE: {last_execution_mode}")
except Exception as ex:
    log.error(f"ERROR CHECKING LAST EXECUTION MODE -->{ex}")    
    raise ex
