# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
import math
import builtins

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run   ../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.removeAll()

# COMMAND ----------

DST_CATALOG= f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
DST_SCHEMA=dbutils.widgets.get("DST_SCHEMA")
DST_TABLE=dbutils.widgets.get("DST_TABLE")
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint" 



# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/{notebook_name}/"
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Check Number of raw in Checkpoint

# COMMAND ----------

#We check if the table contains a saved checkpoint value 
try:
    log.info(f"GET CHECKPOINT {DST_FULL_TABLE_NAME}")
    checkpoint_raws_number_df = (
        spark.sql(f"SELECT count(*) as checkpoint_raws_number  FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'")
        .first()
    )
    checkpoint_raws_number = checkpoint_raws_number_df["checkpoint_raws_number"]
    dbutils.jobs.taskValues.set(key="checkpoint_raws_number", value=checkpoint_raws_number)
    log.info(f"GET CHECKPOINT NUMBER OF RAWS: {checkpoint_raws_number}")
except Exception as ex:
    log.error(f"ERROR CHECKING NUMBER OF RAWS IN CHECKPOINT -->{ex}")    
    raise ex

# COMMAND ----------

log.close()
