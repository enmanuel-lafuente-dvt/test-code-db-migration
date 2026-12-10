# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta, functions_sql
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ## Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/bronze/aadd/codere/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Get Widget 

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    CONNECTION_STRING_KEY =  dbutils.widgets.get("CONNECTION_STRING_KEY")
    CONNECTION_STRING= dbutils.secrets.get(scope="dbx-core-sc", key=CONNECTION_STRING_KEY)

    SRC_SCHEMA= dbutils.widgets.get("SRC_SCHEMA") 
    SRC_TABLE= dbutils.widgets.get("SRC_TABLE") 
    SRC_FULL_TABLE_NAME= f"{SRC_SCHEMA}.{SRC_TABLE}"

    DST_CATALOG= f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA=dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE=dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    #Config Checkpoint
    SCHEMA_CHECKPOINT= "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

    PRIMARY_KEY=dbutils.widgets.get("PRIMARY_KEY")

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"ERROR IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")

    query=f"select top 1 b.*, u.ul_Increment_Id AS LastLoadedIncrementId, u.ul_Action_occurred AS sq_operation_id, u.ul_date AS ActionDate from {SRC_FULL_TABLE_NAME} b join dbo.Update_Log u on b.{PRIMARY_KEY}= u.ul_id"

    df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, query)

    df_source = df_source.withColumn('process_date', current_timestamp())
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"ERROR FOR CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Truncate Data

# COMMAND ----------


try:
    log.info(f"START TO TRUNCATE CHECKPOINT IN RAW: {DST_FULL_TABLE_NAME}")
    checkpoint = spark.sql(f"DELETE FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE schema_name = '{DST_SCHEMA}' and table_name = '{DST_TABLE}'") 
    log.info(f"CHECKPOINT TRUNCATED")

    cantidad = spark.sql(f"select count(*) as cantidad from {DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}").first()['cantidad']

    log.info(f"START TO TRUNCATE TABLE IN RAW: {DST_FULL_TABLE_NAME}")
    truncate = spark.sql(f"TRUNCATE TABLE {DST_FULL_TABLE_NAME}")
    log.info(f"HAVE BEEN DELETED: {cantidad} ROWS")
    
    log.info(f"TABLE TRUNCATED")
except Exception as ex:
    log.error(f"ERROR IN TRUNCATE: {str(ex)}")    
    raise ex


# COMMAND ----------

log.close()
