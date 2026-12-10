# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# PARÁMETROS DE TABLA FUENTE
TABLE_VIENA_DIMEVENTSLEAGUESPORTSLOCATIONS = f"{CATALOG_PREFIX}silver_bgt_viena.codere.dimeventsleaguesportslocations"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "bgt" # Esquema de destino
DST_TABLE = "mapping_bgt_gentbet_events"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Initial Query

# COMMAND ----------

try:
    log.info(f"START LOADING SOURCE DATA FROM {TABLE_VIENA_DIMEVENTSLEAGUESPORTSLOCATIONS}")

    df_source = spark.table(f"{TABLE_VIENA_DIMEVENTSLEAGUESPORTSLOCATIONS}").selectExpr(
        "trd_eventsid AS eventsid_bgt",
        """CAST(
            CASE 
                WHEN bookmakereventsnodesid_events LIKE 'ev_%' 
                THEN RIGHT(bookmakereventsnodesid_events, LENGTH(bookmakereventsnodesid_events) - 3)
                ELSE NULL 
            END AS BIGINT
        ) AS eventsid_genbet""",
        "dev_contensystenr AS contensystenr",
        "dev_startdate AS eventstartdate",
        "eventname"
    )
    
    log.info(f"FINISH LOADING SOURCE DATA - Records: {df_source.count()}")
except Exception as ex:
    log.error(f"ERROR LOADING SOURCE DATA --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    df_audit = functions_delta.add_audit_columns(spark, df_source)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} --> {ex}")    
    raise ex


# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_audit)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    log.info("CREATE TEMPORARY VIEW FOR MERGE")
    df_audit.createOrReplaceTempView("temp_source_events")

    log.info(f"START MERGE INTO {DST_FULL_TABLE_NAME}")
    spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} as target
        USING temp_source_events as source
        ON source.eventsid_bgt = target.eventsid_bgt
        
        WHEN MATCHED AND target.hashcode <> source.hashcode THEN
            UPDATE SET 
                target.eventsid_bgt = source.eventsid_bgt,
                target.contensystenr = source.contensystenr,
                target.eventstartdate = source.eventstartdate,
                target.eventname = source.eventname,
                target.eventsid_genbet = source.eventsid_genbet,
                target.hashcode = source.hashcode,
                target.update_date = current_timestamp()
        
        WHEN NOT MATCHED THEN
            INSERT (
                eventsid_bgt, 
                contensystenr, 
                eventstartdate,
                eventname, 
                eventsid_genbet,
                hashcode,
                insert_date
            )
            VALUES (
                source.eventsid_bgt,
                source.contensystenr,
                source.eventstartdate,
                source.eventname,
                source.eventsid_genbet,
                source.hashcode,
                source.insert_date
            )
    """)
    log.info(f"FINISH MERGE INTO {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR IN MERGE {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

log.close()
