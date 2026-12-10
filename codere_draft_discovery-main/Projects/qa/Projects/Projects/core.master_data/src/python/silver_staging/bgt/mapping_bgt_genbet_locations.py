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
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# PARÁMETROS DE TABLA FUENTE
TABLE_VIENA_DIMEVENTSLEAGUESPORTSLOCATIONS = f"{CATALOG_PREFIX}silver_bgt_viena.codere.dimeventsleaguesportslocations"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "bgt" # Esquema de destino
DST_TABLE = "mapping_bgt_genbet_locations"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ###Initial Query

# COMMAND ----------

try:
    log.info(f"START LOADING SOURCE DATA FROM {TABLE_VIENA_DIMEVENTSLEAGUESPORTSLOCATIONS}")
    
    df_source = spark.table(f"{TABLE_VIENA_DIMEVENTSLEAGUESPORTSLOCATIONS}").selectExpr(
        "trd_locationsid AS idlocation_bgt",
        """CASE 
            WHEN bookmakereventsnodesid_locations LIKE 'sb_class_%' 
            THEN CAST(RIGHT(bookmakereventsnodesid_locations, LENGTH(bookmakereventsnodesid_locations) - 9) AS BIGINT)
            ELSE NULL 
           END AS idlocation_genbet"""
    ).distinct()
    
    log.info(f"FINISH LOADING SOURCE DATA")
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
    df_audit.createOrReplaceTempView("temp_source_locations")
    log.info(f"START MERGE INTO {DST_FULL_TABLE_NAME}")
    
    spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} as target
        USING temp_source_locations as source
        ON source.idlocation_bgt = target.idlocation_bgt
        
        WHEN MATCHED AND target.hashcode <> source.hashcode THEN
            UPDATE SET 
                target.idlocation_bgt = source.idlocation_bgt,
                target.idlocation_genbet = source.idlocation_genbet,
                target.hashcode = source.hashcode,
                target.update_date = current_timestamp()
        
        WHEN NOT MATCHED THEN
            INSERT (
                idlocation_bgt, 
                idlocation_genbet,
                hashcode,
                insert_date
            )
            VALUES (
                source.idlocation_bgt,
                source.idlocation_genbet,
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
