# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_PARAMETER_DEFINITIONS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_userservice.umparameterdefinitions"
TABLE_PARAMETER_VALUES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_userservice.umparametervalues"
TABLE_DICTIONARY_ENTRIES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_userservice.dictionaryentries"
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_ROOT_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_NODES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_userservice.umnodes"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "trader"
DST_TABLE = "trader_segments_online_users"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LIST_KEY = ["license_node_id"]

# PARÁMETROS DE NEGOCIO
PARAMETER_KEY = "NodeForSegmentation"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/trader/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"Processing table: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extract and Transform Data

# COMMAND ----------

try:
    log.info("START - Extracting and transforming data")
    
    df_result = spark.sql(f"""
        SELECT  
            c.country AS country,
            c.src_system_id AS src_system_id,
            c.bgt_parent_nodes_id AS license_node_id,
            d.node_root_bgt_name AS license_name,
            pv.pv_NodesNr AS bgt_node_id,
            n.n_Name AS traders_segment_cust_segment_name,
            CAST(NULL AS STRING) AS traders_segment_inplat_delay,
            CAST(NULL AS STRING) AS traders_segment_allow_overask,
            pv.pv_CreationTimestamp AS traders_segment_last_update,
            CAST(NULL AS TIMESTAMP) AS traders_segment_last_update_default,
            pv.pv_LastChangedTimestamp AS traders_segment_update_date,
            pv.pv_LastChangeOwnerNodesNr AS traders_segment_user_update_segment
        FROM {TABLE_PARAMETER_DEFINITIONS} p
        JOIN {TABLE_PARAMETER_VALUES} pv
            ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId
        LEFT JOIN {TABLE_DICTIONARY_ENTRIES} de
            ON de.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
        JOIN {TABLE_ACTIVE_NODES} c
            ON pv.pv_NodesNr = c.bgt_nodes_id AND c.is_test = false
        LEFT JOIN {TABLE_ROOT_ACTIVE_NODES} d
            ON c.node_root_bgt_id = d.node_root_bgt_id
        LEFT JOIN {TABLE_NODES} n
            ON TRY_CAST(REPLACE(de.di_DefaultTranslation, 'Risk|', '') AS INT) = n.n_NodesId
        WHERE p.p_Key = '{PARAMETER_KEY}'
    """)
    
    record_count = df_result.count()
    log.info(f"Extracted and transformed {record_count} records")
    
except Exception as e:
    log.error(f"Error extracting and transforming data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    
    # Aplicamos función para crear las columnas de auditoría
    df_result = functions_delta.add_audit_columns(spark, df_result)
    
    log.info(f"FINISH - Audit columns added successfully")
    
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START - Create table if not exists {DST_FULL_TABLE_NAME}")
    
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_result)
    
    log.info(f"FINISH - Table {DST_FULL_TABLE_NAME} created or already exists")
    
except Exception as e:
    log.error(f"ERROR creating table {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    
    # Usar MERGE para actualizar registros existentes
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_result, LIST_KEY)
    
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.info(f"Total records processed: {record_count}")
log.close()
