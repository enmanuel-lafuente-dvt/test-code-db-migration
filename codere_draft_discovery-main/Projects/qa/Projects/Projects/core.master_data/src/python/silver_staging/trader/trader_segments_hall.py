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

# Catalogos utilizados 
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"
GOLD_CATALOG= f"{CATALOG_PREFIX}gold_products"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "trader"
DST_TABLE = "trader_segments_hall"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["cod_country_iso","id_system","license_node_id","hall_node_id"]

# Parámetros de tablas temporales (prefijo aux_)
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Crear schema si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tabla temporal de ejecuciones anteriores
spark.sql(f"DROP TABLE IF EXISTS {TMP}_initial_data")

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
    log.info("FIRST, CREATING TEMPORARY TABLE Segmentos_Traders_CodereBI_Salas")

    Segmentos_Traders_CodereBI_Salas = spark.sql(f"""
        SELECT DISTINCT  p.num_country_iso as cod_country_iso
                        ,p.country 
                        ,t.id_system
                        ,p.license_node_id
                        ,p.license
                        ,t.hall_node_id 
                        ,NULL as traders_segment_cust_segment_name
                        ,NULL as traders_segment_inplay_delay
                        ,NULL as traders_segment_allow_overask
                        ,NULL as traders_segment_last_update
                        ,NULL as traders_segment_last_update_default
                        ,NULL as traders_segment_update_date
                        ,NULL as traders_segment_update_user
        FROM {GOLD_CATALOG}.corporate.dim_hall as t 
        LEFT JOIN {GOLD_CATALOG}.sportbook.dim_license as p
            ON (t.id_license = p.id_license)
        WHERE t.hall_node_id > 1
    """) 

    log.info("TEMPORARY TABLE Segmentos_Traders_CodereBI_Salas CREATED")
    # Materializar DataFrame en tabla temporal
    Segmentos_Traders_CodereBI_Salas.createOrReplaceTempView("_tmp_initial_data")
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_initial_data AS SELECT * FROM _tmp_initial_data")
    spark.catalog.dropTempView("_tmp_initial_data")
    
except Exception as ex:
    log.error(f"ERROR CALCULATION PROCESS FOR SEGMENTOS--> {ex}")
    raise

# COMMAND ----------

try:
    log.info("START - Extracting and transforming data")
    
    df_result = spark.sql(f"""
        SELECT 
             cod_country_iso
            ,country
            ,id_system
            ,license_node_id
            ,license
            ,hall_node_id
            ,traders_segment_cust_segment_name
            ,CAST(NULL AS STRING) as traders_segment_inplay_delay
            ,CAST(NULL AS STRING) as traders_segment_allow_overask
            ,traders_segment_last_update
            ,CAST(NULL AS STRING) as traders_segment_last_update_default
            ,traders_segment_update_date 
            ,traders_segment_update_user 
        FROM (
            SELECT 
                cod_country_iso 
                ,country
                ,id_system
                ,license_node_id
                ,license
                ,hall_node_id
                ,CAST(n.n_Name AS STRING) as traders_segment_cust_segment_name
                ,NULL as traders_segment_inplay_delay
                ,NULL as traders_segment_allow_overask
                ,t.FechaAsignacionSegmento as traders_segment_last_update 
                ,NULL as traders_segment_last_update_default
                ,t.FechaActualizacionSegmento as traders_segment_update_date 
                ,t.traders_segment_update_user 
            FROM (
                        SELECT 
                                c.cod_country_iso,
                                c.country,
                                c.id_system,
                                c.license_node_id,
                                c.license,
                                pv.pv_NodesNr as hall_node_id,
                                pv.pv_CreationTimestamp as FechaAsignacionSegmento,
                                pv.pv_LastChangedTimestamp as FechaActualizacionSegmento,
                                pv.pv_LastChangeOwnerNodesNr as traders_segment_update_user,
                                try_cast(replace(de.di_DefaultTranslation, 'Risk|', '') as int) as ValorParametro
                        FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions as p
                        INNER JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues as pv
                                ON (pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId)
                        INNER JOIN {TMP}_initial_data as c
                                ON (pv.pv_NodesNr = c.hall_node_id AND c.id_system = 3)
                        INNER JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.dictionaryentries as de
                                ON (de.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr)
                        WHERE p.p_Key = 'NodeForSegmentation') t
            LEFT JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes n 
                on( t.ValorParametro = n.n_NodesId)
            
            UNION ALL
            
            SELECT 
                cod_country_iso 
                ,country
                ,id_system
                ,license_node_id
                ,license
                ,hall_node_id
                ,CAST(n.n_Name AS STRING) as traders_segment_cust_segment_name
                ,NULL as traders_segment_inplay_delay
                ,NULL as traders_segment_allow_overask
                ,t.FechaAsignacionSegmento as traders_segment_last_update 
                ,NULL as traders_segment_last_update_default
                ,t.FechaActualizacionSegmento as traders_segment_update_date 
                ,t.traders_segment_update_user 
            FROM (
                        SELECT 
                                c.cod_country_iso,
                                c.country,
                                c.id_system,
                                c.license_node_id,
                                c.license,
                                pv.pv_NodesNr as hall_node_id,
                                convert_timezone('UTC', 'Europe/Madrid', pv.pv_CreationTimestamp) as FechaAsignacionSegmento,
                                convert_timezone('UTC', 'Europe/Madrid', pv.pv_LastChangedTimestamp) as FechaActualizacionSegmento,
                                pv.pv_LastChangeOwnerNodesNr as traders_segment_update_user,
                                try_cast(replace(de.di_DefaultTranslation, 'Risk|', '') as int) as ValorParametro
                        FROM {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparameterdefinitions as p
                        INNER JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparametervalues as pv
                                ON (pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId)
                        INNER JOIN {TMP}_initial_data as c
                                ON (pv.pv_NodesNr = c.hall_node_id AND c.id_system = 1)
                        INNER JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.dictionaryentries as de
                                ON (de.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr)
                        WHERE p.p_Key = 'NodeForSegmentation') t
            LEFT JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.umnodes as n 
                on( t.ValorParametro = n.n_NodesId) 

            UNION ALL
            
            SELECT 
                cod_country_iso 
                ,country
                ,id_system
                ,license_node_id
                ,license
                ,hall_node_id
                ,CAST(n.n_Name AS STRING) as traders_segment_cust_segment_name
                ,NULL as traders_segment_inplay_delay
                ,NULL as traders_segment_allow_overask
                ,t.FechaAsignacionSegmento as traders_segment_last_update 
                ,NULL as traders_segment_last_update_default
                ,t.FechaActualizacionSegmento as traders_segment_update_date 
                ,t.traders_segment_update_user 
            FROM (
                        SELECT 
                                c.cod_country_iso,
                                c.country,
                                c.id_system,
                                c.license_node_id,
                                c.license,
                                pv.pv_NodesNr as hall_node_id,
                                pv.pv_CreationTimestamp as FechaAsignacionSegmento,
                                pv.pv_LastChangedTimestamp as FechaActualizacionSegmento,
                                pv.pv_LastChangeOwnerNodesNr as traders_segment_update_user,
                                try_cast(replace(de.di_DefaultTranslation, 'Risk|', '') as int) as ValorParametro
                        FROM {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparameterdefinitions as p
                        INNER JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparametervalues as pv
                                ON (pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId)
                        INNER JOIN {TMP}_initial_data as c
                                ON (pv.pv_NodesNr = c.hall_node_id AND c.id_system = 2)
                        INNER JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.dictionaryentries as de
                                ON (de.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr)
                        WHERE p.p_Key = 'NodeForSegmentation') t
            LEFT JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.umnodes as n 
                on(t.ValorParametro = n.n_NodesId) 
        ) datos

    """)
    log.info("END SEGMENTOS CALCULATION PROCESS")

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
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_result, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# Limpiar tabla temporal
spark.sql(f"DROP TABLE IF EXISTS {TMP}_initial_data")
# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()