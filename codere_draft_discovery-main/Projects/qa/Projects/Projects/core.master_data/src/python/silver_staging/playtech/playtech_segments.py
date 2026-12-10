# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta
import builtins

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
TABLE_DELTA_CUSTRATECHANGE = f"{CATALOG_PREFIX}silver_playtech.genbet.custratechange"
TABLE_CONTACTS_PLAYTECH_SIEBEL = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_contacts_siebel" 

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_segments"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Primary key para el MERGE
LST_KEY = ['src_system_id', 'contact_node_id']

# Definir valores constantes del sistema
CASINO_NAME = 'codere.mx'
TIME_ZONE_SPAIN = 'Europe/Madrid'  # Romance Standard Time

# Schema auxiliar para tablas temporales
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Prefijo para tablas temporales
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = ["filtered", "segment_inplay", "default", "union", "final"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/playtech/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"Processing custratechangeSegmentos consolidated table")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Filtrar datos de delta_genbet.custratechange

# COMMAND ----------

# Borrar tablas temporales de runs anteriores
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

try:
    log.info("START - Creating Vista 1: Filtrar datos de custratechange")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_filtered AS
        SELECT DISTINCT 
            username,
            player_code,
            rating_type,
            cust_segment_name,
            CASE WHEN inplay_delay = '' THEN NULL ELSE CAST(inplay_delay AS INT) END AS inplay_delay,
            allow_overask,
            last_update,
            casino_name,
            audit_creation_date
        FROM {TABLE_DELTA_CUSTRATECHANGE}
        WHERE rating_type IN ('Segment/Inplay Delay', 'Default')
          AND NOT (rating_type = 'Segment/Inplay Delay' 
                   AND cust_segment_name = '' 
                   AND inplay_delay = '')
          AND NOT (rating_type = 'Default' 
                   AND allow_overask = '')
    """)
    
    count_filtered = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_filtered").first().cnt
    log.info(f"Vista 1 created successfully with {count_filtered} filtered records")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Procesar 'Segment/Inplay Delay'

# COMMAND ----------


try:
    log.info("START - Creating Vista 2: Procesar Segment/Inplay Delay")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_segment_inplay AS
        SELECT 
            n.contact_system_id AS src_system_id,
            n.contact_node_id,
            MAX(c.username) as username,
            MAX(c.cust_segment_name) as cust_segment_name,
            MAX(c.inplay_delay) as inplay_delay,
            NULL as allow_overask,
            from_utc_timestamp(MAX(c.last_update), '{TIME_ZONE_SPAIN}') as last_update,
            NULL as last_updateDefault,
            from_utc_timestamp(MAX(c.last_update), '{TIME_ZONE_SPAIN}') as segment_update_date,
            MAX(c.casino_name) as casino_name,
            MAX(c.audit_creation_date) as audit_creation_date
        FROM {TMP}_filtered c
        INNER JOIN {TABLE_CONTACTS_PLAYTECH_SIEBEL} n
            ON LOWER(n.username) = LOWER(c.username)
        WHERE c.rating_type = 'Segment/Inplay Delay'
        GROUP BY 
            n.contact_system_id,
            n.contact_node_id
    """)
    
    count_segment = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_segment_inplay").first().cnt
    log.info(f"Vista 2 created successfully with {count_segment} Segment/Inplay Delay records")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Procesar 'Default'

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Procesar Default")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_default AS
        SELECT 
            n.contact_system_id AS src_system_id,
            n.contact_node_id,
            MAX(c.username) as username,
            NULL as cust_segment_name,
            NULL as inplay_delay,
            MAX(c.allow_overask) as allow_overask,
            from_utc_timestamp(MAX(c.last_update), '{TIME_ZONE_SPAIN}') as last_update,
            from_utc_timestamp(MAX(c.last_update), '{TIME_ZONE_SPAIN}') as last_updateDefault,
            NULL as segment_update_date,
            MAX(c.casino_name) as casino_name,
            MAX(c.audit_creation_date) as audit_creation_date
        FROM {TMP}_filtered c
        INNER JOIN {TABLE_CONTACTS_PLAYTECH_SIEBEL} n
            ON LOWER(n.username) = LOWER(c.username)
        WHERE c.rating_type = 'Default'
        GROUP BY 
            n.contact_system_id,
            n.contact_node_id
    """)
    
    count_default = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_default").first().cnt
    log.info(f"Vista 3 created successfully with {count_default} Default records")
    
except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Unir ambos datasets para MERGE

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Union de Segment y Default")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_union AS
        SELECT 
            src_system_id,
            contact_node_id,
            username,
            cust_segment_name as traders_segment_cust_segment_name,
            inplay_delay as traders_segment_inplat_delay,
            allow_overask as traders_segment_allow_overask,
            last_update as traders_segment_last_update,
            last_updateDefault as traders_segment_last_update_default,
            segment_update_date as traders_segment_update_date,
            audit_creation_date,
            'SEGMENT' as source_type
        FROM {TMP}_segment_inplay
        
        UNION ALL
        
        SELECT 
            src_system_id,
            contact_node_id,
            username,
            cust_segment_name as traders_segment_cust_segment_name,
            inplay_delay as traders_segment_inplat_delay,
            allow_overask as traders_segment_allow_overask,
            last_update as traders_segment_last_update,
            last_updateDefault as traders_segment_last_update_default,
            segment_update_date as traders_segment_update_date,
            audit_creation_date,
            'DEFAULT' as source_type
        FROM {TMP}_default
    """)
    
    count_union = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_union").first().cnt
    log.info(f"Vista 4 created successfully with {count_union} total records (Segment + Default)")
    
except Exception as e:
    log.error(f"Error creating Vista 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 5: Agregación final por src_system_id y ContactoNodoId

# COMMAND ----------

try:
    log.info("START - Creating Vista 5: Agregación final")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_final AS
        SELECT 
            src_system_id,
            contact_node_id,
            MAX(username) as username,
            MAX(CASE WHEN source_type = 'SEGMENT' THEN traders_segment_cust_segment_name END) as traders_segment_cust_segment_name,
            MAX(CASE WHEN source_type = 'SEGMENT' THEN traders_segment_inplat_delay END) as traders_segment_inplat_delay,
            MAX(CASE WHEN source_type = 'DEFAULT' THEN traders_segment_allow_overask END) as traders_segment_allow_overask,
            MAX(CASE WHEN source_type = 'SEGMENT' THEN traders_segment_last_update END) as traders_segment_last_update,
            MAX(CASE WHEN source_type = 'DEFAULT' THEN traders_segment_last_update_default END) as traders_segment_last_update_default,
            MAX(CASE WHEN source_type = 'SEGMENT' THEN traders_segment_update_date END) as traders_segment_update_date,
            MAX(audit_creation_date) as traders_segment_user_update_segment
        FROM {TMP}_union
        GROUP BY src_system_id, contact_node_id
    """)
    
    count_final = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_final").first().cnt
    log.info(f"Vista 5 created successfully with {count_final} final aggregated records")
    
except Exception as e:
    log.error(f"Error creating Vista 5: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM {TMP}_final")
    
    df_source = spark.sql(f"SELECT * FROM {TMP}_final")
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    
except Exception as e:
    log.error(f"ERROR READING FINAL DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    # Aplicamos función para crear las columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
except Exception as e:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    
    log.info(f"FINISH CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
    
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Limpiar tablas temporales
try:
    log.info("Cleaning up temporary tables")
    for step in TMP_STEPS:
        spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")
    log.info("Temporary tables cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary tables: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()