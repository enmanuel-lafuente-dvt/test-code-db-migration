# Databricks notebook source
import re
import unicodedata
from datetime import datetime
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from utils import functions_util, functions_delta
from utils.logs import Log

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constants

# COMMAND ----------

# MAGIC %run  ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuración Logging

# COMMAND ----------

# Logging
dbutils.widgets.text("LOG_FILENAME",'')
dbutils.widgets.text("LOG_PATH",'')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
   LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
   LOG_PATH = f"{ROOT_PATH_LOGS}/silver/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga Variables Entorno

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

# COMMAND ----------

try:
    # Parametros

    DST_CATALOG = f'{CATALOG_PREFIX}silver_playtech'
    DST_SCHEMA = 'genbet'
    DST_TABLE = 'cust_rate_change_segmentos'

    SRC_CATALOG = f'{CATALOG_PREFIX}silver_playtech'
    SRC_SCHEMA = 'genbet'
    SRC_TABLE = 'custratechange'

    SCHEMA_CHECKPOINT = 'config'
    CHECKPOINT_TABLE = 'load_checkpoint'
    MERGE_KEYS = ['IdSistema', 'ContactoNodoId']

    CONTACTS_CATALOG = f'{CATALOG_PREFIX}silver_staging'
    CONTACTS_SCHEMA = 'playtech'
    CONTACTS_TABLE = 'playtech_contacts_siebel_mx'

    SRC_TABLE_FULL = f'{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}'
    # DST_TABLE_FULL = f'{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}'
    DST_TABLE_FULL = f'pr_silver_playtech.{DST_SCHEMA}.{DST_TABLE}'
    CONTACTS_FULL = f'{CONTACTS_CATALOG}.{CONTACTS_SCHEMA}.{CONTACTS_TABLE}'

    log.info("Cargado correctamente")

except Exception as ex:
    log.error(f"ERROR LOADING CONSTANTS: {ex}")
    raise ex

# COMMAND ----------

spark.sql(f""" drop table if exists {DST_TABLE_FULL}""")

# COMMAND ----------

# UDF normalización de strings: case + accent insensitive (equivalente a SQL Server Modern_Spanish_CI_AI)
def _normalize_str(text):
    if text is None:
        return None
    nfkd = unicodedata.normalize('NFKD', str(text).upper().strip())
    return re.sub(r'[\u0300-\u036f]', '', nfkd)

spark.udf.register("normalize_str", _normalize_str)

# COMMAND ----------

# MAGIC %md
# MAGIC ###Query

# COMMAND ----------

base_ctes = f"""
WITH 
-- 1. Datos limpios
ranked_data AS (
  SELECT 
    username,
    player_code,
    rating_type,
    cust_segment_name,
    inplay_delay,
    allow_overask,
    from_utc_timestamp(last_update, 'Europe/Madrid') as last_update
  FROM {SRC_TABLE_FULL}
  WHERE 
    rating_type IN ('Segment/Inplay Delay', 'Default')
    AND NOT (rating_type = 'Segment/Inplay Delay' 
             AND COALESCE(cust_segment_name, '') = '' 
             AND inplay_delay IS NULL)
    AND NOT (rating_type = 'Default' 
             AND COALESCE(allow_overask, '') = '')
),

-- 2. Deduplicar por rating_type quedándose con el más reciente
deduped_data AS (
  SELECT 
    username,
    player_code,
    rating_type,
    cust_segment_name,
    inplay_delay,
    allow_overask,
    last_update,
    ROW_NUMBER() OVER (
      PARTITION BY player_code, rating_type 
      ORDER BY last_update DESC, username DESC, cust_segment_name DESC, inplay_delay DESC, allow_overask DESC
    ) as rn
  FROM ranked_data
),

-- 3. Pivotear los datos más recientes
pivoted_data AS (
  SELECT 
    username,
    player_code,
    MAX(CASE WHEN rating_type = 'Segment/Inplay Delay' THEN cust_segment_name END) as cust_segment_name,
    MAX(CASE WHEN rating_type = 'Segment/Inplay Delay' THEN inplay_delay END)      as inplay_delay,
    MAX(CASE WHEN rating_type = 'Segment/Inplay Delay' THEN last_update END)       as segment_last_update,
    MAX(CASE WHEN rating_type = 'Default'              THEN allow_overask END)     as allow_overask,
    MAX(CASE WHEN rating_type = 'Default'              THEN last_update END)       as default_last_update
  FROM deduped_data
  WHERE rn = 1
  GROUP BY username, player_code
),

-- 4. Cruce con contactos
joined AS (
  SELECT 
    p.contact_system_id           as IdSistema,
    p.contact_node_id  as ContactoNodoId,
    p.username,
    d.cust_segment_name   as SegmentoTradersCustSegmentName,
    d.inplay_delay        as SegmentoTradersInplayDelay,
    d.allow_overask       as SegmentoTradersAllowOverask,
    d.segment_last_update as SegmentoTradersLastUpdate,
    d.default_last_update as SegmentoTradersLastUpdateDefault
  FROM (
    SELECT DISTINCT contact_system_id, contact_node_id, username
    FROM {CONTACTS_FULL}
  ) p
  INNER JOIN pivoted_data d ON p.username = d.username
)
"""

# Comprobar si el destino existe antes de construir la query (la variante con
# LEFT JOIN al destino requiere que la tabla exista).
table_exists = spark.catalog.tableExists(DST_TABLE_FULL)

if table_exists:
    # Mantener SegmentoTradersFechaActualizacionSegmento previo si el segmento no cambió.
    query = f"""
{base_ctes}
SELECT 
  j.IdSistema,
  j.ContactoNodoId,
  j.username,
  COALESCE(j.SegmentoTradersCustSegmentName, t.SegmentoTradersCustSegmentName) as SegmentoTradersCustSegmentName,
  COALESCE(j.SegmentoTradersInplayDelay, t.SegmentoTradersInplayDelay) as SegmentoTradersInplayDelay,
  j.SegmentoTradersAllowOverask,
  COALESCE(j.SegmentoTradersLastUpdate, t.SegmentoTradersLastUpdate) as SegmentoTradersLastUpdate,
  j.SegmentoTradersLastUpdateDefault,
  CASE 
    WHEN t.IdSistema IS NULL
      THEN j.SegmentoTradersLastUpdate
    WHEN j.SegmentoTradersCustSegmentName IS NOT NULL 
         AND COALESCE(t.SegmentoTradersCustSegmentName, '') 
         <> COALESCE(j.SegmentoTradersCustSegmentName, '')
      THEN j.SegmentoTradersLastUpdate
    ELSE t.SegmentoTradersFechaActualizacionSegmento
  END as SegmentoTradersFechaActualizacionSegmento
FROM joined j
LEFT JOIN {DST_TABLE_FULL} t
  ON  t.IdSistema      = j.IdSistema
  AND t.ContactoNodoId = j.ContactoNodoId
"""
else:
    # Primera carga: no hay destino contra el que comparar, todo es "nuevo segmento".
    query = f"""
{base_ctes}
SELECT 
  j.IdSistema,
  j.ContactoNodoId,
  j.username,
  j.SegmentoTradersCustSegmentName,
  j.SegmentoTradersInplayDelay,
  j.SegmentoTradersAllowOverask,
  j.SegmentoTradersLastUpdate,
  j.SegmentoTradersLastUpdateDefault,
  j.SegmentoTradersLastUpdate as SegmentoTradersFechaActualizacionSegmento
FROM joined j
"""

# COMMAND ----------

try:
    final_df = spark.sql(query)
    log.info("Query ejecutada correctamente")
except Exception as ex:
    log.error(f"ERROR EJECUTANDO QUERY --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Crear tabla si no existe

# COMMAND ----------

if not table_exists:
    log.info(f"Creando tabla {DST_TABLE_FULL}")
    df_schema = playtech_prepare_incremental_df(final_df.limit(1))
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_schema, CDF=False)
    table_exists = True

# COMMAND ----------

# MAGIC %md
# MAGIC ## Guardar Resultados con Merge

# COMMAND ----------

try:
    # Definir las keys para el merge (evitar duplicados)
    
    log.info(f"Insertando datos con merge keys: {MERGE_KEYS}")
        
    playtech_merge_data_uc_with_audit(spark, DST_TABLE_FULL, final_df, MERGE_KEYS)

    log.info(f"Datos insertados correctamente")
        
except Exception as ex:
    log.error(f"ERROR GUARDANDO DATOS --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen Final

# COMMAND ----------

# Contar registros procesados para el resumen
try:
    result_count = final_df.count()
    log.info(f"Total registros procesados: {result_count}")
except:
    result_count = "N/A"

log.info(f"Estado: COMPLETADO")

log.info(f"## END PROCESS ##")
