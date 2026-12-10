# Databricks notebook source
from datetime import datetime, timedelta
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.types import *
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

# Recogemos los argumentos del padre, si tiene padre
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

try:
    # Destino de los datos 
    DST_CATALOG = f"{CATALOG_PREFIX}silver_playtech"
    DST_TABLE = 'split_resettled_bets'
    DST_SCHEMA = 'genbet'
    DST_SCHEMA_CHECKPOINT = 'config'
    SRC_TABLE = 'resettled_bets'
    SRC_SCHEMA = 'genbet'
    SRC_CATALOG = f"{CATALOG_PREFIX}silver_playtech"
    MERGE_KEYS = ["bet_id", "OrderId"]
    CHECKPOINT_SCHEMA = 'config'

    # Construir nombres completos
    TABLE_FULL_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
    SRC_FULL_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    log.info("Cargado correctamente")
    
except Exception as ex:
    log.error(f"ERROR LOADING CONSTANTS: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Procesamiento Principal - Split de Campos

# COMMAND ----------

try:
    log.info("Iniciando procesamiento de resettled bets")
    
    # Crear vista temporal de la tabla origen
    df_base = spark.read.table(SRC_FULL_NAME)
    df_base.createOrReplaceTempView("resettled_bets_source")
    
    # Query SQL 
    query = f"""
    WITH bet_history_exploded AS (
        -- Separamos cada operación histórica en su propia fila
        SELECT 
            cust_id,
            bet_id,
            betslip_id,
            bet_type,
            POSEXPLODE(SPLIT(resettled_unsettle_at, '\n')) AS (position, settled_timestamp),
            SPLIT(resettled_unsettle_result, '\n') AS results,
            SPLIT(resettled_unsettle_by, '\n') AS users,
            SPLIT(resettled_unsettle_reason, '\n') AS reasons,
            SPLIT(resettled_unsettle_operation, '\n') AS operations
        FROM resettled_bets_source
    )
    
    SELECT
        -- Datos principales de la apuesta
        cust_id,
        bet_id,
        betslip_id,
        bet_type,
        
        -- Información de la operación específica
        TO_TIMESTAMP(settled_timestamp) AS settled_at,
        results[position] AS settled_result,
        users[position] AS settle_by,
        reasons[position] AS settle_reason,
        operations[position] AS settle_operation,
        
        -- Extraemos el tipo de acción (Win, Lose, Void)
        CASE 
            WHEN results[position] LIKE 'Void%' THEN 'Void'
            WHEN results[position] LIKE 'Lose%' THEN 'Lose'
            WHEN results[position] LIKE 'Win%' THEN 'Win'
        END AS Action,
        
        -- Extraemos el monto entre paréntesis
        COALESCE(
            TRY_CAST(REGEXP_EXTRACT(results[position], '\\\\(([0-9.]+)\\\\)', 1) AS DOUBLE),
            0.0
        ) AS Amount,
        
        -- Numeramos las operaciones de cada apuesta
        ROW_NUMBER() OVER (
            PARTITION BY bet_id 
            ORDER BY TO_TIMESTAMP(settled_timestamp)
        ) AS OrderId,
        
        -- Referencia a la operación anterior
        ROW_NUMBER() OVER (
            PARTITION BY bet_id 
            ORDER BY TO_TIMESTAMP(settled_timestamp)
        ) - 1 AS RefOrderId
        
        
    FROM bet_history_exploded
    ORDER BY bet_id, OrderId
    """
    
    # Ejecutar la query
    final_df = spark.sql(query)
    
    # Validar si hay datos
    if final_df.isEmpty():
        log.warning("No hay datos para procesar")
        dbutils.notebook.exit("No data to process")
    
except Exception as ex:
    log.error(f"ERROR EN PROCESAMIENTO --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Crear tabla si no existe

# COMMAND ----------

table_exists = spark.catalog.tableExists(TABLE_FULL_NAME)

if not table_exists:
    log.info(f"Creando tabla {DST_TABLE}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, final_df, CDF=False)
    table_exists = True

# COMMAND ----------

# MAGIC %md
# MAGIC ## Guardar Resultados con Merge

# COMMAND ----------

try:
    log.info(f"Insertando datos con merge keys: {MERGE_KEYS}")

    playtech_merge_data_uc_with_audit(spark, TABLE_FULL_NAME, final_df, MERGE_KEYS)
    
    log.info(f"Datos insertados correctamente")
        
except Exception as ex:
    log.error(f"ERROR GUARDANDO DATOS --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Registro de Checkpoint

# COMMAND ----------

try:
    # Obtener fecha máxima procesada
    max_date_df = final_df.agg(max("settled_at")).collect()
    max_date = max_date_df[0][0] if max_date_df and max_date_df[0][0] else datetime.now()
    
    log.info(f"Registrando checkpoint")

    functions_delta.register_checkpoint(spark, DST_CATALOG, CHECKPOINT_SCHEMA, "load_checkpoint","resettled_bets_split", DST_SCHEMA, DST_TABLE, SRC_SCHEMA, max_date, "settled_at", "incremental", "batch")
    
    log.info(f"Checkpoint registrado: {max_date}")
        
except Exception as ex:
    log.error(f"ERROR REGISTRANDO CHECKPOINT --> {ex}")
    log.warning(f"La carga se completó pero sin checkpoint")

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

log.info("\n--- RESUMEN EJECUCIÓN ---")
log.info(f"Tabla origen: {SRC_TABLE}")
log.info(f"Tabla destino: {TABLE_FULL_NAME}")
log.info(f"Registros generados: {result_count}")
log.info(f"Estado: COMPLETADO")

log.info(f"## END PROCESS ##")

# COMMAND ----------


