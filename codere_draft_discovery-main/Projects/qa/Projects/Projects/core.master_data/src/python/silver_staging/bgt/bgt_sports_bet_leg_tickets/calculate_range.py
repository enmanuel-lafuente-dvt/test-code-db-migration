# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Cálculo de Rango y Estrategia
# MAGIC
# MAGIC **Descripción:**
# MAGIC Resuelve el rango efectivo de procesamiento y decide si el job debe ejecutarse
# MAGIC por el proceso estándar o por bloques, en función del volumen estimado y de la
# MAGIC información disponible (checkpoint y/o fechas de entrada).
# MAGIC
# MAGIC **Salida (taskValues):**
# MAGIC - `dimension`: `"date"` o `"id"`. Eje sobre el que se generarán los bloques.
# MAGIC - `start_date`, `end_date`: rango temporal efectivo (cadenas, "" si no aplica).
# MAGIC - `start_id`, `end_id`: rango de ID efectivo (cadenas, "" si no aplica).
# MAGIC - `estimated_volume`: nº aproximado de filas a procesar.
# MAGIC - `use_blocks`: `"true"` si se debe ir por bloques, `"false"` si por estándar.
# MAGIC
# MAGIC **Lógica de dimensión:**
# MAGIC | MODE          | DATE_INI/FIN | Checkpoint | dimension |
# MAGIC | ------------- | ------------ | ---------- | --------- |
# MAGIC | ByDate        | provistos    | -          | date      |
# MAGIC | Incremental   | -            | existe     | date      |
# MAGIC | Incremental   | -            | vacío      | id        |
# MAGIC | Full          | -            | -          | id        |
# MAGIC
# MAGIC **Nota leg_tickets:** la columna de fecha en origen es `bt_LastActivityDate`
# MAGIC (es la que se usa para filtrar incrementales y para el `MAX` de cierre de
# MAGIC ventana). El checkpoint en destino se guarda por `bet_ticket_creation_date`,
# MAGIC pero esa lógica vive en `register_checkpoint.py`.

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
from datetime import datetime

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}/"
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Umbral de volumen para activar el procesamiento por bloques (5M filas)
BLOCK_THRESHOLD_ROWS = 5_000_000

try:
    log.info("GET Widgets")
    LICENSE = dbutils.widgets.get("LICENSE")
    MODE = dbutils.widgets.get("MODE")
    DATE_INI_str = dbutils.widgets.get("DATE_INI")
    DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

    log.info(f"LICENSE={LICENSE} MODE={MODE} DATE_INI={DATE_INI_str} DATE_FIN={DATE_FIN_str}")

    # Origen
    SRC_CATALOG = f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"
    SRC_SCHEMA = f"{LICENSE}_bettingservice"
    SRC_TABLE = "bettickets"
    SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    # Destino (para checkpoint)
    DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
    DST_SCHEMA = "bgt"
    DST_TABLE = f"bgt_sports_bet_leg_tickets_{LICENSE}"
    DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    # Config Checkpoint
    SCHEMA_CHECKPOINT = "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

    PRIMARY_KEY = "bt_BetTicketsId"
    # Columna de fecha en origen para filtros y cierre de ventana incremental.
    # Se usa LastActivityDate porque es lo que reflejaba el notebook original
    # al consultar el MAX para fijar END_DATE.
    DATE_COL = "bt_LastActivityDate"

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ensure Checkpoint Table Exists

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} READY")
except Exception as ex:
    log.error(f"ERROR ENSURING CHECKPOINT TABLE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Normalize input dates

# COMMAND ----------

def _normalize_date_ini(s):
    if s and len(s) == 10:
        return s + " 00:00:00"
    return s

def _normalize_date_fin(s):
    if s and len(s) == 10:
        return s + " 23:59:59"
    return s

DATE_INI_str = _normalize_date_ini(DATE_INI_str)
DATE_FIN_str = _normalize_date_fin(DATE_FIN_str)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resolve dimension and effective range

# COMMAND ----------

dimension = None
start_date = ""
end_date = ""
start_id = ""
end_id = ""

try:
    if MODE == "ByDate":
        if not DATE_INI_str or DATE_INI_str == "null" or not DATE_FIN_str or DATE_FIN_str == "null":
            raise ValueError("TO PROCESS DATA BY MODE 'ByDate' DATE_INI AND DATE_FIN MUST BE PROVIDED")
        # Validar formato y orden
        dt_ini = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
        dt_fin = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
        if dt_ini > dt_fin:
            raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE")
        dimension = "date"
        start_date = DATE_INI_str
        end_date = DATE_FIN_str

    elif MODE == "Incremental":
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT MAX(last_data_date) AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date

        if last_checkpoint_value is None:
            # No hay checkpoint -> primera carga, tratamos como Full por ID
            log.info("INCREMENTAL WITHOUT CHECKPOINT -> dimension=id (initial load)")
            dimension = "id"
        else:
            log.info(f"INCREMENTAL WITH CHECKPOINT: last_data_date={last_checkpoint_value}")
            dimension = "date"
            start_date = str(last_checkpoint_value)
            # END_DATE = max LastActivityDate en origen desde start_date
            end_date_val = spark.sql(f"""
                SELECT MAX({DATE_COL}) AS max_date
                FROM {SRC_FULL_TABLE_NAME}
                WHERE {DATE_COL} >= '{start_date}'
            """).first().max_date
            if end_date_val is None:
                log.info("NO NEW DATA SINCE CHECKPOINT")
                end_date = start_date
            else:
                end_date = str(end_date_val)

    elif MODE == "Full":
        dimension = "id"

    else:
        raise ValueError(f"UNKNOWN MODE: {MODE}")

    log.info(f"RESOLVED dimension={dimension} start_date={start_date} end_date={end_date}")

except Exception as ex:
    log.error(f"ERROR RESOLVING RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Estimate volume and compute ID range if needed

# COMMAND ----------

estimated_volume = 0

try:
    if dimension == "date":
        if start_date and end_date and start_date != end_date:
            # Conteo bajo la misma semántica que el notebook estándar (OR creation/activity)
            # para que el volumen estimado refleje las filas que efectivamente se cargarán.
            row = spark.sql(f"""
                SELECT COUNT(*) AS cnt
                FROM {SRC_FULL_TABLE_NAME}
                WHERE (bt_CreationDate >= '{start_date}' OR bt_LastActivityDate >= '{start_date}')
                  AND (bt_CreationDate <= '{end_date}' OR bt_LastActivityDate <= '{end_date}')
            """).first()
            estimated_volume = int(row.cnt or 0)
        else:
            estimated_volume = 0

    elif dimension == "id":
        row = spark.sql(f"""
            SELECT MIN({PRIMARY_KEY}) AS min_id,
                   MAX({PRIMARY_KEY}) AS max_id,
                   COUNT(*) AS cnt
            FROM {SRC_FULL_TABLE_NAME}
        """).first()
        if row.min_id is None or row.max_id is None:
            estimated_volume = 0
        else:
            start_id = str(row.min_id)
            end_id = str(row.max_id)
            estimated_volume = int(row.cnt or 0)

    log.info(f"ESTIMATED VOLUME: {estimated_volume}")

except Exception as ex:
    log.error(f"ERROR ESTIMATING VOLUME --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Decide strategy

# COMMAND ----------

use_blocks = estimated_volume > BLOCK_THRESHOLD_ROWS
log.info(f"use_blocks={use_blocks} (threshold={BLOCK_THRESHOLD_ROWS})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Publish task values

# COMMAND ----------

dbutils.jobs.taskValues.set(key="dimension", value=dimension or "")
dbutils.jobs.taskValues.set(key="start_date", value=start_date or "")
dbutils.jobs.taskValues.set(key="end_date", value=end_date or "")
dbutils.jobs.taskValues.set(key="start_id", value=start_id or "")
dbutils.jobs.taskValues.set(key="end_id", value=end_id or "")
dbutils.jobs.taskValues.set(key="estimated_volume", value=str(estimated_volume))
dbutils.jobs.taskValues.set(key="use_blocks", value="true" if use_blocks else "false")

log.info("TASK VALUES PUBLISHED")

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
