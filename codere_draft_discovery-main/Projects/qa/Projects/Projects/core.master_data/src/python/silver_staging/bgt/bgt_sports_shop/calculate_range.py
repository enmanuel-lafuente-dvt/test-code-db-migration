# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Cálculo de Rango y Estrategia
# MAGIC
# MAGIC **Descripción:**
# MAGIC Resuelve el rango efectivo de procesamiento y decide si el job debe ejecutarse
# MAGIC por el proceso estándar o por bloques, en función del volumen estimado y de la
# MAGIC información disponible (checkpoint y/o fechas de entrada).
# MAGIC
# MAGIC **Particularidad bgt_sports_shop:** el notebook escribe en **3 tablas destino**
# MAGIC (`bgt_sports_shop_hall_transactions`, `bgt_sports_shop_ticket_transactions`,
# MAGIC `bgt_sports_shop_transactions`). Para Incremental se usa el `MIN(last_data_date)`
# MAGIC de los 3 checkpoints (preserva integridad si alguno se quedó atrás). Si **alguno**
# MAGIC de los 3 checkpoints está vacío → se asume carga inicial → `dimension=id`.
# MAGIC
# MAGIC **Salida (taskValues):**
# MAGIC - `dimension`: `"date"` o `"id"`. Eje sobre el que se generarán los bloques.
# MAGIC - `start_date`, `end_date`: rango temporal efectivo (cadenas, "" si no aplica).
# MAGIC - `start_id`, `end_id`: rango de ID efectivo (cadenas, "" si no aplica).
# MAGIC - `estimated_volume`: nº aproximado de filas a procesar.
# MAGIC - `use_blocks`: `"true"` si se debe ir por bloques, `"false"` si por estándar.
# MAGIC
# MAGIC **Lógica de dimensión:**
# MAGIC | MODE          | DATE_INI/FIN | Checkpoints (3) | dimension |
# MAGIC | ------------- | ------------ | --------------- | --------- |
# MAGIC | ByDate        | provistos    | -               | date      |
# MAGIC | Incremental   | -            | los 3 existen   | date      |
# MAGIC | Incremental   | -            | alguno vacío    | id        |
# MAGIC | Full          | -            | -               | id        |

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
    SRC_SCHEMA = f"{LICENSE}_paymentservice"
    SRC_TABLE = "transactions"
    SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    # Destinos (3 tablas)
    DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
    DST_SCHEMA = "bgt"
    DST_TABLE_1 = f"bgt_sports_shop_hall_transactions_{LICENSE}"
    DST_TABLE_2 = f"bgt_sports_shop_ticket_transactions_{LICENSE}"
    DST_TABLE_3 = f"bgt_sports_shop_transactions_{LICENSE}"
    DST_TABLES = [DST_TABLE_1, DST_TABLE_2, DST_TABLE_3]

    # Config Checkpoint
    SCHEMA_CHECKPOINT = "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

    PRIMARY_KEY = "t_TransactionsId"
    CREATION_DATE_COL = "t_CreationDate"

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

def _checkpoint_for(table_name):
    """Returns (rows_in_checkpoint, max_last_data_date_or_None) for a single dest table."""
    row = spark.sql(f"""
        SELECT COUNT(*) AS cnt, MAX(last_data_date) AS last_data_date
        FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
        WHERE table_name = '{table_name}' AND schema_name = '{DST_SCHEMA}'
    """).first()
    return int(row.cnt or 0), row.last_data_date

dimension = None
start_date = ""
end_date = ""
start_id = ""
end_id = ""

try:
    if MODE == "ByDate":
        if not DATE_INI_str or DATE_INI_str == "null" or not DATE_FIN_str or DATE_FIN_str == "null":
            raise ValueError("TO PROCESS DATA BY MODE 'ByDate' DATE_INI AND DATE_FIN MUST BE PROVIDED")
        dt_ini = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
        dt_fin = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
        if dt_ini > dt_fin:
            raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE")
        dimension = "date"
        start_date = DATE_INI_str
        end_date = DATE_FIN_str

    elif MODE == "Incremental":
        # Comprobar checkpoints de las 3 tablas destino. Si alguno está vacío -> carga inicial -> id.
        ckpts = [_checkpoint_for(t) for t in DST_TABLES]
        any_missing = any(cnt == 0 or lvalue is None for cnt, lvalue in ckpts)

        if any_missing:
            log.info("INCREMENTAL WITHOUT CHECKPOINT (any of 3 tables missing) -> dimension=id (initial load)")
            dimension = "id"
        else:
            # MIN entre los 3 last_data_date para no perder filas en ninguna tabla
            min_last = min(lvalue for _, lvalue in ckpts)
            log.info(f"INCREMENTAL WITH CHECKPOINT: MIN(last_data_date) across 3 tables = {min_last}")
            dimension = "date"
            start_date = str(min_last)
            # END_DATE = max creation date en origen desde start_date
            end_date_val = spark.sql(f"""
                SELECT MAX({CREATION_DATE_COL}) AS max_date
                FROM {SRC_FULL_TABLE_NAME}
                WHERE {CREATION_DATE_COL} >= '{start_date}'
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
            row = spark.sql(f"""
                SELECT COUNT(*) AS cnt
                FROM {SRC_FULL_TABLE_NAME}
                WHERE {CREATION_DATE_COL} >= '{start_date}'
                  AND {CREATION_DATE_COL} <= '{end_date}'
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
