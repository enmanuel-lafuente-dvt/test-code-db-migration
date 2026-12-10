# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Generación de Rangos
# MAGIC
# MAGIC **Descripción:**
# MAGIC Genera bloques en formato JSON para `for_each` consumido por
# MAGIC `bgt_sports_shop_blocks`. Recibe del task `calculate_range` la dimensión
# MAGIC (`id` o `date`), el rango efectivo y el volumen estimado.
# MAGIC
# MAGIC **Schema uniforme del bloque** (siempre 4 keys, valores vacíos cuando no aplica):
# MAGIC ```json
# MAGIC {"dimension":"id|date","id_ini":"...","id_fin":"...","date_ini":"...","date_fin":"..."}
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
import math
import builtins
from datetime import datetime, timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../../constants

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

try:
    log.info("GET Widgets")
    LICENSE = dbutils.widgets.get("LICENSE")
    DIMENSION = dbutils.widgets.get("dimension")            # "date" | "id"
    START = dbutils.widgets.get("start")                    # ISO date string si date; id (string) si id
    END = dbutils.widgets.get("end")                        # idem
    ESTIMATED_VOLUME_str = dbutils.widgets.get("estimated_volume")

    log.info(f"DIMENSION={DIMENSION} START={START} END={END} ESTIMATED_VOLUME={ESTIMATED_VOLUME_str}")

    SRC_CATALOG = f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"
    SRC_SCHEMA = f"{LICENSE}_paymentservice"
    SRC_TABLE = "transactions"
    SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"
    PRIMARY_KEY = "t_TransactionsId"
    CREATION_DATE_COL = "t_CreationDate"

    try:
        ESTIMATED_VOLUME = int(ESTIMATED_VOLUME_str) if ESTIMATED_VOLUME_str else 0
    except Exception:
        ESTIMATED_VOLUME = 0

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Blocks

# COMMAND ----------

# Tamaño objetivo de filas por bloque
rows_objetive_per_block = 5_000_000

# COMMAND ----------

# MAGIC %md
# MAGIC ### Branch: dimension == "id"

# COMMAND ----------

def _generate_id_blocks():
    ranges = []

    if START and END:
        min_id = int(START)
        max_id = int(END)
    else:
        # Fallback: leer min/max desde la tabla
        query = f"select min({PRIMARY_KEY}) as min_id, max({PRIMARY_KEY}) as max_id from {SRC_FULL_TABLE_NAME}"
        df = spark.sql(query).first()
        min_id = df["min_id"]
        max_id = df["max_id"]

    log.info(f"min_id: {min_id}")
    log.info(f"max_id: {max_id}")

    if min_id is None or max_id is None or min_id > max_id:
        log.info("EMPTY ID RANGE -> no blocks generated")
        return ranges

    # Scale factor for large volumes
    factor_escala = 1
    if max_id >= 100_000_000 and max_id < 500_000_000:
        factor_escala = 2
    elif max_id >= 500_000_000 and max_id < 1_000_000_000:
        factor_escala = 4
    elif max_id >= 1_000_000_000:
        factor_escala = 8
    log.info(f"factor escala: {factor_escala}")

    salto_con_escala = int(rows_objetive_per_block * factor_escala)
    log.info(f"salto_con_escala: {salto_con_escala}")

    current = min_id
    while current <= max_id:
        next_id = current + salto_con_escala
        if next_id > max_id:
            next_id = max_id + 1
        ranges.append({
            "dimension": "id",
            "id_ini": str(current),
            "id_fin": str(next_id),
            "date_ini": "",
            "date_fin": "",
        })
        current = next_id

    return ranges

# COMMAND ----------

# MAGIC %md
# MAGIC ### Branch: dimension == "date"

# COMMAND ----------

def _generate_date_blocks():
    ranges = []

    if not START or not END:
        log.info("EMPTY DATE RANGE -> no blocks generated")
        return ranges

    dt_ini = datetime.strptime(START, "%Y-%m-%d %H:%M:%S")
    dt_fin = datetime.strptime(END, "%Y-%m-%d %H:%M:%S")

    if dt_ini >= dt_fin:
        log.info("EMPTY/INVERTED DATE RANGE -> no blocks generated")
        return ranges

    total_days = builtins.max(1, (dt_fin.date() - dt_ini.date()).days)

    if ESTIMATED_VOLUME <= 0:
        # Sin información de volumen: fallback a 7 días
        days_per_block = 7
        log.info(f"NO VOLUME INFO: days_per_block fallback = {days_per_block}")
    else:
        rows_per_day = ESTIMATED_VOLUME / total_days
        if rows_per_day <= 0:
            days_per_block = total_days
        else:
            days_per_block = builtins.max(1, int(math.floor(rows_objetive_per_block / rows_per_day)))
        log.info(f"total_days={total_days} rows_per_day={rows_per_day:.2f} days_per_block={days_per_block}")

    current = dt_ini
    while current < dt_fin:
        nxt = current + timedelta(days=days_per_block)
        if nxt > dt_fin:
            nxt = dt_fin
        ranges.append({
            "dimension": "date",
            "id_ini": "",
            "id_fin": "",
            "date_ini": current.strftime("%Y-%m-%d %H:%M:%S"),
            "date_fin": nxt.strftime("%Y-%m-%d %H:%M:%S"),
        })
        current = nxt

    return ranges

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate

# COMMAND ----------

try:
    if DIMENSION == "id":
        ranges = _generate_id_blocks()
    elif DIMENSION == "date":
        ranges = _generate_date_blocks()
    else:
        raise ValueError(f"UNKNOWN dimension widget value: '{DIMENSION}'")

    log.info(f"GENERATED {len(ranges)} BLOCKS")
    dbutils.jobs.taskValues.set(key="range_id", value=json.dumps(ranges, indent=2))
except Exception as ex:
    log.error(f"ERROR CREATING RANGES -->{ex}")
    raise ex

# COMMAND ----------

log.close()
