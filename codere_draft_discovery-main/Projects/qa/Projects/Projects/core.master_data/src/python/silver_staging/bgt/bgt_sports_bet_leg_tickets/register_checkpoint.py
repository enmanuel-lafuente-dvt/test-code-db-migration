# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Registro de Valores en la Tabla Checkpoint
# MAGIC
# MAGIC **Descripción:**
# MAGIC Registra el valor `last_data_date` en la tabla de checkpoint al final del workflow.
# MAGIC
# MAGIC Reglas:
# MAGIC - `MODE == "ByDate"` → no se actualiza el checkpoint (carga ad-hoc).
# MAGIC - `MODE in ("Incremental","Full")` → se persiste el `MAX(bet_ticket_creation_date)`
# MAGIC   de la tabla destino (semántica original de leg_tickets, donde el filtro de
# MAGIC   incremental se hace por `bt_LastActivityDate` pero el valor almacenado se
# MAGIC   computa en destino para mantener consistencia con datos efectivamente cargados).
# MAGIC - Si `end_date` viene del paso `calculate_range`, se usa como fallback cuando
# MAGIC   el destino no tiene filas o el `MAX` retorna NULL.

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

dbutils.widgets.text("LOG_FILENAME", '')
dbutils.widgets.text("LOG_PATH", '')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name} ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

try:
    log.info("GET Widgets")

    LICENSE = dbutils.widgets.get("LICENSE")
    MODE = dbutils.widgets.get("MODE")
    END_DATE_WIDGET = dbutils.widgets.get("end_date")

    # Origen
    SRC_CATALOG = f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"
    SRC_SCHEMA = f"{LICENSE}_bettingservice"
    SRC_TABLE = "bettickets"
    SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    # Destino
    DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
    DST_SCHEMA = "bgt"
    DST_TABLE = f"bgt_sports_bet_leg_tickets_{LICENSE}"
    DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    SCHEMA_CHECKPOINT = "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"
    DATE_COL_DST = "bet_ticket_creation_date"

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update last Checkpoint

# COMMAND ----------

try:
    if MODE == "ByDate":
        log.info("MODE=ByDate -> checkpoint not updated")
    else:
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")

        # Primario: MAX en destino (preserva semántica histórica del workflow)
        last_data_date = None
        try:
            last_data_date = spark.sql(f"""
                SELECT MAX({DATE_COL_DST}) AS max_date FROM {DST_FULL_TABLE_NAME}
            """).first().max_date
        except Exception as e:
            log.warning(f"Could not read MAX({DATE_COL_DST}) from destination: {e}")

        if last_data_date is None and END_DATE_WIDGET:
            log.info(f"Falling back to end_date from widget: {END_DATE_WIDGET}")
            last_data_date = END_DATE_WIDGET

        if not last_data_date:
            log.info("No last_data_date available -> checkpoint not updated")
        else:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=f"{SRC_FULL_TABLE_NAME}",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(last_data_date),
                column_name_data_date=DATE_COL_DST,
                load_type=MODE,
                type_key="Por columnas src_system_id y results_id"
            )
            log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {last_data_date}")

except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

log.close()
