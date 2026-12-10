# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Registro de Valores en la Tabla Checkpoint
# MAGIC
# MAGIC **Descripción:**
# MAGIC Actualiza los checkpoints de las **3 tablas destino** de bgt_sports_shop tras una
# MAGIC carga exitosa.
# MAGIC
# MAGIC - `load_type` se toma dinámicamente del widget `MODE` (no hardcoded).
# MAGIC - Si `MODE=ByDate` el checkpoint **no se actualiza** (cargas ad-hoc).
# MAGIC - Usa `end_date` provisto por `calculate_range` como valor primario; si no está,
# MAGIC   recalcula `MAX(transactions_creation_date)` en cada destino.

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

# Recogemos los argumentos del padre, si tiene padre
dbutils.widgets.text("LOG_FILENAME", '')
dbutils.widgets.text("LOG_PATH", '')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

# COMMAND ----------

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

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
    SRC_SCHEMA = f"{LICENSE}_paymentservice"
    SRC_TABLE = "transactions"
    SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    # Destinos (3 tablas)
    DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
    DST_SCHEMA = "bgt"

    DST_TABLE_1 = f"bgt_sports_shop_hall_transactions_{LICENSE}"
    DST_FULL_TABLE_NAME_1 = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_1}"

    DST_TABLE_2 = f"bgt_sports_shop_ticket_transactions_{LICENSE}"
    DST_FULL_TABLE_NAME_2 = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_2}"

    DST_TABLE_3 = f"bgt_sports_shop_transactions_{LICENSE}"
    DST_FULL_TABLE_NAME_3 = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_3}"

    # Config Checkpoint
    SCHEMA_CHECKPOINT = "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

    # (table_name, full_table_name, type_key descriptor)
    DESTINATIONS = [
        (DST_TABLE_1, DST_FULL_TABLE_NAME_1, "Por columnas transaction_id, src_system_id, bgt_nodes_id"),
        (DST_TABLE_2, DST_FULL_TABLE_NAME_2, "Por columnas transaction_id, src_system_id, bgt_nodes_id, bet_ticket_id"),
        (DST_TABLE_3, DST_FULL_TABLE_NAME_3, "Por columnas transaction_id, src_system_id, bgt_nodes_id"),
    ]

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update last Checkpoint (3 tables)

# COMMAND ----------

try:
    # ByDate no debe avanzar el checkpoint (carga ad-hoc por rango)
    if MODE == "ByDate":
        log.info("MODE=ByDate -> checkpoint not updated")
    else:
        for table_name, full_table_name, type_key in DESTINATIONS:
            log.info(f"START REGISTER CHECKPOINT LAST VALUES: {full_table_name}")

            # Preferimos usar el end_date provisto por calculate_range (más fiable y consistente)
            if END_DATE_WIDGET:
                last_data_date = END_DATE_WIDGET
                log.info(f"Using end_date from widget: {last_data_date}")
            else:
                # Fallback: recalcular MAX en destino
                max_val = spark.sql(f"""
                    SELECT MAX(transactions_creation_date) AS max_date FROM {full_table_name}
                """).first().max_date
                last_data_date = str(max_val) if max_val is not None else ""
                log.info(f"Using MAX from destination table: {last_data_date}")

            if not last_data_date:
                log.info(f"No last_data_date available for {table_name} -> checkpoint not updated")
                continue

            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=f"{SRC_FULL_TABLE_NAME}",
                schema_name=DST_SCHEMA,
                table_name=table_name,
                last_id='',
                last_data_date=str(last_data_date),
                column_name_data_date="transactions_creation_date",
                load_type=MODE,
                type_key=type_key,
            )
            log.info(f"FINISH REGISTER CHECKPOINT for {table_name} - Last checkpoint date: {last_data_date}")

except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

log.close()
