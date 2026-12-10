# Databricks notebook source
# MAGIC %md
# MAGIC ### WalletBalancesByRegion - Panama

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG = "synapse"
SRC_SCHEMA = "dbo"
SRC_FUNCTION = "balances_by_region"
SRC_TABLE = SRC_FUNCTION
SRC_FULL_TABLE_NAME = f"{SRC_SCHEMA}.{SRC_FUNCTION}"

REGION = "Panama"
REGION_SUFFIX = "panama"

# Destino de los datos (raw)
DST_CATALOG = f"{CATALOG_PREFIX}silver_cosmos"
DST_SCHEMA = "wallet"
DST_TABLE = f"wallet_balances_by_region_{REGION_SUFFIX}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Config Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge (no aplica en append)
LST_KEY = []

# primary key tabla destino para max id en tabla config
PRIMARY_KEY = ""

# Columna usada para la carga incremental (valor de corte)
INCREMENTAL_FIELD = "cuttime"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver/aadd/codere/cosmos/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("DATE_INI", "")
dbutils.widgets.text("DATE_FIN", "")
dbutils.widgets.text("MODE", "")
dbutils.widgets.text("CUTTIME", "")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    DATE_INI = dbutils.widgets.get("DATE_INI")
    DATE_FIN = dbutils.widgets.get("DATE_FIN")
    MODE = dbutils.widgets.get("MODE")
    CUTTIME = dbutils.widgets.get("CUTTIME")
    log.info(f"PROCESS DATA {DST_TABLE} MODE: {MODE}")
except Exception as ex:
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")
    raise ex

# COMMAND ----------

print(f"MODE {MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Execute Main Notebook**

# COMMAND ----------

main_notebook = "main_standard_process"
try:
    log.info(f"Starting notebook {main_notebook}")
    args_common = {
        "MODE": MODE,
        "SRC_CATALOG": SRC_CATALOG,
        "SRC_SCHEMA": SRC_SCHEMA,
        "SRC_TABLE": SRC_TABLE,
        "SRC_FUNCTION": SRC_FUNCTION,
        "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME,
        "REGION": REGION,
        "CUTTIME": CUTTIME,
        "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT,
        "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT,
        "LST_KEY": json.dumps(LST_KEY),
        "PRIMARY_KEY": PRIMARY_KEY,
        "INCREMENTAL_FIELD": INCREMENTAL_FIELD,
        "DATE_INI": DATE_INI,
        "DATE_FIN": DATE_FIN,
        "LOG_FILENAME": LogFileName,
        "LOG_PATH": ROOT_PATH,
        "DST_CATALOG": DST_CATALOG,
        "DST_SCHEMA": DST_SCHEMA,
        "DST_TABLE": DST_TABLE,
        "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME,
    }

    dbutils.notebook.run(f"./../{main_notebook}", timeout_seconds=0, arguments=args_common)
    log.info(f"Job completed for notebook {main_notebook}")
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook} --> {ex}")
    log.merge_logs()
    raise ex

# COMMAND ----------

log.close()
log.merge_logs()

# COMMAND ----------


