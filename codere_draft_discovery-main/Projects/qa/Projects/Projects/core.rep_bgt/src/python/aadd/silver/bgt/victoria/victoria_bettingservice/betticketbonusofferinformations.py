# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Fuente de los datos 
SRC_CATALOG= f"{CATALOG_PREFIX}bronze_bgt_victoria" 
SRC_SCHEMA="victoria_bettingservice" # Esquema de origen
SRC_TABLE= "betticketbonusofferinformations"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"  # Catálogo de destino
DST_SCHEMA="victoria_bettingservice" # Esquema de destino
DST_TABLE = "betticketbonusofferinformations"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["btboi_BetTicketBonusOfferInformationsId"]

# table primary key
PRIMARY_KEY="btboi_BetTicketBonusOfferInformationsId"

# Columna usada para la carga incremental
INCREMENTAL_FIELD = "process_date"


# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    try:
        MODE = dbutils.jobs.taskValues.get("check_last_execution_mode", "last_execution_mode")
        log.info(f"MODE obtenido desde taskValues: {MODE}")
    except Exception:
        # Fallback
        MODE = dbutils.widgets.get("MODE")
        log.info(f"MODE obtenido desde widget: {MODE}")

    log.info(f"MODE: {MODE}")
    if MODE == "Full":
        id_ini = dbutils.widgets.get("id_ini")
        id_fin = dbutils.widgets.get("id_fin")

except Exception as ex:
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##**Execute Main Notebook**

# COMMAND ----------

notebook_standard_process = "main_standard_process"
notebook_by_blocks = "main_by_block_process"

try:
    if  MODE == "Full":
        main_notebook = notebook_by_blocks

        log.info(f"Starting notebook: {main_notebook}")
        # Run the each notebook with the parameter
        dbutils.notebook.run(f"../../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY,"ID_INI": id_ini, "ID_FIN": id_fin, "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH})
        log.info(f"Job completed for notebook {main_notebook}")    
    else:
        main_notebook = notebook_standard_process
        log.info(f"Starting notebook {main_notebook}")
        
        # Run the each notebook with the parameter
        dbutils.notebook.run(f"../../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY, "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH, "INCREMENTAL_FIELD": INCREMENTAL_FIELD})
        log.info(f"Job completed for notebook {main_notebook}")   
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook}  -->{ex} ")
    log.merge_logs()
    raise ex 

# COMMAND ----------

log.close()
log.merge_logs()
