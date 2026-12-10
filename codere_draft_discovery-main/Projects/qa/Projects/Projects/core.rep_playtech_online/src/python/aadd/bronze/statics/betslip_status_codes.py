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

# MAGIC %run  ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}lhf_playtechcodereonlinemx_stg"  # Catálogo de origen en Unity Catalog 
SRC_SCHEMA="genbet_stg" # Esquema de origen
SRC_TABLE= "betslip_status_codes"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_playtech"  # Catálogo de destino
DST_SCHEMA="genbet" # Esquema de destino
DST_TABLE = "betslip_status_codes"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY = ["code"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY = "code"

# Columna usada para la carga incremental
INCREMENTAL_FIELD = "audit_creation_date"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/playtechmx/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("date_ini",'',"date_ini")
dbutils.widgets.text("date_fin",'',"date_fin")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:    
    MODE = dbutils.widgets.get("MODE")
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
    # Run the each notebook with the parameter
    dbutils.notebook.run(f"../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY, "INCREMENTAL_FIELD": INCREMENTAL_FIELD, "DATE_INI": "", "DATE_FIN": "", "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH})
    log.info(f"Job completed for notebook {main_notebook}")    
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook}  -->{ex} ")
    log.merge_logs()
    raise ex 

# COMMAND ----------

log.close()
log.merge_logs()
