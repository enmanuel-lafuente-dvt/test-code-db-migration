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

# MAGIC %run ../../constants_mapping_genbet

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}bronze_playtech"  # Catálogo de origen en Unity Catalog (posiblemente en entorno LHF)
SRC_SCHEMA="genbet_api" # Esquema de origen
SRC_TABLE= "event_settled" # Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos
DST_CATALOG= f"{CATALOG_PREFIX}silver_playtech"  # Catálogo de destino
DST_SCHEMA="genbet" # Esquema de destino
DST_TABLE = "event_settled"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY = ["ev_id", "settled_at", "is_inplay", "start_time", "end_time", "sb_type_id", "sb_class_id", "sport_code", "view_id"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY = "ev_id"

# Columna usada para la carga incremental
INCREMENTAL_FIELD = "settled_at"

# Mapeo de campos bronze -> silver desde constants_mapping_genbet
FIELD_MAPPING = EVENT_SETTLED_MAPPING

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
dbutils.widgets.text("DATE_INI",'',"DATE_INI")
dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:    
    date_ini_str = dbutils.widgets.get("DATE_INI")
    date_fin_str = dbutils.widgets.get("DATE_FIN")
    # Inicializar fechas
    date_ini = None
    date_fin = None 
    if date_ini_str and date_fin_str:    
        date_ini = datetime.strptime(date_ini_str, "%Y-%m-%d").date()
        date_fin = datetime.strptime(date_fin_str, "%Y-%m-%d").date()
        if date_ini > date_fin:
            raise ValueError("La fecha inicial no puede ser mayor que la fecha final.")
        log.info(f"PROCESS DATA {DST_TABLE} FROM {date_ini} TO {date_fin}")
    log.info(f"PROCESS DATA {DST_TABLE} WITHOUT SPECIFIC DATES") 
except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")  
    raise ex

# COMMAND ----------

try:    
    MODE = dbutils.widgets.get("MODE")
    log.info(f"PROCESS DATA {DST_TABLE} MODE: {MODE}") 
except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")  
    raise ex

# COMMAND ----------

print(f"MODE {MODE}")
print(f"SRC: {SRC_FULL_TABLE_NAME}")
print(f"DST: {DST_FULL_TABLE_NAME}")
print(f"MERGE KEYS: {LST_KEY}")
print(f"INCREMENTAL FIELD: {INCREMENTAL_FIELD}")
print(f"FIELD MAPPING COUNT: {len(FIELD_MAPPING)}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Execute Main Notebook**

# COMMAND ----------

main_notebook = "main_standard_process"
try:
    log.info(f"Starting notebook {main_notebook}")
    
    # Convertir el mapeo a JSON para pasarlo como parámetro
    field_mapping_json = json.dumps(FIELD_MAPPING)
    
    # Run the notebook with parameters
    dbutils.notebook.run(
        f"../{main_notebook}", 
        timeout_seconds=0, 
        arguments={
            "MODE": MODE,
            "SRC_CATALOG": SRC_CATALOG,
            "SRC_SCHEMA": SRC_SCHEMA,
            "SRC_TABLE": SRC_TABLE,
            "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME,
            "DST_CATALOG": DST_CATALOG,
            "DST_SCHEMA": DST_SCHEMA,
            "DST_TABLE": DST_TABLE,
            "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME,
            "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT,
            "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT,
            "LST_KEY": json.dumps(LST_KEY),
            "PRIMARY_KEY": PRIMARY_KEY,
            "INCREMENTAL_FIELD": INCREMENTAL_FIELD,
            "DATE_INI": str(date_ini) if date_ini else "",
            "DATE_FIN": str(date_fin) if date_fin else "",
            "LOG_FILENAME": LogFileName,
            "LOG_PATH": ROOT_PATH,
            "FIELD_MAPPING": field_mapping_json,
            "APPLY_MAPPING": "true"
        }
    )
    log.info(f"Job completed for notebook {main_notebook}")
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook} --> {ex}")
    log.merge_logs()
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Purga de registros con trader_id <> -1

# COMMAND ----------

try:
    count_before = spark.sql(f"SELECT COUNT(*) as cnt FROM {DST_FULL_TABLE_NAME} WHERE trader_id <> -1").collect()[0]["cnt"]
    log.info(f"Eliminando registros con trader_id <> -1 de {DST_FULL_TABLE_NAME} (encontrados: {count_before})")
    spark.sql(f"DELETE FROM {DST_FULL_TABLE_NAME} WHERE trader_id <> -1")
    count_after = spark.sql(f"SELECT COUNT(*) as cnt FROM {DST_FULL_TABLE_NAME} WHERE trader_id <> -1").collect()[0]["cnt"]
    deleted = count_before - count_after
    log.info(f"Purge completada: {deleted} registros eliminados")
except Exception as ex:
    log.error(f"ERROR en purge de trader_id --> {ex}")
    raise ex

# COMMAND ----------

log.close()
log.merge_logs()
