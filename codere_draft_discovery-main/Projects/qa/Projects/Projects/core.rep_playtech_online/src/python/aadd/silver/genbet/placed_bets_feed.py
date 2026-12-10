# Databricks notebook source
# MAGIC %md
# MAGIC # Basebfhourlystats Migration Notebook
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters Configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}bronze_playtech"  # Catálogo de origen en Unity Catalog
SRC_SCHEMA="genbet" # Esquema de origen
SRC_TABLE= "placed_bets_feed" # Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos
DST_CATALOG= f"{CATALOG_PREFIX}silver_playtech"  # Catálogo de destino
DST_SCHEMA="genbet" # Esquema de destino
DST_TABLE = "placed_bets_feed"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["bet_id"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY="bet_id"

# Columna sobre cual se obtiene la maxima carga en la tabla config
INCREMENTAL_FIELD = "bet_id"

#Gestion carga en bloques
# Columna usada para la carga en bloques
BLOCK_FIELD = "cr_date"

# Parametro funciones histórico
LOAD_PROFILE = "historical"


# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs Configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/codereid/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

# Crear el widget DATE_INI
dbutils.widgets.text("DATE_INI", "", "DATE_INI")
# Crear el widget DATE_FIN
dbutils.widgets.text("DATE_FIN", "", "DATE_FIN")
# Crear el widget DATE_INI_BLOCK
dbutils.widgets.text("DATE_INI_BLOCK", "", "DATE_INI_BLOCK")
# Crear el widget DATE_FIN_BLOCK
dbutils.widgets.text("DATE_FIN_BLOCK", "", "DATE_FIN_BLOCK")

DATE_INI = dbutils.widgets.get("DATE_INI")
log.info(f"DATE_INI =  {DATE_INI} ")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
log.info(f"DATE_FIN =  {DATE_FIN} ")

DATE_INI_BLOCK = dbutils.widgets.get("DATE_INI_BLOCK")
log.info(f"DATE_INI_BLOCK =  {DATE_INI_BLOCK} ")
DATE_FIN_BLOCK = dbutils.widgets.get("DATE_FIN_BLOCK")
log.info(f"DATE_FIN_BLOCK =  {DATE_FIN_BLOCK} ")

try:
    if DATE_INI_BLOCK and DATE_FIN_BLOCK:
        # Si DATE_INI_BLOCK tiene valores, asumir que es por bloque
        log.info("Si DATE_INI_BLOCK tiene valores, asumir que es por bloque")
        date_ini_str = DATE_INI_BLOCK
        date_fin_str = DATE_FIN_BLOCK
    elif DATE_INI and DATE_FIN:
        # Si DATE_INI tiene valores y DATE_INI_BLOCK está vacío, asumo que tiene valores porque se quiere hacer una carga BY DATE
        log.info("Si DATE_INI tiene valores y DATE_INI_BLOCK está vacío, es BY DATE")
        date_ini_str = DATE_INI
        date_fin_str = DATE_FIN
    else:
        # Si DATE_INI es null, asumir que es incremental y solo se crea para que no de error
        date_ini_str = ""
        date_fin_str = ""
except Exception as e:
    log.error(f"Error: {e}")
    raise e

log.info(f"date_ini_str = {date_ini_str}")
log.info(f"date_fin_str = {date_fin_str}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Date Processing

# COMMAND ----------

try:
    # Check and set default time if not present in DATE_INI
    if date_ini_str and len(date_ini_str) == 10:
        date_ini_str += " 00:00:00"

    # Check and set default time if not present in DATE_FIN
    if date_fin_str and len(date_fin_str) == 10:
        date_fin_str += " 23:59:59"

    # Inicializar fechas
    date_ini = None
    date_fin = None 

    if date_ini_str and date_fin_str and date_ini_str != 'null' and date_fin_str != 'null':
        try:
            date_ini = datetime.strptime(date_ini_str, "%Y-%m-%d %H:%M:%S")
            date_fin = datetime.strptime(date_fin_str, "%Y-%m-%d %H:%M:%S")
        except ValueError as ex:
            log.error(f"Error al analizar las fechas: {ex}")
            raise ex
        if date_ini > date_fin:
            raise ValueError("La fecha inicial no puede ser mayor que la fecha final.")
        # Comprobación de que la diferencia no sea mayor a 1 año
        if (date_fin - date_ini).days > 365:
            raise ValueError("El rango de fechas no puede ser mayor a 1 año.")
        log.info(f"PROCESS DATA {DST_TABLE} FROM {date_ini} TO {date_fin}")
    elif not date_ini_str and not date_fin_str or date_ini_str == 'null' and date_fin_str == 'null':
        log.info(f"PROCESS DATA {DST_TABLE} WITHOUT SPECIFIC DATES")
    else:
        raise ValueError("ERROR IN DATE VALUES")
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

# MAGIC %md
# MAGIC ### Mode Configuration

# COMMAND ----------

try:
    MODE = dbutils.widgets.get("MODE")
    if date_ini and date_fin and MODE != "Full":
        MODE = "ByDate"
    log.info(f"PROCESS DATA {DST_TABLE} MODE: {MODE}") 
except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")  
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Execute Main Notebook

# COMMAND ----------

notebook_by_blocks = "main_by_block_process"

try:
    main_notebook = notebook_by_blocks

    log.info(f"Starting notebook: {main_notebook}")
    # Run the each notebook with the parameter
    
    dbutils.notebook.run(f"../{main_notebook}", timeout_seconds=0, arguments={ 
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
        "BLOCK_FIELD": BLOCK_FIELD,
        "DATE_INI": date_ini.strftime("%Y-%m-%d %H:%M:%S") if date_ini else "",
        "DATE_FIN": date_fin.strftime("%Y-%m-%d %H:%M:%S") if date_fin else "",
        "LOG_FILENAME": LogFileName,
        "LOG_PATH": ROOT_PATH, 
        "LOAD_PROFILE": LOAD_PROFILE
    })
    log.info(f"Job completed for notebook {main_notebook}") 
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook}  -->{ex} ")
    log.merge_logs()
    raise ex 

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup

# COMMAND ----------

log.close()
log.merge_logs()
