# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Registro de Valores en la Tabla Checkpoint
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook registra el valor maximo process_date de la tabla fuente riferido al último valor presente en la tabla de destino, con el fin de utilizarlo como punto de referencia para implementar cargas incrementales. 
# MAGIC
# MAGIC Este notebook no define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formatos de archivos, etc.) mediante parámetros de entrada, los cuales pueden ser proporcionados por un notebook principal encargado de centralizar la configuración del proceso.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

# COMMAND ----------

# MAGIC %run ../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration
# MAGIC

# COMMAND ----------

# Recogemos los argumentos del padre, si tiene padre
dbutils.widgets.text("LOG_FILENAME",'')
dbutils.widgets.text("LOG_PATH",'')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

# COMMAND ----------

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

try:
    log.info(f"GET Widgets")
    SRC_CATALOG=f"{CATALOG_PREFIX}"+dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA=dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE=dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    DST_CATALOG=f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA=dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE=dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"    

    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")

    #Config Checkpoint
    SCHEMA_CHECKPOINT= "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"


    log.info(f"SRC_CATALOG: {SRC_CATALOG}")
    log.info(f"SRC_SCHEMA: {SRC_SCHEMA}")
    log.info(f"SRC_TABLE: {SRC_TABLE}")
    log.info(f"SRC_FULL_TABLE_NAME: {SRC_FULL_TABLE_NAME}")
    log.info(f"PRIMARY_KEY: {PRIMARY_KEY}")
    log.info(f"INCREMENTAL_FIELD: {INCREMENTAL_FIELD}")
    log.info(f"DST_CATALOG: {DST_CATALOG}")
    log.info(f"DST_SCHEMA: {DST_SCHEMA}")
    log.info(f"DST_TABLE: {DST_TABLE}")
    log.info(f"DST_FULL_TABLE_NAME: {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Update Checkpoint

# COMMAND ----------

try:
  
    log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
    
    # Obtener también el máximo ID para el checkpoint
    max_date_df = spark.sql(f"""
                            
            SELECT MAX({INCREMENTAL_FIELD}) as max_date FROM {DST_FULL_TABLE_NAME} 

    """).first().max_date
    log.info(f"LAST VALUES: {max_date_df}")    
    # Registrar checkpoint con el máximo checkpoint_date encontrado
    functions_delta.register_checkpoint(
        spark=spark,
        catalog=DST_CATALOG,
        schema=SCHEMA_CHECKPOINT,
        table_name_control=TABLE_NAME_CHECKPOINT,
        source_name=SRC_FULL_TABLE_NAME,
        schema_name=DST_SCHEMA,
        table_name=DST_TABLE,
        last_id='',
        last_data_date=str(max_date_df), 
        column_name_data_date=INCREMENTAL_FIELD, 
        load_type="Full",
        type_key=f"Por columnas {PRIMARY_KEY}"
    )
    
    log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_date_df}") 

        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

log.close()
