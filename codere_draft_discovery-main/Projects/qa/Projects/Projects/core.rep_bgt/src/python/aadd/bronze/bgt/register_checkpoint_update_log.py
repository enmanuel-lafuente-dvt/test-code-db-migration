# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Registro de Valores en la Tabla Checkpoint
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook registra el valor maximo ul_Increment_Id de la tabla update_log riferido al último valor presente en la tabla de destino, con el fin de utilizarlo como punto de referencia para implementar cargas incrementales. 
# MAGIC
# MAGIC Este notebook no define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formatos de archivos, etc.) mediante parámetros de entrada, los cuales pueden ser proporcionados por un notebook principal encargado de centralizar la configuración del proceso.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta, functions_sql
import json

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration
# MAGIC

# COMMAND ----------

# Recogemos los argumentos del padre, si tiene padre
#Default ""
dbutils.widgets.text("LOG_FILENAME",'')
dbutils.widgets.text("LOG_PATH",'')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

# COMMAND ----------

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/bronze/aadd/bgt/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    #MODE = dbutils.widgets.get("MODE")

    CONNECTION_STRING_KEY = dbutils.widgets.get("CONNECTION_STRING_KEY")
    CONNECTION_STRING= dbutils.secrets.get(scope="dbx-core-sc", key=CONNECTION_STRING_KEY)

    SRC_SCHEMA=dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE=dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME= f"{SRC_SCHEMA}.{SRC_TABLE}"

    SCHEMA_CHECKPOINT= "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

    DST_CATALOG = f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    PRIMARY_KEY=dbutils.widgets.get("PRIMARY_KEY")

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update last Checkpoint 

# COMMAND ----------

try:
    #Actualización Tabla Checkpoint   LastLoadedIncrementId  ActionDate
    log.info(f"START UPDATE CHECKPOINT FOR: {DST_FULL_TABLE_NAME}")
    log.info(f"SELECT LAST VALUES LastLoadedIncrementId AND ActionDate")
    dst_df_table = spark.table(DST_FULL_TABLE_NAME)
    # Obtener valores máximos
    dst_agg_df = dst_df_table.agg(
        max("LastLoadedIncrementId").alias("max_id"),
        max("ActionDate").alias("max_date")
    )
    dst_row = dst_agg_df.first()
    dst_last_id = dst_row["max_id"] 
    dst_last_date = dst_row["max_date"]

    log.info(f"MAX LastLoadedIncrementId: {dst_last_id} | MAX ActionDate: {dst_last_date}")
    log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
    functions_delta.register_checkpoint(spark=spark,catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT, table_name_control= TABLE_NAME_CHECKPOINT,
                                        source_name= SRC_FULL_TABLE_NAME,
                                        schema_name= DST_SCHEMA,
                                        table_name= DST_TABLE,
                                        last_id= dst_last_id,
                                        last_data_date= dst_last_date,
                                        column_name_data_date= "LastLoadedIncrementId",
                                        #load_type= MODE,
                                        load_type= "Full",
                                        type_key =f"Por columna LastLoadedIncrementId")
    log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
except Exception as ex:
    log.error(f"ERROR REGISTERING CHECKPOINT LAST VALUES FOR TABLE: {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex 

# COMMAND ----------

log.close()
