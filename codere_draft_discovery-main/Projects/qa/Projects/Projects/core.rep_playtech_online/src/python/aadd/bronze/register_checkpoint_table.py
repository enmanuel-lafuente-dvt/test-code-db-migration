# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Registro de Valores en la Tabla Checkpoint
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook registra el último valor presente en la tabla de destino, con el fin de utilizarlo como punto de referencia para implementar cargas incrementales o por bloques. Los valores que se insertan en la tabla *checkpoint* provienen directamente de la tabla de destino.
# MAGIC
# MAGIC Este notebook no define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formatos de archivos, etc.) mediante parámetros de entrada, los cuales pueden ser proporcionados por un notebook principal encargado de centralizar la configuración del proceso.
# MAGIC
# MAGIC - Esta estructura permite reutilizar el notebook en múltiples procesos de ingesta, simplemente modificando los parámetros, sin necesidad de alterar la lógica interna del mismo.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

# COMMAND ----------

# MAGIC %run ../constants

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
    LOG_PATH = f"{ROOT_PATH_LOGS}/bronze/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    SRC_CATALOG=f"{CATALOG_PREFIX}"+dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA=dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE=dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    DST_CATALOG= f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA=dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE=dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
     
    MODE = dbutils.widgets.get("MODE")

    SCHEMA_CHECKPOINT= "config"
    CHECKPOINT_TABLE = "load_checkpoint"

    PRIMARY_KEY=dbutils.widgets.get("PRIMARY_KEY")
    BLOCK_FIELD=dbutils.widgets.get("BLOCK_FIELD")
    print(f"PRIMARY KEY: {PRIMARY_KEY}")
    print(f"BLOCK_FIELD: {BLOCK_FIELD}")
except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update last Checkpoint 

# COMMAND ----------

try:
    #Actualización Tabla Checkpoint    
    log.info(f"START UPDATE CHECKPOINT FOR: {DST_FULL_TABLE_NAME}")
    # Leer la tabla directamente desde Unity Catalog
    log.info(f"SELECT LAST VALUES: ")
    df_table = spark.table(DST_FULL_TABLE_NAME)
    # Obtener valores máximos
    agg_df = df_table.agg(
        max(BLOCK_FIELD).alias("max_modifiedon"),
        max(PRIMARY_KEY).alias("max_id")
    )
    row = agg_df.first()
    last_modifiedon = row["max_modifiedon"]
    last_id = row["max_id"]  
    log.info(f"MAX MODIFIEDON: {last_modifiedon} | MAX ID: {last_id}")
    log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
    functions_delta.register_checkpoint(spark=spark,catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT, table_name_control= CHECKPOINT_TABLE,
                                        source_name= SRC_FULL_TABLE_NAME,
                                        schema_name= DST_SCHEMA,
                                        table_name= DST_TABLE,
                                        last_id= last_id,
                                        last_data_date= last_modifiedon,
                                        column_name_data_date= BLOCK_FIELD,
                                        load_type= MODE,
                                        type_key =f"Por columna {BLOCK_FIELD}")
    log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
except Exception as ex:
    log.error(f"ERROR REGISTERING CHECKPOINT LAST VALUES FOR TABLE: {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex 

# COMMAND ----------

log.close()
