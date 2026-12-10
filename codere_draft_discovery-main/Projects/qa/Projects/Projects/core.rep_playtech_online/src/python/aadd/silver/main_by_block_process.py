# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Ingesta Estándar Por Bloques - Capa silver
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook implementa la lógica compartida que se utiliza en todos los procesos de ingesta estándar hacia la capa *silver* del data lake pero con el agregado de generar una carga utilizando una funcion "append" a la tabla, esto con el objetivo de ser utilizado en las tablas que contienen una gran volumetria de datos y que su proceso de carga se hara mediante bloques.
# MAGIC
# MAGIC No define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formato de archivos, etc.) desde un notebook principal (también llamado "padre"), que centraliza toda la configuración del proceso.
# MAGIC
# MAGIC - Esto permite reutilizar este notebook en múltiples procesos de ingesta, simplemente cambiando los parámetros definidos en el notebook padre, sin necesidad de modificar la lógica interna de este notebook.

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
from utils.functions_api import clean_column_name
import json
import time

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
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    log.info(f"GET Widgets")
    
    MODE = dbutils.widgets.get("MODE")
    try:
        LOAD_PROFILE = dbutils.widgets.get("LOAD_PROFILE")
    except Exception:
        LOAD_PROFILE = "incremental"
    log.info(f"LOAD_PROFILE: {LOAD_PROFILE}")
    
    #Source
    SRC_CATALOG = dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA = dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE = dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME = dbutils.widgets.get("SRC_FULL_TABLE_NAME")

    #Destino
    DST_CATALOG = dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME = dbutils.widgets.get("DST_FULL_TABLE_NAME")


    SCHEMA_CHECKPOINT= dbutils.widgets.get("SCHEMA_CHECKPOINT")
    TABLE_NAME_CHECKPOINT = dbutils.widgets.get("TABLE_NAME_CHECKPOINT")

    LST_KEY = json.loads(dbutils.widgets.get("LST_KEY"))
    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    BLOCK_FIELD = dbutils.widgets.get("BLOCK_FIELD")

    #Si es solo carga de datos especifico desde la fecha Ini y fecha Fin
    DATE_INI= dbutils.widgets.get("DATE_INI")
    DATE_FIN= dbutils.widgets.get("DATE_FIN")
except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS --> {ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"ERROR IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME} limit 1")

    # Limpiamos los nombres de las columnas ya que nos encontramos parametros del estilo "$"
    log.info("Cleaning column names...")
    for col_name in df_source.columns:
        clean_name = clean_column_name(col_name)
        if clean_name != col_name:
            df_source = df_source.withColumnRenamed(col_name, clean_name)
            log.info(f"Renamed column: '{col_name}' -> '{clean_name}'")

    if LOAD_PROFILE == "historical":
        df_schema = playtech_prepare_historical_df(df_source)
    else:
        df_schema = playtech_prepare_incremental_df(df_source)
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_schema, CDF=True)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"ERROR FOR CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Write data by Blocks 

# COMMAND ----------

max_retries = 3
retry_delay = 60  

for attempt in range(max_retries):
    try: 
        log.info(f"START READ DATA BY BLOCK")
        df_source = (
            spark.read.table(SRC_FULL_TABLE_NAME)
            .filter((col(BLOCK_FIELD) >= DATE_INI) & (col(BLOCK_FIELD) < DATE_FIN))
        ) 
        
        for col_name in df_source.columns:
            clean_name = clean_column_name(col_name)
            if clean_name != col_name:
                df_source = df_source.withColumnRenamed(col_name, clean_name)
                log.info(f"Renamed column: '{col_name}' -> '{clean_name}'")

        log.info(f"FINISH READ DATA")
        
        log.info(f"START WRITE VALUES IN : {DST_FULL_TABLE_NAME}")  
        if LOAD_PROFILE == "historical":
            playtech_replace_data_uc_historical(spark, DST_FULL_TABLE_NAME, df_source, BLOCK_FIELD, f"'{DATE_INI}'",  f"'{DATE_FIN}'")
        else:
            playtech_replace_data_uc_incremental(spark, DST_FULL_TABLE_NAME, df_source, BLOCK_FIELD, f"'{DATE_INI}'",  f"'{DATE_FIN}'")
        log.info(f"FINISH WRITE VALUES")    
        break 
    except Exception as ex:
        log.error(f"ERROR WRITING BLOCK IN TABLE: {DST_FULL_TABLE_NAME} -->{ex}") 
        print(ex)   
        if attempt < max_retries - 1:
            log.info(f"Retrying operation in {retry_delay} seconds")
            time.sleep(retry_delay)
        else:
            raise ex

# COMMAND ----------

log.close()