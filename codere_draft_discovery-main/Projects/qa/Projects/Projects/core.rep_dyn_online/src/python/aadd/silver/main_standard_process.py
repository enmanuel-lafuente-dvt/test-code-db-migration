# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Ingesta Estándar - Capa silver
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook implementa la lógica compartida que se utiliza en todos los procesos de ingesta estándar hacia la capa *silver* del data lake.
# MAGIC
# MAGIC No define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formato de archivos, etc.) desde un notebook principal (también llamado "padre"), que centraliza toda la configuración del proceso.
# MAGIC
# MAGIC - Esto permite reutilizar este notebook en múltiples procesos de ingesta, simplemente cambiando los parámetros definidos en el notebook padre, sin necesidad de modificar la lógica interna de este notebook.

# COMMAND ----------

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

# MAGIC %run  ../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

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
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    log.info(f"GET Widgets")
    #Toma parametro para carga incremental o full
    #dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
    MODE = dbutils.widgets.get("MODE")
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

    SCHEMA_CHECKPOINT = dbutils.widgets.get("SCHEMA_CHECKPOINT")
    TABLE_NAME_CHECKPOINT = dbutils.widgets.get("TABLE_NAME_CHECKPOINT")

    LST_KEY = json.loads(dbutils.widgets.get("LST_KEY"))
    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    
    #Si es solo carga de datos especifico desde la fecha Ini y fecha Fin
    DATE_INI= dbutils.widgets.get("DATE_INI")
    DATE_FIN= dbutils.widgets.get("DATE_FIN")

    log.info(f"FIN GET Widgets")   
except Exception as ex:
    log.error(f"IN GET Widgets -->{ex}")     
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
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get last value Checkpoint

# COMMAND ----------

try:
    if MODE=='Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}")
        last_modifiedon_value = (
        spark.sql(f"SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} where table_name = '{DST_TABLE}' and schema_name = '{DST_SCHEMA}' ")
        .first()
        .last_data_date) 
        log.info(f"LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}: {last_modifiedon_value} ")
except Exception as ex:
    log.error(f"GET LAST VALUE CHECKPOINT {DST_CATALOG}.{DST_SCHEMA}.{TABLE_NAME_CHECKPOINT} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM {SRC_FULL_TABLE_NAME}")
    if MODE == "Incremental":                
        df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME} where {INCREMENTAL_FIELD} > '{last_modifiedon_value}'")
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE INCREMENTAL LAST VALUE CHECKPOINT:{last_modifiedon_value} REG.TABLE: {TABLE_NAME_CHECKPOINT}")
    elif MODE=='ByDate':
        df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME} where {INCREMENTAL_FIELD} BETWEEN '{DATE_INI}' and '{DATE_FIN}'")
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} DATE_INI: {DATE_INI} DATE_FIN: {DATE_FIN} MODE BY DATE")
    elif MODE == "Full":
        table_has_values = spark.sql(f"SHOW TABLES IN {DST_CATALOG}.{DST_SCHEMA} LIKE '{DST_TABLE}'").count()
        if table_has_values == 1:
            spark.sql(f"TRUNCATE TABLE {DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}")
            log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN TRUNCATED")
        df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME}") 
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE FULL")
    df_source = df_source.withColumn('process_date', current_timestamp())
    log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ FILES {SRC_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data 

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write Destination Table

# COMMAND ----------

try:
    df_raw_nr = df_source.count()
    log.info(f"NUMBER OF RAWS IN DATAFRAME: {df_raw_nr}")
    if df_raw_nr == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    elif  df_raw_nr > 0:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")  
        #Insert data
        functions_delta.merge_data_uc_schema_evolution_by_key(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")   

        if MODE != 'ByDate':    
            #Actualización Tabla Checkpint    
            log.info(f"SELECT LAST VALUES: {DST_FULL_TABLE_NAME}")
            # Leer la tabla directamente desde Unity Catalog
            df_table = spark.table(DST_FULL_TABLE_NAME)
            # Obtener valores máximos
            agg_df = df_table.agg(
                max(INCREMENTAL_FIELD).alias("max_modifiedon"),
                max(PRIMARY_KEY).alias("max_id")
            )
            row = agg_df.first()
            last_modifiedon = row["max_modifiedon"]
            last_id = row["max_id"]  
            log.info(f"MAX MODIFIEDON: {last_modifiedon} | MAX ID: {last_id}")
            log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
            functions_delta.register_checkpoint(spark=spark,catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT, table_name_control= TABLE_NAME_CHECKPOINT,
                                                source_name= SRC_FULL_TABLE_NAME,
                                                schema_name= DST_SCHEMA,
                                                table_name= DST_TABLE,
                                                last_id= last_id,
                                                last_data_date= last_modifiedon,
                                                column_name_data_date= INCREMENTAL_FIELD,
                                                load_type= MODE,
                                                type_key =f"Por columna {INCREMENTAL_FIELD}")
            log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")     
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
