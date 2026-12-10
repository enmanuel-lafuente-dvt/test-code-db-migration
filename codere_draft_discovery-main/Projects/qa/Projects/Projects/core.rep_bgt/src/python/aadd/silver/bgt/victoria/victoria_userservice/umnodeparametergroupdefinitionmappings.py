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
SRC_SCHEMA="victoria_userservice" # Esquema de origen
SRC_TABLE= "umnodeparametergroupdefinitionmappings"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"  # Catálogo de destino
DST_SCHEMA="victoria_userservice" # Esquema de destino
DST_TABLE = "umnodeparametergroupdefinitionmappings"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["npgdm_NodeParameterGroupDefinitionMappingsId"]

# table primary key
PRIMARY_KEY="npgdm_NodeParameterGroupDefinitionMappingsId"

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
# MAGIC ### Create Table Checkpoint
# MAGIC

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

    raw_incremental_field_value = (
    spark.sql(f"SELECT column_name_data_date AS raw_incremental_field FROM {SRC_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} where table_name = '{DST_TABLE}' and schema_name = '{DST_SCHEMA}' ")
    .first()
    .raw_incremental_field)
    log.info(f"RAW INCREMENTAL FIELD {SRC_FULL_TABLE_NAME}: {raw_incremental_field_value}")
    
    # Convertimos la lista de llaves en una cadena separada por comas
    partition_cols = ", ".join(LST_KEY)

    query = f"""
        WITH latest_version AS (
        SELECT *,
                ROW_NUMBER() OVER (PARTITION BY {partition_cols} ORDER BY {raw_incremental_field_value} DESC) AS rn
        FROM {SRC_FULL_TABLE_NAME} where {INCREMENTAL_FIELD} > '{last_modifiedon_value}'
        )
        SELECT *
        FROM latest_version
        WHERE rn = 1
        """
    df_source = spark.sql(query)
    log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} LAST VALUE CHECKPOINT:{last_modifiedon_value} REG.TABLE: {TABLE_NAME_CHECKPOINT}")
    df_source = df_source.withColumn('process_date', current_timestamp()).drop('rn')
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
        #Insert data CAMBIARE CON LA FUNZIONE MERGE
        functions_delta.merge_data_uc_schema_evolution_by_key(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")  

    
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
                                            load_type= "Last processed records from bronze",
                                            type_key =f"Por columna {INCREMENTAL_FIELD}")
        log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")     
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
