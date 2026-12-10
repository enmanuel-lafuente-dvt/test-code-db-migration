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

# MAGIC %run  ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}lhf_codereid_cdrid_mscrm"  # Catálogo de origen en Unity Catalog (posiblemente en entorno LHF)
SRC_SCHEMA="dbo" # Esquema de origen
SRC_TABLE= "stringmapbase" # Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de destino
DST_SCHEMA="codereid_cdrid_mscrm" # Esquema de destino
DST_TABLE = "stringmapbase"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY = ["AttributeValue","StringMapId"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY= "StringMapId"

# esta tabla se va a cargar siempre en modalidad full 
MODE = "Full"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/cdrid_mscrm/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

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
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE FULL")
    
    df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME}") 

    df_source = df_source.withColumn('process_date', current_timestamp())
    log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR IN READ FILES {SRC_FULL_TABLE_NAME} --> {ex}")    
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
    
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")  
    #Insert data
    functions_delta.insert_data_uc_schema_evolution_by_key(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")      
    #Actualización Tabla Checkpint 
    log.info(f"SELECT LAST VALUES: {DST_FULL_TABLE_NAME}")
    # Leer la tabla directamente desde Unity Catalog
    df_table = spark.table(DST_FULL_TABLE_NAME)
    # Obtener valores máximos
    agg_df = df_table.agg(         
        lit("1900-01-01").alias("max_modifiedon"),
        max(PRIMARY_KEY).alias("max_id")
    )
    row = agg_df.first()
    last_modifiedon = row["max_modifiedon"]
    last_id = row["max_id"]  
    log.info(f"MAX MODIFIEDON: {last_modifiedon} | MAX ID: {last_id}")
    log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
    functions_delta.register_checkpoint(spark=spark,
                                        catalog= DST_CATALOG, 
                                        schema=SCHEMA_CHECKPOINT, 
                                        table_name_control= TABLE_NAME_CHECKPOINT,
                                        source_name= SRC_FULL_TABLE_NAME,
                                        schema_name= DST_SCHEMA,
                                        table_name= DST_TABLE,
                                        last_id= last_id,
                                        last_data_date= last_modifiedon,
                                        column_name_data_date= MODE,
                                        load_type= MODE,
                                        type_key= MODE)
    log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")     
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
