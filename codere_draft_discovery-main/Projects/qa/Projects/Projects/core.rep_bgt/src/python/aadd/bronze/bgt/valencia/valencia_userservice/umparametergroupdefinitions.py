# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta, functions_sql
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

#SIEMPRE CARGA FULL PARA ESTA TABLA
CONNECTION_STRING_KEY = "sql-connectionString-bgt-valencia-UserService"
CONNECTION_STRING= dbutils.secrets.get(scope="dbx-core-sc", key=CONNECTION_STRING_KEY)

# Fuente de los datos 
SRC_SCHEMA="dbo" # Esquema de origen
SRC_TABLE= "umparametergroupdefinitions"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_SCHEMA}.{SRC_TABLE}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}bronze_bgt_valencia"  # Catálogo de destino
DST_SCHEMA="valencia_userservice" # Esquema de destino
DST_TABLE = "umparametergroupdefinitions"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
#SCHEMA_CHECKPOINT= "config"
#TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["pgd_ParameterGroupDefinitionsId"]

# table primary key
#PRIMARY_KEY="pgd_ParameterGroupDefinitionsId"



# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/bronze/aadd/codere/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM {SRC_FULL_TABLE_NAME}")

    QUERY_FULL = f"""
    select t.*
    FROM {SRC_FULL_TABLE_NAME} t with(nolock)
    """

    df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, QUERY_FULL)
    log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE FULL") 
    df_source = df_source.withColumn('process_date', current_timestamp())
    log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ FILES {SRC_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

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
# MAGIC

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

except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
