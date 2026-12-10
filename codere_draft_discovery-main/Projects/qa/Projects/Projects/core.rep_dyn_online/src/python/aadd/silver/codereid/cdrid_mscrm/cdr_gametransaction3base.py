# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
import time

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
SRC_TABLE= "cdr_gametransaction3base"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de destino
DST_SCHEMA="codereid_cdrid_mscrm" # Esquema de destino
DST_TABLE = "cdr_gametransactionbase"  # Esta tabla va a tener la tabla de destino fija
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["cdr_gametransactionId"]
#LST_KEY =["cdr_gametransaction3Id"]
# primary key tabla destino para max id en tabla config
#PRIMARY_KEY = "cdr_gametransaction3Id"

# Columna usada para la carga incremental
#INCREMENTAL_FIELD = "ModifiedOn"

#Gestion carga en bloques
# Columna usada para la carga en bloques 
BLOCK_FIELD = "CreatedOn"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/cdrid_mscrm/{notebook_name}/"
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

try:
    #date_ini_str = dbutils.widgets.get("DATE_INI")
    #date_fin_str = dbutils.widgets.get("DATE_FIN")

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
        log.info(f"PROCESS DATA {DST_TABLE} FROM {date_ini} TO {date_fin}")
    elif not date_ini_str and not date_fin_str or date_ini_str == 'null' and date_fin_str == 'null':
        log.info(f"PROCESS DATA {DST_TABLE} WITHOUT SPECIFIC DATES")
    else:
        raise ValueError("ERROR IN DATE VALUES")
except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #**Execute Main Notebook**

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
    df_source = df_source.withColumn('process_date', current_timestamp()).withColumn('origin_table', lit('cdr_gametransaction3base')).withColumnRenamed("cdr_gametransaction3Id", "cdr_gametransactionId").withColumnRenamed("cdr_transactionref", "cdr_TransactionRef")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"ERROR FOR CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Write data by Blocks

# COMMAND ----------

max_retries = 5
retry_delay = 120  

for attempt in range(max_retries):
    try: 
        log.info(f"START READ DATA BY BLOCK")
        df_source = (
            spark.read.table(SRC_FULL_TABLE_NAME)
            .filter((col(BLOCK_FIELD) >= date_ini) & (col(BLOCK_FIELD) < date_fin))
            .withColumn("process_date", current_timestamp())
            .withColumn("origin_table", lit('cdr_gametransaction3base'))
            .withColumnRenamed("cdr_gametransaction3Id", "cdr_gametransactionId")
            .withColumnRenamed("cdr_transactionref", "cdr_TransactionRef")
        ) 
        log.info(f"FINISH READ DATA")
        
        log.info(f"START WRITE VALUES IN : {DST_FULL_TABLE_NAME}")
        functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_source)
        #functions_delta.insert_data_uc_schema_evolution_replace(spark, DST_FULL_TABLE_NAME, df_source, BLOCK_FIELD, f"'{DATE_INI}'",  f"'{DATE_FIN}'")
        #functions_delta.merge_data_uc_schema_evolution_by_key(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info(f"FINISH WRITE VALUES")
        break 
    except Exception as ex:
        log.error(f"ERROR WRITING BLOCK IN TABLE: {DST_FULL_TABLE_NAME} --> {ex}")    
        if attempt < max_retries - 1:
            log.info(f"Retrying operation in {retry_delay} seconds...")
            time.sleep(retry_delay)
        else:
            raise ex

# COMMAND ----------

log.close()
