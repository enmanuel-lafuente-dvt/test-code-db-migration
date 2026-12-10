# Databricks notebook source
# MAGIC %md
# MAGIC # Walletgameactionfacts - Special Tables Ingestion
# MAGIC
# MAGIC **Tabla:** walletgameactionfacts  
# MAGIC **PK / Pagination Field:** CODE (numerico, unico, incremental)  
# MAGIC **Incremental Field:** der_update_time  
# MAGIC **Estrategia:** Range-based batch ingestion via main_special_tables

# COMMAND ----------

# MAGIC %md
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

# Origen de los datos (LHF)
SRC_CATALOG = f"{CATALOG_PREFIX}lhf_playtech"
SRC_SCHEMA = "coderemx"
SRC_TABLE = "walletgameactionfacts"
SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos (Raw)
DST_CATALOG = f"{CATALOG_PREFIX}bronze_playtech"
DST_SCHEMA = "coderemex"
DST_TABLE = "walletgameactionfacts"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Primary key (para MAX en checkpoint)
PRIMARY_KEY = "CODE"

# Campo incremental (para last_data_date en checkpoint)
INCREMENTAL_FIELD = "der_update_time"

# Campo de paginacion (para range-based extraction)
PAGINATION_FIELD = "CODE"

# Defaults JDBC / ventanas temporales
DEFAULT_MODE = "Incremental"
DEFAULT_WINDOW_MINUTES = "60"
DEFAULT_NUM_PARTITIONS = "4"
DEFAULT_FETCH_SIZE = "1000"
DEFAULT_SAFETY_LAG_MINUTES = "0"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs Configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/bronze/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

# Modo de ejecucion. Si el job lo pasa, pisa este default.
dbutils.widgets.text("MODE", DEFAULT_MODE, "MODE")
MODE = dbutils.widgets.get("MODE")
log.info(f"MODE = {MODE}")

# Parametros para ByDate / tuning
dbutils.widgets.text("START_VALUE", "", "START_VALUE")
dbutils.widgets.text("END_VALUE", "", "END_VALUE")
dbutils.widgets.text("WINDOW_MINUTES", DEFAULT_WINDOW_MINUTES, "WINDOW_MINUTES")
dbutils.widgets.text("NUM_PARTITIONS", DEFAULT_NUM_PARTITIONS, "NUM_PARTITIONS")
dbutils.widgets.text("FETCH_SIZE", DEFAULT_FETCH_SIZE, "FETCH_SIZE")
dbutils.widgets.text("SAFETY_LAG_MINUTES", DEFAULT_SAFETY_LAG_MINUTES, "SAFETY_LAG_MINUTES")

START_VALUE = dbutils.widgets.get("START_VALUE")
END_VALUE = dbutils.widgets.get("END_VALUE")
WINDOW_MINUTES = dbutils.widgets.get("WINDOW_MINUTES")
NUM_PARTITIONS = dbutils.widgets.get("NUM_PARTITIONS")
FETCH_SIZE = dbutils.widgets.get("FETCH_SIZE")
SAFETY_LAG_MINUTES = dbutils.widgets.get("SAFETY_LAG_MINUTES")

log.info(f"START_VALUE = {START_VALUE}")
log.info(f"END_VALUE = {END_VALUE}")
log.info(f"WINDOW_MINUTES = {WINDOW_MINUTES}")
log.info(f"NUM_PARTITIONS = {NUM_PARTITIONS}")
log.info(f"FETCH_SIZE = {FETCH_SIZE}")
log.info(f"SAFETY_LAG_MINUTES = {SAFETY_LAG_MINUTES}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate ByDate Parameters

# COMMAND ----------

try:
    if MODE == "ByDate":
        if not START_VALUE or not END_VALUE or START_VALUE.strip() == "" or END_VALUE.strip() == "":
            raise ValueError("START_VALUE and END_VALUE must be provided for ByDate mode")
        log.info(f"ByDate validation OK: [{START_VALUE} -> {END_VALUE}]")
except Exception as ex:
    log.error(f"Error validating parameters: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Execute Main Notebook

# COMMAND ----------

try:
    main_notebook = "main_special_tables"
    log.info(f"Starting notebook: {main_notebook}")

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
        "PRIMARY_KEY": PRIMARY_KEY,
        "INCREMENTAL_FIELD": INCREMENTAL_FIELD,
        "PAGINATION_FIELD": PAGINATION_FIELD,
        "START_VALUE": START_VALUE,
        "END_VALUE": END_VALUE,
        "WINDOW_MINUTES": WINDOW_MINUTES,
        "NUM_PARTITIONS": NUM_PARTITIONS,
        "FETCH_SIZE": FETCH_SIZE,
        "SAFETY_LAG_MINUTES": SAFETY_LAG_MINUTES,
        "LOG_FILENAME": LogFileName,
        "LOG_PATH": ROOT_PATH
    })

    log.info(f"Notebook {main_notebook} completed successfully")
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook} --> {ex}")
    log.merge_logs()
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup

# COMMAND ----------

log.close()
log.merge_logs()
