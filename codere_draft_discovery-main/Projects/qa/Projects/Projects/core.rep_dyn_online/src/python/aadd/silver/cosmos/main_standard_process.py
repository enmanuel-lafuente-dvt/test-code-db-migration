# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Ingesta Estándar - Capa Raw
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook implementa la lógica compartida que se utiliza en todos los procesos de ingesta estándar hacia la capa *raw* del data lake.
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
from utils.functions_api import clean_column_name
from jdbc_config import get_synapse_jdbc_options
import json
from datetime import datetime, date, timedelta, time

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../constants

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
    LOG_PATH = f"{ROOT_PATH_LOGS}/raw/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    # Toma parametro para carga incremental o bydate
    MODE = dbutils.widgets.get("MODE")
    log.info(f"MODE: {MODE}")
    
    # Source
    SRC_CATALOG = dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA = dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE = dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME = dbutils.widgets.get("SRC_FULL_TABLE_NAME")
    SRC_FUNCTION = dbutils.widgets.get("SRC_FUNCTION")
    if not SRC_FUNCTION:
        SRC_FUNCTION = SRC_TABLE
    REGION = dbutils.widgets.get("REGION")
    CUTTIME = dbutils.widgets.get("CUTTIME")

    # Destino
    DST_CATALOG = dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME = dbutils.widgets.get("DST_FULL_TABLE_NAME")

    SCHEMA_CHECKPOINT = dbutils.widgets.get("SCHEMA_CHECKPOINT")
    TABLE_NAME_CHECKPOINT = dbutils.widgets.get("TABLE_NAME_CHECKPOINT")

    raw_lst_key = dbutils.widgets.get("LST_KEY")
    try:
        LST_KEY = json.loads(raw_lst_key) if raw_lst_key else []
        if not isinstance(LST_KEY, list):
            LST_KEY = []
    except Exception:
        LST_KEY = []
    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    
    # Si es solo carga de datos especifico desde la fecha Ini y fecha Fin
    DATE_INI = dbutils.widgets.get("DATE_INI")
    log.info(f"DATE_INI: {DATE_INI}")
    DATE_FIN = dbutils.widgets.get("DATE_FIN")
    log.info(f"DATE_FIN: {DATE_FIN}")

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
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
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
        spark.sql(
            f"SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date "
            f"FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} "
            f"WHERE table_name = '{DST_TABLE}' and schema_name = '{DST_SCHEMA}' "
        )
        .first()
        .last_data_date
    )
    log.info(f"LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}: {last_modifiedon_value} ")
except Exception as ex:
    log.error(f"GET LAST VALUE CHECKPOINT {DST_CATALOG}.{DST_SCHEMA}.{TABLE_NAME_CHECKPOINT} -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

def _parse_date(value):
    if value in (None, "", "null", "Null", "NULL"):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return datetime.strptime(str(value), "%Y-%m-%d").date()

def _parse_cuttime(value):
    if value in (None, "", "null", "Null", "NULL"):
        return None
    if isinstance(value, datetime):
        return value
    return datetime.strptime(str(value), "%Y-%m-%d %H:%M:%S")

def _format_cuttime(value):
    return value.strftime("%Y-%m-%d %H:%M:%S")

try:
    log.info(f"START READ DATA FROM {SRC_FULL_TABLE_NAME}")
    JDBC_OPTIONS = get_synapse_jdbc_options(dbutils)

    if not REGION:
        raise ValueError("REGION must be provided for balances_by_region function")
    if not SRC_FUNCTION:
        raise ValueError("SRC_FUNCTION must be provided for function-based ingestion")

    cuttime_list = []
    if MODE == "Incremental":
        log.info(f"MODE: {MODE}")
        cuttime_value = _parse_cuttime(CUTTIME)
        if cuttime_value is None:
            cuttime_value = datetime.utcnow()
        cuttime_list = [cuttime_value]
        log.info(f"INCREMENTAL CUTTIME: {_format_cuttime(cuttime_value)} | LAST CHECKPOINT: {last_modifiedon_value}")
    elif MODE == "ByDate":
        log.info(f"MODE: {MODE}")
        date_ini = _parse_date(DATE_INI)
        date_fin = _parse_date(DATE_FIN)
        if not date_ini or not date_fin:
            raise ValueError("DATE_INI AND DATE_FIN MUST BE PROVIDED FOR MODE 'ByDate'")
        if date_ini > date_fin:
            raise ValueError("DATE_INI cannot be greater than DATE_FIN")
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} DATE_INI: {date_ini} DATE_FIN: {date_fin} MODE ByDate")
        current_date = date_ini
        while current_date <= date_fin:
            cuttime_list.append(datetime.combine(current_date, time(23, 59, 59)))
            current_date += timedelta(days=1)
    elif MODE == "Full":
        raise ValueError("MODE 'Full' is not supported for balances_by_region")
    else:
        raise ValueError(f"Unsupported MODE: {MODE}")

    df_source = None
    for cuttime_value in cuttime_list:
        cuttime_str = _format_cuttime(cuttime_value)
        base_query = f"SELECT * FROM {SRC_SCHEMA}.{SRC_FUNCTION}('{REGION}', '{cuttime_str}')"
        log.info(f"JDBC QUERY: {base_query}")
        df_source = (
            spark.read.format("jdbc")
            .options(**JDBC_OPTIONS)
            .option("query", base_query)
            .load()
        )

        log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME} CUTTIME {cuttime_str}")

        try:
            log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
            functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
            log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
            log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST")
        except Exception as ex:
            log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
            raise ex

        try:
            log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
            log.info(f"Insert con keys: {LST_KEY}")
            functions_delta.playtech_insert_data_uc_with_audit_append(spark, DST_FULL_TABLE_NAME, df_source)
            log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        except Exception as ex:
            log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
            raise ex

        try:
            log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=SRC_FULL_TABLE_NAME,
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id="",
                last_data_date=cuttime_str,
                column_name_data_date=INCREMENTAL_FIELD or "cuttime",
                load_type=MODE,
                type_key="Por parametro cuttime",
            )
            log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
        except Exception as ex:
            log.error(f"REGISTER CHECKPOINT {DST_FULL_TABLE_NAME} --> {ex}")
            raise ex
except Exception as ex:
    log.error(f"ERROR IN READ FILES {SRC_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

log.close()
