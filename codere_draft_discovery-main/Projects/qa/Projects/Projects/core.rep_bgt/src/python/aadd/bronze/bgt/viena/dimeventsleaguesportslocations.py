# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql import *
from utils.logs import Log
from utils import functions_util, functions_delta, functions_sql
import time
from pyspark.sql.functions import current_timestamp
from pyspark.sql.functions import max as col_max

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

CONNECTION_STRING_KEY = "sql-connectionString-bgt-viena-codere"
CONNECTION_STRING = dbutils.secrets.get(scope="dbx-core-sc", key=CONNECTION_STRING_KEY)

# Stored Procedure
SP = "CODERE.sp_GetCubeData_V7"
DATABASE = "OLAP_P_CONSOLIDATED_CODERE"

# Destino de los datos
DST_CATALOG = f"{CATALOG_PREFIX}bronze_bgt_viena"
DST_SCHEMA = "codere"
DST_TABLE = "dimeventsleaguesportslocations"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Config Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY = ["trd_eventsid"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration
# MAGIC

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/bronze/aadd/codere/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")
except Exception as ex:
    log.error(f"ERROR IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

dbutils.widgets.text("DATEFROM", "")
dbutils.widgets.text("DATETO", "")
dbutils.widgets.text("ETL_LASTCHANGE", "")

DATEFROM = dbutils.widgets.get("DATEFROM")
DATETO = dbutils.widgets.get("DATETO")
ETL_LASTCHANGE = dbutils.widgets.get("ETL_LASTCHANGE")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y rangos de fechas
# MAGIC

# COMMAND ----------

try:
    # --------------------------------------------------
    # NORMALIZACIÓN DE DATEFROM / DATETO (FULL)
    # --------------------------------------------------
    if DATEFROM and DATETO:
        log.info(f"Se encontro DATEFROM: {DATEFROM}, DATETO: {DATETO} agregado de manera manual")

        if not isinstance(DATEFROM, str):
            DATEFROM = DATEFROM.strftime("%Y-%m-%d %H:%M:%S")
        if len(DATEFROM) == 8 and DATEFROM.isdigit():
            DATEFROM = f"{DATEFROM[:4]}-{DATEFROM[4:6]}-{DATEFROM[6:]} 00:00:00"
        elif len(DATEFROM) == 10:
            DATEFROM += " 00:00:00"
        elif len(DATEFROM) != 19:
            raise ValueError("DATEFROM formato inválido")

        if not isinstance(DATETO, str):
            DATETO = DATETO.strftime("%Y-%m-%d %H:%M:%S")
        if len(DATETO) == 8 and DATETO.isdigit():
            DATETO = f"{DATETO[:4]}-{DATETO[4:6]}-{DATETO[6:]} 23:59:59"
        elif len(DATETO) == 10:
            DATETO += " 23:59:59"
        elif len(DATETO) != 19:
            raise ValueError("DATETO formato inválido")

        if datetime.strptime(DATEFROM, "%Y-%m-%d %H:%M:%S") >= datetime.strptime(DATETO, "%Y-%m-%d %H:%M:%S"):
            raise ValueError("DATEFROM debe ser menor que DATETO")

        mode_label = "FULL"
        log.info(f"FULL load desde {DATEFROM} hasta {DATETO}")

    # --------------------------------------------------
    # NORMALIZACIÓN DE ETL_LASTCHANGE MANUAL
    # --------------------------------------------------
    elif ETL_LASTCHANGE:
        log.info(f"Se encontro ETL_LASTCHANGE manual: {ETL_LASTCHANGE}")

        if not isinstance(ETL_LASTCHANGE, str):
            ETL_LASTCHANGE = ETL_LASTCHANGE.strftime("%Y-%m-%d %H:%M:%S")
        if len(ETL_LASTCHANGE) == 8 and ETL_LASTCHANGE.isdigit():
            ETL_LASTCHANGE = f"{ETL_LASTCHANGE[:4]}-{ETL_LASTCHANGE[4:6]}-{ETL_LASTCHANGE[6:]} 00:00:00"
        elif len(ETL_LASTCHANGE) == 10:
            ETL_LASTCHANGE += " 00:00:00"
        elif len(ETL_LASTCHANGE) != 19:
            raise ValueError("ETL_LASTCHANGE formato inválido")

        mode_label = "INCREMENTAL"
        log.info(f"INCREMENTAL load desde ETL_LASTCHANGE = {ETL_LASTCHANGE}")

    # --------------------------------------------------
    # RESOLUCIÓN AUTOMÁTICA DESDE CHECKPOINT
    # --------------------------------------------------
    else:
        log.info("No se pasaron parámetros manuales. Buscando checkpoint...")

        cp_row = spark.sql(f"""
            SELECT
                last_data_date,
                load_type
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}'
              AND table_name = '{DST_TABLE}'
        """).first()

        if cp_row is None:
            ETL_LASTCHANGE = "2026-01-01 00:00:00"
            mode_label = "INCREMENTAL"
            log.info(f"No hay checkpoint. Baseline inicial: {ETL_LASTCHANGE}")
        else:
            raw_date = cp_row.last_data_date
            if isinstance(raw_date, datetime):
                ETL_LASTCHANGE = raw_date.strftime('%Y-%m-%d %H:%M:%S')
            elif isinstance(raw_date, str):
                ETL_LASTCHANGE = raw_date.split('.')[0] if '.' in raw_date else raw_date
            else:
                ETL_LASTCHANGE = str(raw_date).split('.')[0]
            mode_label = "INCREMENTAL"
            log.info(
                f"Checkpoint encontrado. "
                f"Última carga {cp_row.load_type}. "
                f"Continuando INCREMENTAL desde {ETL_LASTCHANGE}"
            )

    # --------------------------------------------------
    # VALIDACIONES FINALES
    # --------------------------------------------------
    if (DATEFROM or DATETO) and ETL_LASTCHANGE:
        raise ValueError("No se permite usar DATEFROM/DATETO junto con ETL_LASTCHANGE")

    if (DATEFROM and not DATETO) or (DATETO and not DATEFROM):
        raise ValueError("DATEFROM y DATETO debe estar ambos completos")

except Exception as e:
    log.error(f"Error resolviendo parámetros de carga: {e}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ### Definition of query

# COMMAND ----------

try:
    if DATEFROM and DATETO:
        # FULL: SP recibe rango de fechas
        PREPARE_QUERY = (
            f"\nEXEC {SP} \n"
            f"@DATABASENAME=N'{DATABASE}', \n"
            f"@TABLENAME=N'{DST_TABLE.upper()}', \n"
            f"@DATEFROM=N'{DATEFROM}', "
            f"@DATETO=N'{DATETO}'"
        )
    else:
        # INCREMENTAL: SP recibe solo ETL_LASTCHANGE
        PREPARE_QUERY = (
            f"\nEXEC {SP} \n"
            f"@DATABASENAME=N'{DATABASE}', \n"
            f"@TABLENAME=N'{DST_TABLE.upper()}', \n"
            f"@ETL_LASTCHANGE=N'{ETL_LASTCHANGE}'"
        )

    QUERY = "SELECT * FROM #ResultSet"

    log.info(f"MODE: {mode_label}")
    log.info(f"PREPARE_QUERY: {PREPARE_QUERY}")
    log.info(f"QUERY: {QUERY}")

except Exception as ex:
    log.error(f"ERROR BUILDING QUERY --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Function to Read Data from SQL Stored Procedure

# COMMAND ----------

def readSQLQuery(spark: SparkSession, url: str, query: str, prepare_query: str = "" ): 
    retries = 0
    while retries < 3:
        try:
            dataframe = spark.read \
                .format("jdbc") \
                .option("url", url) \
                .option("prepareQuery", prepare_query) \
                .option("query", query) \
                .option("numPartitions", 1)\
                .load()  
            return dataframe
        except Exception as e:
            print("Error connecting to Database: Retry {}".format(retries + 1))
            print(e)
            retries += 1
            time.sleep(10)
        raise ValueError("Could not connect to Database")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM SP: {SP} | MODE: {mode_label}")
    df_source = readSQLQuery(spark, CONNECTION_STRING, QUERY, PREPARE_QUERY)
    df_source = df_source.withColumn('process_date', current_timestamp())
    log.info(f"FINISH READ DATA FROM SP: {SP}")
except Exception as ex:
    log.error(f"READ DATA FROM SP {SP} -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Apply Schema

# COMMAND ----------

try:
    log.info(f"START APPLYING SCHEMA FOR {DST_TABLE}")
    # Renombrar columnas a lowercase. Tipos nativos vienen correctos via JDBC.
    for col_name in df_source.columns:
        if col_name != 'process_date':
            df_source = df_source.withColumnRenamed(col_name, col_name.lower())
    log.info(f"SCHEMA APPLIED FOR {DST_TABLE}")
except Exception as ex:
    log.error(f"ERROR APPLYING SCHEMA FOR {DST_TABLE} --> {ex}")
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
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_source)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex 

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update checkpoint

# COMMAND ----------

try:
    log.info(f"START UPDATE CHECKPOINT FOR: {DST_FULL_TABLE_NAME}")
    dst_last_id = None
    dst_last_date = None

    if mode_label == "INCREMENTAL":
        dst_df_table = spark.table(DST_FULL_TABLE_NAME)
        dst_agg_df = dst_df_table.agg(
            col_max("trd_eventsid").alias("max_id"),
            col_max("etl_lastchange").alias("max_date")
        )
        dst_row = dst_agg_df.first()
        dst_last_id = dst_row["max_id"]
        dst_last_date = dst_row["max_date"]
        log.info(f"INCREMENTAL checkpoint -> MAX eventsid: {dst_last_id} | MAX etl_lastchange: {dst_last_date}")

    else:
        cp_exists = spark.sql(f"""
            SELECT 1
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}'
                AND table_name = '{DST_TABLE}'
        """).first()

        if cp_exists is None:
            dst_df_table = spark.table(DST_FULL_TABLE_NAME)
            dst_agg_df = dst_df_table.agg(
                col_max("trd_eventsid").alias("max_id")
            )
            dst_row = dst_agg_df.first()
            dst_last_id = dst_row["max_id"]
            dst_last_date = DATETO
            log.info(f"FULL (primera carga) -> guardando checkpoint: {DATETO}")
            log.info(f"MAX eventsid: {dst_last_id}")
        else:
            log.info(f"Carga FULL completada (DATEFROM: {DATEFROM}, DATETO: {DATETO})")
            log.info("Próxima INCREMENTAL continuará desde último checkpoint guardado")

    if dst_last_id is not None:
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=DST_TABLE,
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id=dst_last_id,
            last_data_date=dst_last_date,
            column_name_data_date="etl_lastchange",
            load_type=mode_label,
            type_key="Por columna etl_lastchange"
        )
        log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
