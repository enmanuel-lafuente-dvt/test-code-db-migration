# Databricks notebook source
# MAGIC %md
# MAGIC # Carga batch con paralelismo vía ThreadPoolExecutor — facttradereportdata
# MAGIC
# MAGIC **Compatible 100% con el WF existente** — mismos widgets (`DATEFROM`, `DATETO`, `ETL_LASTCHANGE`),
# MAGIC misma lógica de checkpoints y logs.
# MAGIC
# MAGIC **Paralelismo:** en modo FULL con rango > `BATCH_DAYS` se usa `ThreadPoolExecutor` (funciona en
# MAGIC shared clusters, sin depender de `sparkContext`). En INCREMENTAL o FULL pequeño se usa lectura
# MAGIC directa tradicional.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql import *
from utils.logs import Log
from utils import functions_util, functions_delta, functions_sql
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import traceback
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
DST_TABLE = "facttradereportdata"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Config Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY = ["trd_tradereportdataid"]

# Configuración de batches para modo FULL
BATCH_DAYS = 10       # Tamaño de cada batch en días
MAX_WORKERS = 4        # Número de hilos paralelos (ThreadPoolExecutor)
MAX_RETRIES = 3        # Reintentos por batch

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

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
    log.error(f"ERROR IN CREATE TABLE CHECK POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

dbutils.widgets.text("DATEFROM", "")
dbutils.widgets.text("DATETO", "")
dbutils.widgets.text("ETL_LASTCHANGE", "")

# COMMAND ----------

DATEFROM = dbutils.widgets.get("DATEFROM")
DATETO = dbutils.widgets.get("DATETO")
ETL_LASTCHANGE = dbutils.widgets.get("ETL_LASTCHANGE")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y rangos de fechas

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
        PREPARE_QUERY = (
            f"\nEXEC {SP} \n"
            f"@DATABASENAME=N'{DATABASE}', \n"
            f"@TABLENAME=N'{DST_TABLE.upper()}', \n"
            f"@DATEFROM=N'{DATEFROM}', "
            f"@DATETO=N'{DATETO}'"
        )
    else:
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
# MAGIC ### Functions

# COMMAND ----------

def readSQLQuery(spark: SparkSession, url: str, query: str, prepare_query: str = ""):
    retries = 0
    while retries < 3:
        try:
            dataframe = spark.read \
                .format("jdbc") \
                .option("url", url) \
                .option("prepareQuery", prepare_query) \
                .option("query", query) \
                .option("numPartitions", 1) \
                .load()
            return dataframe
        except Exception as e:
            print("Error connecting to Database: Retry {}".format(retries + 1))
            print(e)
            retries += 1
            time.sleep(10)
    raise ValueError("Could not connect to Database")


def readSQLQueryWithRetries(url, prepare_query, query, max_retries):
    """
    Variante con max_retries configurable, usada por los batches paralelos.
    A diferencia de readSQLQuery, no usa el spark del notebook sino que
    obtiene su propia sesión (necesario en contexto de hilos).
    """
    for retry in range(max_retries):
        try:
            df = spark.read \
                .format("jdbc") \
                .option("url", url) \
                .option("prepareQuery", prepare_query) \
                .option("query", query) \
                .option("numPartitions", 1) \
                .option("fetchsize", "10000") \
                .option("queryTimeout", "3600") \
                .load()
            return df
        except Exception as e:
            if retry < max_retries - 1:
                print(f"  [Retry {retry + 1}/{max_retries}] Error: {e}")
                time.sleep(10)
            else:
                raise


def normalize_column_names(df):
    """Renombra todas las columnas a lowercase, excepto 'process_date'."""
    for col_name in df.columns:
        if col_name != 'process_date':
            df = df.withColumnRenamed(col_name, col_name.lower())
    return df


def generate_batches(datefrom_str, dateto_str, batch_days):
    """Divide el rango [datefrom, dateto] en chunks de batch_days días."""
    fmt = "%Y-%m-%d %H:%M:%S"
    start = datetime.strptime(datefrom_str, fmt)
    end = datetime.strptime(dateto_str, fmt)

    batches = []
    current = start
    while current < end:
        batch_end = min(current + timedelta(days=batch_days) - timedelta(seconds=1), end)
        batches.append((
            current.strftime(fmt),
            batch_end.strftime(fmt)
        ))
        current = batch_end + timedelta(seconds=1)

    return batches


def process_batch(batch_idx, batch_from, batch_to):
    """
    Procesa un batch individual (lectura JDBC + escritura Delta).
    Se ejecuta en un hilo del ThreadPoolExecutor.
    """
    batch_label = f"Batch {batch_idx + 1:03d}"
    t_start = time.time()

    try:
        log.info(f"[{batch_label}] START: {batch_from} -> {batch_to}")

        prepare_query = (
            f"\nEXEC {SP} \n"
            f"@DATABASENAME=N'{DATABASE}', \n"
            f"@TABLENAME=N'{DST_TABLE.upper()}', \n"
            f"@DATEFROM=N'{batch_from}', "
            f"@DATETO=N'{batch_to}'"
        )
        query = "SELECT * FROM #ResultSet"

        df = readSQLQueryWithRetries(CONNECTION_STRING, prepare_query, query, MAX_RETRIES)
        df = df.withColumn('process_date', current_timestamp())
        new_cols = [c.lower() if c != 'process_date' else c for c in df.columns]
        df = df.toDF(*new_cols)

        functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df)

        elapsed = time.time() - t_start
        log.info(f"[{batch_label}] DONE en {elapsed:.1f}s")
        return (batch_idx, batch_from, batch_to, elapsed, "OK")

    except Exception as e:
        elapsed = time.time() - t_start
        err_msg = str(e)
        log.error(f"[{batch_label}] ERROR tras {elapsed:.1f}s: {err_msg}")
        traceback.print_exc()
        return (batch_idx, batch_from, batch_to, elapsed, f"ERROR: {err_msg}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### ============================================================
# MAGIC ### BLOQUE DE CARGA: selección automática de ruta
# MAGIC ### ============================================================
# MAGIC
# MAGIC - **Ruta directa**: INCREMENTAL o FULL con rango ≤ `BATCH_DAYS` (1 solo batch).
# MAGIC   Lectura JDBC tradicional, sin paralelismo.
# MAGIC - **Ruta paralela**: FULL con rango > `BATCH_DAYS` (múltiples batches).
# MAGIC   `ThreadPoolExecutor` con `MAX_WORKERS` hilos. Funciona en shared clusters.

# COMMAND ----------

if mode_label == "FULL":
    batches = generate_batches(DATEFROM, DATETO, BATCH_DAYS)
    log.info(f"FULL mode: {len(batches)} batches generados ({BATCH_DAYS} días c/u)")

    if len(batches) > 1:
        # ==============================================================
        # RUTA PARALELA: ThreadPoolExecutor (múltiples batches)
        # ==============================================================
        log.info(f"Rango grande ({len(batches)} batches) → ruta paralela (ThreadPoolExecutor, {MAX_WORKERS} workers)")

        # Crear tabla destino si no existe (probe de 1 día)
        try:
            log.info(f"Verificando tabla destino: {DST_FULL_TABLE_NAME}")
            if not spark.catalog.tableExists(DST_FULL_TABLE_NAME):
                log.info("Tabla no existe. Creando con probe de 1 día...")
                probe_from = (datetime.strptime(DATETO, "%Y-%m-%d %H:%M:%S") - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
                probe_query = (
                    f"\nEXEC {SP} \n"
                    f"@DATABASENAME=N'{DATABASE}', \n"
                    f"@TABLENAME=N'{DST_TABLE.upper()}', \n"
                    f"@DATEFROM=N'{probe_from}', "
                    f"@DATETO=N'{DATETO}'"
                )
                df_probe = readSQLQueryWithRetries(CONNECTION_STRING, probe_query, "SELECT * FROM #ResultSet", MAX_RETRIES)
                df_probe = df_probe.withColumn('process_date', current_timestamp())
                new_cols = [c.lower() if c != 'process_date' else c for c in df_probe.columns]
                df_probe = df_probe.toDF(*new_cols)
                df_probe = df_probe.limit(1)
                functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_probe)
                log.info(f"Tabla creada: {DST_FULL_TABLE_NAME}")
            else:
                log.info(f"Tabla ya existe: {DST_FULL_TABLE_NAME}")
        except Exception as ex:
            log.error(f"Error creando tabla destino: {ex}")
            raise

        # Ejecutar batches en paralelo
        log.info("=== INICIO CARGA FULL PARALELA (ThreadPoolExecutor) ===")
        log.info(f"Batches: {len(batches)} | Workers: {MAX_WORKERS} | Destino: {DST_FULL_TABLE_NAME}")

        t_global_start = time.time()
        results = []

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(process_batch, i, b_from, b_to): i
                for i, (b_from, b_to) in enumerate(batches)
            }
            for future in as_completed(futures):
                result = future.result()
                results.append(result)

        t_global_elapsed = time.time() - t_global_start

        # Resumen de resultados
        results.sort(key=lambda r: r[0])

        total_ok = 0
        total_error = 0

        log.info(f"{'Batch':>6} | {'Desde':<21} | {'Hasta':<21} | {'Tiempo':>8} | {'Estado'}")
        for batch_idx, b_from, b_to, elapsed, status in results:
            if status == "OK":
                total_ok += 1
            else:
                total_error += 1
                log.error(f"  Batch {batch_idx + 1}: {b_from} -> {b_to} | {status}")

        log.info(f"Tiempo total FULL: {t_global_elapsed:.1f}s ({t_global_elapsed / 60:.1f} min)")
        log.info(f"Batches OK: {total_ok} | ERROR: {total_error}")

        if total_error > 0:
            log.error(f"=== {total_error} BATCHES CON ERROR (reintento manual requerido) ===")

    else:
        # ==============================================================
        # RUTA DIRECTA: FULL con rango pequeño (1 solo batch)
        # ==============================================================
        log.info("Rango pequeño (1 solo batch) → ruta directa")

        try:
            log.info(f"START READ DATA FROM SP: {SP} | MODE: {mode_label}")
            df_source = readSQLQuery(spark, CONNECTION_STRING, QUERY, PREPARE_QUERY)
            df_source = df_source.withColumn('process_date', current_timestamp())
            log.info(f"FINISH READ DATA FROM SP: {SP}")
        except Exception as ex:
            log.error(f"READ DATA FROM SP {SP} -->{ex}")
            raise ex

        try:
            log.info(f"START APPLYING SCHEMA FOR {DST_TABLE}")
            df_source = normalize_column_names(df_source)
            log.info(f"SCHEMA APPLIED FOR {DST_TABLE}")
        except Exception as ex:
            log.error(f"ERROR APPLYING SCHEMA FOR {DST_TABLE} --> {ex}")
            raise ex

        try:
            log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
            functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
            log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
        except Exception as ex:
            log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
            raise ex

        try:
            log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
            functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_source)
            log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        except Exception as ex:
            log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
            raise ex

else:
    # ==================================================================
    # RUTA DIRECTA: INCREMENTAL (lectura tradicional, sin batchear)
    # ==================================================================
    log.info("Modo INCREMENTAL → ruta directa")

    try:
        log.info(f"START READ DATA FROM SP: {SP} | MODE: {mode_label}")
        df_source = readSQLQuery(spark, CONNECTION_STRING, QUERY, PREPARE_QUERY)
        df_source = df_source.withColumn('process_date', current_timestamp())
        log.info(f"FINISH READ DATA FROM SP: {SP}")
    except Exception as ex:
        log.error(f"READ DATA FROM SP {SP} -->{ex}")
        raise ex

    try:
        log.info(f"START APPLYING SCHEMA FOR {DST_TABLE}")
        df_source = normalize_column_names(df_source)
        log.info(f"SCHEMA APPLIED FOR {DST_TABLE}")
    except Exception as ex:
        log.error(f"ERROR APPLYING SCHEMA FOR {DST_TABLE} --> {ex}")
        raise ex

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
        functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_source)
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    except Exception as ex:
        log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
        raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update checkpoint

# COMMAND ----------

try:
    log.info(f"START UPDATE CHECKPOINT FOR: {DST_FULL_TABLE_NAME}")
    dst_last_id = None
    dst_last_date = None

    if mode_label == "INCREMENTAL":
        dst_df_table = spark.table(DST_FULL_TABLE_NAME)
        dst_agg_df = dst_df_table.agg(
            col_max("trd_tradereportdataid").alias("max_id"),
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
                col_max("trd_tradereportdataid").alias("max_id")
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
