# Databricks notebook source
# MAGIC %md
# MAGIC ### Main Special Tables - JDBC Time Window Ingestion
# MAGIC
# MAGIC **Descripcion:**  
# MAGIC Notebook de ingesta adaptado para tablas especiales muy grandes usando JDBC directo a MySQL.
# MAGIC
# MAGIC **Estrategia:**
# MAGIC - Incremental real por `der_update_time`
# MAGIC - Microbatches por ventanas temporales (`WINDOW_MINUTES`)
# MAGIC - Lectura JDBC directa (sin Lakehouse Federation)
# MAGIC - Paralelizacion opcional por PK usando `partitionColumn`
# MAGIC - Checkpoint por fin de ventana exitosa

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from utils.logs import Log
from utils import functions_util, functions_delta
from utils.functions_api import clean_column_name
import ast
import re
import time
from datetime import UTC, datetime, timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run  ../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs Configuration

# COMMAND ----------

dbutils.widgets.text("LOG_FILENAME", "")
dbutils.widgets.text("LOG_PATH", "")
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/raw/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name} - SPECIAL TABLES JDBC ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Runtime Configuration

# COMMAND ----------

MAX_RETRIES = 3
RETRY_WAIT_SECONDS = 30
DEFAULT_WINDOW_MINUTES = 60
DEFAULT_NUM_PARTITIONS = 8
DEFAULT_FETCH_SIZE = 1000
DEFAULT_SAFETY_LAG_MINUTES = 0
DATETIME_FMT = "%Y-%m-%d %H:%M:%S"


# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    log.info("GET Widgets")

    MODE = dbutils.widgets.get("MODE")

    SRC_CATALOG = dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA = dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE = dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME = dbutils.widgets.get("SRC_FULL_TABLE_NAME") or f"{SRC_SCHEMA}.{SRC_TABLE}"

    DST_CATALOG = dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME = dbutils.widgets.get("DST_FULL_TABLE_NAME")

    SCHEMA_CHECKPOINT = dbutils.widgets.get("SCHEMA_CHECKPOINT")
    TABLE_NAME_CHECKPOINT = dbutils.widgets.get("TABLE_NAME_CHECKPOINT")

    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    PAGINATION_FIELD = dbutils.widgets.get("PAGINATION_FIELD")

    START_VALUE = dbutils.widgets.get("START_VALUE")
    END_VALUE = dbutils.widgets.get("END_VALUE")

    if not JDBC_CONNECTION_STRING:
        raise ValueError("JDBC_CONNECTION_STRING from constants.py is required")

    WINDOW_MINUTES_RAW = dbutils.widgets.get("WINDOW_MINUTES")
    NUM_PARTITIONS_RAW = dbutils.widgets.get("NUM_PARTITIONS")
    FETCH_SIZE_RAW = dbutils.widgets.get("FETCH_SIZE")
    SAFETY_LAG_MINUTES_RAW = dbutils.widgets.get("SAFETY_LAG_MINUTES")

    WINDOW_MINUTES = int(WINDOW_MINUTES_RAW) if WINDOW_MINUTES_RAW else DEFAULT_WINDOW_MINUTES
    NUM_PARTITIONS = int(NUM_PARTITIONS_RAW) if NUM_PARTITIONS_RAW else DEFAULT_NUM_PARTITIONS
    FETCH_SIZE = int(FETCH_SIZE_RAW) if FETCH_SIZE_RAW else DEFAULT_FETCH_SIZE
    SAFETY_LAG_MINUTES = int(SAFETY_LAG_MINUTES_RAW) if SAFETY_LAG_MINUTES_RAW else DEFAULT_SAFETY_LAG_MINUTES

    host_port_match = re.search(r"jdbc://([^;]+)", JDBC_CONNECTION_STRING, re.IGNORECASE)
    database_match = re.search(r"database=([^;]+)", JDBC_CONNECTION_STRING, re.IGNORECASE)
    user_match = re.search(r"user=([^;]+)", JDBC_CONNECTION_STRING, re.IGNORECASE)
    password_match = re.search(r"password=([^;]+)", JDBC_CONNECTION_STRING, re.IGNORECASE)
    if not host_port_match or not database_match or not user_match or not password_match:
        raise ValueError("Invalid JDBC_CONNECTION_STRING format. Expected jdbc://...;database=...;user=...;password=...")

    JDBC_URL = (
        f"jdbc:mysql://{host_port_match.group(1)}/{database_match.group(1)}"
        "?useSSL=true"
        "&requireSSL=false"
        "&serverTimezone=UTC"
        "&useCursorFetch=true"
        "&useServerPrepStmts=true"
    )
    JDBC_USER = user_match.group(1)
    JDBC_PASSWORD = password_match.group(1)

    log.info("=" * 80)
    log.info("CONFIGURATION SUMMARY")
    log.info("=" * 80)
    log.info(f"MODE: {MODE}")
    log.info(f"Source JDBC table: {SRC_SCHEMA}.{SRC_TABLE}")
    log.info(f"Source logical name: {SRC_FULL_TABLE_NAME}")
    log.info(f"Destination: {DST_FULL_TABLE_NAME}")
    log.info(f"Primary Key: {PRIMARY_KEY}")
    log.info(f"Incremental Field: {INCREMENTAL_FIELD}")
    log.info(f"Pagination Field: {PAGINATION_FIELD}")
    log.info(f"Window minutes: {WINDOW_MINUTES}")
    log.info(f"JDBC numPartitions: {NUM_PARTITIONS}")
    log.info(f"JDBC fetchSize: {FETCH_SIZE}")
    log.info(f"Safety lag minutes: {SAFETY_LAG_MINUTES}")
    if MODE == "ByDate":
        log.info(f"START_VALUE: {START_VALUE}")
        log.info(f"END_VALUE: {END_VALUE}")
    log.info("=" * 80)
    log.info("FIN GET Widgets")
except Exception as ex:
    log.error(f"IN GET Widgets --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Checkpoint Table

# COMMAND ----------

try:
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark,
        catalog=DST_CATALOG,
        schema=SCHEMA_CHECKPOINT,
    )
    log.info(f"Checkpoint table ready in {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}")
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Determine Processing Window

# COMMAND ----------

try:
    window_start = None
    window_end = None

    if MODE == "Incremental":
        checkpoint_row = spark.sql(f"""
            SELECT MAX(last_data_date) AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'
        """).first()
        last_data_date = checkpoint_row.last_data_date if checkpoint_row else None
        if isinstance(last_data_date, datetime):
            checkpoint_ts = last_data_date
        elif last_data_date:
            checkpoint_ts = datetime.strptime(str(last_data_date)[0:19], DATETIME_FMT)
        else:
            checkpoint_ts = None

        if checkpoint_ts is None:
            log.info("No checkpoint found - switching to Full mode")
            MODE = "Full"
        else:
            window_start = checkpoint_ts
            window_end = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=SAFETY_LAG_MINUTES)
            log.info(f"Incremental start from checkpoint: {window_start.strftime(DATETIME_FMT)}")
            log.info(f"Incremental end (UTC - lag): {window_end.strftime(DATETIME_FMT)}")

    if MODE == "Full":
        bounds_sql = f"""
            SELECT
              MIN({INCREMENTAL_FIELD}) AS min_ts,
              MAX({INCREMENTAL_FIELD}) AS max_ts
            FROM {SRC_SCHEMA}.{SRC_TABLE}
        """
        bounds_row = (
            spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("user", JDBC_USER)
            .option("password", JDBC_PASSWORD)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .option("dbtable", f"({bounds_sql}) q")
            .option("fetchsize", FETCH_SIZE)
            .load()
            .first()
        )
        min_ts = bounds_row["min_ts"] if bounds_row else None
        max_ts = bounds_row["max_ts"] if bounds_row else None
        if min_ts is None or max_ts is None:
            log.info("Source table is empty")
            log.close()
            log.merge_logs()
            dbutils.notebook.exit("NO_DATA")

        window_start = min_ts
        window_end = max_ts + timedelta(seconds=1)
        log.info(f"Full mode source range: [{window_start.strftime(DATETIME_FMT)} -> {window_end.strftime(DATETIME_FMT)} )")

    elif MODE == "ByDate":
        start_value_clean = (START_VALUE or "").strip()
        end_value_clean = (END_VALUE or "").strip()

        if not start_value_clean or not end_value_clean:
            raise ValueError("START_VALUE and END_VALUE are required for ByDate mode")

        if len(start_value_clean) == 10:
            window_start = datetime.strptime(start_value_clean, "%Y-%m-%d")
        else:
            window_start = datetime.strptime(start_value_clean, DATETIME_FMT)

        if len(end_value_clean) == 10:
            window_end = datetime.strptime(end_value_clean, "%Y-%m-%d") + timedelta(days=1)
        else:
            window_end = datetime.strptime(end_value_clean, DATETIME_FMT)

        if window_start is None or window_end is None:
            raise ValueError("START_VALUE and END_VALUE are required for ByDate mode")
        log.info(f"ByDate range: [{window_start.strftime(DATETIME_FMT)} -> {window_end.strftime(DATETIME_FMT)} )")

    elif MODE not in ("Incremental", "Full", "ByDate"):
        raise ValueError(f"Unsupported MODE '{MODE}'. Supported values: Incremental, Full, ByDate")

    if window_start is None or window_end is None or window_start >= window_end:
        log.info(f"No data to process (start={window_start}, end={window_end})")
        log.close()
        log.merge_logs()
        dbutils.notebook.exit("NO_DATA")
except Exception as ex:
    log.error(f"Error determining processing window --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    sample_sql = f"""
        SELECT *
        FROM {SRC_SCHEMA}.{SRC_TABLE}
        LIMIT 1
    """
    sample_df = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("user", JDBC_USER)
        .option("password", JDBC_PASSWORD)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", f"({sample_sql}) q")
        .option("fetchsize", FETCH_SIZE)
        .load()
    )
    for col_name in sample_df.columns:
        clean_name = clean_column_name(col_name)
        if clean_name != col_name:
            sample_df = sample_df.withColumnRenamed(col_name, clean_name)
    sample_df = playtech_prepare_incremental_df(sample_df)
    functions_delta.create_table_uc_if_notExist_from_df(
        spark,
        DST_CATALOG,
        DST_SCHEMA,
        DST_TABLE,
        sample_df,
    )
    log.info(f"Destination table ready: {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"CREATE DESTINATION TABLE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Global PK Bounds

# COMMAND ----------

try:
    GLOBAL_MIN_PK = None
    GLOBAL_MAX_PK = None
    if PAGINATION_FIELD and PAGINATION_FIELD.strip():
        pk_bounds_sql = f"""
            SELECT
              MIN({PAGINATION_FIELD}) AS min_pk,
              MAX({PAGINATION_FIELD}) AS max_pk
            FROM {SRC_SCHEMA}.{SRC_TABLE}
        """
        pk_bounds_row = (
            spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("user", JDBC_USER)
            .option("password", JDBC_PASSWORD)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .option("dbtable", f"({pk_bounds_sql}) q")
            .option("fetchsize", FETCH_SIZE)
            .load()
            .first()
        )
        GLOBAL_MIN_PK = pk_bounds_row["min_pk"] if pk_bounds_row else None
        GLOBAL_MAX_PK = pk_bounds_row["max_pk"] if pk_bounds_row else None

    if GLOBAL_MIN_PK is not None and GLOBAL_MAX_PK is not None and NUM_PARTITIONS > 1:
        log.info(f"Global PK bounds for JDBC partitioning: [{GLOBAL_MIN_PK} -> {GLOBAL_MAX_PK}]")
    else:
        log.info("JDBC partitioning disabled or unavailable - reader will run single-partition")
except Exception as ex:
    GLOBAL_MIN_PK, GLOBAL_MAX_PK = None, None
    log.warning(f"Could not determine global PK bounds, continuing without JDBC partitioning: {ex}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build Time Windows

# COMMAND ----------

windows = []
cursor = window_start
window_delta = timedelta(minutes=WINDOW_MINUTES)
while cursor < window_end:
    next_cursor = min(cursor + window_delta, window_end)
    windows.append((cursor, next_cursor))
    cursor = next_cursor
num_windows = len(windows)

if num_windows == 0:
    log.info("No time windows generated")
    log.close()
    log.merge_logs()
    dbutils.notebook.exit("NO_DATA")

log.info("=" * 80)
log.info("PROCESSING PLAN")
log.info("=" * 80)
log.info(f"Source window: [{window_start.strftime(DATETIME_FMT)} -> {window_end.strftime(DATETIME_FMT)} )")
log.info(f"Window minutes: {WINDOW_MINUTES}")
log.info(f"Estimated windows: {num_windows}")
log.info("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Window Processing Loop

# COMMAND ----------

windows_with_data = 0
total_rows_written = 0
process_start_time = time.perf_counter()

for window_num, (current_start, current_end) in enumerate(windows, start=1):
    batch_success = False
    batch_start_time = time.perf_counter()

    log.info("")
    log.info(
        f"--- WINDOW #{window_num}/{num_windows} | "
        f"{INCREMENTAL_FIELD} [{current_start.strftime(DATETIME_FMT)} -> {current_end.strftime(DATETIME_FMT)}) ---"
    )

    for attempt in range(1, MAX_RETRIES + 1):
        df_batch = None
        try:
            t_read_start = time.perf_counter()

            source_sql = f"""
                SELECT *
                FROM {SRC_SCHEMA}.{SRC_TABLE}
                WHERE {INCREMENTAL_FIELD} >= '{current_start.strftime(DATETIME_FMT)}'
                  AND {INCREMENTAL_FIELD} < '{current_end.strftime(DATETIME_FMT)}'
            """

            reader = (
                spark.read.format("jdbc")
                .option("url", JDBC_URL)
                .option("user", JDBC_USER)
                .option("password", JDBC_PASSWORD)
                .option("driver", "com.mysql.cj.jdbc.Driver")
                .option("dbtable", f"({source_sql}) q")
                .option("fetchsize", FETCH_SIZE)
            )
            if GLOBAL_MIN_PK is not None and GLOBAL_MAX_PK is not None and NUM_PARTITIONS > 1:
                reader = (
                    reader.option("partitionColumn", PAGINATION_FIELD)
                    .option("lowerBound", int(GLOBAL_MIN_PK))
                    .option("upperBound", int(GLOBAL_MAX_PK))
                    .option("numPartitions", NUM_PARTITIONS)
                )
            df_batch = reader.load()

            read_time = time.perf_counter() - t_read_start
            log.info("  [1/3] JDBC -> DataFrame ready")
            log.info(f"  Read plan prepared in {read_time:.2f}s")

            t_write_start = time.perf_counter()
            try:
                version_row = spark.sql(f"DESCRIBE HISTORY {DST_FULL_TABLE_NAME} LIMIT 1").select("version").first()
                previous_version = int(version_row["version"]) if version_row and version_row["version"] is not None else -1
            except Exception:
                previous_version = -1

            for col_name in df_batch.columns:
                clean_name = clean_column_name(col_name)
                if clean_name != col_name:
                    df_batch = df_batch.withColumnRenamed(col_name, clean_name)
            playtech_insert_data_uc_incremental_append(spark, DST_FULL_TABLE_NAME, df_batch)
            write_time = time.perf_counter() - t_write_start

            history_df = spark.sql(f"DESCRIBE HISTORY {DST_FULL_TABLE_NAME}")
            if previous_version >= 0:
                history_df = history_df.where(f"version > {previous_version}")
            history_row = (
                history_df
                .select("version", "operation", "operationMetrics")
                .orderBy("version", ascending=False)
                .first()
            )
            if history_row:
                new_version = int(history_row["version"])
                write_operation = history_row["operation"]
                operation_metrics = history_row["operationMetrics"] or {}
                if isinstance(operation_metrics, str):
                    try:
                        operation_metrics = ast.literal_eval(operation_metrics)
                    except Exception:
                        operation_metrics = {}
                if not isinstance(operation_metrics, dict):
                    operation_metrics = {}
                inserted_rows = (
                    operation_metrics.get("numOutputRows")
                    or operation_metrics.get("numTargetRowsInserted")
                    or operation_metrics.get("numInsertedRows")
                )
                try:
                    inserted_rows = int(inserted_rows) if inserted_rows is not None else None
                except Exception:
                    inserted_rows = None
            else:
                new_version = None
                write_operation = None
                inserted_rows = None

            if inserted_rows is not None:
                total_rows_written += inserted_rows
            log.info(
                f"  [2/3] DataFrame -> Destino: {write_time:.2f}s | "
                f"Rows={inserted_rows if inserted_rows is not None else 'N/A'} | "
                f"Version={new_version if new_version is not None else 'N/A'} | "
                f"Operation={write_operation if write_operation else 'N/A'}"
            )

            if MODE in ("Incremental", "Full"):
                try:
                    t_ckpt_start = time.perf_counter()
                    functions_delta.register_checkpoint(
                        spark=spark,
                        catalog=DST_CATALOG,
                        schema=SCHEMA_CHECKPOINT,
                        table_name_control=TABLE_NAME_CHECKPOINT,
                        source_name=f"{SRC_SCHEMA}.{SRC_TABLE}",
                        schema_name=DST_SCHEMA,
                        table_name=DST_TABLE,
                        last_id="",
                        last_data_date=current_end,
                        column_name_data_date=INCREMENTAL_FIELD,
                        load_type=MODE,
                        type_key=f"Por ventana temporal de {WINDOW_MINUTES} minutos",
                    )
                    ckpt_time = time.perf_counter() - t_ckpt_start
                    log.info(f"  [3/3] Checkpoint: {current_end.strftime(DATETIME_FMT)} ({ckpt_time:.2f}s)")
                except Exception as ckpt_ex:
                    log.warning(f"  [3/3] Checkpoint failed (NON-CRITICAL): {ckpt_ex}")

            windows_with_data += 1
            batch_success = True
            batch_total_time = time.perf_counter() - batch_start_time
            log.info(
                f"  Window #{window_num} DONE: "
                f"Read={read_time:.2f}s | Write={write_time:.2f}s | "
                f"Total={batch_total_time:.2f}s | "
                f"Rows={inserted_rows if inserted_rows is not None else 'N/A'}"
            )
            break
        except Exception as ex:
            log.warning(f"  Attempt {attempt}/{MAX_RETRIES} FAILED for window #{window_num}: {ex}")

            if attempt < MAX_RETRIES:
                log.info(f"  Waiting {RETRY_WAIT_SECONDS}s before retry...")
                time.sleep(RETRY_WAIT_SECONDS)
            else:
                log.error(f"  All {MAX_RETRIES} attempts FAILED for window #{window_num}. Aborting.")
                raise ex

    if not batch_success:
        raise RuntimeError(f"Window #{window_num} failed without successful completion")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Process Summary

# COMMAND ----------

total_time = time.perf_counter() - process_start_time

log.info("")
log.info("=" * 80)
log.info("PROCESS COMPLETED")
log.info("=" * 80)
log.info(f"End time: {datetime.now().strftime(DATETIME_FMT)}")
log.info(f"Mode: {MODE}")
log.info(f"Processed window: [{window_start.strftime(DATETIME_FMT)} -> {window_end.strftime(DATETIME_FMT)} )")
log.info(f"Total windows: {num_windows} ({windows_with_data} with data)")
log.info(f"Total rows written (Delta history): {total_rows_written:,}")
log.info(f"Total time: {total_time:.2f}s ({total_time / 60:.1f} min)")
log.info("=" * 80)

# COMMAND ----------

log.close()
log.merge_logs()
