# Databricks notebook source
# MAGIC %md
# MAGIC ### Main API Ingestion Worker
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Notebook genérico para la ingesta de datos desde la API de Genbet hacia la capa bronze.
# MAGIC No contiene configuración específica de ningún reporte. Toda la configuración debe ser inyectada por el notebook padre.

# COMMAND ----------

import os
import time
from datetime import date, datetime, timedelta
import json

from pyspark.sql.functions import regexp_replace, col
from utils import functions_api, functions_delta, functions_util
from utils.logs import Log

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuración Logging

# COMMAND ----------

# MAGIC %run ../constants

# COMMAND ----------

# Recogemos los argumentos del padre
dbutils.widgets.text("LOG_FILENAME", "")
dbutils.widgets.text("LOG_PATH", "")
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/bronze/aadd/codere/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constantes

# COMMAND ----------

CHECKPOINT_TABLE_NAME = "load_checkpoint"


# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga de Parámetros (Widgets)

# COMMAND ----------

def _parse_date_ini_fin(value_str, period_type, is_end=False):
    """Parsea DATE_INI / DATE_FIN. Acepta YYYY-MM-DD o YYYY-MM-DD HH:MM."""
    if not value_str:
        return None
    value_str = value_str.strip()
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(value_str, fmt)
            break
        except ValueError:
            continue
    else:
        raise ValueError(f"Fecha '{value_str}' no válida. Use YYYY-MM-DD o YYYY-MM-DD HH:MM")

    if period_type == "daily":
        return dt.date()
    else:
        if fmt == "%Y-%m-%d":
            if is_end:
                return dt.replace(hour=23, minute=0, second=0, microsecond=0)
            else:
                return dt.replace(hour=0, minute=0, second=0, microsecond=0)
        return dt


try:
    # --- DEFINICIÓN DE WIDGETS (Defaults) ---
    dbutils.widgets.text("API_ENDPOINT", "")
    dbutils.widgets.text("API_PARAMS_JSON", "{}")
    dbutils.widgets.text("DST_CATALOG", "")
    dbutils.widgets.text("DST_SCHEMA", "")
    dbutils.widgets.text("DST_TABLE", "")
    dbutils.widgets.text("SCHEMA_CHECKPOINT", "")
    dbutils.widgets.text("PERIOD_TYPE", "")
    dbutils.widgets.text("MODE", "Incremental")
    dbutils.widgets.text("DATE_INI", "")
    dbutils.widgets.text("DATE_FIN", "")
    dbutils.widgets.text("INCREMENTAL_FIELD", "")
    dbutils.widgets.text("LST_KEY", "[]")

    # Nombres de parámetros dinámicos
    dbutils.widgets.text("PARAM_NAME_DATE_START", "")
    dbutils.widgets.text("PARAM_NAME_DATE_END", "")
    dbutils.widgets.text("PARAM_NAME_TIME_START", "")
    dbutils.widgets.text("PARAM_NAME_TIME_END", "")

    # Credenciales de la API (recibidas del launcher)
    dbutils.widgets.text("API_URL", "")
    dbutils.widgets.text("API_USERNAME", "")
    dbutils.widgets.text("API_PASSWORD", "")
    
    # Schema tipado opcional para bronze (campo, tipo)
    dbutils.widgets.text("APPLY_SCHEMA", "false")
    dbutils.widgets.text("BRONZE_SCHEMA_JSON", "[]")

    # 1. Parámetros de la API
    API_ENDPOINT = dbutils.widgets.get("API_ENDPOINT")
    api_params_json = dbutils.widgets.get("API_PARAMS_JSON")
    API_PARAMS_BASE = json.loads(api_params_json) if api_params_json else {}

    # 2. Parámetros de Destino
    DST_CATALOG = dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    SCHEMA_CHECKPOINT = dbutils.widgets.get("SCHEMA_CHECKPOINT")

    # 3. Parámetros de Ejecución
    PERIOD_TYPE = (dbutils.widgets.get("PERIOD_TYPE") or "").strip().lower()
    RAW_MODE = dbutils.widgets.get("MODE")
    MODE = (RAW_MODE or "Incremental").strip()

    # Fechas
    DATE_INI_STR = dbutils.widgets.get("DATE_INI")
    DATE_FIN_STR = dbutils.widgets.get("DATE_FIN")
    DATE_INI = _parse_date_ini_fin(DATE_INI_STR, PERIOD_TYPE, is_end=False) if DATE_INI_STR else None
    DATE_FIN = _parse_date_ini_fin(DATE_FIN_STR, PERIOD_TYPE, is_end=True) if DATE_FIN_STR else None

    # 4. Configuración de Escritura
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    lst_key_json = dbutils.widgets.get("LST_KEY")
    LST_KEY = json.loads(lst_key_json) if lst_key_json else []

    # 5. Mapeo de Nombres de Parámetros
    PARAM_NAME_DATE_START = dbutils.widgets.get("PARAM_NAME_DATE_START")
    PARAM_NAME_DATE_END = dbutils.widgets.get("PARAM_NAME_DATE_END")
    PARAM_NAME_TIME_START = dbutils.widgets.get("PARAM_NAME_TIME_START")
    PARAM_NAME_TIME_END = dbutils.widgets.get("PARAM_NAME_TIME_END")

    TABLE_FULL_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
    BASE_VOLUME_PATH = f"/Volumes/{DST_CATALOG}/genbet_api/tmp_genbet_external_reporting"

    API_URL = dbutils.widgets.get("API_URL")
    API_USERNAME = dbutils.widgets.get("API_USERNAME")
    API_PASSWORD = dbutils.widgets.get("API_PASSWORD")
    
    APPLY_SCHEMA = dbutils.widgets.get("APPLY_SCHEMA")
    bronze_schema_json = dbutils.widgets.get("BRONZE_SCHEMA_JSON")
    BRONZE_SCHEMA = json.loads(bronze_schema_json) if bronze_schema_json else []

    if PERIOD_TYPE not in {"daily", "hourly"}:
        raise ValueError(f"PERIOD_TYPE '{PERIOD_TYPE}' no soportado")

    if MODE not in {"Incremental", "ByDate"}:
        raise ValueError(f"MODE '{MODE}' no soportado. Use Incremental o ByDate.")

    if not INCREMENTAL_FIELD:
        raise ValueError("INCREMENTAL_FIELD es obligatorio (se registra en el checkpoint)")

    if not API_URL:
        raise ValueError("API_URL es obligatoria y debe ser proporcionada por el launcher")
    if not API_USERNAME:
        raise ValueError("API_USERNAME es obligatoria y debe ser proporcionada por el launcher")
    if not API_PASSWORD:
        raise ValueError("API_PASSWORD es obligatoria y debe ser proporcionada por el launcher")
    if not PARAM_NAME_DATE_START:
        raise ValueError("PARAM_NAME_DATE_START es obligatorio")
    if PERIOD_TYPE == "daily" and not PARAM_NAME_DATE_END:
        raise ValueError("PARAM_NAME_DATE_END es obligatorio para cargas daily")

    if MODE == "ByDate":
        if not DATE_INI or not DATE_FIN:
            raise ValueError("DATE_INI y DATE_FIN son obligatorios para ByDate")
        if DATE_INI > DATE_FIN:
            raise ValueError("DATE_INI no puede ser mayor que DATE_FIN")

    params_auth = API_PARAMS_BASE.copy()
    params_auth["username"] = API_USERNAME
    params_auth["password"] = API_PASSWORD

    log.info(f"API ENDPOINT: {API_ENDPOINT}")
    log.info(f"FULL URL PREVIEW: {API_URL}{API_ENDPOINT}")
    log.info(f"AUTH PARAMS KEYS: {list(params_auth.keys())}")
    log.info(f"DESTINO: {TABLE_FULL_NAME}")
    log.info(f"MODE: {MODE}")
    log.info(f"PERIOD_TYPE: {PERIOD_TYPE}")
    log.info(f"DATE_INI: {DATE_INI}")
    log.info(f"DATE_FIN: {DATE_FIN}")

except Exception as ex:
    log.error(f"ERROR READING WIDGETS: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inicialización Checkpoint

# COMMAND ----------

try:
    functions_delta.create_checkpoint_table_if_not_exists(spark, DST_CATALOG, SCHEMA_CHECKPOINT)
except Exception as ex:
    log.error(f"ERROR CREATING CHECKPOINT TABLE: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura de Checkpoint

# COMMAND ----------

last_checkpoint_value = None

if MODE == "Incremental":
    try:
        checkpoint_query = f"""
            SELECT MAX(last_data_date) AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{CHECKPOINT_TABLE_NAME}
            WHERE table_name = '{DST_TABLE}'
              AND schema_name = '{DST_SCHEMA}'
        """
        raw_checkpoint_value = spark.sql(checkpoint_query).first().last_data_date

        if raw_checkpoint_value in (None, "", "1900-01-01"):
            last_checkpoint_value = None
        elif isinstance(raw_checkpoint_value, datetime):
            last_checkpoint_value = raw_checkpoint_value
        elif isinstance(raw_checkpoint_value, date):
            last_checkpoint_value = datetime.combine(raw_checkpoint_value, datetime.min.time())
        else:
            raw_checkpoint_value = str(raw_checkpoint_value).strip()
            last_checkpoint_value = None
            for checkpoint_fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
                try:
                    last_checkpoint_value = datetime.strptime(raw_checkpoint_value, checkpoint_fmt)
                    break
                except ValueError:
                    continue
            if last_checkpoint_value is None:
                raise ValueError(f"No se pudo parsear el checkpoint '{raw_checkpoint_value}'")

        log.info(f"LAST CHECKPOINT VALUE: {last_checkpoint_value}")
    except Exception as ex:
        log.error(f"ERROR READING CHECKPOINT TABLE: {ex}")
        raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generación de Periodos

# COMMAND ----------

try:
    periods_to_process = []
    now = datetime.now()

    if MODE == "Incremental":
        if PERIOD_TYPE == "daily":
            today = now.date()
            if last_checkpoint_value is None:
                current_date = DATE_INI if DATE_INI else today
            else:
                # Inicio inclusive: se reprocesa el dia del checkpoint (incluido hoy)
                # para traer datos del dia en curso que gold necesita. Los duplicados
                # generados en bronze (append) se limpian con el MERGE en silver.
                current_date = last_checkpoint_value.date()

            # Incluye el dia en curso (parcial): gold requiere datos del mismo dia.
            while current_date <= today:
                periods_to_process.append(
                    {"date": current_date.strftime("%Y-%m-%d"), "hour": None}
                )
                current_date += timedelta(days=1)
        else:
            current_hour = now.replace(minute=0, second=0, microsecond=0)
            if last_checkpoint_value is None:
                current_dt = DATE_INI if DATE_INI else datetime.combine(now.date(), datetime.min.time())
            else:
                # Inicio inclusive: se reprocesa la hora del checkpoint (incluida la
                # hora en curso) para traer datos actuales que gold necesita. Los
                # duplicados en bronze (append) se limpian con el MERGE en silver.
                current_dt = last_checkpoint_value.replace(
                    minute=0, second=0, microsecond=0
                )

            # Incluye la hora en curso (parcial): gold requiere datos actuales.
            while current_dt <= current_hour:
                periods_to_process.append(
                    {
                        "date": current_dt.strftime("%Y-%m-%d"),
                        "hour": current_dt.hour,
                    }
                )
                current_dt += timedelta(hours=1)
    elif MODE == "ByDate":
        if PERIOD_TYPE == "daily":
            current_date = DATE_INI
            end_date = DATE_FIN
            while current_date <= end_date:
                periods_to_process.append(
                    {"date": current_date.strftime("%Y-%m-%d"), "hour": None}
                )
                current_date += timedelta(days=1)
        else:
            current_dt = DATE_INI
            end_dt = DATE_FIN
            while current_dt <= end_dt:
                periods_to_process.append(
                    {
                        "date": current_dt.strftime("%Y-%m-%d"),
                        "hour": current_dt.hour,
                    }
                )
                current_dt += timedelta(hours=1)

    log.info(f"Periodos a procesar: {len(periods_to_process)}")
    if periods_to_process:
        log.info(f"Primer periodo: {periods_to_process[0]}")
        log.info(f"Último periodo: {periods_to_process[-1]}")
except Exception as ex:
    log.error(f"ERROR GENERATING PERIODS: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Procesamiento

# COMMAND ----------

table_exists = spark.catalog.tableExists(TABLE_FULL_NAME)
total_processed = 0
failed_periods = []

for period in periods_to_process:
    p_date = period["date"]
    p_hour = period.get("hour")

    max_retries = 3
    retry_count = 0

    while retry_count < max_retries:
        last_data_date = None
        try:
            log.info(f"Procesando: {p_date} H:{p_hour}")

            params = params_auth.copy()

            if PERIOD_TYPE == "daily":
                params[PARAM_NAME_DATE_START] = p_date
                params[PARAM_NAME_DATE_END] = p_date
                filename = f"{API_ENDPOINT}_{p_date}"
                last_data_date = datetime.strptime(p_date, "%Y-%m-%d")
            else:
                t_start_name = PARAM_NAME_TIME_START if PARAM_NAME_TIME_START else "date_t1"
                t_end_name = PARAM_NAME_TIME_END if PARAM_NAME_TIME_END else "date_t2"

                # Rango cerrado [H:00, H:59:59] para no cruzar medianoche ni perder segundos
                current_dt = datetime.strptime(f"{p_date} {p_hour:02d}:00", "%Y-%m-%d %H:%M")
                end_dt = current_dt.replace(minute=59, second=59)

                params[PARAM_NAME_DATE_START] = current_dt.strftime("%Y-%m-%d")
                if PARAM_NAME_DATE_END:
                    params[PARAM_NAME_DATE_END] = current_dt.strftime("%Y-%m-%d")
                params[t_start_name] = current_dt.strftime("%H:%M")
                params[t_end_name] = end_dt.strftime("%H:%M:%S")

                filename = f"{API_ENDPOINT}_{p_date}_H{p_hour:02d}"
                last_data_date = current_dt

            volume_path = f"{BASE_VOLUME_PATH}/{DST_TABLE}/{p_date.replace('-', '/')}"
            os.makedirs(volume_path, exist_ok=True)
            df = functions_api.api_csv_to_df(
                spark,
                f"{API_URL}{API_ENDPOINT}",
                volume_path,
                filename,
                delimiter=",",
                has_header=True,
                encoding="utf-8",
                method="GET",
                params=params,
            )

            # Aplicar schema tipado si viene configurado desde el notebook padre
            if APPLY_SCHEMA.lower() == "true" and BRONZE_SCHEMA:
                log.info("Aplicando schema tipado a datos de bronze antes de escritura")
                select_cols = []
                for field_name, field_type in BRONZE_SCHEMA:
                    if field_name in df.columns:
                        if field_type.startswith("decimal"):
                            select_cols.append(regexp_replace(col(field_name), ",", "").cast(field_type).alias(field_name))
                        else:
                            select_cols.append(col(field_name).cast(field_type).alias(field_name))
                    else:
                        log.warning(f"Campo {field_name} del schema no encontrado en datos API - se omite")
                # Conservar columnas de la API que no estan en el schema (passthrough)
                # para no perder campos crudos ni columnas nuevas del origen.
                schema_field_names = {f for f, _ in BRONZE_SCHEMA}
                extra_cols = [c for c in df.columns if c not in schema_field_names]
                if extra_cols:
                    log.warning(f"Columnas API fuera del schema (se conservan sin tipar): {extra_cols}")
                if select_cols or extra_cols:
                    df = df.select(*select_cols, *[col(c) for c in extra_cols])
                    log.info(
                        f"Schema tipado aplicado. Columnas tipadas: {len(select_cols)} | "
                        f"conservadas sin tipar: {len(extra_cols)}"
                    )
                else:
                    log.warning("Ninguna columna del schema coincidió con los datos API")

            count = df.count()
            log.info(f"- Registros: {count}")

            if count > 0:
                if not table_exists:
                    df_schema = playtech_prepare_incremental_df(df.limit(1))
                    functions_delta.create_table_uc_if_notExist_from_df(
                        spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_schema, CDF=False
                    )
                    table_exists = True

                playtech_insert_data_uc_incremental_append(spark, TABLE_FULL_NAME, df)
            else:
                log.info("Periodo sin registros. Se considera procesado para avanzar checkpoint.")

            total_processed += 1

            if MODE == "Incremental":
                functions_delta.register_checkpoint(
                    spark,
                    DST_CATALOG,
                    SCHEMA_CHECKPOINT,
                    CHECKPOINT_TABLE_NAME,
                    API_ENDPOINT,
                    DST_SCHEMA,
                    DST_TABLE,
                    "",
                    last_data_date,
                    INCREMENTAL_FIELD,
                    MODE,
                    PERIOD_TYPE,
                )
                log.info(f"Checkpoint actualizado a {last_data_date}")

            break

        except Exception as ex:
            retry_count += 1
            empty_markers = ("no contiene datos", "empty response", "csv vacío", "csv vacio")
            if any(m in str(ex).lower() for m in empty_markers):
                total_processed += 1
                log.info("CSV sin datos (Empty response). Se considera periodo procesado.")
                if MODE == "Incremental":
                    functions_delta.register_checkpoint(
                        spark,
                        DST_CATALOG,
                        SCHEMA_CHECKPOINT,
                        CHECKPOINT_TABLE_NAME,
                        API_ENDPOINT,
                        DST_SCHEMA,
                        DST_TABLE,
                        "",
                        last_data_date,
                        INCREMENTAL_FIELD,
                        MODE,
                        PERIOD_TYPE,
                    )
                    log.info(f"Checkpoint actualizado a {last_data_date}")
                break
            elif retry_count < max_retries:
                delay = 2 * (2 ** (retry_count - 1))
                log.warning(f"Retry {retry_count}/{max_retries} en {delay}s para {period}: {ex}")
                time.sleep(delay)
            else:
                log.error(f"Error en periodo {period} tras {max_retries} intentos: {ex}")
                failed_periods.append({"period": period, "error": str(ex)})

    # Stop-on-failure: si un periodo agota reintentos, se detiene el proceso
    # para no cargar periodos posteriores (mantiene la contiguidad del append
    # y evita duplicados al reanudar desde el checkpoint en el siguiente run).
    if failed_periods:
        log.error(
            f"Se detiene el procesamiento tras fallar {period}. "
            "Los periodos posteriores no se cargan; el proximo run reanudara desde el checkpoint."
        )
        break

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup de CSVs antiguos

# COMMAND ----------

import shutil

cutoff_date = (datetime.now() - timedelta(days=CLEANUP_DAYS)).date()

# Cada endpoint limpia solo sus propios CSV temporales (los de su DST_TABLE),
# no los del resto de tablas que comparten BASE_VOLUME_PATH.
table_path = f"{BASE_VOLUME_PATH}/{DST_TABLE}"

if os.path.isdir(table_path):
    for year_dir in os.listdir(table_path):
        year_path = os.path.join(table_path, year_dir)
        if not os.path.isdir(year_path):
            continue
        for month_dir in os.listdir(year_path):
            month_path = os.path.join(year_path, month_dir)
            if not os.path.isdir(month_path):
                continue
            for day_dir in os.listdir(month_path):
                day_path = os.path.join(month_path, day_dir)
                if not os.path.isdir(day_path):
                    continue
                try:
                    dir_date = datetime.strptime(
                        f"{year_dir}-{month_dir}-{day_dir}", "%Y-%m-%d"
                    ).date()
                    if dir_date < cutoff_date:
                        shutil.rmtree(day_path)
                        log.info(f"Cleanup: eliminado {day_path}")
                except Exception as ex:
                    log.warning(f"Cleanup: no se pudo procesar {day_path}: {ex}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Finalización

# COMMAND ----------

if not periods_to_process:
    log.info("No hay periodos pendientes por procesar")

if failed_periods:
    log.error(f"Fallaron {len(failed_periods)} periodos:")
    for fp in failed_periods:
        log.error(f"  - Periodo {fp['period']}: {fp['error']}")
    raise Exception(
        f"Fallaron {len(failed_periods)} periodos: "
        + "; ".join(f"{fp['period']} -> {fp['error']}" for fp in failed_periods)
    )

log.info(f"Proceso finalizado correctamente. Periodos procesados: {total_processed}")
log.close()