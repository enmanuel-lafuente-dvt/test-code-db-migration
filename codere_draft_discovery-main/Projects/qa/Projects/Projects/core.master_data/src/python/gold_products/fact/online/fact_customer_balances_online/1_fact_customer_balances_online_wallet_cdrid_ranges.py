# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Generación de Rangos - Wallet y CDRID Anterior
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook genera los rangos de fechas para la carga de balances Wallet y CDRID Anterior.
# MAGIC
# MAGIC **Países soportados:** ESP, COL, PAN, ARG (no MEX)
# MAGIC
# MAGIC **Mapeo COUNTRY → REGION:**
# MAGIC - ESP → Nacional
# MAGIC - COL → Colombia
# MAGIC - PAN → Panama
# MAGIC - ARG → ArgentinaCABA, ArgentinaMendoza (ambas)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Obtener checkpoint (última fecha procesada)
# MAGIC 2. Generar rangos de fechas (natural + jornada negocio)
# MAGIC 3. Devolver JSON de rangos para workflow con COUNTRY y REGION

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
from datetime import datetime, timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters Configuration

# COMMAND ----------

# Creating widgets for leveraging parameters
# dbutils.widgets.text("DATE_INI", "", "DATE_INI")
# dbutils.widgets.text("DATE_FIN", "", "DATE_FIN")
# dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
# dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "COL", "PAN", "ARG"])
# dbutils.widgets.removeAll()

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
COUNTRY = dbutils.widgets.get("COUNTRY")
country = COUNTRY.lower()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# === TABLA CALENDARIO ROOT NODES (Timezone + HoraInicioJornadaNegocio) ===
TABLE_ROOT_NODES_CALENDAR = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === PARTNER IDS POR PAÍS (del SSIS) ===
PARTNER_IDS_MAP = {
    'ESP': [5184, 11397],       # Madrid Online, Nacional
    'COL': [335110],            # Colombia Online
    'PAN': [404055],            # Panama Online
    'ARG': [1721584, 3462595]   # Argentina CABA, Mendoza
}

PARTNER_IDS = PARTNER_IDS_MAP.get(COUNTRY, [])
PARTNER_IDS_STR = ','.join([str(p) for p in PARTNER_IDS])

# === OFFSET TRANSACCION POR PAÍS (SSIS: OffsetHoraTransaccion) ===
OFFSET_TRANS_MAP = {
    'ESP': 0,
    'COL': 6,
    'PAN': 6,
    'ARG': 4
}

OFFSET_TRANS_TIME = OFFSET_TRANS_MAP.get(COUNTRY)
if OFFSET_TRANS_TIME is None:
    raise ValueError(f"OffsetHoraTransaccion not configured for COUNTRY={COUNTRY}")

# === TABLAS DESTINO (para checkpoint) ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = f"customer_balances_online_{country}" 
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# === CONFIGURACIÓN CHECKPOINT ===
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs Configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | MODE={MODE}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get time_zone and HoraInicioJornadaNegocio

# COMMAND ----------

try:
    log.info("START GETTING time_zone and offset_business_time")

    tz_row = spark.sql(f"""
        SELECT time_zone, offset_business_time
        FROM {TABLE_ROOT_NODES_CALENDAR}
        WHERE node_root_bgt_id IN ({PARTNER_IDS_STR})
          AND src_system_id = 3
        QUALIFY ROW_NUMBER() OVER (ORDER BY time_zone) = 1
    """).first()

    if tz_row is None:
        raise ValueError("No time_zone found in root_nodes_calendar for the given partner ids")

    TZ_COUNTRY = tz_row.time_zone
    OFFSET_BUSINESS_TIME = int(tz_row.offset_business_time)

    log.info(f"time_zone={TZ_COUNTRY} | offset_business_time={OFFSET_BUSINESS_TIME}")
    log.info(f"offset_transaccion={OFFSET_TRANS_TIME}")

except Exception as ex:
    log.error(f"ERROR GETTING time_zone/offset_business_time --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Checkpoint Table

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREADY EXIST")
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"MODE = {MODE}")
        log.info(f"GET LAST VALUE FOR {DST_FULL_TABLE_NAME} IN CHECKPOINT AS START DATE")
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2025-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
              AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        START_DATE = (datetime.strptime(last_checkpoint_value, '%Y-%m-%d') - timedelta(hours=2) - timedelta(days=1)).date()
        END_DATE = datetime.now().date()
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")
        
        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")
        
        # Check and set default time if not present
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 00:00:00"
        
        if DATE_INI_str and DATE_INI_str != 'null' and DATE_FIN_str and DATE_FIN_str != 'null':
            START_DATE = (datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S") - timedelta(hours=2) - timedelta(days=1)).date()
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S").date()
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        else:
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        
    else:  # Full Mode
        log.info(f"MODE = {MODE}")
        START_DATE = (datetime.strptime('2025-01-01', "%Y-%m-%d") - timedelta(hours=2) - timedelta(days=1)).date()
        END_DATE = datetime.now().date()
    
    # Limite global: no procesar más atrás que hoy - 2 días
    max_back_date = (datetime.now() - timedelta(days=2)).date()
    if START_DATE < max_back_date:
        log.info(f"START_DATE adjusted from {START_DATE} to {max_back_date}")
        START_DATE = max_back_date

    log.info(f"START_DATE: {START_DATE} END_DATE: {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate Date Ranges (Local Time)

# COMMAND ----------

try:
    log.info("START CREATING DATE RANGES (LOCAL TIME)")

    # Offset logic aligned to SSIS:
    # - ESP: offset_transaccion + jornada_negocio
    # - COL/PAN: 7 series (offset_transaccion, jornada, utc-1, utc_jornada, natural, +7, jornada+1)
    # - ARG: 6 series (natural, utc-1, transaccion, utc_jornada, jornada, transaccion+3)
    if COUNTRY in ['COL', 'PAN']:
        offsets = [
            OFFSET_TRANS_TIME,
            OFFSET_TRANS_TIME + OFFSET_BUSINESS_TIME,
            OFFSET_TRANS_TIME - 1,
            OFFSET_TRANS_TIME + OFFSET_BUSINESS_TIME - 1,
            0,
            7,
            OFFSET_TRANS_TIME + OFFSET_BUSINESS_TIME + 1
        ]
    elif COUNTRY == 'ARG':
        offsets = [
            0,
            OFFSET_TRANS_TIME - 1,
            OFFSET_TRANS_TIME,
            OFFSET_TRANS_TIME + OFFSET_BUSINESS_TIME - 1,
            OFFSET_TRANS_TIME + OFFSET_BUSINESS_TIME,
            OFFSET_TRANS_TIME + 3
        ]
    else:
        offsets = [
            OFFSET_TRANS_TIME,
            OFFSET_TRANS_TIME + OFFSET_BUSINESS_TIME
        ]

    offsets_sql = " UNION ALL ".join([f"SELECT {o} AS offset" for o in offsets])

    query = f"""
    WITH params AS (
        SELECT
            to_timestamp('{START_DATE} 00:00:00') AS fecha_inicio,
            to_timestamp('{END_DATE} 00:00:00') AS fecha_fin
    ),
    offsets AS (
        {offsets_sql}
    ),
    limits AS (
        SELECT
            fecha_inicio,
            fecha_fin,
            offset,
            LEAST(
                fecha_fin + (ABS(offset) * INTERVAL 1 HOUR),
                from_utc_timestamp(current_timestamp(), '{TZ_COUNTRY}')
            ) AS end_limit
        FROM params
        CROSS JOIN offsets
    )
    SELECT explode(sequence(
        fecha_inicio + (offset * INTERVAL 1 HOUR),
        end_limit - INTERVAL 1 DAY,
        interval 1 day
    )) AS transaction_date_hour
    FROM limits
    ORDER BY transaction_date_hour ASC
    """

    df_ranges = spark.sql(query)
    date_rows = df_ranges.collect()
    
    log.info(f"Generated {len(date_rows)} unique dates")

except Exception as ex:
    log.error(f"ERROR CREATING DATE RANGES --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate Ranges with COUNTRY

# COMMAND ----------

try:
    log.info("START CREATING RANGES WITH COUNTRY")
    
    # Generar rangos con COUNTRY (las regiones se procesan internamente)
    ranges = []
    
    for date_row in date_rows:
        current_date = date_row['transaction_date_hour'].strftime("%Y-%m-%d %H:%M:%S")
        ranges.append({
            "transaction_date_hour": current_date,
            "country": COUNTRY
        })
    
    log.info(f"Generated {len(ranges)} total ranges (dates)")
    log.info(f"Dates: {len(date_rows)} | Total: {len(ranges)}")

    print(f"{ranges} - {date_rows}")
    
    # Pasar rangos al workflow de Databricks
    dbutils.jobs.taskValues.set(key="ranges", value=json.dumps(ranges, indent=2))
    
    # También pasar el país para referencia
    dbutils.jobs.taskValues.set(key="country", value=COUNTRY)

except Exception as ex:
    log.error(f"ERROR CREATING RANGES --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup and Close

# COMMAND ----------

log.info(f"Total ranges generated: {len(ranges)}")
log.info(f"COUNTRY: {COUNTRY}")
log.info(f"Date range: {START_DATE} to {END_DATE}")
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
