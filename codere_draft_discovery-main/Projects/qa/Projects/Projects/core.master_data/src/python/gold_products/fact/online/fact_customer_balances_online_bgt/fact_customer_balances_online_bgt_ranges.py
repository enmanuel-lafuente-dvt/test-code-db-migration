# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Generación de Rangos - Balance Usuarios Online
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook genera los rangos de fechas y tablas auxiliares para la carga de balances de usuarios Online.
# MAGIC
# MAGIC **Países soportados:** ARG, COL, ESP, PAN, MEX
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Crear vista de contactos activos (CABA o CDRID según país)
# MAGIC 2. Crear tabla auxiliar de nodos online
# MAGIC 3. Crear tabla auxiliar de cuentas
# MAGIC 4. Generar rangos de fechas (natural + jornada negocio)
# MAGIC 5. Devolver JSON de rangos para workflow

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
# dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "COL", "PAN", "MEX", "ARG"])
# dbutils.widgets.removeAll()

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
COUNTRY = dbutils.widgets.get("COUNTRY")
country = COUNTRY.lower()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# === TABLAS ORIGEN - CONTACTOS ARGENTINA CABA ===
TABLE_CONTACT_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"
TABLE_PARTNER_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_partnerbase"
TABLE_SISTEMA_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_sistemabase"

# === TABLAS ORIGEN - CONTACTOS CDRID (Colombia, España, Panamá, México) ===
TABLE_CONTACT_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_PARTNER_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_SISTEMA_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"

# === TABLAS ORIGEN - BGT (Solo Madrid, SistemaId=3) ===
TABLE_TRANSACTIONS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.transactions"
TABLE_JOURNALENTRIES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.journalentries"
TABLE_ACCOUNTS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.accounts"

# === TABLAS ORIGEN - NODOS ===
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODES_ROOT_CALENDAR = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === TABLAS AUXILIARES ===
AUX_CATALOG = f"{CATALOG_PREFIX}silver_staging"
AUX_SCHEMA = "etl"

# === TABLAS DESTINO ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = f"fact_customercard_balances_{country}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# === TABLAS AUXILIARES (nombres completos) ===
AUX_TABLE_NODES = f"aux_nodes_online_{DST_TABLE}"
AUX_TABLE_ACCOUNT = f"aux_account_online_{DST_TABLE}"
AUX_FULL_TABLE_NODES = f"{AUX_CATALOG}.{AUX_SCHEMA}.{AUX_TABLE_NODES}"
AUX_FULL_TABLE_ACCOUNT = f"{AUX_CATALOG}.{AUX_SCHEMA}.{AUX_TABLE_ACCOUNT}"

# === PARTNER IDS POR PAÍS (del SSIS) ===
PARTNER_IDS_MAP = {
    'ARG': [1721584],           # Argentina CABA
    'COL': [335110],            # Colombia Online
    'ESP': [5184, 11397],       # Madrid Online, Nacional
    'PAN': [404055],            # Panama Online
    'MEX': [23749]              # Mexico Online
}

PARTNER_IDS = PARTNER_IDS_MAP.get(COUNTRY, [])
PARTNER_IDS_STR = ','.join([str(p) for p in PARTNER_IDS])

# === SISTEMA ID (siempre Madrid = 3) ===
SISTEMA_ID = 3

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
log.info(f"PARTNER_IDS={PARTNER_IDS}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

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
        
        START_DATE = (last_checkpoint_value - timedelta(hours=2) - timedelta(days=1)).date()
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
# MAGIC ### Crear Vista de Contactos Activos

# COMMAND ----------

try:
    log.info(f"START CREATING v_contactos_activos for COUNTRY={COUNTRY}")
    
    # Seleccionar tablas según país
    if COUNTRY == 'ARG':
        TABLE_CONTACT = TABLE_CONTACT_CABA
        TABLE_PARTNER = TABLE_PARTNER_CABA
        TABLE_SISTEMA = TABLE_SISTEMA_CABA
        log.info("Usando fuente CABA para Argentina")
    else:
        TABLE_CONTACT = TABLE_CONTACT_CDRID
        TABLE_PARTNER = TABLE_PARTNER_CDRID
        TABLE_SISTEMA = TABLE_SISTEMA_CDRID
        log.info("Usando fuente CDRID")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_contactos_activos AS
        SELECT 
            CASE 
                WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3 
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0 
            END AS system_id,
            c.cdr_playernodeid AS contact_node_id,
            c.cdr_partnerid AS partner_id,
            prtnr.iav_nodobgtid AS partner_node_id,
            prtnr.iav_name AS partner,
            convert_timezone('UTC', 'Europe/Madrid', c.CreatedOn) AS registration_date,
            c.CreatedOn AS registration_date_utc
        FROM {TABLE_CONTACT} c
        INNER JOIN {TABLE_PARTNER} prtnr 
            ON c.cdr_partnerid = prtnr.iav_partnerid
        LEFT JOIN {TABLE_SISTEMA} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        WHERE c.cdr_istestaccount = False
          AND c.cdr_playernodeid IS NOT NULL    
          AND c.cdr_playernodeid <> 0
          AND c.statuscode IS NOT NULL
          AND c.statuscode <> 754310001
          AND c.lastname NOT LIKE '%X_TEST%'
          AND c.cdr_login IS NOT NULL
          AND c.cdr_login <> ''
    """)
    
    cnt_contactos = spark.sql("SELECT COUNT(*) AS cnt FROM v_contactos_activos").first().cnt
    log.info(f"v_contactos_activos creada con {cnt_contactos} registros")
    
except Exception as ex:
    log.error(f"ERROR CREATING v_contactos_activos --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crear aux_nodes_online

# COMMAND ----------

try:
    log.info(f"START CREATING {AUX_FULL_TABLE_NODES}")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_aux_nodes_online AS
        SELECT 
            n.src_system_id AS src_system_id,
            n.bgt_nodes_id AS bgt_nodes_id,
            n.node_root_bgt_id AS node_root_bgt_id,
            c.registration_date,
            c.registration_date_utc
        FROM {TABLE_ACTIVE_NODES} n
        INNER JOIN v_contactos_activos c
            ON n.bgt_nodes_id = c.contact_node_id 
           AND n.src_system_id = c.system_id
        WHERE n.bgt_node_types_cd = 10111
          AND n.bgt_node_type_name = 'Online'
          AND n.node_root_bgt_id IN ({PARTNER_IDS_STR})
          AND n.src_system_id = {SISTEMA_ID}
          AND n.is_test = false
    """)
    
    df_aux_nodes = spark.sql("SELECT * FROM v_aux_nodes_online")
    
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(
        spark, AUX_CATALOG, AUX_SCHEMA, AUX_TABLE_NODES, df_aux_nodes
    )
    log.info(f"FINISH CREATING TABLE IF NOT EXIST {AUX_FULL_TABLE_NODES}")
    
    # Limpiar y recargar
    spark.sql(f"DELETE FROM {AUX_FULL_TABLE_NODES}")
    log.info(f"FINISH DELETING {AUX_FULL_TABLE_NODES}")
    
    functions_delta.insert_data_uc_schema_evolution_append(spark, AUX_FULL_TABLE_NODES, df_aux_nodes)
    
    cnt_nodes = df_aux_nodes.count()
    log.info(f"FINISH WRITING {cnt_nodes} records IN {AUX_FULL_TABLE_NODES}")
    
except Exception as ex:
    log.error(f"ERROR CREATING {AUX_FULL_TABLE_NODES} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crear aux_account_online

# COMMAND ----------

try:
    log.info(f"START CREATING {AUX_FULL_TABLE_ACCOUNT}")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_aux_account_online AS
        SELECT 
            n.bgt_nodes_id AS bgt_nodes_id,
            n.node_root_bgt_id AS node_root_bgt_id,
            a.a_AccountsId,
            a.a_AccountNamesNr,
            {SISTEMA_ID} AS src_system_id
        FROM {TABLE_ACCOUNTS} a
        INNER JOIN {AUX_FULL_TABLE_NODES} n
            ON n.bgt_nodes_id = a.a_NodesNr
           AND n.src_system_id = {SISTEMA_ID}
        WHERE a.a_AccountNamesNr = 1
    """)
    
    df_aux_account = spark.sql("SELECT * FROM v_aux_account_online")
    
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(
        spark, AUX_CATALOG, AUX_SCHEMA, AUX_TABLE_ACCOUNT, df_aux_account
    )
    log.info(f"FINISH CREATING TABLE IF NOT EXIST {AUX_FULL_TABLE_ACCOUNT}")
    
    # Limpiar y recargar
    spark.sql(f"DELETE FROM {AUX_FULL_TABLE_ACCOUNT}")
    log.info(f"FINISH DELETING {AUX_FULL_TABLE_ACCOUNT}")
    
    functions_delta.insert_data_uc_schema_evolution_append(spark, AUX_FULL_TABLE_ACCOUNT, df_aux_account)
    
    cnt_accounts = df_aux_account.count()
    log.info(f"FINISH WRITING {cnt_accounts} records IN {AUX_FULL_TABLE_ACCOUNT}")
    
except Exception as ex:
    log.error(f"ERROR CREATING {AUX_FULL_TABLE_ACCOUNT} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get time_zone and offset_business_time

# COMMAND ----------

try:
    log.info("START GETTING time_zone and offset_business_time")

    tz_row = spark.sql(f"""
        SELECT time_zone, offset_business_time
        FROM {TABLE_NODES_ROOT_CALENDAR}
        WHERE node_root_bgt_id IN ({PARTNER_IDS_STR})
          AND src_system_id = {SISTEMA_ID}
        QUALIFY ROW_NUMBER() OVER (ORDER BY time_zone) = 1
    """).first()

    if tz_row is None:
        raise ValueError("No time_zone found in nodes_root_countries_calendar for the given partner ids")

    TZ_COUNTRY = tz_row.time_zone
    OFFSET_BUSINESS_TIME = int(tz_row.offset_business_time)

    log.info(f"time_zone={TZ_COUNTRY} | offset_business_time={OFFSET_BUSINESS_TIME}")

except Exception as ex:
    log.error(f"ERROR GETTING time_zone/offset_business_time --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate Date Ranges (Local Time)

# COMMAND ----------

try:
    log.info("START CREATING DATE RANGES (LOCAL TIME)")

    query = f"""
    WITH params AS (
        SELECT
            to_timestamp('{START_DATE} 00:00:00') AS start_local,
            to_timestamp('{END_DATE} 00:00:00') AS end_local
    ),
    natural_days AS (
        SELECT explode(sequence(start_local, end_local, interval 1 day)) AS transaction_date_hour
        FROM params
    ),
    business_days AS (
        SELECT explode(sequence(
            start_local + INTERVAL {OFFSET_BUSINESS_TIME} HOURS,
            end_local + INTERVAL {OFFSET_BUSINESS_TIME} HOURS,
            interval 1 day
        )) AS transaction_date_hour
        FROM params
    )
    SELECT DISTINCT transaction_date_hour
    FROM (
        SELECT transaction_date_hour FROM natural_days
        UNION ALL
        SELECT transaction_date_hour FROM business_days
    ) t
    WHERE transaction_date_hour <= from_utc_timestamp(current_timestamp(), '{TZ_COUNTRY}')
    ORDER BY transaction_date_hour ASC
    """

    df_ranges = spark.sql(query)

    # Convertir a lista de rangos para el workflow
    ranges = []
    rows = df_ranges.collect()

    for row in rows:
        current = row['transaction_date_hour'].strftime("%Y-%m-%d %H:%M:%S")
        ranges.append({
            "transaction_date_hour": current
        })

    log.info(f"Generated {len(ranges)} date ranges (local time)")

    # Pasar rangos al workflow de Databricks
    dbutils.jobs.taskValues.set(key="ranges", value=json.dumps(ranges, indent=2))

except Exception as ex:
    log.error(f"ERROR CREATING RANGES --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup and Close

# COMMAND ----------

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.catalog.dropTempView("v_contactos_activos")
    spark.catalog.dropTempView("v_aux_nodes_online")
    spark.catalog.dropTempView("v_aux_account_online")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info(f"Total ranges generated: {len(ranges)}")
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
