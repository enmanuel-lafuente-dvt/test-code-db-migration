# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Sports Bet Tickets - Proceso Incremental Completo
# MAGIC
# MAGIC Gestión incremental de tickets de apuestas desde múltiples fuentes y estados.
# MAGIC
# MAGIC - Madrid, Valencia, Victoria, Playtech MX
# MAGIC - Estados: CREADOS (tabla rica), PAGADOS, RESUELTOS, EXPIRADOS (tablas delta)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. PARTE 1: INSERT tickets nuevos desde CREADOS con enriquecimiento
# MAGIC 2. PARTE 2: UPDATE tickets desde PAGADOS (solo campos de pago)
# MAGIC 3. PARTE 3: UPDATE tickets desde RESUELTOS (solo campos de resolución)
# MAGIC 4. PARTE 4: UPDATE tickets desde EXPIRADOS (solo campos de expiración)
# MAGIC 5. PARTE 5: Calcular estado actual del ticket
# MAGIC 6. Optimize y actualización de checkpoints
# MAGIC
# MAGIC **Destino:** enrch_products.{schema}.fact_bet_tickets

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DAYS_BACK", "3")               # Fallback si no hay checkpoint

# Parámetros de segmentación por país y esquema
dbutils.widgets.text("COUNTRY", "ESP")               # Código de país: ESP, MEX, COL, PAN, ARG, etc.
dbutils.widgets.dropdown("SCHEMA", "online", ["online", "sportbook"])  # Esquema: online o sportbook

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = int(dbutils.widgets.get("DAYS_BACK"))
COUNTRY = dbutils.widgets.get("COUNTRY")
SCHEMA = dbutils.widgets.get("SCHEMA")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# === TABLAS ORIGEN - TICKETS CREADOS ===
TABLE_CREATED_MADRID = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_ticket_madrid"
TABLE_CREATED_VALENCIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_ticket_valencia"
TABLE_CREATED_VICTORIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_ticket_victoria"
TABLE_CREATED_PLAYTECH = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.playtech_sport_bet_tickets_mx"

# === TABLAS ORIGEN - TICKETS PAGADOS ===
TABLE_PAIDOUT_MADRID = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_paid_madrid"
TABLE_PAIDOUT_VALENCIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_paid_valencia"
TABLE_PAIDOUT_VICTORIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_paid_victoria"

# === TABLAS ORIGEN - TICKETS RESUELTOS ===
TABLE_SETTLED_MADRID = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_resolved_madrid"
TABLE_SETTLED_VALENCIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_resolved_valencia"
TABLE_SETTLED_VICTORIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_resolved_victoria"
TABLE_SETTLED_PLAYTECH = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.playtech_sport_bet_tickets_resolved_mx"

# === TABLAS ORIGEN - TICKETS EXPIRADOS ===
TABLE_EXPIRED_MADRID = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_expired_madrid"
TABLE_EXPIRED_VALENCIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_expired_valencia"
TABLE_EXPIRED_VICTORIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sport_bet_tickets_expired_victoria"

# === TABLAS DE ENRIQUECIMIENTO ===
TABLE_NODOS = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_nodes"
TABLE_PROMOCIONES = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_promotion"

# === TABLAS DE LOOKUP PAÍS ===
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.nodes_root_countries_calendar"

# === DESTINO (dinámico por país y esquema) ===
DST_CATALOG = f"{CATALOG_PREFIX}enrch_products"
DST_SCHEMA = SCHEMA  # "online" o "sportbook" del parámetro
DST_TABLE = f"fact_sports_bet_tickets_{COUNTRY.lower()}"  # Ej: fact_bet_tickets_esp
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge
LST_KEY = ["bet_ticket_id", "src_system_id"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{SCHEMA}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/enrch/{SCHEMA}/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | SCHEMA={SCHEMA}")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN} | DAYS_BACK={DAYS_BACK}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y rangos de fechas

# COMMAND ----------

try:
    log.info("Creando tabla checkpoint si no existe")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    if MODE == "ByDate":
        # Modo ByDate: reprocesar rango específico de fechas
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE_CREATION = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        START_DATE_PAIDOUT = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        START_DATE_SETTLED = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        START_DATE_EXPIRED = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        
        END_DATE = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        
        if START_DATE_CREATION > END_DATE:
            raise ValueError("START_DATE > END_DATE")
        
        log.info(f"Modo ByDate: Reprocesando rango {START_DATE_CREATION} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE_CREATION = '1900-01-01 00:00:00'
        START_DATE_PAIDOUT = '1900-01-01 00:00:00'
        START_DATE_SETTLED = '1900-01-01 00:00:00'
        START_DATE_EXPIRED = '1900-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando todos los tickets")

    else:  # Incremental
        # Checkpoint para tickets creados
        cp_creation = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = 'bet_ticket_creation_date'
        """).first().last_date
        START_DATE_CREATION = str(cp_creation) if cp_creation else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        # Checkpoint para tickets pagados
        cp_paidout = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = 'bet_ticket_paidout_creation_date'
        """).first().last_date
        START_DATE_PAIDOUT = str(cp_paidout) if cp_paidout else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        # Checkpoint para tickets resueltos
        cp_settled = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = 'bet_ticket_settled_creation_date'
        """).first().last_date
        START_DATE_SETTLED = str(cp_settled) if cp_settled else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        # Checkpoint para tickets expirados
        cp_expired = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = 'bet_ticket_expiration_date'
        """).first().last_date
        START_DATE_EXPIRED = str(cp_expired) if cp_expired else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Checkpoint CREATION: {START_DATE_CREATION} -> {END_DATE}")
    log.info(f"Checkpoint PAIDOUT:  {START_DATE_PAIDOUT} -> {END_DATE}")
    log.info(f"Checkpoint SETTLED:  {START_DATE_SETTLED} -> {END_DATE}")
    log.info(f"Checkpoint EXPIRED:  {START_DATE_EXPIRED} -> {END_DATE}")

except Exception as ex:
    log.error(f"ERROR en checkpoint: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lookups de País y Esquema

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO LOOKUPS DE PAÍS Y ESQUEMA")
    log.info("=" * 80)
    
    # Filtro de esquema (online/sportbook)
    FILTER_IS_NODE_ONLINE = 1 if SCHEMA == "online" else 0
    log.info(f"Filtro is_node_online: {FILTER_IS_NODE_ONLINE} (esquema={SCHEMA})")

    # ===================================================================
    # 1. Lookup maestro: qué país tiene cada node_root_bgt_id
    # ===================================================================
    log.info("Cargando mapeo maestro de node_root → país desde node_root_calendar_countries")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_root_to_country_master AS
        SELECT DISTINCT
            src_system_id,
            node_root_bgt_id,
            cod_country,
            country
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    spark.sql("CACHE TABLE v_root_to_country_master")
    
    cnt_master = spark.sql("SELECT COUNT(DISTINCT src_system_id, node_root_bgt_id) AS cnt FROM v_root_to_country_master").first().cnt
    log.info(f"Raíces maestras filtradas por país {COUNTRY}: {cnt_master} node_root_bgt_id encontrados")

    if cnt_master == 0:
        log.warning(f"No se encontró ningún node_root para {COUNTRY}")
    

    # ===================================================================
    # 2. Nodos raíz activos + filtro online/sportbook + filtro por país (via tabla maestra)
    # ===================================================================
    log.info("Filtrando nodos raíz activos usando la tabla maestra de países")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_root_active_nodes AS
        SELECT 
            r.src_system_id,
            r.node_root_bgt_id,
            m.cod_country,
            m.country,
            r.is_node_online
        FROM {TABLE_ROOT_ACTIVE_NODES_BGT} r
        INNER JOIN v_root_to_country_master m
          ON cast(r.src_system_id as int) = cast( m.src_system_id as int)
          AND cast(r.node_root_bgt_id as int) = cast(m.node_root_bgt_id as int) 
         AND cast(r.node_root_bgt_id as int) = cast(m.node_root_bgt_id as int)
        WHERE r.is_node_online = {FILTER_IS_NODE_ONLINE}
    """)
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    cnt_root_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_root_active_nodes").first().cnt
    log.info(f"Lookup root_active_nodes cacheado: {cnt_root_nodes} nodos raíz activos para {COUNTRY}-{SCHEMA}")

    if cnt_root_nodes == 0:
        log.warning(f"No hay nodos raíz activos para {COUNTRY}-{SCHEMA} con el filtro online/sportbook aplicado")


    # ===================================================================
    # 3. Lookup de jerarquía: nodos hijos → nodo raíz
    # ===================================================================
    log.info("Cargando tabla active_nodes_bgt (jerarquía)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT 
            bgt_nodes_id,
            src_system_id,
            node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES_BGT}
    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes")
    cnt_active = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_active_nodes").first().cnt
    log.info(f"Lookup active_nodes cacheado: {cnt_active} registros de jerarquía")


    # ===================================================================
    # 4. Lookup final: bgt_nodes_id → país + canal (el que realmente se usa después)
    # ===================================================================
    log.info("Creando lookup final: bgt_nodes_id → (cod_country, country, is_node_online)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT 
            an.bgt_nodes_id,
            rn.country,
            rn.cod_country,
            rn.is_node_online
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """)
    
    cnt_lookup = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_node_to_country").first().cnt
    log.info(f"Lookup combinado creado: {cnt_lookup} nodos BGT mapeados correctamente para {COUNTRY}-{SCHEMA}")

    if cnt_lookup == 0:
        log.warning(f"No hay nodos BGT mapeados para {COUNTRY}-{SCHEMA}")

except Exception as e:
    log.error(f"ERROR creando lookups de país y esquema: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 1: INSERT tickets NUEVOS con enriquecimiento

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.1 - Cargar tickets CREADOS desde todas las fuentes (SIN COUNT individual)

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("PARTE 1: INSERT TICKETS NUEVOS (CON ENRIQUECIMIENTO)")
    log.info("=" * 80)
    
    log.info(f"Cargando tickets CREADOS: Madrid (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_created_madrid AS
        SELECT 
            t.bet_ticket_id,
            t.src_system_id,
            t.bgt_nodes_id,
            t.bgt_node_type_name,
            t.bet_ticket_pin,
            t.bet_ticket_pin_id,
            lkp.country,
            t.time_zone,
            t.offset_business_time,
            t.bet_ticket_creation_date,
            t.bet_ticket_modification_date,
            t.bet_ticket_local_creation_date,
            t.bet_ticket_local_business_creation_date,
            t.bet_ticket_x,
            t.bet_ticket_y,
            t.bet_ticket_number_of_ways,
            t.bet_ticket_stake,
            t.bet_ticket_won_amount,
            t.bet_ticket_storno_amount,
            t.bet_ticket_status,
            t.bet_ticket_service_version,
            t.bet_ticket_client_ip,
            t.bet_ticket_client_version,
            t.bet_ticket_client_validity_period_in_days,
            t.initial_odd,
            t.settlement_odd,
            t.bgt_node_channel_id,
            CAST(t.is_freebet AS INT) AS is_freebet,
            t.bet_ticket_bank_leg,
            t.has_improve_bet_prize,
            CAST(t.is_payback AS INT) AS is_payback,
            t.id_bet_clasification,
            t.bet_ticket_number_sports,
            t.id_sport,
            t.bgt_sport_code,
            t.sport_code,
            t.bet_ticket_number_live,
            t.bet_ticket_number_not_live,
            t.bet_ticket_number_selections,
            t.bet_ticket_number_lines,
            t.bonus_id,
            t.voucher_code,
            t.bet_ticket_online_device,
            t.generated_voucher_by_ticket_id,
            t.generated_bonus_id,
            t.generated_voucher_code,
            t.bet_ticket_paidout_node_id,
            t.bet_ticket_paidout_creation_date,
            t.bet_ticket_paidout_local_creation_date,
            t.bet_ticket_paidout_local_business_creation_date,
            t.bet_ticket_settled_creation_date,
            t.bet_ticket_settled_local_creation_date,
            t.bet_ticket_settled_local_business_creation_date,
            t.bet_type_leg,
            CAST(null AS TIMESTAMP) AS bet_ticket_expirated_date,
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_creation_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS BIGINT) * 1000000 + 
                HOUR(t.bet_ticket_creation_date) * 10000 + 
                MINUTE(t.bet_ticket_creation_date) * 100 + 
                SECOND(t.bet_ticket_creation_date) AS bet_ticket_creation_datetime_key,
            CAST(DATE_FORMAT(t.bet_ticket_settled_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_settled_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_paidout_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_paidout_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_paidout_creation_date, 'yyyyMMdd') AS BIGINT) * 1000000 + 
                HOUR(t.bet_ticket_paidout_creation_date) * 10000 + 
                MINUTE(t.bet_ticket_paidout_creation_date) * 100 + 
                SECOND(t.bet_ticket_paidout_creation_date) AS bet_ticket_paidout_datetime_key,
            t.bgt_nodes_id AS bgt_nodes_id_reassigned
        FROM {TABLE_CREATED_MADRID} t
        INNER JOIN v_lookup_node_to_country lkp
          ON t.bgt_nodes_id = lkp.bgt_nodes_id
        WHERE t.bet_ticket_creation_date >= '{START_DATE_CREATION}'
          AND t.bet_ticket_creation_date <= '{END_DATE}'
    """)
    log.info("Vista v_created_madrid creada")
    
except Exception as e:
    log.error(f"ERROR cargando Madrid: {e}")
    raise e

# COMMAND ----------

try:
    log.info(f"Cargando tickets CREADOS: Valencia (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_created_valencia AS
        SELECT 
            t.bet_ticket_id,
            t.src_system_id,
            t.bgt_nodes_id,
            t.bgt_node_type_name,
            t.bet_ticket_pin,
            t.bet_ticket_pin_id,
            lkp.country,
            t.time_zone,
            t.offset_business_time,
            t.bet_ticket_creation_date,
            t.bet_ticket_modification_date,
            t.bet_ticket_local_creation_date,
            t.bet_ticket_local_business_creation_date,
            t.bet_ticket_x,
            t.bet_ticket_y,
            t.bet_ticket_number_of_ways,
            t.bet_ticket_stake,
            t.bet_ticket_won_amount,
            t.bet_ticket_storno_amount,
            t.bet_ticket_status,
            t.bet_ticket_service_version,
            t.bet_ticket_client_ip,
            t.bet_ticket_client_version,
            t.bet_ticket_client_validity_period_in_days,
            t.initial_odd,
            t.settlement_odd,
            t.bgt_node_channel_id,
            CAST(t.is_freebet AS INT) AS is_freebet,
            t.bet_ticket_bank_leg,
            t.has_improve_bet_prize,
            CAST(t.is_payback AS INT) AS is_payback,
            t.id_bet_clasification,
            t.bet_ticket_number_sports,
            t.id_sport,
            t.bgt_sport_code,
            t.sport_code,
            t.bet_ticket_number_live,
            t.bet_ticket_number_not_live,
            t.bet_ticket_number_selections,
            t.bet_ticket_number_lines,
            t.bonus_id,
            t.voucher_code,
            t.bet_ticket_online_device,
            t.generated_voucher_by_ticket_id,
            t.generated_bonus_id,
            t.generated_voucher_code,
            t.bet_ticket_paidout_node_id,
            t.bet_ticket_paidout_creation_date,
            t.bet_ticket_paidout_local_creation_date,
            t.bet_ticket_paidout_local_business_creation_date,
            t.bet_ticket_settled_creation_date,
            t.bet_ticket_settled_local_creation_date,
            t.bet_ticket_settled_local_business_creation_date,
            t.bet_type_leg,
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_creation_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS BIGINT) * 1000000 + 
                HOUR(t.bet_ticket_creation_date) * 10000 + 
                MINUTE(t.bet_ticket_creation_date) * 100 + 
                SECOND(t.bet_ticket_creation_date) AS bet_ticket_creation_datetime_key,
            CAST(DATE_FORMAT(t.bet_ticket_settled_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_settled_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_paidout_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_paidout_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_paidout_creation_date, 'yyyyMMdd') AS BIGINT) * 1000000 + 
                HOUR(t.bet_ticket_paidout_creation_date) * 10000 + 
                MINUTE(t.bet_ticket_paidout_creation_date) * 100 + 
                SECOND(t.bet_ticket_paidout_creation_date) AS bet_ticket_paidout_datetime_key,
            t.bgt_nodes_id AS bgt_nodes_id_reassigned
        FROM {TABLE_CREATED_VALENCIA} t
        INNER JOIN v_lookup_node_to_country lkp
          ON t.bgt_nodes_id = lkp.bgt_nodes_id
        WHERE t.bet_ticket_creation_date >= '{START_DATE_CREATION}'
          AND t.bet_ticket_creation_date <= '{END_DATE}'
    """)
    log.info("Vista v_created_valencia creada")
    
except Exception as e:
    log.error(f"ERROR cargando Valencia: {e}")
    raise e

# COMMAND ----------

try:
    log.info(f"Cargando tickets CREADOS: Victoria (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_created_victoria AS
        SELECT 
            t.bet_ticket_id,
            t.src_system_id,
            t.bgt_nodes_id,
            t.bgt_node_type_name,
            t.bet_ticket_pin,
            t.bet_ticket_pin_id,
            lkp.country,
            t.time_zone,
            t.offset_business_time,
            t.bet_ticket_creation_date,
            t.bet_ticket_modification_date,
            t.bet_ticket_local_creation_date,
            t.bet_ticket_local_business_creation_date,
            t.bet_ticket_x,
            t.bet_ticket_y,
            t.bet_ticket_number_of_ways,
            t.bet_ticket_stake,
            t.bet_ticket_won_amount,
            t.bet_ticket_storno_amount,
            t.bet_ticket_status,
            t.bet_ticket_service_version,
            t.bet_ticket_client_ip,
            t.bet_ticket_client_version,
            t.bet_ticket_client_validity_period_in_days,
            t.initial_odd,
            t.settlement_odd,
            t.bgt_node_channel_id,
            CAST(t.is_freebet AS INT) AS is_freebet,
            t.bet_ticket_bank_leg,
            t.has_improve_bet_prize,
            CAST(t.is_payback AS INT) AS is_payback,
            t.id_bet_clasification,
            t.bet_ticket_number_sports,
            t.id_sport,
            t.bgt_sport_code,
            t.sport_code,
            t.bet_ticket_number_live,
            t.bet_ticket_number_not_live,
            t.bet_ticket_number_selections,
            t.bet_ticket_number_lines,
            t.bonus_id,
            t.voucher_code,
            t.bet_ticket_online_device,
            t.generated_voucher_by_ticket_id,
            t.generated_bonus_id,
            t.generated_voucher_code,
            t.bet_ticket_paidout_node_id,
            t.bet_ticket_paidout_creation_date,
            t.bet_ticket_paidout_local_creation_date,
            t.bet_ticket_paidout_local_business_creation_date,
            t.bet_ticket_settled_creation_date,
            t.bet_ticket_settled_local_creation_date,
            t.bet_ticket_settled_local_business_creation_date,
            t.bet_type_leg,
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_creation_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS BIGINT) * 1000000 + 
                HOUR(t.bet_ticket_creation_date) * 10000 + 
                MINUTE(t.bet_ticket_creation_date) * 100 + 
                SECOND(t.bet_ticket_creation_date) AS bet_ticket_creation_datetime_key,
            CAST(DATE_FORMAT(t.bet_ticket_settled_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_settled_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_paidout_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_paidout_date_key,
            CAST(DATE_FORMAT(t.bet_ticket_paidout_creation_date, 'yyyyMMdd') AS BIGINT) * 1000000 + 
                HOUR(t.bet_ticket_paidout_creation_date) * 10000 + 
                MINUTE(t.bet_ticket_paidout_creation_date) * 100 + 
                SECOND(t.bet_ticket_paidout_creation_date) AS bet_ticket_paidout_datetime_key,
            t.bgt_nodes_id AS bgt_nodes_id_reassigned
        FROM {TABLE_CREATED_VICTORIA} t
        INNER JOIN v_lookup_node_to_country lkp
          ON t.bgt_nodes_id = lkp.bgt_nodes_id
        WHERE t.bet_ticket_creation_date >= '{START_DATE_CREATION}'
          AND t.bet_ticket_creation_date <= '{END_DATE}'
    """)
    log.info("Vista v_created_victoria creada")
    
except Exception as e:
    log.error(f"ERROR cargando Victoria: {e}")
    raise e

# COMMAND ----------

try:
    log.info(f"Cargando tabla: Playtech MX (país={COUNTRY}, esquema={SCHEMA})")
    
    # Playtech solo procesa si el esquema es 'online'
    if SCHEMA == 'online':
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_created_playtech AS          
                
            SELECT 
                t.bet_ticket_id,
                NULL AS bet_ticket_pin,
                t.bet_ticket_creation_date,
                t.bet_ticket_x,
                t.bet_ticket_y,
                t.unit_bets_number as bet_ticket_number_of_ways,
                t.total_bet_ticket_stake as bet_ticket_stake,
                t.won_amount as bet_ticket_won_amount,
                t.cancelled_amount as bet_ticket_storno_amount,
                t.initial_multiplier as initial_odd,
                t.settlement_multiplier as settlement_odd,
                t.id_system as src_system_id,
                NULL as bet_type_leg,
                t.bet_ticket_status,
                t.placement_subkey_date as bet_ticket_creation_date_key,
                t.id_ticket_classification as id_bet_clasification,
                t.customer_node_id as bgt_nodes_id,
                t.placement_subkey_hour as bet_ticket_creation_datetime_key,
                t.settlement_subkey_date as bet_ticket_settled_date_key,
                CAST(t.is_payback AS INT) AS is_payback,
                CAST(t.is_freebet AS INT) AS is_feebet,
                t.sport_number as bet_ticket_number_sports,
                t.id_sport,
                t.sport_id as bgt_sport_code,
                NULL AS bgt_node_channel_id,
                t.is_live_number AS bet_ticket_number_live,
                t.is_not_live_number AS bet_ticket_number_not_live,
                t.selections AS bet_ticket_number_selections,
                t.lines AS bet_ticket_number_lines,
                t.payment_date AS bet_ticket_paidout_creation_date,
                t.payment_subkey_date AS bet_ticket_paidout_date_key,
                t.payment_subkey_hour AS bet_ticket_paidout_datetime_key,
                NULL AS bet_ticket_paidout_node_id,
                NULL AS bet_ticket_service_version,
                NULL AS bet_ticket_client_ip,
                NULL AS bet_ticket_client_version,
                0 AS has_improve_bet_prize,
                t.settlement_date AS bet_ticket_settled_creation_date,
                NULL AS bet_ticket_client_validity_period_in_days,
                NULL AS bonus_id,
                NULL AS voucher_code,
                6 AS provider_id,
                'Mobile' AS bet_ticket_online_device
            FROM {TABLE_CREATED_PLAYTECH} t
            INNER JOIN v_lookup_root_active_nodes lkp
              ON t.root_node_id = lkp.node_root_bgt_id
            WHERE t.bet_ticket_creation_date >= '{START_DATE_CREATION}'
              AND t.bet_ticket_creation_date <= '{END_DATE}'
        """)
    else:
        # Si esquema es 'sportbook', crear vista vacía (Playtech solo es online)
        log.info("Playtech saltado: solo aplica para esquema 'online'")
        spark.sql("""
            CREATE OR REPLACE TEMPORARY VIEW v_created_playtech AS
            SELECT 
                CAST(NULL AS STRING) AS bet_ticket_id,
                CAST(NULL AS STRING) AS bet_ticket_pin,
                CAST(NULL AS TIMESTAMP) AS bet_ticket_creation_date,
                CAST(NULL AS DOUBLE) AS bet_ticket_x,
                CAST(NULL AS DOUBLE) AS bet_ticket_y,
                CAST(NULL AS INT) AS bet_ticket_number_of_ways,
                CAST(NULL AS DOUBLE) AS bet_ticket_stake,
                CAST(NULL AS DOUBLE) AS bet_ticket_won_amount,
                CAST(NULL AS DOUBLE) AS bet_ticket_storno_amount,
                CAST(NULL AS DOUBLE) AS initial_odd,
                CAST(NULL AS DOUBLE) AS settlement_odd,
                CAST(NULL AS INT) AS src_system_id,
                CAST(NULL AS STRING) AS bet_type_leg,
                CAST(NULL AS STRING) AS bet_ticket_status,
                CAST(NULL AS INT) AS bet_ticket_creation_date_key,
                CAST(NULL AS INT) AS id_bet_clasification,
                CAST(NULL AS INT) AS bgt_nodes_id,
                CAST(NULL AS BIGINT) AS bet_ticket_creation_datetime_key,
                CAST(NULL AS INT) AS bet_ticket_settled_date_key,
                CAST(NULL AS INT) AS is_payback,
                CAST(NULL AS INT) AS is_feebet,
                CAST(NULL AS INT) AS bet_ticket_number_sports,
                CAST(NULL AS INT) AS id_sport,
                CAST(NULL AS STRING) AS bgt_sport_code,
                CAST(NULL AS INT) AS bgt_node_channel_id,
                CAST(NULL AS INT) AS bet_ticket_number_live,
                CAST(NULL AS INT) AS bet_ticket_number_not_live,
                CAST(NULL AS INT) AS bet_ticket_number_selections,
                CAST(NULL AS INT) AS bet_ticket_number_lines,
                CAST(NULL AS TIMESTAMP) AS bet_ticket_paidout_creation_date,
                CAST(NULL AS INT) AS bet_ticket_paidout_date_key,
                CAST(NULL AS BIGINT) AS bet_ticket_paidout_datetime_key,
                CAST(NULL AS INT) AS bet_ticket_paidout_node_id,
                CAST(NULL AS STRING) AS bet_ticket_service_version,
                CAST(NULL AS STRING) AS bet_ticket_client_ip,
                CAST(NULL AS STRING) AS bet_ticket_client_version,
                CAST(NULL AS INT) AS has_improve_bet_prize,
                CAST(NULL AS TIMESTAMP) AS bet_ticket_settled_creation_date,
                CAST(NULL AS INT) AS bet_ticket_client_validity_period_in_days,
                CAST(NULL AS INT) AS bonus_id,
                CAST(NULL AS STRING) AS voucher_code,
                CAST(NULL AS INT) AS provider_id,
                CAST(NULL AS STRING) AS bet_ticket_online_device
            WHERE 1=0
        """)
    
    log.info("Vista v_created_playtech creada")
    
except Exception as e:
    log.error(f"ERROR cargando Playtech MX: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.2 - UNION 

# COMMAND ----------

try:
    log.info("Realizando UNION de tickets CREADOS")
    
    # Union usando PySpark API
    df_madrid = spark.table("v_created_madrid")
    df_valencia = spark.table("v_created_valencia")
    df_victoria = spark.table("v_created_victoria")
    df_playtech = spark.table("v_created_playtech")
    
    df_created_union = df_madrid.unionByName(df_valencia, allowMissingColumns=True) \
                                 .unionByName(df_victoria, allowMissingColumns=True) \
                                 .unionByName(df_playtech, allowMissingColumns=True)
    
    df_created_union.createOrReplaceTempView("v_tickets_created_all")
    
    # COUNT con desglose por fuente
    log.info("Contando tickets por fuente")
    counts_created = spark.sql("""
        SELECT 
            COUNT(*) AS total,
            SUM(CASE WHEN src_system_id IN (1, 2, 3) THEN 1 ELSE 0 END) AS madrid,
            SUM(CASE WHEN src_system_id IN (4, 5, 6) THEN 1 ELSE 0 END) AS valencia,
            SUM(CASE WHEN src_system_id IN (7, 8, 9, 10, 11, 12) THEN 1 ELSE 0 END) AS victoria,
            SUM(CASE WHEN src_system_id = 13 THEN 1 ELSE 0 END) AS playtech,
            MAX(bet_ticket_creation_date) AS max_creation_date
        FROM v_tickets_created_all
    """).first()
    
    cnt_created_total = counts_created.total
    max_creation_date = counts_created.max_creation_date
    
    log.info(f"Tickets CREADOS:")
    log.info(f"  - Madrid:   {counts_created.madrid}")
    log.info(f"  - Valencia: {counts_created.valencia}")
    log.info(f"  - Victoria: {counts_created.victoria}")
    log.info(f"  - Playtech: {counts_created.playtech}")
    log.info(f"  - TOTAL:    {cnt_created_total}")
    
except Exception as e:
    log.error(f"ERROR en UNION/CACHE de tickets creados: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.3 - Identificar tickets NUEVOS (LEFT ANTI JOIN)

# COMMAND ----------

try:
    log.info("Identificando tickets que NO existen en fact_bet_tickets")

    table_exists = spark.catalog.tableExists(f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}")

    if table_exists:
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW v_tickets_nuevos AS
            SELECT t.*
            FROM v_tickets_created_all t
            LEFT ANTI JOIN {DST_FULL_TABLE_NAME} f
            ON t.bet_ticket_id = f.bet_ticket_id
            AND t.src_system_id = f.src_system_id
        """)
    else:
        log.info("Primera ejecución - todos los tickets son nuevos")
        spark.sql("CREATE OR REPLACE TEMP VIEW v_tickets_nuevos AS SELECT * FROM v_tickets_created_all")
    
    # # CACHE de tickets nuevos
    # log.info("Cacheando v_tickets_nuevos en memoria")
    # spark.sql("CACHE TABLE v_tickets_nuevos")
    
    # Contar tickets nuevos identificados
    cnt_nuevos = spark.sql("SELECT COUNT(*) AS cnt FROM v_tickets_nuevos").first().cnt
    log.info(f"Tickets NUEVOS identificados: {cnt_nuevos}")
    
except Exception as e:
    log.error(f"ERROR identificando tickets nuevos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.4 - Cachés de enriquecimiento

# COMMAND ----------

try:
    log.info("Creando caché de nodos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_nodos AS
        SELECT 
            id_node,
            nodes_id,
            CAST(system_id AS INT) AS src_system_id
        FROM {TABLE_NODOS}

    """)
    spark.sql("CACHE TABLE v_cache_nodos")
    cnt_nodos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_nodos").first().cnt
    log.info(f"Cache nodos: {cnt_nodos} registros")
        
except Exception as e:
    log.error(f"ERROR creando cachés: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### 1.5 - Enriquecer e INSERT tickets nuevos

# COMMAND ----------

try:
    if cnt_nuevos > 0:
        log.info("Enriqueciendo tickets nuevos con dimensiones")
        
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_tickets_nuevos_enriched AS
            SELECT 
                -- Todos los campos originales
                t.*,
                
                -- Campos enriquecidos desde NODOS
                COALESCE(n.id_node, 0) AS id_node,
                COALESCE(n.nodes_id, 0) AS nodes_id,
                
                -- Estado inicial
                t.bet_ticket_creation_date AS last_activity_date
                
            FROM v_tickets_nuevos t
            LEFT JOIN v_cache_nodos n
              ON t.bgt_nodes_id = n.nodes_id
             AND t.src_system_id = n.src_system_id
        """)
        
        log.info("Enriquecimiento completado")
        
        
except Exception as e:
    log.error(f"Error creando vista enriquecida: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add audit columns

# COMMAND ----------

try:
    if cnt_nuevos > 0:
        log.info(f"Insertando {cnt_nuevos} tickets nuevos en {DST_FULL_TABLE_NAME}")
        
        df_source = spark.sql("SELECT * FROM v_tickets_nuevos_enriched")
        df_source = df_source.repartition(200, *LST_KEY)
        
        # Añadir columnas de auditoría
        df_source = functions_delta.add_audit_columns(spark, df_source)
        log.info("Columnas de auditoría añadidas")
        
        # Crear tabla destino si no existe
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
        )
        log.info("Tabla destino creada/verificada")
    else:
        log.info("No hay tickets nuevos para insertar")

except Exception as e:
    log.error(f"Error preparando datos para INSERT: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge

# COMMAND ----------

try:
    if cnt_nuevos > 0:
        # Merge final
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info(f"INSERT completado: {cnt_nuevos} tickets insertados")
    else:
        log.info("Saltando MERGE - no hay tickets nuevos")
   
except Exception as e:
    log.error(f"Error en MERGE INSERT: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 2: UPDATE tickets PAGADOS

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info(f"PARTE 2: UPDATE TICKETS PAGADOS (país={COUNTRY}, esquema={SCHEMA})")
    log.info("=" * 80)
    
    log.info("Cargando tickets PAGADOS desde todas las fuentes BGT con filtros")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_tickets_pagados AS
        SELECT 
            s.bet_ticket_id,
            s.src_system_id,
            s.bet_ticket_paid_date as bet_ticket_paidout_creation_date,
            s.bet_ticket_paid_node_cd,
            s.bet_ticket_local_paid_date as bet_ticket_paidout_local_creation_date,
            s.bet_ticket_local_business_paid_date as bet_ticket_paidout_local_business_creation_date,
            date_format(s.bet_ticket_paid_date, 'yyyyMMdd')     as bet_ticket_paidout_date_key,
            date_format(s.bet_ticket_paid_date, 'yyyyMMddHHmmss') as bet_ticket_paidout_datetime_key,
            n.id_node as bet_ticket_paidout_node_id
        FROM (
            SELECT p.* 
            FROM {TABLE_PAIDOUT_MADRID} p
            INNER JOIN v_lookup_node_to_country lkp ON p.bet_ticket_paid_node_cd = lkp.bgt_nodes_id
            WHERE p.bet_ticket_paid_date >= '{START_DATE_PAIDOUT}' 
              AND p.bet_ticket_paid_date <= '{END_DATE}'
            
            UNION ALL
            
            SELECT p.*
            FROM {TABLE_PAIDOUT_VALENCIA} p
            INNER JOIN v_lookup_node_to_country lkp ON p.bet_ticket_paid_node_cd = lkp.bgt_nodes_id
            WHERE p.bet_ticket_paid_date >= '{START_DATE_PAIDOUT}' 
              AND p.bet_ticket_paid_date <= '{END_DATE}'
            
            UNION ALL
            
            SELECT p.*
            FROM {TABLE_PAIDOUT_VICTORIA} p
            INNER JOIN v_lookup_node_to_country lkp ON p.bet_ticket_paid_node_cd = lkp.bgt_nodes_id
            WHERE p.bet_ticket_paid_date >= '{START_DATE_PAIDOUT}' 
              AND p.bet_ticket_paid_date <= '{END_DATE}'
        ) s
        LEFT JOIN v_cache_nodos n
          ON s.bet_ticket_paid_node_cd = n.bgt_nodes_id
          AND s.src_system_id = n.src_system_id
    """)
    
    # CACHE 
    spark.sql("CACHE TABLE v_tickets_pagados")
    
    cnt_paidout = spark.sql("SELECT COUNT(*) AS cnt FROM v_tickets_pagados").first().cnt
    log.info(f"Tickets PAGADOS a actualizar: {cnt_paidout}")
    
    if cnt_paidout > 0:
        log.info("Ejecutando MERGE UPDATE para tickets pagados")
        spark.sql(f"""
            MERGE INTO {DST_FULL_TABLE_NAME} t
            USING v_tickets_pagados s
            ON t.bet_ticket_id = s.bet_ticket_id
              AND t.src_system_id = s.src_system_id
              AND t.bet_ticket_paidout_node_id = s.bet_ticket_paidout_node_id
            WHEN MATCHED THEN UPDATE SET
              t.bet_ticket_paidout_creation_date = s.bet_ticket_paidout_creation_date,
              t.bet_ticket_paidout_node_id = s.bet_ticket_paidout_node_id,
              t.bet_ticket_paidout_local_creation_date = s.bet_ticket_paidout_local_creation_date,
              t.bet_ticket_paidout_local_business_creation_date = s.bet_ticket_paidout_local_business_creation_date,
              t.bet_ticket_paidout_date_key = s.bet_ticket_paidout_date_key,
              t.bet_ticket_paidout_datetime_key = s.bet_ticket_paidout_datetime_key,
              t.update_date = current_timestamp()
        """)
        log.info(f"UPDATE PAGADOS completado: {cnt_paidout} tickets actualizados")
    else:
        log.info("No hay tickets pagados para actualizar")
        
except Exception as e:
    log.error(f"ERROR actualizando tickets pagados: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 3: UPDATE tickets RESUELTOS

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info(f"PARTE 3: UPDATE TICKETS RESUELTOS (país={COUNTRY}, esquema={SCHEMA})")
    log.info("=" * 80)
    
    log.info("Cargando tickets RESUELTOS desde todas las fuentes con filtros")
    
    # Construir query dinámicamente para incluir o excluir Playtech
    playtech_query = ""
    if SCHEMA == 'online':
        playtech_query = f"""
            UNION ALL
            
            -- PLAYTECH
            SELECT 
                13 AS src_system_id,
                p.ticket_id AS bet_ticket_id,
                p.cust_bet_id AS bet_ticket_paidout_node_id,
                p.settlement_utc_date AS bet_ticket_resolved_date,
                p.settlement_local_date AS bet_ticket_local_resolved_date,
                p.settlement_business_day_date AS bet_ticket_local_business_resolved_date
            FROM {TABLE_SETTLED_PLAYTECH} p
            INNER JOIN {TABLE_CREATED_PLAYTECH} cr
              ON p.ticket_id = cr.bet_ticket_id
            INNER JOIN v_lookup_root_active_nodes lkp
              ON cr.root_node_id = lkp.node_root_bgt_id
            WHERE p.settlement_utc_date >= '{START_DATE_SETTLED}' 
              AND p.settlement_utc_date <= '{END_DATE}'
        """
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_tickets_resueltos AS
        SELECT 
            bet_ticket_id,
            src_system_id,
            bet_ticket_paidout_node_id,
            bet_ticket_resolved_date          AS bet_ticket_settled_creation_date,
            bet_ticket_local_resolved_date    AS bet_ticket_settled_local_creation_date,
            bet_ticket_local_business_resolved_date AS bet_ticket_settled_local_business_creation_date,
            CAST(DATE_FORMAT(bet_ticket_resolved_date, 'yyyyMMdd') AS INT) AS bet_ticket_settled_date_key
        FROM (
            -- MADRID
            SELECT 
                m.src_system_id,
                m.bet_ticket_id,
                m.node_cd AS bet_ticket_paidout_node_id,
                m.bet_ticket_resolved_date,
                m.bet_ticket_local_resolved_date,
                m.bet_ticket_local_business_resolved_date
            FROM {TABLE_SETTLED_MADRID} m
            INNER JOIN v_lookup_node_to_country lkp ON m.node_cd = lkp.bgt_nodes_id
            WHERE m.bet_ticket_resolved_date >= '{START_DATE_SETTLED}' 
              AND m.bet_ticket_resolved_date <= '{END_DATE}'
            
            UNION ALL
            
            -- VALENCIA
            SELECT 
                v.src_system_id,
                v.bet_ticket_id,
                v.node_cd AS bet_ticket_paidout_node_id,
                v.bet_ticket_resolved_date,
                v.bet_ticket_local_resolved_date,
                v.bet_ticket_local_business_resolved_date
            FROM {TABLE_SETTLED_VALENCIA} v
            INNER JOIN v_lookup_node_to_country lkp ON v.node_cd = lkp.bgt_nodes_id
            WHERE v.bet_ticket_resolved_date >= '{START_DATE_SETTLED}' 
              AND v.bet_ticket_resolved_date <= '{END_DATE}'
            
            UNION ALL
            
            -- VICTORIA
            SELECT 
                vc.src_system_id,
                vc.bet_ticket_id,
                vc.node_cd AS bet_ticket_paidout_node_id,
                vc.bet_ticket_resolved_date,
                vc.bet_ticket_local_resolved_date,
                vc.bet_ticket_local_business_resolved_date
            FROM {TABLE_SETTLED_VICTORIA} vc
            INNER JOIN v_lookup_node_to_country lkp ON vc.node_cd = lkp.bgt_nodes_id
            WHERE vc.bet_ticket_resolved_date >= '{START_DATE_SETTLED}' 
              AND vc.bet_ticket_resolved_date <= '{END_DATE}'
            
            {playtech_query}
        ) subq
    """)
    
    # CACHE TABLE
    spark.sql("CACHE TABLE v_tickets_resueltos")
    
    cnt_settled = spark.sql("SELECT COUNT(*) AS cnt FROM v_tickets_resueltos").first().cnt
    log.info(f"Tickets RESUELTOS a actualizar: {cnt_settled}")
    
    if cnt_settled > 0:
        log.info("Ejecutando MERGE UPDATE para tickets resueltos")
        spark.sql(f"""
            MERGE INTO {DST_FULL_TABLE_NAME} t
            USING v_tickets_resueltos s
            ON  t.bet_ticket_id = s.bet_ticket_id
            AND t.src_system_id = s.src_system_id
            AND t.bet_ticket_paidout_node_id = s.bet_ticket_paidout_node_id
            
            WHEN MATCHED THEN UPDATE SET
                t.bet_ticket_settled_creation_date = s.bet_ticket_settled_creation_date,
                t.bet_ticket_settled_local_creation_date = s.bet_ticket_settled_local_creation_date,
                t.bet_ticket_settled_local_business_creation_date = s.bet_ticket_settled_local_business_creation_date,
                t.bet_ticket_settled_date_key = s.bet_ticket_settled_date_key,
                t.update_date = current_timestamp()
        """)
        log.info(f"UPDATE RESUELTOS completado: {cnt_settled} tickets actualizados")
    else:
        log.info("No hay tickets resueltos para actualizar")
        
except Exception as e:
    log.error(f"ERROR actualizando tickets resueltos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 4: UPDATE tickets EXPIRADOS

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info(f"PARTE 4: UPDATE TICKETS EXPIRADOS (país={COUNTRY}, esquema={SCHEMA})")
    log.info("=" * 80)
    
    log.info("Cargando tickets EXPIRADOS desde todas las fuentes BGT con filtros")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_tickets_expirados AS
        SELECT 
            bet_ticket_id,
            src_system_id,
            bet_ticket_expirated_date,
            node_cd as bet_ticket_paidout_node_id
        FROM (
            SELECT e.*
            FROM {TABLE_EXPIRED_MADRID} e
            INNER JOIN v_lookup_node_to_country lkp ON e.node_cd = lkp.bgt_nodes_id
            WHERE e.bet_ticket_expirated_date >= '{START_DATE_EXPIRED}' 
              AND e.bet_ticket_expirated_date <= '{END_DATE}'
            
            UNION ALL
            
            SELECT e.*
            FROM {TABLE_EXPIRED_VALENCIA} e
            INNER JOIN v_lookup_node_to_country lkp ON e.node_cd = lkp.bgt_nodes_id
            WHERE e.bet_ticket_expirated_date >= '{START_DATE_EXPIRED}' 
              AND e.bet_ticket_expirated_date <= '{END_DATE}'
            
            UNION ALL
            
            SELECT e.*
            FROM {TABLE_EXPIRED_VICTORIA} e
            INNER JOIN v_lookup_node_to_country lkp ON e.node_cd = lkp.bgt_nodes_id
            WHERE e.bet_ticket_expirated_date >= '{START_DATE_EXPIRED}' 
              AND e.bet_ticket_expirated_date <= '{END_DATE}'
        )
    """)
    
    # CACHE para evitar re-ejecución
    spark.sql("CACHE TABLE v_tickets_expirados")
    
    cnt_expired = spark.sql("SELECT COUNT(*) AS cnt FROM v_tickets_expirados").first().cnt
    log.info(f"Tickets EXPIRADOS a actualizar: {cnt_expired}")
    
    if cnt_expired > 0:
        log.info("Ejecutando MERGE UPDATE para tickets expirados")
        spark.sql(f"""
            MERGE INTO {DST_FULL_TABLE_NAME} t
            USING v_tickets_expirados s
            ON t.bet_ticket_id = s.bet_ticket_id
              AND t.src_system_id = s.src_system_id
              AND t.bet_ticket_paidout_node_id = s.bet_ticket_paidout_node_id
            WHEN MATCHED THEN UPDATE SET
              t.bet_ticket_expirated_date = s.bet_ticket_expirated_date,
              t.update_date = current_timestamp()
        """)
        log.info(f"UPDATE EXPIRADOS completado: {cnt_expired} tickets actualizados")
    else:
        log.info("No hay tickets expirados para actualizar")
        
except Exception as e:
    log.error(f"ERROR actualizando tickets expirados: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Actualización de checkpoints

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info("Actualizando checkpoints")
        
        if cnt_nuevos > 0:
            # Usar max_creation_date calculado anteriormente (ya está en memoria)
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="TICKETS_CREATED",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_creation_date),
                column_name_data_date="bet_ticket_creation_date",
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint CREATION actualizado: {max_creation_date}")
        
        if cnt_paidout > 0:
            max_paidout_date = spark.sql("SELECT MAX(bet_ticket_paidout_creation_date) AS mx FROM v_tickets_pagados").first().mx
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="TICKETS_PAIDOUT",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_paidout_date),
                column_name_data_date="bet_ticket_paidout_creation_date",
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint PAIDOUT actualizado: {max_paidout_date}")
        
        if cnt_settled > 0:
            max_settled_date = spark.sql("SELECT MAX(bet_ticket_settled_creation_date) AS mx FROM v_tickets_resueltos").first().mx
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="TICKETS_SETTLED",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_settled_date),
                column_name_data_date="bet_ticket_settled_creation_date",
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint SETTLED actualizado: {max_settled_date}")
        
        if cnt_expired > 0:
            max_expired_date = spark.sql("SELECT MAX(bet_ticket_expirated_date) AS mx FROM v_tickets_expirados").first().mx
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="TICKETS_EXPIRED",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_expired_date),
                column_name_data_date="bet_ticket_expiration_date",
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint EXPIRED actualizado: {max_expired_date}")
    else:
        log.info(f"Checkpoint no actualizado (modo {MODE})")
        
except Exception as e:
    log.error(f"ERROR actualizando checkpoints: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas y cachés")
    
    # UNCACHE de todas las tablas cacheadas 
    cache_tables = [
        "v_tickets_created_all",
        "v_tickets_nuevos",
        "v_tickets_pagados",
        "v_tickets_resueltos",
        "v_tickets_expirados",
        "v_cache_nodos",
        "v_cache_promociones",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except Exception as e:
            log.warning(f"Warning uncaching {table}: {e}")
    
    log.info("Cachés liberados")
    
    # Drop vistas temporales
    temp_views = [
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country",
        "v_created_madrid",
        "v_created_valencia",
        "v_created_victoria",
        "v_created_playtech",
        "v_tickets_created_all",
        "v_tickets_nuevos",
        "v_cache_nodos",
        "v_cache_promociones",
        "v_tickets_nuevos_enriched",
        "v_tickets_pagados",
        "v_tickets_resueltos",
        "v_tickets_expirados",
        "v_tickets_to_update"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except Exception as e:
            log.warning(f"Warning dropping view {view}: {e}")
    
    log.info("Limpieza completada")
except Exception as e:
    log.warning(f"Warning limpiando: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen de ejecución

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"Tickets NUEVOS insertados:      {cnt_nuevos}")
log.info(f"Tickets PAGADOS actualizados:   {cnt_paidout}")
log.info(f"Tickets RESUELTOS actualizados: {cnt_settled}")
log.info(f"Tickets EXPIRADOS actualizados: {cnt_expired}")
log.info(f"TOTAL tickets procesados:       {cnt_nuevos + cnt_paidout + cnt_settled + cnt_expired}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

