# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Sports Bet Unit Activity - Proceso Incremental
# MAGIC
# MAGIC Gestión incremental del número de apuestas unitarias por ticket desde múltiples fuentes.
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - Madrid, Valencia, Victoria (BGT)
# MAGIC - Playtech MX (solo online)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar transacciones del período desde cada fuente
# MAGIC 2. Calcular snapshots (antes/después) para obtener contadores incrementales
# MAGIC 3. Cruzar con cabecera de tickets para datos master
# MAGIC 4. Filtrar por país y esquema (online/sportbook)
# MAGIC 5. Enriquecer con dimensiones (nodos, productos, promociones)
# MAGIC 6. Merge en tabla destino
# MAGIC
# MAGIC **Destino:** gold_products.{sportbook}.fact_bet_unit_activity_{country}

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

# MAGIC %run ../../../constants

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

# === TABLAS ORIGEN - TRANSACCIONES BGT (capa raw con contadores) ===
TABLE_TRANSACTIONS_RAW_MADRID = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_bettingservice.bettickettransactions"
TABLE_TRANSACTIONS_RAW_VALENCIA = f"{CATALOG_PREFIX}silver_bgt_valencia.valencia_bettingservice.bettickettransactions"
TABLE_TRANSACTIONS_RAW_VICTORIA = f"{CATALOG_PREFIX}silver_bgt_victoria.victoria_bettingservice.bettickettransactions"

# === TABLAS ORIGEN - CABECERA TICKETS BGT (capa pre-enriquecida) ===
TABLE_TICKETS_HEADER_MADRID = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_madrid"
TABLE_TICKETS_HEADER_VALENCIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_valencia"
TABLE_TICKETS_HEADER_VICTORIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_victoria"

# === TABLAS ORIGEN - LEGS BGT (capa pre-enriquecida) ===
TABLE_LEGS_MADRID = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_madrid"
TABLE_LEGS_VALENCIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_valencia"
TABLE_LEGS_VICTORIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_victoria"

# === TABLAS ORIGEN - PLAYTECH (solo online) ===
TABLE_TRANSACTIONS_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_transactions_mx"
TABLE_TICKETS_HEADER_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_tickets_mx"

# === TABLAS DE LOOKUP PAÍS ===
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === TABLAS DE ENRIQUECIMIENTO ===
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_PRODUCTS = f"{CATALOG_PREFIX}gold_products.online.dim_bet_feed"
TABLE_DIM_PROMOTIONS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_promotion"

# === TABLA DE SISTEMAS ===
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# === DESTINO (dinámico por país y esquema) ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = SCHEMA  # "online" o "sportbook" del parámetro
DST_TABLE = f"fact_sports_bet_unit_activity_{COUNTRY.lower()}"  # Ej: fact_bet_unit_activity_esp
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge
LST_KEY = ["bet_ticket_id", "src_system_id", "bet_product_type", "bet_product_subtype"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "bet_ticket_creation_date"

# Staging tables (Delta temporal para evitar uso de caché en memoria)
ETL_CATALOG = f"{CATALOG_PREFIX}_silver_staging"
ETL_SCHEMA = "etl"
ETL_TABLE_MADRID = f"aux_unit_activity_madrid_{COUNTRY.lower()}_{SCHEMA}"
ETL_TABLE_VALENCIA = f"aux_unit_activity_valencia_{COUNTRY.lower()}_{SCHEMA}"
ETL_TABLE_VICTORIA = f"aux_unit_activity_victoria_{COUNTRY.lower()}_{SCHEMA}"
ETL_TABLE_UNION = f"aux_unit_activity_union_{COUNTRY.lower()}_{SCHEMA}"
ETL_TABLE_ENRICHED = f"aux_unit_activity_enriched_{COUNTRY.lower()}_{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{SCHEMA}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/{SCHEMA}/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | SCHEMA={SCHEMA}")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN} | DAYS_BACK={DAYS_BACK}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Obtener IDs de Sistema (igual que SQL Server con SistemaRoot)

# COMMAND ----------

# Obtener IDs de sistema dinámicamente de la tabla system_root
try:
    log.info("Obteniendo IDs de sistema desde system_root")
    
    system_ids = spark.sql(f"""
        SELECT src_system_cd, src_system_id, src_system_name
        FROM {TABLE_SYSTEM_ROOT}
        WHERE src_system_cd IN ('MAD_BGT', 'VAL_BGT', 'VIC_BGT', 'ONLINE_BGT', 'MX_PLAYTECH')
    """).collect()
    
    # Crear diccionario de IDs
    SYSTEM_ID_MAP = {row.src_system_cd: row.src_system_id for row in system_ids}
    
    SRC_SYSTEM_ID_MADRID = SYSTEM_ID_MAP.get('MAD_BGT')
    SRC_SYSTEM_ID_VALENCIA = SYSTEM_ID_MAP.get('VAL_BGT')
    SRC_SYSTEM_ID_VICTORIA = SYSTEM_ID_MAP.get('VIC_BGT')
    SRC_SYSTEM_ID_ONLINE = SYSTEM_ID_MAP.get('ONLINE_BGT')
    SRC_SYSTEM_ID_PLAYTECH = SYSTEM_ID_MAP.get('MX_PLAYTECH')
    
    log.info(f"IDs de sistema obtenidos:")
    log.info(f"  - Madrid (MAD_BGT):     {SRC_SYSTEM_ID_MADRID}")
    log.info(f"  - Valencia (VAL_BGT):   {SRC_SYSTEM_ID_VALENCIA}")
    log.info(f"  - Victoria (VIC_BGT):   {SRC_SYSTEM_ID_VICTORIA}")
    log.info(f"  - Online (ONLINE_BGT):  {SRC_SYSTEM_ID_ONLINE}")
    log.info(f"  - Playtech (MX_PLAYTECH): {SRC_SYSTEM_ID_PLAYTECH}")

except Exception as e:
    log.error(f"ERROR obteniendo IDs de sistema: {e}")
    raise e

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
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE = ini
        END_DATE = fin
        
        start_dt = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        end_dt = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        
        if start_dt > end_dt:
            raise ValueError("START_DATE > END_DATE")
        
        log.info(f"Modo ByDate: Reprocesando rango {START_DATE} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE = '1900-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando todas las transacciones")

    else:  # Incremental
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = '{CHECKPOINT_DATE_COLUMN}'
        """).first().last_date
        
        START_DATE = str(cp_result) if cp_result else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Rango fechas: {START_DATE} -> {END_DATE}")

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
    
    FILTER_IS_NODE_ONLINE = 1 if SCHEMA == "online" else 0
    log.info(f"Filtro is_node_online: {FILTER_IS_NODE_ONLINE} (esquema={SCHEMA})")

    # ===================================================================
    # 1. Lookup maestro: qué país tiene cada node_root_bgt_id
    # ===================================================================
    log.info("Cargando mapeo maestro de node_root -> país")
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
    log.info(f"Raíces maestras filtradas por país {COUNTRY}: {cnt_master}")

    if cnt_master == 0:
        log.warning(f"No se encontró ningún node_root para {COUNTRY}")

    # ===================================================================
    # 2. Nodos raíz activos + filtro online/sportbook + filtro por país
    # ===================================================================
    log.info("Filtrando nodos raíz activos")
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
          ON CAST(r.src_system_id AS INT) = CAST(m.src_system_id AS INT)
          AND CAST(r.node_root_bgt_id AS INT) = CAST(m.node_root_bgt_id AS INT)
        WHERE r.is_node_online = {FILTER_IS_NODE_ONLINE}
    """)
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    cnt_root_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_root_active_nodes").first().cnt
    log.info(f"Nodos raíz activos para {COUNTRY}-{SCHEMA}: {cnt_root_nodes}")

    if cnt_root_nodes == 0:
        log.warning(f"No hay nodos raíz activos para {COUNTRY}-{SCHEMA}")

    # ===================================================================
    # 3. Lookup de jerarquía: nodos hijos → nodo raíz
    # ===================================================================
    log.info("Cargando jerarquía de nodos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT 
            bgt_nodes_id,
            src_system_id,
            node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES_BGT}
        WHERE is_test = false
    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes")
    
    cnt_active = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_active_nodes").first().cnt
    log.info(f"Lookup active_nodes cacheado: {cnt_active} registros")

    # ===================================================================
    # 4. Lookup final: bgt_nodes_id → país + canal
    # ===================================================================
    log.info("Creando lookup final: bgt_nodes_id -> (cod_country, country, is_node_online)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT 
            an.bgt_nodes_id,
            an.src_system_id,
            rn.country,
            rn.cod_country,
            rn.is_node_online
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """)
    
    cnt_lookup = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_node_to_country").first().cnt
    log.info(f"Nodos BGT mapeados para {COUNTRY}-{SCHEMA}: {cnt_lookup}")

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache de dimensiones para enriquecimiento

# COMMAND ----------

try:
    log.info("Creando caché de nodos para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_nodes AS
        SELECT 
            id_node,
            nodes_id,
            CAST(system_id AS INT) AS system_id
        FROM {TABLE_DIM_NODES}
    """)
    spark.sql("CACHE TABLE v_cache_dim_nodes")
    cnt_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dim_nodes").first().cnt
    log.info(f"Cache dim_nodes: {cnt_nodes} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de nodos: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Creando caché de productos para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_products AS
        SELECT 
            id_product,
            cod_product,
            cod_subproduct
        FROM {TABLE_DIM_PRODUCTS}
    """)
    spark.sql("CACHE TABLE v_cache_dim_products")
    cnt_products = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dim_products").first().cnt
    log.info(f"Cache dim_products: {cnt_products} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de productos: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Creando caché de promociones para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_promotions AS
        SELECT 
            id_promotion,
            id_system,
            src_promotion_id
        FROM {TABLE_DIM_PROMOTIONS}
        WHERE id_promotion > 0
    """)
    spark.sql("CACHE TABLE v_cache_dim_promotions")
    cnt_promotions = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dim_promotions").first().cnt
    log.info(f"Cache dim_promotions: {cnt_promotions} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de promociones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 1: Cargar y calcular contadores - MADRID (CTE optimizado)

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("PARTE 1: CARGANDO TRANSACCIONES Y CALCULANDO CONTADORES")
    log.info("=" * 80)
    
    log.info(f"Procesando MADRID (país={COUNTRY}, esquema={SCHEMA})")
    
    df_madrid = spark.sql(f"""
        WITH 
        -- CTE 1: Tickets con transacciones en el período
        tickets_in_period AS (
            SELECT DISTINCT btt_BetTicketsNr AS bet_ticket_id
            FROM {TABLE_TRANSACTIONS_RAW_MADRID}
            WHERE btt_CreationDate > '{START_DATE}'
              AND btt_CreationDate < '{END_DATE}'
        ),
        
        -- CTE 2: Combinaciones únicas ticket/producto/subproducto en el período (igual que 'ref' en SQL Server)
        ref_combinations AS (
            SELECT DISTINCT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr
            FROM {TABLE_TRANSACTIONS_RAW_MADRID}
            WHERE btt_CreationDate > '{START_DATE}'
              AND btt_CreationDate < '{END_DATE}'
              AND btt_BetTicketTransactionTypesNr IN (1, 4)
        ),
        
        -- CTE 3: Snapshot ANTES del período (última transacción < START_DATE)
        snapshot_before AS (
            SELECT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr,
                btt_BetCountOpen,
                btt_BetCountWon,
                btt_BetCountLost,
                btt_BetCountCancel
            FROM (
                SELECT 
                    t.btt_BetTicketsNr,
                    t.btt_BetProductTypesNr,
                    t.btt_BetProductSubTypesNr,
                    t.btt_BetCountOpen,
                    t.btt_BetCountWon,
                    t.btt_BetCountLost,
                    t.btt_BetCountCancel,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.btt_BetTicketsNr, t.btt_BetProductTypesNr, t.btt_BetProductSubTypesNr
                        ORDER BY t.btt_BetTicketTransactionsId DESC
                    ) AS rn
                FROM {TABLE_TRANSACTIONS_RAW_MADRID} t
                INNER JOIN tickets_in_period p ON t.btt_BetTicketsNr = p.bet_ticket_id
                WHERE t.btt_CreationDate < '{START_DATE}'
                  AND t.btt_BetTicketTransactionTypesNr IN (1, 4)
            ) sub
            WHERE rn = 1
        ),
        
        -- CTE 4: Snapshot DESPUÉS del período (última transacción < END_DATE)
        snapshot_after AS (
            SELECT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr,
                btt_BetCountOpen,
                btt_BetCountWon,
                btt_BetCountLost,
                btt_BetCountCancel
            FROM (
                SELECT 
                    t.btt_BetTicketsNr,
                    t.btt_BetProductTypesNr,
                    t.btt_BetProductSubTypesNr,
                    t.btt_BetCountOpen,
                    t.btt_BetCountWon,
                    t.btt_BetCountLost,
                    t.btt_BetCountCancel,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.btt_BetTicketsNr, t.btt_BetProductTypesNr, t.btt_BetProductSubTypesNr
                        ORDER BY t.btt_BetTicketTransactionsId DESC
                    ) AS rn
                FROM {TABLE_TRANSACTIONS_RAW_MADRID} t
                INNER JOIN tickets_in_period p ON t.btt_BetTicketsNr = p.bet_ticket_id
                WHERE t.btt_CreationDate < '{END_DATE}'
                  AND t.btt_BetTicketTransactionTypesNr IN (1, 4)
            ) sub
            WHERE rn = 1
        ),
        
        -- CTE 5: Agregación de complexity_leg_type desde tabla de legs
        legs_aggregated AS (
            SELECT 
                bet_ticket_id,
                src_system_id,
                MAX(complexity_leg_type) AS complexity_leg_type
            FROM {TABLE_LEGS_MADRID}
            GROUP BY bet_ticket_id, src_system_id
        )
        
        -- Query final: calcular diferencia y unir con cabecera
        SELECT 
            tc.bet_ticket_id,
            tc.src_system_id,
            tc.bgt_nodes_id,
            tc.bgt_node_channel_id,  
            tc.bet_ticket_creation_date,
            ref.btt_BetProductTypesNr AS bet_product_type,
            ref.btt_BetProductSubTypesNr AS bet_product_subtype,
            COALESCE(sa.btt_BetCountOpen, 0) - COALESCE(sb.btt_BetCountOpen, 0) AS bet_count_open,
            COALESCE(sa.btt_BetCountWon, 0) - COALESCE(sb.btt_BetCountWon, 0) AS bet_count_won,
            COALESCE(sa.btt_BetCountLost, 0) - COALESCE(sb.btt_BetCountLost, 0) AS bet_count_lost,
            COALESCE(sa.btt_BetCountCancel, 0) - COALESCE(sb.btt_BetCountCancel, 0) AS bet_count_cancel,
            tc.bet_ticket_x,
            tc.bet_ticket_y,
            tc.bet_ticket_number_of_ways,
            tc.bet_ticket_stake,
            tc.initial_odd,
            tc.settlement_odd,
            tc.bet_ticket_bank_leg,
            tc.bet_ticket_status,
            tc.id_sport,
            tc.is_payback,
            tc.is_freebet,
            tc.bet_ticket_number_lines,
            tc.id_bet_clasification,
            tc.has_improve_bet_prize,
            tc.bonus_id,
            tc.generated_bonus_id,
            tc.bet_ticket_pin,
            tc.bet_ticket_pin_id,
            tc.bet_type_leg,
            tc.bet_ticket_number_sports,
            tc.bgt_sport_code,
            tc.sport_code,
            tc.bet_ticket_settled_creation_date,
            -- Complexity leg type desde tabla de legs
            COALESCE(la.complexity_leg_type, 0) AS complexity_leg_type,
            -- Período procesado
            CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
            CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date
        FROM ref_combinations ref
        INNER JOIN {TABLE_TICKETS_HEADER_MADRID} tc
          ON ref.btt_BetTicketsNr = tc.bet_ticket_id
        INNER JOIN v_lookup_node_to_country lkp
          ON tc.bgt_nodes_id = lkp.bgt_nodes_id
         AND tc.src_system_id = lkp.src_system_id
        LEFT JOIN snapshot_after sa
          ON ref.btt_BetTicketsNr = sa.btt_BetTicketsNr
         AND ref.btt_BetProductTypesNr = sa.btt_BetProductTypesNr
         AND ref.btt_BetProductSubTypesNr = sa.btt_BetProductSubTypesNr
        LEFT JOIN snapshot_before sb
          ON ref.btt_BetTicketsNr = sb.btt_BetTicketsNr
         AND ref.btt_BetProductTypesNr = sb.btt_BetProductTypesNr
         AND ref.btt_BetProductSubTypesNr = sb.btt_BetProductSubTypesNr
        LEFT JOIN legs_aggregated la
          ON tc.bet_ticket_id = la.bet_ticket_id
         AND tc.src_system_id = la.src_system_id
    """)
        
    log.info(f"Datos MADRID cargados: (pais={COUNTRY}, esquema={SCHEMA})")
    
except Exception as e:
    log.error(f"ERROR procesando Madrid: {e}")
    raise e

# COMMAND ----------

try:
    log.info(f"Escribiendo aux Madrid (pais={COUNTRY}, esquema={SCHEMA})")

    # Escribir a tabla staging Delta
    etl_table_madrid_full = f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_MADRID}"
    df_madrid.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(etl_table_madrid_full)
    
    log.info(f"Tabla staging MADRID creada: {etl_table_madrid_full}")

except Exception as e:
    log.error(f"ERROR escribiendo Madrid: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 2: Cargar y calcular contadores - VALENCIA (CTE optimizado)

# COMMAND ----------

try:
    log.info(f"Procesando VALENCIA (país={COUNTRY}, esquema={SCHEMA})")
    
    df_valencia = spark.sql(f"""
        WITH 
        -- CTE 1: Tickets con transacciones en el período 
        tickets_in_period AS (
            SELECT DISTINCT btt_BetTicketsNr AS bet_ticket_id
            FROM {TABLE_TRANSACTIONS_RAW_VALENCIA}
            WHERE btt_CreationDate > '{START_DATE}'
              AND btt_CreationDate < '{END_DATE}'
        ),
        
        -- CTE 2: Combinaciones únicas ticket/producto/subproducto en el período 
        ref_combinations AS (
            SELECT DISTINCT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr
            FROM {TABLE_TRANSACTIONS_RAW_VALENCIA}
            WHERE btt_CreationDate > '{START_DATE}'
              AND btt_CreationDate < '{END_DATE}'
              AND btt_BetTicketTransactionTypesNr IN (1, 4)
        ),
        
        snapshot_before AS (
            SELECT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr,
                btt_BetCountOpen,
                btt_BetCountWon,
                btt_BetCountLost,
                btt_BetCountCancel
            FROM (
                SELECT 
                    t.btt_BetTicketsNr,
                    t.btt_BetProductTypesNr,
                    t.btt_BetProductSubTypesNr,
                    t.btt_BetCountOpen,
                    t.btt_BetCountWon,
                    t.btt_BetCountLost,
                    t.btt_BetCountCancel,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.btt_BetTicketsNr, t.btt_BetProductTypesNr, t.btt_BetProductSubTypesNr
                        ORDER BY t.btt_BetTicketTransactionsId DESC
                    ) AS rn
                FROM {TABLE_TRANSACTIONS_RAW_VALENCIA} t
                INNER JOIN tickets_in_period p ON t.btt_BetTicketsNr = p.bet_ticket_id
                WHERE t.btt_CreationDate < '{START_DATE}'
                  AND t.btt_BetTicketTransactionTypesNr IN (1, 4)
            ) sub
            WHERE rn = 1
        ),
        
        snapshot_after AS (
            SELECT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr,
                btt_BetCountOpen,
                btt_BetCountWon,
                btt_BetCountLost,
                btt_BetCountCancel
            FROM (
                SELECT 
                    t.btt_BetTicketsNr,
                    t.btt_BetProductTypesNr,
                    t.btt_BetProductSubTypesNr,
                    t.btt_BetCountOpen,
                    t.btt_BetCountWon,
                    t.btt_BetCountLost,
                    t.btt_BetCountCancel,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.btt_BetTicketsNr, t.btt_BetProductTypesNr, t.btt_BetProductSubTypesNr
                        ORDER BY t.btt_BetTicketTransactionsId DESC
                    ) AS rn
                FROM {TABLE_TRANSACTIONS_RAW_VALENCIA} t
                INNER JOIN tickets_in_period p ON t.btt_BetTicketsNr = p.bet_ticket_id
                WHERE t.btt_CreationDate < '{END_DATE}'
                  AND t.btt_BetTicketTransactionTypesNr IN (1, 4)
            ) sub
            WHERE rn = 1
        ),
        
        -- CTE 5: Agregación de complexity_leg_type desde tabla de legs
        legs_aggregated AS (
            SELECT 
                bet_ticket_id,
                src_system_id,
                MAX(complexity_leg_type) AS complexity_leg_type
            FROM {TABLE_LEGS_VALENCIA}
            GROUP BY bet_ticket_id, src_system_id
        )
        
        SELECT 
            tc.bet_ticket_id,
            tc.src_system_id,
            tc.bgt_nodes_id,
            tc.bgt_node_channel_id, 
            tc.bet_ticket_creation_date,
            ref.btt_BetProductTypesNr AS bet_product_type,
            ref.btt_BetProductSubTypesNr AS bet_product_subtype,
            COALESCE(sa.btt_BetCountOpen, 0) - COALESCE(sb.btt_BetCountOpen, 0) AS bet_count_open,
            COALESCE(sa.btt_BetCountWon, 0) - COALESCE(sb.btt_BetCountWon, 0) AS bet_count_won,
            COALESCE(sa.btt_BetCountLost, 0) - COALESCE(sb.btt_BetCountLost, 0) AS bet_count_lost,
            COALESCE(sa.btt_BetCountCancel, 0) - COALESCE(sb.btt_BetCountCancel, 0) AS bet_count_cancel,
            tc.bet_ticket_x,
            tc.bet_ticket_y,
            tc.bet_ticket_number_of_ways,
            tc.bet_ticket_stake,
            tc.initial_odd,
            tc.settlement_odd,
            tc.bet_ticket_bank_leg,
            tc.bet_ticket_status,
            tc.id_sport,
            tc.is_payback,
            tc.is_freebet,
            tc.bet_ticket_number_lines,
            tc.id_bet_clasification,
            tc.has_improve_bet_prize,
            tc.bonus_id,
            tc.generated_bonus_id,
            tc.bet_ticket_pin,
            tc.bet_ticket_pin_id,
            tc.bet_type_leg,
            tc.bet_ticket_number_sports,
            tc.bgt_sport_code,
            tc.sport_code,
            tc.bet_ticket_settled_creation_date,
            -- Complexity leg type desde tabla de legs
            COALESCE(la.complexity_leg_type, 0) AS complexity_leg_type,
            -- Período procesado
            CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
            CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date
        FROM ref_combinations ref
        INNER JOIN {TABLE_TICKETS_HEADER_VALENCIA} tc
          ON ref.btt_BetTicketsNr = tc.bet_ticket_id
        INNER JOIN v_lookup_node_to_country lkp
          ON tc.bgt_nodes_id = lkp.bgt_nodes_id
         AND tc.src_system_id = lkp.src_system_id
        LEFT JOIN snapshot_after sa
          ON ref.btt_BetTicketsNr = sa.btt_BetTicketsNr
         AND ref.btt_BetProductTypesNr = sa.btt_BetProductTypesNr
         AND ref.btt_BetProductSubTypesNr = sa.btt_BetProductSubTypesNr
        LEFT JOIN snapshot_before sb
          ON ref.btt_BetTicketsNr = sb.btt_BetTicketsNr
         AND ref.btt_BetProductTypesNr = sb.btt_BetProductTypesNr
         AND ref.btt_BetProductSubTypesNr = sb.btt_BetProductSubTypesNr
        LEFT JOIN legs_aggregated la
          ON tc.bet_ticket_id = la.bet_ticket_id
         AND tc.src_system_id = la.src_system_id
    """)
    
    
    log.info(f"Tabla staging VALENCIA creada: (pais={COUNTRY}, esquema={SCHEMA} ")
    
except Exception as e:
    log.error(f"ERROR procesando Valencia: {e}")
    raise e

# COMMAND ----------

try:
    log.info(f"Escribiendo aux VALENCIA (pais={COUNTRY}, esquema={SCHEMA})")

    # Escribir a tabla staging Delta
    etl_table_valencia_full = f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_VALENCIA}"
    df_valencia.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(etl_table_valencia_full)
    
    log.info(f"Tabla staging VALENCIA creada: {etl_table_valencia_full}")

except Exception as e:
    log.error(f"ERROR escribiendo VALENCIA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 3: Cargar y calcular contadores - VICTORIA (CTE optimizado)

# COMMAND ----------

try:
    log.info(f"Procesando VICTORIA (país={COUNTRY}, esquema={SCHEMA})")
    
    df_victoria = spark.sql(f"""
        WITH 
        -- CTE 1: Tickets con transacciones en el período
        tickets_in_period AS (
            SELECT DISTINCT btt_BetTicketsNr AS bet_ticket_id
            FROM {TABLE_TRANSACTIONS_RAW_VICTORIA}
            WHERE btt_CreationDate > '{START_DATE}'
              AND btt_CreationDate < '{END_DATE}'
        ),
        
        -- CTE 2: Combinaciones únicas ticket/producto/subproducto en el período
        ref_combinations AS (
            SELECT DISTINCT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr
            FROM {TABLE_TRANSACTIONS_RAW_VICTORIA}
            WHERE btt_CreationDate > '{START_DATE}'
              AND btt_CreationDate < '{END_DATE}'
              AND btt_BetTicketTransactionTypesNr IN (1, 4)
        ),
        
        snapshot_before AS (
            SELECT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr,
                btt_BetCountOpen,
                btt_BetCountWon,
                btt_BetCountLost,
                btt_BetCountCancel
            FROM (
                SELECT 
                    t.btt_BetTicketsNr,
                    t.btt_BetProductTypesNr,
                    t.btt_BetProductSubTypesNr,
                    t.btt_BetCountOpen,
                    t.btt_BetCountWon,
                    t.btt_BetCountLost,
                    t.btt_BetCountCancel,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.btt_BetTicketsNr, t.btt_BetProductTypesNr, t.btt_BetProductSubTypesNr
                        ORDER BY t.btt_BetTicketTransactionsId DESC
                    ) AS rn
                FROM {TABLE_TRANSACTIONS_RAW_VICTORIA} t
                INNER JOIN tickets_in_period p ON t.btt_BetTicketsNr = p.bet_ticket_id
                WHERE t.btt_CreationDate < '{START_DATE}'
                  AND t.btt_BetTicketTransactionTypesNr IN (1, 4)
            ) sub
            WHERE rn = 1
        ),
        
        snapshot_after AS (
            SELECT 
                btt_BetTicketsNr,
                btt_BetProductTypesNr,
                btt_BetProductSubTypesNr,
                btt_BetCountOpen,
                btt_BetCountWon,
                btt_BetCountLost,
                btt_BetCountCancel
            FROM (
                SELECT 
                    t.btt_BetTicketsNr,
                    t.btt_BetProductTypesNr,
                    t.btt_BetProductSubTypesNr,
                    t.btt_BetCountOpen,
                    t.btt_BetCountWon,
                    t.btt_BetCountLost,
                    t.btt_BetCountCancel,
                    ROW_NUMBER() OVER (
                        PARTITION BY t.btt_BetTicketsNr, t.btt_BetProductTypesNr, t.btt_BetProductSubTypesNr
                        ORDER BY t.btt_BetTicketTransactionsId DESC
                    ) AS rn
                FROM {TABLE_TRANSACTIONS_RAW_VICTORIA} t
                INNER JOIN tickets_in_period p ON t.btt_BetTicketsNr = p.bet_ticket_id
                WHERE t.btt_CreationDate < '{END_DATE}'
                  AND t.btt_BetTicketTransactionTypesNr IN (1, 4)
            ) sub
            WHERE rn = 1
        ),
        
        -- CTE 5: Agregación de complexity_leg_type desde tabla de legs
        legs_aggregated AS (
            SELECT 
                bet_ticket_id,
                src_system_id,
                MAX(complexity_leg_type) AS complexity_leg_type
            FROM {TABLE_LEGS_VICTORIA}
            GROUP BY bet_ticket_id, src_system_id
        )
        
        SELECT 
            tc.bet_ticket_id,
            tc.src_system_id,
            tc.bgt_nodes_id,
            tc.bgt_node_channel_id,  
            tc.bet_ticket_creation_date,
            ref.btt_BetProductTypesNr AS bet_product_type,
            ref.btt_BetProductSubTypesNr AS bet_product_subtype,
            COALESCE(sa.btt_BetCountOpen, 0) - COALESCE(sb.btt_BetCountOpen, 0) AS bet_count_open,
            COALESCE(sa.btt_BetCountWon, 0) - COALESCE(sb.btt_BetCountWon, 0) AS bet_count_won,
            COALESCE(sa.btt_BetCountLost, 0) - COALESCE(sb.btt_BetCountLost, 0) AS bet_count_lost,
            COALESCE(sa.btt_BetCountCancel, 0) - COALESCE(sb.btt_BetCountCancel, 0) AS bet_count_cancel,
            tc.bet_ticket_x,
            tc.bet_ticket_y,
            tc.bet_ticket_number_of_ways,
            tc.bet_ticket_stake,
            tc.initial_odd,
            tc.settlement_odd,
            tc.bet_ticket_bank_leg,
            tc.bet_ticket_status,
            tc.id_sport,
            tc.is_payback,
            tc.is_freebet,
            tc.bet_ticket_number_lines,
            tc.id_bet_clasification,
            tc.has_improve_bet_prize,
            tc.bonus_id,
            tc.generated_bonus_id,
            tc.bet_ticket_pin,
            tc.bet_ticket_pin_id,
            tc.bet_type_leg,
            tc.bet_ticket_number_sports,
            tc.bgt_sport_code,
            tc.sport_code,
            tc.bet_ticket_settled_creation_date,
            -- Complexity leg type desde tabla de legs
            COALESCE(la.complexity_leg_type, 0) AS complexity_leg_type,
            -- Período procesado
            CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
            CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date
        FROM ref_combinations ref
        INNER JOIN {TABLE_TICKETS_HEADER_VICTORIA} tc
          ON ref.btt_BetTicketsNr = tc.bet_ticket_id
        INNER JOIN v_lookup_node_to_country lkp
          ON tc.bgt_nodes_id = lkp.bgt_nodes_id
         AND tc.src_system_id = lkp.src_system_id
        LEFT JOIN snapshot_after sa
          ON ref.btt_BetTicketsNr = sa.btt_BetTicketsNr
         AND ref.btt_BetProductTypesNr = sa.btt_BetProductTypesNr
         AND ref.btt_BetProductSubTypesNr = sa.btt_BetProductSubTypesNr
        LEFT JOIN snapshot_before sb
          ON ref.btt_BetTicketsNr = sb.btt_BetTicketsNr
         AND ref.btt_BetProductTypesNr = sb.btt_BetProductTypesNr
         AND ref.btt_BetProductSubTypesNr = sb.btt_BetProductSubTypesNr
        LEFT JOIN legs_aggregated la
          ON tc.bet_ticket_id = la.bet_ticket_id
         AND tc.src_system_id = la.src_system_id
    """)
    log.info(f"Datos cargados VICTORIA (pais={COUNTRY}, esquema={SCHEMA})")
    
except Exception as e:
    log.error(f"ERROR procesando Victoria: {e}")
    raise e

# COMMAND ----------

try:
    log.info(f"Escribiendo aux VICTORIA (pais={COUNTRY}, esquema={SCHEMA})")

    # Escribir a tabla staging Delta
    etl_table_victoria_full = f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_VICTORIA}"
    df_vICTORIA.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(etl_table_victoria_full)
    
    log.info(f"Tabla staging VALENCIA creada: {etl_table_victoria_full}")

except Exception as e:
    log.error(f"ERROR escribiendo VALENCIA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION de todas las fuentes

# COMMAND ----------

try:
    log.info("Realizando UNION de todas las fuentes desde tablas staging")
    
    # Leer desde tablas staging Delta
    df_madrid = spark.table(f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_MADRID}")
    df_valencia = spark.table(f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_VALENCIA}")
    df_victoria = spark.table(f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_VICTORIA}")
    
    df_union = df_madrid.unionByName(df_valencia, allowMissingColumns=True) \
                        .unionByName(df_victoria, allowMissingColumns=True)
    
    log.info(f"Realizado union")
    
except Exception as e:
    log.error(f"ERROR en UNION: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento con dimensiones

# COMMAND ----------

try:
    log.info("Enriqueciendo con dimensiones")
    
    # Leer desde tabla staging union
    etl_table_union_full = f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_UNION}"
    
    df_enriched = spark.sql(f"""
        SELECT 
            -- =====================================================
            -- CAMPOS BASE
            -- =====================================================
            t.bet_ticket_id,
            t.src_system_id,
            t.bgt_nodes_id,
            t.bgt_node_channel_id, 
            t.bet_ticket_creation_date,
            t.bet_product_type,
            t.bet_product_subtype,
            
            -- =====================================================
            -- CONTADORES DE APUESTAS UNITARIAS
            -- =====================================================
            t.bet_count_open,
            t.bet_count_won,
            t.bet_count_lost,
            t.bet_count_cancel,
            
            -- =====================================================
            -- CAMPOS DEL TICKET
            -- =====================================================
            t.bet_ticket_x,
            t.bet_ticket_y,
            t.bet_ticket_number_of_ways,
            t.bet_ticket_stake,
            t.initial_odd,
            t.settlement_odd,
            t.bet_ticket_bank_leg,
            t.bet_ticket_status,
            t.id_sport,
            t.is_payback,
            t.is_freebet,
            t.bet_ticket_number_lines,
            t.id_bet_clasification,
            t.has_improve_bet_prize,
            t.bonus_id,
            t.generated_bonus_id,
            t.bet_ticket_pin,           
            t.bet_ticket_pin_id,        
            t.bet_type_leg,             
            t.bet_ticket_number_sports, 
            t.bgt_sport_code,           
            t.sport_code,               
            t.bet_ticket_settled_creation_date, 
            t.complexity_leg_type,

            -- =====================================================
            -- CÁLCULO TIPO DE TICKET (misma lógica que SQL Server)
            -- Tipo 1: Simple (X = 1)
            -- Tipo 2: Combinada múltiple (X = Y > 1 y NumApuestas > 1)
            -- Tipo 3: Combinada simple (X = Y > 1 y NumApuestas <= 1)
            -- Tipo 4: Sistema (X < Y y X > 1)
            -- Tipo 0: Otros
            -- =====================================================
            CASE 
                WHEN t.bet_ticket_x = 1 THEN 1  -- Simple
                WHEN COALESCE(t.bet_ticket_x, 0) = COALESCE(t.bet_ticket_y, 0) 
                    AND COALESCE(t.bet_ticket_x, 0) > 1 THEN
                    CASE 
                        WHEN COALESCE(t.bet_ticket_number_of_ways, 0) > 1 THEN 2  -- Combinada múltiple
                        ELSE 3  -- Combinada simple
                    END
                WHEN COALESCE(t.bet_ticket_x, 0) < COALESCE(t.bet_ticket_y, 0) 
                    AND COALESCE(t.bet_ticket_x, 0) > 1 THEN 4  -- Sistema
                ELSE 0
            END AS bet_ticket_type_id,
            
            -- =====================================================
            -- PERÍODO PROCESADO
            -- =====================================================
            t.period_start_date,
            t.period_end_date,
            
            -- =====================================================
            -- CLAVES DE FECHA / SUBKEYS (para particionado/filtros)
            -- =====================================================
            CAST(DATE_FORMAT(t.bet_ticket_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_creation_date_key,
            CAST(DATE_FORMAT(t.period_start_date, 'yyyyMMddHH') AS BIGINT) AS period_start_date_key,      -- DiaHoraStartSubKey
            CAST(DATE_FORMAT(t.period_end_date, 'yyyyMMddHH') AS BIGINT) AS period_end_date_key,          -- DiaHoraEndSubKey
            CAST(DATE_FORMAT(t.bet_ticket_settled_creation_date, 'yyyyMMdd') AS INT) AS bet_ticket_settled_date_key,  -- FechaResolucionSubkey
            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIM_NODES
            -- =====================================================
            COALESCE(dn.id_node, 0) AS id_node,
            COALESCE(dnr.id_node, 0) AS id_node_reassigned,
            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIM_PRODUCTS (dim_bet_feed)
            -- =====================================================
            COALESCE(dp.id_product, 0) AS id_product,
            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIM_PROMOTIONS
            -- =====================================================
            COALESCE(dpr.id_promotion, 0) AS id_promotion,
            COALESCE(dprg.id_promotion, 0) AS id_promotion_generated
            
        FROM df_union t
        
        -- JOIN con dim_nodes
        LEFT JOIN v_cache_dim_nodes dn
          ON t.bgt_nodes_id = dn.nodes_id
         AND t.src_system_id = dn.system_id

        -- JOIN con dim_nodes 
        LEFT JOIN v_cache_dim_nodes dnr
          ON t.bgt_node_channel_id = dn.nodes_id
         AND t.src_system_id = dn.system_id
        
        -- JOIN con dim_products
        LEFT JOIN v_cache_dim_products dp
          ON t.bet_product_type = dp.cod_product
         AND t.bet_product_subtype = dp.cod_subproduct
        
        -- JOIN con dim_promotions (bonus_id)
        LEFT JOIN v_cache_dim_promotions dpr
          ON t.bonus_id = dpr.promotion_id
         AND t.src_system_id = dpr.src_system_id
        
        -- JOIN con dim_promotions (generated_bonus_id)
        LEFT JOIN v_cache_dim_promotions dprg
          ON t.generated_bonus_id = dprg.promotion_id
         AND t.src_system_id = dprg.src_system_id
    """)
    
    cnt_enriched = df_enriched.count()
    log.info(f"Registros enriquecidos: {cnt_enriched}")
    
except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add audit columns

# COMMAND ----------

try:
    log.info(f"Preparando merge en {DST_FULL_TABLE_NAME}")
    
    # Leer desde tabla staging enriched
    df_source = df_enriched.repartition(200, *LST_KEY)
    
    # Añadir columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info("Columnas de auditoría añadidas")
    
    # Crear tabla destino si no existe
    functions_delta.create_table_uc_if_notExist_from_df(
        spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
    )
    log.info("Tabla destino creada/verificada")

except Exception as e:
    log.error(f"ERROR preparando merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge en tabla destino

# COMMAND ----------

try:
    log.info("Ejecutando merge")
    
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
        spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
    )
    
    log.info(f"Merge completado: {cnt_enriched} registros procesados")
   
except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run tickets summary view

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("LLAMANDO A NOTEBOOK DE CREACIÓN DE VISTA")
    log.info("=" * 80)
    
    # Ruta del notebook de vista
    # Ajustar según la estructura de carpetas de tu workspace
    NOTEBOOK_VIEW_PATH = "../../views/create_ticket_summary_view"
    
    log.info(f"Notebook vista: {NOTEBOOK_VIEW_PATH}")
    log.info(f"Parámetros: COUNTRY={COUNTRY}, SCHEMA={SCHEMA}")
    
    # Llamar al notebook de vista con los mismos parámetros
    result = dbutils.notebook.run(
        NOTEBOOK_VIEW_PATH,
        timeout_seconds=300,
        arguments={
            "COUNTRY": COUNTRY,
            "SCHEMA": SCHEMA
        }
    )
    
    log.info(f"Resultado de creación de vista: {result}")
    
except Exception as e:
    log.error(f"ERROR creando vista: {e}")
    log.warning("El proceso principal continúa a pesar del error en la vista")
    # No fallar el proceso principal si la vista falla

# COMMAND ----------

# MAGIC %md
# MAGIC ### Actualización de checkpoint

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_total > 0:
        log.info("Actualizando checkpoint")
        
        etl_table_enriched_full = f"{ETL_CATALOG}.{ETL_SCHEMA}.{ETL_TABLE_ENRICHED}"
        max_date = spark.sql(f"SELECT MAX(bet_ticket_creation_date) AS mx FROM {etl_table_enriched_full}").first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="FACT_BET_UNIT_ACTIVITY",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_date),
                column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date}")
    else:
        log.info(f"Checkpoint no actualizado (modo {MODE} o sin registros)")
        
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas de lookup y cachés de dimensiones")
    
    # Vistas de lookup y caché de dimensiones que aún se usan
    cache_tables = [
        "v_cache_dim_nodes",
        "v_cache_dim_products",
        "v_cache_dim_promotions",
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except:
            pass
    
    # Vistas temporales de lookup (las tablas staging se mantienen para trazabilidad)
    aux_views = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country",
        "v_cache_dim_nodes",
        "v_cache_dim_products",
        "v_cache_dim_promotions"
    ]
    
    for view in aux_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except:
            pass
    
    log.info("Limpieza completada (tablas staging mantenidas para trazabilidad)")
    
except Exception as e:
    log.warning(f"Warning en limpieza: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"País: {COUNTRY}")
log.info(f"Esquema: {SCHEMA}")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados: {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()


# COMMAND ----------


