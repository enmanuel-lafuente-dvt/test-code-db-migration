# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Transactions - Proceso Incremental
# MAGIC
# MAGIC Gestión incremental de transacciones de apuestas deportivas desde múltiples fuentes.
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - Madrid, Valencia, Victoria (BGT)
# MAGIC - Playtech MX (solo online)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar transacciones agregadas por ticket desde cada fuente
# MAGIC 2. Cruzar con cabecera de tickets para datos master
# MAGIC 3. Enriquecer con dimensiones (nodos)
# MAGIC 4. Calcular tipo de ticket
# MAGIC 5. Merge en tabla destino
# MAGIC
# MAGIC **Destino:** gold_products.{online|sportbook}.fact_sports_bet_transactions_{country}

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

dbutils.widgets.text("MODE", "Incremental")
dbutils.widgets.text("DATE_INI", "")
dbutils.widgets.text("DATE_FIN", "")
dbutils.widgets.text("DAYS_BACK", "3")
dbutils.widgets.text("COUNTRY", "ESP")
dbutils.widgets.dropdown("SCHEMA", "online", ["online", "sportbook"])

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

# === TABLAS ORIGEN - TRANSACCIONES BGT ===
TABLE_TRANSACTIONS_MADRID = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_transactions_madrid" 
TABLE_TRANSACTIONS_VALENCIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_transactions_valencia"
TABLE_TRANSACTIONS_VICTORIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_transactions_victoria"

# === TABLAS ORIGEN - CABECERA TICKETS BGT ===
TABLE_TICKETS_HEADER_MADRID = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_madrid"
TABLE_TICKETS_HEADER_VALENCIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_valencia"
TABLE_TICKETS_HEADER_VICTORIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_victoria"

# === TABLAS ORIGEN - PLAYTECH ===
TABLE_TRANSACTIONS_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_transactions_mx"
TABLE_TICKETS_HEADER_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_tickets_mx"

# === TABLAS DE ENRIQUECIMIENTO ===
TABLE_PRODUCTS = f"{CATALOG_PREFIX}gold_products.online.dim_bet_feed"
TABLE_TIKCET_STATUS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_bet_status"
TABLE_PROMOTIONS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_promotions"

# === TABLAS DE LOOKUP PAÍS ===
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === TABLAS DE DIMENSIONES ===
TABLE_PRODUCTS = f"{CATALOG_PREFIX}gold_products.online.dim_bet_feed"
TABLE_TIKCET_STATUS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_bet_status"
TABLE_PROMOTIONS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_promotion"
TABLE_DISPOSITIVO_ONLINE = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"

# === DESTINO ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = SCHEMA
DST_TABLE = f"fact_sports_bet_transactions_{COUNTRY.lower()}"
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
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/{SCHEMA}/{notebook_name}"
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

    else:
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = 'transaction_creation_date'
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

    log.info("Creando lookup final: bgt_nodes_id -> país/canal")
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
# MAGIC ### Cache de dimensiones

# COMMAND ----------

try:
    log.info("Creando caché de productos para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_products AS
        SELECT 
            id_product,
            cod_product,
            cod_subproduct
        FROM {TABLE_PRODUCTS}
    """)
    spark.sql("CACHE TABLE v_cache_products")
    cnt_products = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_products").first().cnt
    log.info(f"Cache productos: {cnt_products} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de productos: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Creando caché de estado de tickets para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_ticket_status AS
        SELECT 
            id_bet_status,
            bet_status_bgt_id
        FROM {TABLE_TIKCET_STATUS}
        WHERE id_bet_status <> 0
    """)
    spark.sql("CACHE TABLE v_cache_ticket_status")
    cnt_ticket_status = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_ticket_status").first().cnt
    log.info(f"Cache tickets status: {cnt_ticket_status} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de Cache tickets status: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Creando caché de estado de tickets para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_promotions AS
        SELECT 
            id_promotion,
            id_system,
            src_promotion_id

        FROM {TABLE_PROMOTIONS}
        WHERE id_promotion > 0
    """)
    spark.sql("CACHE TABLE v_cache_promotions")
    cnt_ticket_status = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_promotions").first().cnt
    log.info(f"Cache tickets status: {cnt_ticket_status} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de Cache tickets status: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Creando caché de dispositivos online para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dispositivos_online AS
        SELECT 
            id_online_device,
            online_device
        FROM {TABLE_DISPOSITIVO_ONLINE}
    """)
    spark.sql("CACHE TABLE v_cache_dispositivos_online")
    cnt_dispositivo_online = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dispositivos_online").first().cnt
    log.info(f"Cache dispositivos online: {cnt_dispositivo_online} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de Cache dispositivos online: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cargar transacciones BGT - Madrid

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CARGANDO TRANSACCIONES AGREGADAS")
    log.info("=" * 80)
    
    log.info(f"Cargando transacciones Madrid (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_madrid AS
        SELECT 
            tps.src_system_id,
            tps.bet_ticket_id,
            tps.bgt_nodes_id,
            tps.bgt_node_channel_id,
            tps.product_cd as cod_product,
            tps.subproduct_cd as cod_subproduct,
            CAST(tps.is_arc AS INT) AS is_arc,
            tps.transactions_creation_date,
            SUM(tps.open_stakes) AS open_stakes,
            SUM(tps.lost_stakes) AS lost_stakes,
            SUM(tps.won_stakes) AS won_stakes,
            SUM(tps.cancelled_stakes) AS cancelled_stakes,
            SUM(tps.won_amount) AS won_amount,
            SUM(tps.bonus_amount) AS bonus_amount,
            SUM(tps.cancelled_amount) AS cancelled_amount,
            SUM(tps.real_won_amount) AS real_won_amount,
            SUM(tps.tax1_amount) AS tax1_amount,
            SUM(tps.tax2_amount) AS tax2_amount,
            SUM(tps.paid_out_tax1) AS paidout_tax1,
            SUM(tps.paid_out_tax2) AS paidout_tax2,
            SUM(tps.free_bet_open_stakes) AS fee_bet_open_stakes,
            SUM(tps.free_bet_lost_stakes) AS fee_bet_lost_stakes,
            SUM(tps.free_bet_won_stakes) AS fee_bet_won_stakes,
            SUM(tps.freebet_cancelled_stakes) AS fee_bet_cancelled_stakes,
            SUM(tps.free_bet_won_amount) AS fee_bet_won_amount,
            SUM(tps.free_bet_real_won_amount) AS fee_bet_real_won_amount,
            SUM(tps.freebet_cancelled_stakes) AS fee_bet_real_cancelled_stakes,
            SUM(tps.free_bet_tax1_amount) AS fee_bet_tax1_amount,
            SUM(tps.free_bet_tax2_amount) AS fee_bet_tax2_amount,
            SUM(tps.free_bonus_amount) AS fee_bet_free_bonus_amount
        FROM {TABLE_TRANSACTIONS_MADRID} tps
        INNER JOIN v_lookup_node_to_country lkp
          ON tps.bgt_nodes_id = lkp.bgt_nodes_id
          and tps.src_system_id = lkp.src_system_id
        WHERE tps.transactions_creation_date >= '{START_DATE}'
          AND tps.transactions_creation_date < '{END_DATE}'
        GROUP BY 
            tps.src_system_id,
            --tps.provider_id,
            tps.bet_ticket_id,
            tps.bgt_nodes_id,
            tps.product_cd,
            tps.subproduct_cd,
            tps.is_arc,
            tps.bgt_node_channel_id,
            tps.transactions_creation_date
    """)
    log.info("Vista v_transactions_madrid creada")
    
except Exception as e:
    log.error(f"ERROR cargando Madrid: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cargar transacciones BGT - Valencia

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CARGANDO TRANSACCIONES AGREGADAS")
    log.info("=" * 80)
    
    log.info(f"Cargando transacciones Madrid (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_valencia AS
        SELECT 
            tps.src_system_id,
            tps.bet_ticket_id,
            tps.bgt_nodes_id,
            tps.bgt_node_channel_id,
            tps.product_cd as cod_product,
            tps.subproduct_cd as cod_subproduct,
            CAST(tps.is_arc AS INT) AS is_arc,
            tps.transactions_creation_date,
            SUM(tps.open_stakes) AS open_stakes,
            SUM(tps.lost_stakes) AS lost_stakes,
            SUM(tps.won_stakes) AS won_stakes,
            SUM(tps.cancelled_stakes) AS cancelled_stakes,
            SUM(tps.won_amount) AS won_amount,
            SUM(tps.bonus_amount) AS bonus_amount,
            SUM(tps.cancelled_amount) AS cancelled_amount,
            SUM(tps.real_won_amount) AS real_won_amount,
            SUM(tps.tax1_amount) AS tax1_amount,
            SUM(tps.tax2_amount) AS tax2_amount,
            SUM(tps.paid_out_tax1) AS paidout_tax1,
            SUM(tps.paid_out_tax2) AS paidout_tax2,
            SUM(tps.free_bet_open_stakes) AS fee_bet_open_stakes,
            SUM(tps.free_bet_lost_stakes) AS fee_bet_lost_stakes,
            SUM(tps.free_bet_won_stakes) AS fee_bet_won_stakes,
            SUM(tps.freebet_cancelled_stakes) AS fee_bet_cancelled_stakes,
            SUM(tps.free_bet_won_amount) AS fee_bet_won_amount,
            SUM(tps.free_bet_real_won_amount) AS fee_bet_real_won_amount,
            SUM(tps.freebet_cancelled_stakes) AS fee_bet_real_cancelled_stakes,
            SUM(tps.free_bet_tax1_amount) AS fee_bet_tax1_amount,
            SUM(tps.free_bet_tax2_amount) AS fee_bet_tax2_amount,
            SUM(tps.free_bonus_amount) AS fee_bet_free_bonus_amount
        FROM {TABLE_TRANSACTIONS_VALENCIA} tps
        INNER JOIN v_lookup_node_to_country lkp
          ON tps.bgt_nodes_id = lkp.bgt_nodes_id
          and tps.src_system_id = lkp.src_system_id
        WHERE tps.transactions_creation_date >= '{START_DATE}'
          AND tps.transactions_creation_date < '{END_DATE}'
        GROUP BY 
            tps.src_system_id,
            tps.bet_ticket_id,
            tps.bgt_nodes_id,
            tps.product_cd,
            tps.subproduct_cd,
            tps.is_arc,
            tps.bgt_node_channel_id,
            tps.transactions_creation_date
    """)
    log.info("Vista v_transactions_madrid creada")
    
except Exception as e:
    log.error(f"ERROR cargando Madrid: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cargar transacciones BGT - Victoria

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CARGANDO TRANSACCIONES AGREGADAS")
    log.info("=" * 80)
    
    log.info(f"Cargando transacciones Madrid (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_victoria AS
        SELECT 
            tps.src_system_id,
            tps.bet_ticket_id,
            tps.bgt_nodes_id,
            tps.bgt_node_channel_id,
            tps.product_cd as cod_product,
            tps.subproduct_cd as cod_subproduct,
            CAST(tps.is_arc AS INT) AS is_arc,
            tps.transactions_creation_date,
            SUM(tps.open_stakes) AS open_stakes,
            SUM(tps.lost_stakes) AS lost_stakes,
            SUM(tps.won_stakes) AS won_stakes,
            SUM(tps.cancelled_stakes) AS cancelled_stakes,
            SUM(tps.won_amount) AS won_amount,
            SUM(tps.bonus_amount) AS bonus_amount,
            SUM(tps.cancelled_amount) AS cancelled_amount,
            SUM(tps.real_won_amount) AS real_won_amount,
            SUM(tps.tax1_amount) AS tax1_amount,
            SUM(tps.tax2_amount) AS tax2_amount,
            SUM(tps.paid_out_tax1) AS paidout_tax1,
            SUM(tps.paid_out_tax2) AS paidout_tax2,
            SUM(tps.free_bet_open_stakes) AS fee_bet_open_stakes,
            SUM(tps.free_bet_lost_stakes) AS fee_bet_lost_stakes,
            SUM(tps.free_bet_won_stakes) AS fee_bet_won_stakes,
            SUM(tps.freebet_cancelled_stakes) AS fee_bet_cancelled_stakes,
            SUM(tps.free_bet_won_amount) AS fee_bet_won_amount,
            SUM(tps.free_bet_real_won_amount) AS fee_bet_real_won_amount,
            SUM(tps.freebet_cancelled_stakes) AS fee_bet_real_cancelled_stakes,
            SUM(tps.free_bet_tax1_amount) AS fee_bet_tax1_amount,
            SUM(tps.free_bet_tax2_amount) AS fee_bet_tax2_amount,
            SUM(tps.free_bonus_amount) AS fee_bet_free_bonus_amount
        FROM {TABLE_TRANSACTIONS_VICTORIA} tps
        INNER JOIN v_lookup_node_to_country lkp
          ON tps.bgt_nodes_id = lkp.bgt_nodes_id
          and tps.src_system_id = lkp.src_system_id
        WHERE tps.transactions_creation_date >= '{START_DATE}'
          AND tps.transactions_creation_date < '{END_DATE}'
        GROUP BY 
            tps.src_system_id,
            tps.bet_ticket_id,
            tps.bgt_nodes_id,
            tps.product_cd,
            tps.subproduct_cd,
            tps.is_arc,
            tps.bgt_node_channel_id,
            tps.transactions_creation_date
    """)
    log.info("Vista v_transactions_madrid creada")
    
except Exception as e:
    log.error(f"ERROR cargando Madrid: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cargar transacciones Playtech

# COMMAND ----------

try:
    log.info(f"Cargando transacciones Playtech MX (país={COUNTRY}, esquema={SCHEMA})")
    
    if SCHEMA == 'online':
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_transactions_playtech AS
            SELECT 
                tps.id_system as src_system_id,
                tps.bet_id,
                tps.customer_node_id AS bgt_nodes_id,
                tps.customer_system_id AS node_system_id,
                tps.cod_product,
                tps.cod_subproduct,
                CAST(tps.is_arc AS INT) AS is_arc,
                tps.transaction_date,
                SUM(tps.open_stakes) AS open_stakes,
                SUM(tps.lost_stakes) AS lost_stakes,
                SUM(tps.won_stakes) AS won_stakes,
                SUM(tps.cancelled_stakes) AS cancelled_stakes,
                SUM(tps.won_amount) AS won_amount,
                NULL AS bonus_amount,
                SUM(tps.cancelled_amount) AS cancelled_amount,
                SUM(tps.real_won_amount) AS real_won_amount,
                NULL AS tax1_amount,
                NULL AS tax2_amount,
                NULL AS paidout_tax1,
                NULL AS paidout_tax2,
                SUM(tps.open_bonus_stakes) AS freebet_open_stakes,
                SUM(tps.lost_bonus_stakes) AS freebet_lost_stakes,
                SUM(tps.won_bonus_stakes) AS freebet_won_stakes,
                SUM(tps.cancelled_bonus_stakes) AS freebet_cancelled_stakes,
                SUM(tps.won_bonus_amount) AS freebet_won_amount,
                SUM(tps.cancelled_bonus_amount) AS freebet_cancelled_amount,
                SUM(tps.real_won_bonus_amount) AS freebet_real_won_amount,
                NULL AS freebet_tax1_amount,
                NULL AS freebet_tax2_amount,
                NULL AS free_bonus_amount
            FROM {TABLE_TRANSACTIONS_PLAYTECH} tps
            INNER JOIN {TABLE_TICKETS_HEADER_PLAYTECH} th
              ON tps.bet_id = th.bet_ticket_id
            INNER JOIN v_lookup_root_active_nodes lkp
              ON th.root_node_id = lkp.node_root_bgt_id
            WHERE tps.transaction_date >= '{START_DATE}'
              AND tps.transaction_date < '{END_DATE}'
            GROUP BY 
                tps.id_system,
                tps.bet_id,
                tps.customer_node_id,
                tps.customer_system_id,
                tps.cod_product,
                tps.cod_subproduct,
                tps.is_arc,
                tps.transaction_date
        """)
    else:
        log.info("Playtech saltado: solo aplica para esquema 'online'")
        spark.sql("""
            CREATE OR REPLACE TEMPORARY VIEW v_transactions_playtech AS
            SELECT 
                CAST(NULL AS INT) AS src_system_id,
                CAST(NULL AS INT) AS provider_id,
                CAST(NULL AS BIGINT) AS bet_id,
                CAST(NULL AS STRING) AS bgt_nodes_id,
                CAST(NULL AS INT) AS node_system_id,
                CAST(NULL AS INT) AS cod_product,
                CAST(NULL AS INT) AS cod_subproduct,
                CAST(NULL AS INT) AS is_arc,
                CAST(NULL AS TIMESTAMP) AS transaction_date,
                CAST(NULL AS DECIMAL(18,2)) AS open_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS lost_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS won_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS cancelled_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS won_amount,
                CAST(NULL AS DECIMAL(18,2)) AS bonus_amount,
                CAST(NULL AS DECIMAL(18,2)) AS cancelled_amount,
                CAST(NULL AS DECIMAL(18,2)) AS real_won_amount,
                CAST(NULL AS DECIMAL(18,2)) AS tax1_amount,
                CAST(NULL AS DECIMAL(18,2)) AS tax2_amount,
                CAST(NULL AS DECIMAL(18,2)) AS paidout_tax1,
                CAST(NULL AS DECIMAL(18,2)) AS paidout_tax2,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_open_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_lost_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_won_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_cancelled_stakes,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_won_amount,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_cancelled_amount,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_real_won_amount,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_tax1_amount,
                CAST(NULL AS DECIMAL(18,2)) AS freebet_tax2_amount,
                CAST(NULL AS DECIMAL(18,2)) AS free_bonus_amount
            WHERE 1=0
        """)
    
    log.info("Vista v_transactions_playtech creada")
    
except Exception as e:
    log.error(f"ERROR cargando Playtech: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Union de transacciones

# COMMAND ----------

try:
    log.info("Realizando UNION de transacciones")
    
    df_madrid = spark.table("v_transactions_madrid")
    df_valencia = spark.table("v_transactions_valencia")
    df_victoria = spark.table("v_transactions_victoria")
    df_playtech = spark.table("v_transactions_playtech")
    
    df_transactions_union = df_madrid.unionByName(df_valencia, allowMissingColumns=True) \
                                      .unionByName(df_victoria, allowMissingColumns=True) \
                                      .unionByName(df_playtech, allowMissingColumns=True)
    
    df_transactions_union.createOrReplaceTempView("v_transactions_all")
    
    cnt_transactions = spark.sql("SELECT COUNT(*) AS cnt FROM v_transactions_all").first().cnt
    log.info(f"Total transacciones: {cnt_transactions}")
    
except Exception as e:
    log.error(f"ERROR en UNION de transacciones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cruce con cabecera de tickets BGT

# COMMAND ----------

try:
    log.info("Cruzando transacciones con cabecera de tickets")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_with_header AS
        SELECT 
            t.src_system_id,
            -- t.provider_id,
            t.bet_ticket_id,
            t.bgt_nodes_id,
            t.node_system_id,
            t.cod_product,
            t.cod_subproduct,
            t.is_arc,
            t.transaction_date,
            
            -- Campos de cabecera
            COALESCE(tc.bet_ticket_creation_date, NULL) AS bet_ticket_creation_date,
            COALESCE(tc.bet_ticket_x, 0) AS bet_ticket_x,
            COALESCE(tc.bet_ticket_y, 0) AS bet_ticket_y,
            COALESCE(tc.bet_ticket_number_of_ways, 0) AS bet_ticket_number_of_ways,
            COALESCE(tc.bet_ticket_stake, 0) AS bet_ticket_stake,
            COALESCE(tc.initial_odd, 0) AS initial_odd,
            COALESCE(tc.settlement_odd, 0) AS settlement_odd,
            COALESCE(tc.bet_ticket_bank_leg, 0) AS bet_ticket_bank_leg,
            COALESCE(tc.bet_ticket_status, 0) AS bet_ticket_status,
            COALESCE(tc.id_sport, 0) AS id_sport,
            COALESCE(tc.is_payback, 0) AS is_payback,
            COALESCE(tc.is_freebet, 0) AS is_freebet,
            COALESCE(tc.bet_ticket_number_lines, 0) AS bet_ticket_number_lines,
            COALESCE(tc.id_bet_clasification, 0) AS id_bet_clasification,
            COALESCE(tc.has_improve_bet_prize, 0) AS has_improve_bet_prize,
            COALESCE(tc.bonus_id, 0) AS bonus_id,
            tc.bet_ticket_online_device,
            COALESCE(tc.generated_bonus_id, 0) AS generated_bonus_id,
            COALESCE(tc.bgt_nodes_id, 0) AS bgt_nodes_id_reassigned,
            
            -- Stakes
            COALESCE(t.open_stakes, 0) AS open_stakes,
            COALESCE(t.lost_stakes, 0) AS lost_stakes,
            COALESCE(t.won_stakes, 0) AS won_stakes,
            COALESCE(t.cancelled_stakes, 0) AS cancelled_stakes,
            COALESCE(t.won_amount, 0) AS won_amount,
            COALESCE(t.bonus_amount, 0) AS bonus_amount,
            COALESCE(t.cancelled_amount, 0) AS cancelled_amount,
            COALESCE(t.real_won_amount, 0) AS real_won_amount,
            COALESCE(t.tax1_amount, 0) AS tax1_amount,
            COALESCE(t.tax2_amount, 0) AS tax2_amount,
            COALESCE(t.paidout_tax1, 0) AS paidout_tax1,
            COALESCE(t.paidout_tax2, 0) AS paidout_tax2,
            COALESCE(t.freebet_open_stakes, 0) AS freebet_open_stakes,
            COALESCE(t.freebet_lost_stakes, 0) AS freebet_lost_stakes,
            COALESCE(t.freebet_won_stakes, 0) AS freebet_won_stakes,
            COALESCE(t.freebet_cancelled_stakes, 0) AS freebet_cancelled_stakes,
            COALESCE(t.freebet_won_amount, 0) AS freebet_won_amount,
            COALESCE(t.freebet_cancelled_amount, 0) AS freebet_cancelled_amount,
            COALESCE(t.freebet_real_won_amount, 0) AS freebet_real_won_amount,
            COALESCE(t.freebet_tax1_amount, 0) AS freebet_tax1_amount,
            COALESCE(t.freebet_tax2_amount, 0) AS freebet_tax2_amount,
            COALESCE(t.free_bonus_amount, 0) AS free_bonus_amount
            
        FROM v_transactions_all t
        LEFT JOIN (
            SELECT * FROM {TABLE_TICKETS_HEADER_MADRID}
            UNION ALL
            SELECT * FROM {TABLE_TICKETS_HEADER_VALENCIA}
            UNION ALL
            SELECT * FROM {TABLE_TICKETS_HEADER_VICTORIA}
        ) tc
        ON t.src_system_id = tc.src_system_id 
        AND t.bet_ticket_id = tc.bet_ticket_id
    """)
    
    log.info("Cruce con cabecera completado")
    
except Exception as e:
    log.error(f"ERROR en cruce con cabecera: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento y cálculo de tipo de ticket

# COMMAND ----------

try:
    log.info("Enriqueciendo transacciones y calculando tipo de ticket")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_enriched AS
        SELECT 
            t.*,
            
            -- Cálculo de tipo de ticket
            CASE 
                WHEN t.bet_ticket_x = 1 AND t.bet_ticket_bank_leg = 0 THEN 1
                WHEN COALESCE(t.bet_ticket_x, 0) = COALESCE(t.bet_ticket_y, 0) 
                     AND COALESCE(t.bet_ticket_x, 0) > 1 THEN
                    CASE 
                        WHEN COALESCE(t.bet_ticket_number_of_ways, 0) > 1 THEN 2
                        ELSE 3
                    END
                WHEN COALESCE(t.bet_ticket_x, 0) < COALESCE(t.bet_ticket_y, 0) 
                     AND COALESCE(t.bet_ticket_x, 0) >= 0 THEN 4
                WHEN COALESCE(t.bet_ticket_x, 0) > COALESCE(t.bet_ticket_y, 0) THEN 3
                ELSE 0
            END AS bet_ticket_type_id,

            -- Enriquecimiento desde dim_bet_feed
            p.id_product,

            -- Enriquecimiento desde dim_bet_status
            bs.bet_status_bgt_id,

            -- Enriquimecimiento desde dim_promotions
            pr.id_promotion,

            -- Enriquecimiento desde dim_promotions (generated)
            prg.id_promotion AS id_promotion_generated,

            -- Enrequecimiento desde dim_dispositivos_online
            do.id_online_device
            
        FROM v_transactions_with_header t
        LEFT JOIN v_cache_products p
          ON p.cod_product = t.cod_product
          AND p.cod_subproduct = t.cod_subproduct
        LEFT JOIN v_cache_ticket_status bs
          ON bs.id_bet_status = t.bet_ticket_status
        LEFT JOIN v_cache_promotions pr
          ON pr.promotion_id = t.promotion_id
          AND pr.src_system_id = t.src_system_id
        LEFT JOIN v_cache_promotions prg
          ON prg.promotion_id = t.bonus_id
          AND prg.src_system_id = t.src_system_id
        LEFT JOIN v_cache_dispositivos_online do
          ON do.online_device = t.bet_ticket_online_device

    """)
    
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_transactions_enriched").first().cnt
    log.info(f"Transacciones enriquecidas: {cnt_enriched}")
    
except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add audit columns

# COMMAND ----------

try:
    log.info(f"Preparando merge en {DST_FULL_TABLE_NAME}")
    
    df_source = spark.sql("SELECT * FROM v_transactions_enriched")
    df_source = df_source.repartition(200, *LST_KEY)
    
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info("Columnas de auditoría añadidas")
    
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
    
    log.info(f"Merge completado: {cnt_enriched} transacciones procesadas")
   
except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Actualización de checkpoint

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info("Actualizando checkpoint")
        
        max_datetime_key = spark.sql("SELECT MAX(transaction_datetime_key) AS mx FROM v_transactions_enriched").first().mx
        
        if max_datetime_key:
            max_date_str = datetime.strptime(str(max_datetime_key), '%Y%m%d%H').strftime('%Y-%m-%d %H:%M:%S')
            
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="TRANSACTIONS",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=max_date_str,
                column_name_data_date="transaction_datetime_key",
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date_str}")
    else:
        log.info(f"Checkpoint no actualizado (modo {MODE})")
        
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas y cachés")
    
    cache_tables = [
        "v_transactions_all",
        "v_transactions_enriched",
        "v_cache_nodos",
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except:
            pass
    
    temp_views = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country",
        "v_cache_nodos",
        "v_transactions_madrid",
        "v_transactions_valencia",
        "v_transactions_victoria",
        "v_transactions_playtech",
        "v_transactions_all",
        "v_transactions_with_header",
        "v_transactions_enriched"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except:
            pass
    
    log.info("Limpieza completada")
    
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
log.info(f"Transacciones procesadas: {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

