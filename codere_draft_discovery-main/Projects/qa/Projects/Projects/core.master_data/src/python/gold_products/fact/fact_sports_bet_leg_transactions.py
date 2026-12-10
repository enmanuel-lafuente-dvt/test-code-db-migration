# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Sports Bet Leg Transactions - Proceso Incremental
# MAGIC
# MAGIC Migración de los procedimientos SQL Server para la tabla de hechos de transacciones
# MAGIC a nivel pata (leg) de apuestas deportivas.
# MAGIC
# MAGIC Migración de: `[stg].[sp_GetFactTransaccionesPorPata_ADWH]`
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - BGT: Madrid, Valencia, Victoria
# MAGIC - Playtech MX (solo online)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Filtrar transacciones por período y país/esquema (via jerarquía de nodos BGT)
# MAGIC 2. Cruzar con cabecera de tickets a nivel pata (join inline por sistema)
# MAGIC 3. Nodo reasignado resuelto desde `bgt_reassigned_nodes_id` de leg_tickets (pre-calculado)
# MAGIC 4. Enriquecer con dimensiones disponibles
# MAGIC 5. Calcular tipo de ticket e is_maxicuota
# MAGIC 6. Merge en tabla destino
# MAGIC
# MAGIC **Destino:** enrch_products.{online|sportbook}.sports_bet_leg_transactions_{country}
# MAGIC
# MAGIC **Dimensiones desbloqueadas (activas desde esta versión):**
# MAGIC - `gold_products.online.dim_ticket_attributes` → AtributosTicket (id_atributos)
# MAGIC - `silver_staging.playtech.type_leg`           → TipoPata (id_tipo_pata)
# MAGIC - `silver_staging.bgt.sports_bgt_mapping`      → TraduccionSports (id_sport)
# MAGIC - `silver_staging.playtech.custom_mapping`     → TraduccionCustom (id_custom)
# MAGIC - `dim_bet_feed.subproduct_group`              → GrupoSubProducto (is_maxicuota) — resuelto vía join ya activo
# MAGIC
# MAGIC **Dimensiones pendientes (siguen comentadas):**
# MAGIC - `dim_eventos` → Event Hash Key (id_evento) — WIP compañero migrando Event Hash Key

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta
import builtins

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
dbutils.widgets.text("COUNTRY", "ESP")
dbutils.widgets.dropdown("SCHEMA", "sportbook", ["online", "sportbook"])

# COMMAND ----------

MODE      = dbutils.widgets.get("MODE")
DATE_INI  = dbutils.widgets.get("DATE_INI")
DATE_FIN  = dbutils.widgets.get("DATE_FIN")
COUNTRY   = dbutils.widgets.get("COUNTRY")
SCHEMA    = dbutils.widgets.get("SCHEMA")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# === TABLAS ORIGEN - TRANSACCIONES BGT (NIVEL PATA) ===
# Contienen importes a nivel ticket: open/won/lost/cancelled stakes, taxes
# Join con leg_tickets en (src_system_id, bet_ticket_id) → produce 1 fila por pata
TABLE_LEG_TRANSACTIONS_MADRID   = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_transactions_madrid"
TABLE_LEG_TRANSACTIONS_VALENCIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_transactions_valencia"
TABLE_LEG_TRANSACTIONS_VICTORIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_transactions_victoria"

# === TABLAS ORIGEN - CABECERA TICKETS BGT (NIVEL PATA) ===
# Contienen metadata a nivel pata: evento, mercado, producto, cuotas, nodo, etc.
# bgt_reassigned_nodes_id ya viene pre-calculado (= 0 si no hay reasignación)
TABLE_LEG_TICKETS_MADRID   = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_madrid"
TABLE_LEG_TICKETS_VALENCIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_valencia"
TABLE_LEG_TICKETS_VICTORIA = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_victoria"

# === TABLAS ORIGEN - PLAYTECH MX (NIVEL PATA) ===
TABLE_LEG_TRANSACTIONS_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_leg_transactions_mx"
TABLE_LEG_TICKETS_PLAYTECH      = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_leg_tickets_mx"

# === TABLAS DE LOOKUP PAÍS / ESQUEMA ===
TABLE_ROOT_ACTIVE_NODES_BGT        = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT             = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === TABLAS DE DIMENSIONES DISPONIBLES ===
TABLE_DIM_BET_STATUS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_bet_status"
TABLE_DIM_NODES      = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_BET_FEED   = f"{CATALOG_PREFIX}gold_products.online.dim_bet_feed"

# === DIMENSIONES DESBLOQUEADAS ===
TABLE_DIM_TICKET_ATTR  = f"{CATALOG_PREFIX}gold_products.online.dim_ticket_attributes"  # AtributosTicket
TABLE_DIM_BET_LEG_TYPE = f"{CATALOG_PREFIX}gold_products.online.dim_type_leg"            # TipoPata
TABLE_DIM_SPORTS_TRANS = f"{CATALOG_PREFIX}silver_staging.bgt.sports_bgt_mapping"       # TraduccionSports
TABLE_DIM_CUSTOM_TRANS = f"{CATALOG_PREFIX}silver_staging.bgt.custom_mapping"      # TraduccionCustom
# is_maxicuota resuelto usando p.subproduct_group del join activo TABLE_DIM_BET_FEED

# === DIMENSIONES PENDIENTES ===
# TABLE_DIM_EVENTOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_eventos"  # Event Hash Key — WIP compañero

# === DESTINO ===
DST_CATALOG         = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA          = SCHEMA
DST_TABLE           = f"sports_bet_leg_transactions_{COUNTRY.lower()}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge (identifican unívocamente una pata: sistema + resultado + tipo de pata)
LST_KEY = ["src_system_id", "results_id", "cod_bet_leg_types"]

# Checkpoint
SCHEMA_CHECKPOINT      = "config"
TABLE_NAME_CHECKPOINT  = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "end_date"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName   = f"{notebook_name}_{COUNTRY}_{SCHEMA}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH     = f"{ROOT_PATH_LOGS}/enrch/{SCHEMA}/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | SCHEMA={SCHEMA}")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN}")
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
        END_DATE   = fin

        start_dt = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        end_dt   = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")

        if start_dt > end_dt:
            raise ValueError("START_DATE > END_DATE")

        log.info(f"Modo ByDate: Reprocesando rango {START_DATE} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE = '1900-01-01 00:00:00'
        END_DATE   = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando todas las transacciones")

    else:  # Incremental
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name           = '{DST_SCHEMA}'
              AND table_name            = '{DST_TABLE}'
              AND column_name_data_date = '{CHECKPOINT_DATE_COLUMN}'
        """).first().last_date

        START_DATE = str(cp_result) if cp_result else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        END_DATE   = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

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
          ON CAST(r.src_system_id AS INT)     = CAST(m.src_system_id AS INT)
         AND CAST(r.node_root_bgt_id AS INT)  = CAST(m.node_root_bgt_id AS INT)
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
          ON an.src_system_id    = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """)

    cnt_lookup = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_node_to_country").first().cnt
    log.info(f"Nodos BGT mapeados para {COUNTRY}-{SCHEMA}: {cnt_lookup}")

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transacciones BGT - Madrid
# MAGIC
# MAGIC Join: leg_transactions (importes a nivel ticket) x leg_tickets (metadata a nivel pata)
# MAGIC en (src_system_id, bet_ticket_id) → una fila por pata.
# MAGIC
# MAGIC El nodo reasignado viene pre-calculado en `tc.bgt_reassigned_nodes_id` (0 = sin reasignación).
# MAGIC El surrogate key `id_nodo` se resuelve en el enriquecimiento vía dim_nodes.

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CARGANDO TRANSACCIONES BGT A NIVEL PATA")
    log.info("=" * 80)

    log.info(f"Cargando transacciones pata Madrid (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_leg_transactions_madrid AS
        SELECT
            t.src_system_id,
            CAST(t.bet_ticket_id AS BIGINT)                   AS ticket_id,
            CAST(0 AS INT)                                     AS provider_id,
            t.bet_ticket_creation_date                       AS end_date,
            tc.cod_results,
            tc.results_id,
            tc.bet_ticket_line                                 AS lines,
            -- tc.hashcode                                        AS hash_id_ticket,
            tc.cod_bet_leg_types,
            tc.bgt_nodes_id                                    AS cod_nodo,
            t.src_system_id                                    AS nodo_system_id,
            tc.bet_ticket_creation_date                        AS emission_date,
            tc.bet_ticket_x                                    AS x,
            tc.bet_ticket_y                                    AS y,
            tc.qty_single_bet                                  AS number_of_unit_bets,
            tc.bet_ticket_amount                               AS ticket_stake,
            tc.initial_multiplier                              AS initial_odd,
            tc.settlement_multiplier                           AS settlement_odd,
            CAST(tc.original_multiplier AS DECIMAL(18, 4))     AS original_odd,
            tc.settled_date                                    AS settlement_date,
            tc.cod_product,
            tc.cod_subproduct,
            tc.cod_event,
            CAST(tc.cod_combined_leg_type AS SMALLINT)         AS cod_bet_leg_type,
            tc.cod_market_type,
            COALESCE(tc.cod_custom, 0)                         AS cod_custom,
            tc.event_start_date,
            CAST(tc.complexity_leg_type AS TINYINT)            AS leg_complexity_type,
            CAST(tc.is_combined AS TINYINT)                    AS combined,
            tc.is_payback,
            CAST(tc.is_bank AS TINYINT)                        AS bank_legs,
            CAST(tc.cod_status AS SMALLINT)                    AS status,
            NULLIF(tc.bgt_reassigned_nodes_id, 0)              AS bgt_reassigned_nodes_id,
            t.open_stakes,
            t.won_stakes,
            t.lost_stakes,
            t.cancelled_stakes,
            t.won_amount,
            t.tax1_amount                                      AS federal_tax_amount,
            t.tax2_amount                                      AS local_tax_amount
        FROM {TABLE_LEG_TRANSACTIONS_MADRID} t
        INNER JOIN {TABLE_LEG_TICKETS_MADRID} tc
            ON  t.src_system_id = tc.src_system_id
            AND t.bet_ticket_id = tc.bet_ticket_id
        INNER JOIN v_lookup_node_to_country lkp
            ON tc.bgt_nodes_id = lkp.bgt_nodes_id
        WHERE t.bet_ticket_creation_date >= '{START_DATE}'
          AND t.bet_ticket_creation_date <= '{END_DATE}'
    """)
    log.info("Vista v_leg_transactions_madrid creada")

except Exception as e:
    log.error(f"ERROR cargando Madrid: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transacciones BGT - Valencia

# COMMAND ----------

try:
    log.info(f"Cargando transacciones pata Valencia (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_leg_transactions_valencia AS
        SELECT
            t.src_system_id,
            CAST(t.bet_ticket_id AS BIGINT)                   AS ticket_id,
            CAST(0 AS INT)                                     AS provider_id,
            t.bet_ticket_creation_date                     AS end_date,
            tc.cod_results,
            tc.results_id,
            tc.bet_ticket_line                                 AS lines,
            -- tc.hashcode                                        AS hash_id_ticket,
            tc.cod_bet_leg_types,
            tc.bgt_nodes_id                                    AS cod_nodo,
            t.src_system_id                                    AS nodo_system_id,
            tc.bet_ticket_creation_date                        AS emission_date,
            tc.bet_ticket_x                                    AS x,
            tc.bet_ticket_y                                    AS y,
            tc.qty_single_bet                                  AS number_of_unit_bets,
            tc.bet_ticket_amount                               AS ticket_stake,
            tc.initial_multiplier                              AS initial_odd,
            tc.settlement_multiplier                           AS settlement_odd,
            CAST(tc.original_multiplier AS DECIMAL(18, 4))     AS original_odd,
            tc.settled_date                                    AS settlement_date,
            tc.cod_product,
            tc.cod_subproduct,
            tc.cod_event,
            CAST(tc.cod_combined_leg_type AS SMALLINT)         AS cod_bet_leg_type,
            tc.cod_market_type,
            COALESCE(tc.cod_custom, 0)                         AS cod_custom,
            tc.event_start_date,
            CAST(tc.complexity_leg_type AS TINYINT)            AS leg_complexity_type,
            CAST(tc.is_combined AS TINYINT)                    AS combined,
            tc.is_payback,
            CAST(tc.is_bank AS TINYINT)                        AS bank_legs,
            CAST(tc.cod_status AS SMALLINT)                    AS status,
            NULLIF(tc.bgt_reassigned_nodes_id, 0)              AS bgt_reassigned_nodes_id,
            t.open_stakes,
            t.won_stakes,
            t.lost_stakes,
            t.cancelled_stakes,
            t.won_amount,
            t.tax1_amount                                      AS federal_tax_amount,
            t.tax2_amount                                      AS local_tax_amount
        FROM {TABLE_LEG_TRANSACTIONS_VALENCIA} t
        INNER JOIN {TABLE_LEG_TICKETS_VALENCIA} tc
            ON  t.src_system_id = tc.src_system_id
            AND t.bet_ticket_id = tc.bet_ticket_id
        INNER JOIN v_lookup_node_to_country lkp
            ON tc.bgt_nodes_id = lkp.bgt_nodes_id
        WHERE t.bet_ticket_creation_date >= '{START_DATE}'
          AND t.bet_ticket_creation_date <= '{END_DATE}'
    """)
    log.info("Vista v_leg_transactions_valencia creada")

except Exception as e:
    log.error(f"ERROR cargando Valencia: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transacciones BGT - Victoria

# COMMAND ----------

try:
    log.info(f"Cargando transacciones pata Victoria (país={COUNTRY}, esquema={SCHEMA})")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_leg_transactions_victoria AS
        SELECT
            t.src_system_id,
            CAST(t.bet_ticket_id AS BIGINT)                    AS ticket_id,
            CAST(0 AS INT)                                     AS provider_id,
            t.bet_ticket_creation_date                         AS end_date,
            tc.cod_results,
            tc.results_id,
            tc.bet_ticket_line                                 AS lines,
            -- tc.hashcode                                        AS hash_id_ticket,
            tc.cod_bet_leg_types,
            tc.bgt_nodes_id                                    AS cod_nodo,
            t.src_system_id                                    AS nodo_system_id,
            tc.bet_ticket_creation_date                        AS emission_date,
            tc.bet_ticket_x                                    AS x,
            tc.bet_ticket_y                                    AS y,
            tc.qty_single_bet                                  AS number_of_unit_bets,
            tc.bet_ticket_amount                               AS ticket_stake,
            tc.initial_multiplier                              AS initial_odd,
            tc.settlement_multiplier                           AS settlement_odd,
            CAST(tc.original_multiplier AS DECIMAL(18, 4))     AS original_odd,
            tc.settled_date                                    AS settlement_date,
            tc.cod_product,
            tc.cod_subproduct,
            tc.cod_event,
            CAST(tc.cod_combined_leg_type AS SMALLINT)         AS cod_bet_leg_type,
            tc.cod_market_type,
            COALESCE(tc.cod_custom, 0)                         AS cod_custom,
            tc.event_start_date,
            CAST(tc.complexity_leg_type AS TINYINT)            AS leg_complexity_type,
            CAST(tc.is_combined AS TINYINT)                    AS combined,
            tc.is_payback,
            CAST(tc.is_bank AS TINYINT)                        AS bank_legs,
            CAST(tc.cod_status AS SMALLINT)                    AS status,
            NULLIF(tc.bgt_reassigned_nodes_id, 0)              AS bgt_reassigned_nodes_id,
            t.open_stakes,
            t.won_stakes,
            t.lost_stakes,
            t.cancelled_stakes,
            t.won_amount,
            t.tax1_amount                                      AS federal_tax_amount,
            t.tax2_amount                                      AS local_tax_amount
        FROM {TABLE_LEG_TRANSACTIONS_VICTORIA} t
        INNER JOIN {TABLE_LEG_TICKETS_VICTORIA} tc
            ON  t.src_system_id = tc.src_system_id
            AND t.bet_ticket_id = tc.bet_ticket_id
        INNER JOIN v_lookup_node_to_country lkp
            ON tc.bgt_nodes_id = lkp.bgt_nodes_id
        WHERE t.bet_ticket_creation_date >= '{START_DATE}'
          AND t.bet_ticket_creation_date <= '{END_DATE}'
    """)
    log.info("Vista v_leg_transactions_victoria creada")

except Exception as e:
    log.error(f"ERROR cargando Victoria: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transacciones Playtech MX
# MAGIC
# MAGIC Playtech MX solo aplica para esquema `online`.
# MAGIC Para `sportbook` se genera una vista vacía tipada para que el UNION ALL sea compatible.
# MAGIC
# MAGIC TODO: Verificar nombres exactos de campos de las tablas Playtech cuando estén disponibles los schemas.

# COMMAND ----------

try:
    log.info(f"Cargando transacciones pata Playtech MX (país={COUNTRY}, esquema={SCHEMA})")

    if SCHEMA == "online":
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_leg_transactions_playtech AS
            SELECT
                CAST(t.system_id AS TINYINT)                 AS src_system_id,
                CAST(t.bet_ticket_id AS BIGINT)                   AS ticket_id,
                CAST(6 AS INT)                                 AS provider_id,
                t.end_date,
                tc.cod_results,
                tc.results_id                                  AS results_id,
                tc.lines,
                -- tc.hash_id_ticket,
                tc.cod_bet_leg_types,
                tc.customer_node_id                            AS cod_nodo,
                CAST(tc.customer_system_id AS TINYINT)        AS nodo_system_id,
                tc.settlement_date        AS emission_date,
                tc.bet_ticket_x AS x,
                tc.bet_ticket_y AS y,
                tc.unit_bets_number                                  AS number_of_unit_bets,
                tc.bet_ticket_amount                               AS ticket_stake,
                tc.initial_multiplier                              AS initial_odd,
                tc.settlement_multiplier                           AS settlement_odd,
                CAST(0 AS DECIMAL(18, 4))                      AS original_odd,
                tc.settlement_date,
                tc.cod_product,
                tc.cod_subproduct,
                tc.cod_event,
                CAST(tc.cod_bet_leg_types AS SMALLINT)          AS cod_bet_leg_type,
                tc.cod_market_type,
                COALESCE(tc.cod_custom, 0)                     AS cod_custom,
                tc.event_start_date,
                CAST(tc.complexity_type AS TINYINT)        AS leg_complexity_type,
                CAST(tc.cod_combined_leg_type AS TINYINT)                   AS combined,
                COALESCE(tc.is_payback, 0)                     AS is_payback,
                CAST(COALESCE(tc.bank_legs, 0) AS TINYINT)    AS bank_legs,
                CAST(COALESCE(tc.cod_status, 3000) AS SMALLINT)   AS status,
                CAST(NULL AS INT)                               AS bgt_reassigned_nodes_id,
                t.open_stakes,
                t.won_stakes,
                t.lost_stakes,
                t.cancelled_stakes,
                t.won_amount,
                CAST(0 AS DECIMAL(18, 4))                      AS federal_tax_amount,
                CAST(0 AS DECIMAL(18, 4))                      AS local_tax_amount
            FROM {TABLE_LEG_TRANSACTIONS_PLAYTECH} t
            INNER JOIN {TABLE_LEG_TICKETS_PLAYTECH} tc
                ON  t.system_id   = tc.src_system_id
                AND t.bet_ticket_id    = tc.bet_ticket_id
                AND t.betslip_id  = tc.betslip_id
                AND t.leg_number   = tc.leg_number
                AND t.part_number  = tc.part_number
            INNER JOIN v_lookup_root_active_nodes lkp
                ON tc.root_node_id = lkp.node_root_bgt_id
            WHERE t.end_date >= '{START_DATE}'
              AND t.end_date <= '{END_DATE}'
        """)
    else:
        log.info("Playtech saltado: solo aplica para esquema 'online'")
        spark.sql("""
            CREATE OR REPLACE TEMPORARY VIEW v_leg_transactions_playtech AS
            SELECT
                CAST(NULL AS TINYINT)        AS src_system_id,
                CAST(NULL AS BIGINT)         AS ticket_id,
                CAST(NULL AS INT)            AS provider_id,
                CAST(NULL AS TIMESTAMP)      AS end_date,
                CAST(NULL AS INT)            AS cod_results,
                CAST(NULL AS BIGINT)         AS results_id,
                CAST(NULL AS BIGINT)         AS lines,
                CAST(NULL AS STRING)         AS hash_id_ticket,
                CAST(NULL AS BIGINT)         AS cod_bet_leg_types,
                CAST(NULL AS INT)            AS cod_nodo,
                CAST(NULL AS TINYINT)        AS nodo_system_id,
                CAST(NULL AS TIMESTAMP)      AS emission_date,
                CAST(NULL AS INT)            AS x,
                CAST(NULL AS INT)            AS y,
                CAST(NULL AS INT)            AS number_of_unit_bets,
                CAST(NULL AS DECIMAL(28, 6)) AS ticket_stake,
                CAST(NULL AS DECIMAL(10, 0)) AS initial_odd,
                CAST(NULL AS DECIMAL(10, 0)) AS settlement_odd,
                CAST(NULL AS DECIMAL(18, 4)) AS original_odd,
                CAST(NULL AS TIMESTAMP)      AS settlement_date,
                CAST(NULL AS INT)            AS cod_product,
                CAST(NULL AS INT)            AS cod_subproduct,
                CAST(NULL AS BIGINT)         AS cod_event,
                CAST(NULL AS SMALLINT)       AS cod_bet_leg_type,
                CAST(NULL AS INT)            AS cod_market_type,
                CAST(NULL AS INT)            AS cod_custom,
                CAST(NULL AS TIMESTAMP)      AS event_start_date,
                CAST(NULL AS TINYINT)        AS leg_complexity_type,
                CAST(NULL AS TINYINT)        AS combined,
                CAST(NULL AS INT)            AS is_payback,
                CAST(NULL AS TINYINT)        AS bank_legs,
                CAST(NULL AS SMALLINT)       AS status,
                CAST(NULL AS INT)            AS bgt_reassigned_nodes_id,
                CAST(NULL AS BIGINT)         AS open_stakes,
                CAST(NULL AS BIGINT)         AS won_stakes,
                CAST(NULL AS BIGINT)         AS lost_stakes,
                CAST(NULL AS BIGINT)         AS cancelled_stakes,
                CAST(NULL AS BIGINT)         AS won_amount,
                CAST(NULL AS DECIMAL(18, 4)) AS federal_tax_amount,
                CAST(NULL AS DECIMAL(18, 4)) AS local_tax_amount
            WHERE 1 = 0
        """)

    log.info("Vista v_leg_transactions_playtech creada")

except Exception as e:
    log.error(f"ERROR cargando Playtech: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Union de transacciones

# COMMAND ----------

try:
    log.info("Realizando UNION de transacciones pata")

    df_madrid   = spark.table("v_leg_transactions_madrid")
    df_valencia = spark.table("v_leg_transactions_valencia")
    df_victoria = spark.table("v_leg_transactions_victoria")
    df_playtech = spark.table("v_leg_transactions_playtech")

    df_leg_union = (
        df_madrid
        .unionByName(df_valencia, allowMissingColumns=True)
        .unionByName(df_victoria, allowMissingColumns=True)
        .unionByName(df_playtech, allowMissingColumns=True)
    )

    df_leg_union.createOrReplaceTempView("v_leg_transactions_all")

    cnt_transactions = spark.sql("SELECT COUNT(*) AS cnt FROM v_leg_transactions_all").first().cnt
    log.info(f"Total transacciones pata: {cnt_transactions}")

except Exception as e:
    log.error(f"ERROR en UNION de transacciones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento
# MAGIC
# MAGIC NodoReasignado: `bgt_reassigned_nodes_id` viene pre-calculado en leg_tickets (0 = sin reasignación).
# MAGIC Se hacen dos joins a dim_nodes: uno para el nodo original (cod_nodo) y otro para el reasignado.
# MAGIC El campo `id_nodo` final usa COALESCE(reasignado, original).

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("ENRIQUECIMIENTO Y CÁLCULOS")
    log.info("=" * 80)

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_leg_transactions_enriched AS
        SELECT

            -- ================================================================
            -- CAMPOS BASE DE LA TRANSACCIÓN
            -- ================================================================
            t.src_system_id,
            t.ticket_id,
            t.provider_id,
            t.end_date,
            CAST(DATE_FORMAT(t.end_date, 'yyyyMMddHH') AS INT) AS transaction_datetime_key,
            t.cod_results,
            t.results_id,
            t.lines,
            -- t.hash_id_ticket,
            t.cod_bet_leg_types,
            t.cod_nodo,
            t.nodo_system_id,
            t.emission_date,
            t.x,
            t.y,
            t.number_of_unit_bets,
            t.ticket_stake,
            t.initial_odd,
            t.settlement_odd,
            t.original_odd,
            t.settlement_date,
            t.cod_product,
            t.cod_subproduct,
            t.cod_event,
            t.cod_bet_leg_type,
            t.cod_market_type,
            t.cod_custom,
            t.event_start_date,
            t.leg_complexity_type,
            t.combined,
            t.is_payback,
            t.bank_legs,
            t.status,
            t.bgt_reassigned_nodes_id  AS reassigned_node_code,

            -- ================================================================
            -- IMPORTES
            -- ================================================================
            t.open_stakes,
            t.won_stakes,
            t.lost_stakes,
            t.cancelled_stakes,
            t.won_amount,
            t.federal_tax_amount,
            t.local_tax_amount,

            -- ================================================================
            -- TIPO DE TICKET
            -- Lógica actualizada (jtejada: 20250624 BAUDD-2792):
            --   1 = Simple      (x=1 y sin bank legs)
            --   2 = Múltiple    (x=y>1 y number_of_unit_bets>1)
            --   3 = Sistema     (x=y>1 y number_of_unit_bets<=1, o x>y)
            --   4 = Combinada   (x<y)
            -- ================================================================
            CASE
                WHEN t.x = 1 AND t.bank_legs = 0 THEN 1
                WHEN COALESCE(t.x, 0) = COALESCE(t.y, 0) AND COALESCE(t.x, 0) > 1 THEN
                    CASE
                        WHEN COALESCE(t.number_of_unit_bets, 0) > 1 THEN 2
                        ELSE 3
                    END
                WHEN COALESCE(t.x, 0) < COALESCE(t.y, 0) AND COALESCE(t.x, 0) >= 0 THEN 4
                ELSE 0
            END AS ticket_type_id,

            -- ================================================================
            -- IS_MAXICUOTA
            -- Condición original SQL:
            --   iif( isnull(original_odd, 0) = 0, 0,
            --        iif( round(initial_odd, 2) > round(original_odd, 2)
            --             AND subproduct_group = 'Prepartido', 1, 0))
            -- Resuelto usando p.subproduct_group desde dim_bet_feed (join ya activo).
            -- ================================================================
            CASE
                WHEN COALESCE(t.original_odd, 0) = 0 THEN 0
                WHEN ROUND(t.initial_odd, 2) > ROUND(t.original_odd, 2)
                     AND p.subproduct_group = 'Prepartido' THEN 1
                ELSE 0
            END AS is_maxicuota,

            -- ================================================================
            -- NODO REASIGNADO
            -- bgt_reassigned_nodes_id viene pre-calculado en leg_tickets (NULL = sin reasignación).
            -- Se resuelve a id_nodo via dim_nodes con dos joins:
            --   dn_original  → surrogate key del nodo original
            --   dn_reasigned → surrogate key del nodo reasignado (cuando existe)
            -- id_nodo final: COALESCE(reasignado, original, 0)
            -- ================================================================
            COALESCE(dn_reasigned.id_node, dn_original.id_node, 0) AS id_node,

            -- ================================================================
            -- ENRIQUECIMIENTO - DIMENSIONES DISPONIBLES
            -- ================================================================

            -- Estado de apuesta → surrogate key
            COALESCE(bs.id_bet_status, 0)   AS id_bet_status,

            -- Producto → surrogate key
            COALESCE(p.id_product, 0)       AS id_product,

            -- ================================================================
            -- ENRIQUECIMIENTO - DIMENSIONES DESBLOQUEADAS
            -- ================================================================

            -- AtributosTicket → surrogate key
            -- Tabla: gold_products.online.dim_ticket_attributes
            -- Cruce: be_x=x, be_y=y, be_number_of_ways=number_of_unit_bets, bank_legs=bank_legs
            COALESCE(at.id_attributes, 0)   AS id_atributos,

            -- TipoPata → surrogate key
            -- Tabla: silver_staging.playtech.type_leg
            -- Cruce: leg_type_code=cod_bet_leg_type, is_combined=combined
            COALESCE(tp.leg_type_id, 0)     AS id_tipo_pata,

            -- TraduccionSports → dim_sport_id a partir de cod_event (equivalente CodSports BGT)
            -- Tabla: silver_staging.bgt.sports_bgt_mapping
            -- Cruce: sport_bgt_code=CAST(cod_event AS BIGINT)
            COALESCE(ts.dim_sport_id, 0)    AS id_sport,

            -- TraduccionCustom → custom_id a partir de cod_custom
            -- Tabla: silver_staging.playtech.custom_mapping
            -- Cruce: custom_id=CAST(cod_custom AS BIGINT)
            COALESCE(tc_custom.custom_id, 0) AS id_custom,

            -- ================================================================
            -- ENRIQUECIMIENTO - DIMENSIONES PENDIENTES (COMENTADAS)
            -- ================================================================

            -- Event Hash Key
            -- Lógica original SQL: busca IdEvento cruzando por $sq_row_hash_key en
            -- dimensiones.eventos filtrando por EventStartDateSubKey >= MinEvento.
            -- MinEvento se calculaba previamente como:
            --   CAST(DATE_FORMAT(MIN(event_start_date), 'yyyyMMdd') AS BIGINT) * 100
            -- TODO: descomentar y ajustar cuando dim_eventos esté disponible
            -- LEFT JOIN {DST_CATALOG}.sportbook.dim_eventos ev
            --     ON  ev.sq_row_hash_key = t.hash_id_ticket
            --     AND (
            --           (t.src_system_id <> 13 AND ev.src_system_id <> 13 AND ev.event_start_date_sub_key >= {{min_evento_bgt}})
            --        OR (t.src_system_id  = 13 AND ev.src_system_id  = 13 AND ev.event_start_date_sub_key >= {{min_evento_pt}})
            --     )
            -- COALESCE(ev.id_evento, 0) AS id_evento,
            CAST(0 AS BIGINT) AS id_evento

        FROM v_leg_transactions_all t

        -- ================================================================
        -- JOIN: Nodo original → surrogate key via dim_nodes
        -- ================================================================
        LEFT JOIN {TABLE_DIM_NODES} dn_original
            ON  dn_original.id_terminal = t.cod_nodo
            AND dn_original.system_id = t.src_system_id
            AND dn_original.id_node         <> 0

        -- ================================================================
        -- JOIN: Nodo reasignado → surrogate key via dim_nodes
        -- Solo aplica cuando bgt_reassigned_nodes_id no es NULL
        -- ================================================================
        LEFT JOIN {TABLE_DIM_NODES} dn_reasigned
            ON  t.bgt_reassigned_nodes_id   IS NOT NULL
            AND dn_reasigned.id_terminal = t.bgt_reassigned_nodes_id
            AND dn_reasigned.system_id    = t.src_system_id
            AND dn_reasigned.id_node        <> 0

        LEFT JOIN {TABLE_DIM_BET_STATUS} bs
            ON bs.id_bet_status = t.status

        LEFT JOIN {TABLE_DIM_BET_FEED} p
            ON  p.cod_product    = t.cod_product
            AND p.cod_subproduct = t.cod_subproduct

        LEFT JOIN {TABLE_DIM_TICKET_ATTR} at
            ON  at.be_x              = t.x
            AND at.be_y              = t.y
            AND at.be_number_of_ways = t.number_of_unit_bets
            AND at.bank_legs         = t.bank_legs

        LEFT JOIN {TABLE_DIM_BET_LEG_TYPE} tp
            ON  tp.leg_type_code = t.cod_bet_leg_type
            AND tp.is_combined   = t.combined

        LEFT JOIN {TABLE_DIM_SPORTS_TRANS} ts
            ON ts.sport_bgt_code = CAST(t.cod_event AS BIGINT)

        LEFT JOIN {TABLE_DIM_CUSTOM_TRANS} tc_custom
            ON tc_custom.custom_id = CAST(t.cod_custom AS BIGINT)
    """)

    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_leg_transactions_enriched").first().cnt
    log.info(f"Transacciones pata enriquecidas: {cnt_enriched}")

except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge en tabla destino

# COMMAND ----------

try:
    log.info(f"Preparando merge en {DST_FULL_TABLE_NAME}")

    df_source = spark.sql("SELECT * FROM v_leg_transactions_enriched")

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
    if MODE == "Incremental" and cnt_enriched > 0:
        log.info("Actualizando checkpoint")

        max_datetime_key = spark.sql("SELECT MAX(transaction_datetime_key) AS mx FROM v_leg_transactions_enriched").first().mx

        if max_datetime_key:
            max_date_str = datetime.strptime(str(max_datetime_key), "%Y%m%d%H").strftime("%Y-%m-%d %H:%M:%S")

            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="SPORTS_BET_LEG_TRANSACTIONS",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id="",
                last_data_date=max_date_str,
                column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date_str}")
    else:
        log.info(f"Checkpoint no actualizado (modo {MODE} o sin registros)")

except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas y cachés")

    cache_tables = [
        "v_leg_transactions_all",
        "v_leg_transactions_enriched",
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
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
        "v_leg_transactions_madrid",
        "v_leg_transactions_valencia",
        "v_leg_transactions_victoria",
        "v_leg_transactions_playtech",
        "v_leg_transactions_all",
        "v_leg_transactions_enriched",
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
log.info(f"País:                       {COUNTRY}")
log.info(f"Esquema:                    {SCHEMA}")
log.info(f"Modo:                       {MODE}")
log.info(f"Rango:                      {START_DATE} -> {END_DATE}")
log.info(f"Transacciones procesadas:   {cnt_enriched}")
log.info(f"Tabla destino:              {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
