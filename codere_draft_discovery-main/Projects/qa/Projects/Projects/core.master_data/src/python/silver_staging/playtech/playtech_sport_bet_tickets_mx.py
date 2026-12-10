# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Incremental")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "")  # Para modo ByDate
dbutils.widgets.text("DATE_FIN", "")  # Para modo ByDate

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_PLACED_BETS_FEED = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets_feed"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"

TABLE_BET_TYPE_CODES = f"{CATALOG_PREFIX}silver_playtech.genbet.bet_type_codes"
TABLE_PRODUCT_FEED_MAPPING = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_product_feed_mapping_mx"
TABLE_SPORTS_MAPPING = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sports_mapping_mx"

TABLE_PLAYTECH_NODES = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"

DST_TABLE = "playtech_sport_bet_tickets_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['bet_ticket_id', 'betslip_id', 'cust_bet_id']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
PRIMARY_KEY = "bet_ticket_id"  # Campo para el checkpoint

# Definir valores constantes
NODO_ROOT_ID = 23749  # Nodo Online Mexico
SISTEMA_ID = 13  # Sistema ID para México
SISTEMA_ID_SPAIN = 1 #Sistema ID para España - Madrid

# COMMAND ----------

spark.sql(f""" drop table if exists {DST_FULL_TABLE_NAME}""")

# COMMAND ----------

# Obtener parámetros de zona horaria con comillas incluidas
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# Para España (sistema 1)
SPAIN_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID_SPAIN}
""").collect()[0]['tz']

# Para América/México (sistema 13)  
MEXICO_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID}
""").collect()[0]['tz']

# COMMAND ----------

# Parámetros de tablas temporales (prefijo aux_)
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = [
    "01_ticket_headers",
    "02_product_classification",
    "03_statistics",
    "04_resolutions",
    "05_timezone",
    "06_final_enriched"
]

# Crear schema si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tablas temporales de ejecuciones anteriores
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/playtech/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE: {MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXISTS CHECKPOINT IN CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN CREATED OR ALREADY EXISTS")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT FOR {DST_FULL_TABLE_NAME}")
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), CAST('1900-01-01' AS TIMESTAMP)) AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        START_DATE = str(last_checkpoint_value)
        
        # query devuelve directamente la fecha máxima
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS} 
                WHERE cr_date >= '{START_DATE}'
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
                WHERE modification_bets_date >= '{START_DATE}'
            )
        """).first().max_date
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        # Inicializar fechas
        START_DATE = None
        END_DATE = None 
        if DATE_INI_str != 'null' and DATE_INI_str != '' and DATE_FIN_str != 'null' and DATE_FIN_str != '': 
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")   
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        START_DATE = '1900-01-01'
        
        # Para Full: sin filtro WHERE
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS}
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
                UNION ALL
                SELECT MAX(settled_at) as fecha FROM {TABLE_SETTLED_BETS}
            )
        """).first().max_date
    
    # Convertir a string si es necesario
    END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())
    
    log.info(f"Processing data from {START_DATE} to {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Datos iniciales del ticket

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Datos iniciales del ticket")
    
    # CAMBIO: Usar cr_date y modification_bets_date en lugar de audit_modification_date
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_01_ticket_headers AS
        SELECT
            pb.cr_date AS bet_ticket_creation_date,
            pb.modification_bets_date AS bet_ticket_modification_date,
            pb.stake AS bet_ticket_stake,
            pb.bet_id AS bet_ticket_id,
            pb.cust_id AS cust_bet_id,
            pb.betslip_id AS betslip_id,
            
            IF(COALESCE(pb.bonus_stake_used, 0) != 0, 1, 
            IF(COALESCE(pb.bonus_bal_stake, 0) != 0, 2, 0)) AS cod_bonus_type,
            
            CASE 
                WHEN COALESCE(pb.bonus_stake_used, 0) != 0 THEN 'FREEBET'
                WHEN COALESCE(pb.bonus_bal_stake, 0) != 0 THEN 'BONUS_BALANCE'
                ELSE 'N/A' 
            END AS bonus_type,
            
            pb.bonus_bal_stake AS bonus_balance_used_amount,
            pb.bonus_stake_used AS bonus_used_amount,
            btc.numproncomb AS bet_ticket_x,
            
            CAST(COALESCE(pb.bonus_stake_used, 0) != 0 AS BOOLEAN) AS is_freebet,
            
            pb.num_lines AS unit_bets_number,
            pb.sq_execution_id,
            pb.leg_no,
            pb.part_no,
            pb.stake_per_line,
            pb.bonus_stake_used,
            pb.is_inplay,
            pb.cr_date,  
            pb.modification_bets_date 
            
        FROM {TABLE_PLACED_BETS} pb
        INNER JOIN {TABLE_BET_TYPE_CODES} btc
            ON pb.bet_type = btc.code
        WHERE 
            (
                pb.cr_date > CAST('{START_DATE}' AS TIMESTAMP) 
                OR pb.modification_bets_date > CAST('{START_DATE}' AS TIMESTAMP)
                OR EXISTS (
                    SELECT 1 FROM {TABLE_SETTLED_BETS} sb
                    WHERE sb.bet_id = pb.bet_id
                        AND sb.leg_no = pb.leg_no
                        AND sb.part_no = pb.part_no
                        AND sb.settled_at > CAST('{START_DATE}' AS TIMESTAMP)
                        AND sb.settled_at <= CAST('{END_DATE}' AS TIMESTAMP)
                )
            )
            AND (
                pb.cr_date <= CAST('{END_DATE}' AS TIMESTAMP) 
                OR pb.modification_bets_date <= CAST('{END_DATE}' AS TIMESTAMP)
                OR EXISTS (
                    SELECT 1 FROM {TABLE_SETTLED_BETS} sb
                    WHERE sb.bet_id = pb.bet_id
                        AND sb.leg_no = pb.leg_no
                        AND sb.part_no = pb.part_no
                        AND sb.settled_at > CAST('{START_DATE}' AS TIMESTAMP)
                        AND sb.settled_at <= CAST('{END_DATE}' AS TIMESTAMP)
                )
            )
            AND pb.leg_no = 0
            AND pb.part_no = 0
            AND pb.bet_status <> 'X'
            AND (COALESCE(pb.stake, 0.0) - COALESCE(pb.bonus_bal_stake, 0.0)) <> 0.0
    """)
    
    log.info(f"Vista 1 created successfully with")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Mapeo de productos (ajustada para tickets modificados)

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Mapeo de productos")
    
    # Esta vista se filtra por los tickets ya filtrados en Vista 1
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_02_product_classification AS
        WITH clasificacion_tickets AS (
            -- Orden 1: Match por Class_Id
            SELECT 
                tf.product_code AS cod_product,
                tf.subproduct_code AS cod_subproduct,
                pbf.sb_class_id AS id_ticket_classification,
                1 AS Orden,
                pbf.prc_feeds,
                pbf.is_inplay,
                pbf.mng_feed,
                pb.bet_ticket_id,
                pb.betslip_id,
                pb.leg_no,
                pb.part_no
            FROM {TABLE_PLACED_BETS_FEED} pbf
            INNER JOIN {TABLE_PRODUCT_FEED_MAPPING} tf
                ON tf.class_id = pbf.sb_class_id
            INNER JOIN {TMP}_01_ticket_headers pb
                ON pb.bet_ticket_id = pbf.bet_id 
                AND pb.betslip_id = pbf.betslip_id
                AND pb.leg_no = pbf.leg_no 
                AND pb.part_no = pbf.part_no
            
            UNION ALL
            
            -- Orden 2: Match para GREY y HORS
            SELECT 
                tf.product_code AS cod_product,
                tf.subproduct_code AS cod_subproduct,
                pbf.sb_class_id AS id_ticket_classification,
                2 AS Orden,
                pbf.prc_feeds,
                pbf.is_inplay,
                pbf.mng_feed,
                pb.bet_ticket_id,
                pb.betslip_id,
                pb.leg_no,
                pb.part_no
            FROM {TABLE_PLACED_BETS_FEED} pbf
            INNER JOIN {TABLE_PRODUCT_FEED_MAPPING} tf
                ON COALESCE(pbf.prc_feeds, '1') = COALESCE(tf.prc_feeds, '1')
                AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
                AND COALESCE(pbf.mng_feed, '1') = COALESCE(tf.mng_feed, '1')
                AND COALESCE(pbf.sport_code, '1') = COALESCE(tf.sport_code, '1')
            INNER JOIN {TMP}_01_ticket_headers pb
                ON pb.bet_ticket_id = pbf.bet_id 
                AND pb.betslip_id = pbf.betslip_id
                AND pb.leg_no = pbf.leg_no 
                AND pb.part_no = pbf.part_no
            WHERE COALESCE(pbf.sport_code, '1') IN ('GREY', 'HORS')
                AND COALESCE(tf.sport_code, '1') IN ('GREY', 'HORS')
            
            UNION ALL
            
            -- Orden 3: Match general
            SELECT 
                tf.product_code AS cod_product,
                tf.subproduct_code AS cod_subproduct,
                pbf.sb_class_id AS id_ticket_classification,
                3 AS Orden,
                pbf.prc_feeds,
                pbf.is_inplay,
                pbf.mng_feed,
                pb.bet_ticket_id,
                pb.betslip_id,
                pb.leg_no,
                pb.part_no
            FROM {TABLE_PLACED_BETS_FEED} pbf
            INNER JOIN {TABLE_PRODUCT_FEED_MAPPING} tf
                ON COALESCE(pbf.prc_feeds, '1') = COALESCE(tf.prc_feeds, '1')
                AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
                AND COALESCE(pbf.mng_feed, '1') = COALESCE(tf.mng_feed, '1')
            INNER JOIN {TMP}_01_ticket_headers pb
                ON pb.bet_ticket_id = pbf.bet_id 
                AND pb.betslip_id = pbf.betslip_id
                AND pb.leg_no = pbf.leg_no 
                AND pb.part_no = pbf.part_no
            WHERE COALESCE(pbf.sport_code, '1') NOT IN ('GREY', 'HORS')
                AND COALESCE(tf.sport_code, '1') NOT IN ('GREY', 'HORS')
        )
        SELECT 
            cod_product,
            cod_subproduct,
            Orden,
            bet_ticket_id,
            betslip_id,
            leg_no,
            part_no,
            MAX(Orden) OVER (PARTITION BY bet_ticket_id, betslip_id, leg_no, part_no) AS MaxOrden
        FROM clasificacion_tickets
        GROUP BY 
            cod_product,
            cod_subproduct,
            Orden,
            bet_ticket_id,
            betslip_id,
            leg_no,
            part_no
    """)
    
    log.info(f"Vista 2 created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Cálculos y estadísticas

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Cálculos y estadísticas")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_03_statistics AS
        WITH bet_aggregations AS (
            SELECT 
                aux.bet_id,
                aux.stake_per_line,
                aux.dec_prc,
                aux.ev_id,
                aux.num_lines,
                aux.sport_code,
                btc.numproncomb,
                ts.dim_sport_id,
                ts.sport_playtech_genbet_code
            FROM {TABLE_PLACED_BETS} aux
            INNER JOIN {TMP}_01_ticket_headers pb
                ON pb.bet_ticket_id = aux.bet_id
            LEFT JOIN {TABLE_SPORTS_MAPPING} ts
                ON aux.sport_code = ts.sport_playtech_code
            LEFT JOIN {TABLE_BET_TYPE_CODES} btc
                ON aux.bet_type = btc.code
        )
        SELECT
            bet_id AS bet_ticket_id,
            SUM(stake_per_line * dec_prc) AS PremioPotencial,
            
            CAST(
                CASE 
                    WHEN MIN(numproncomb) = 1 AND COUNT(*) = 1 
                        THEN SUM(dec_prc)
                    WHEN MIN(numproncomb) = COUNT(DISTINCT ev_id) 
                        AND MIN(numproncomb) > 1 
                        AND MIN(num_lines) < 2 
                        THEN COALESCE(EXP(SUM(LOG(ABS(NULLIF(dec_prc, 0.0))))), 0.0)
                    ELSE AVG(dec_prc)
                END AS DECIMAL(38,6)
            ) AS initial_multiplier,
            
            COUNT(DISTINCT ev_id) AS NumEvents,
            COUNT(*) AS NumLegs,
            COUNT(DISTINCT sport_code) AS sport_number,
            
            CASE 
                WHEN MIN(sport_code) = 'SPEC' THEN 40
                ELSE MIN(dim_sport_id) 
            END AS id_sport,
            
            CASE 
                WHEN MIN(sport_code) = 'SPEC' THEN 1844138800
                ELSE MIN(sport_playtech_genbet_code) 
            END AS sport_id
            
        FROM bet_aggregations
        GROUP BY bet_id
    """)
    
    log.info(f"Vista 3 created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Liquidación y pagos

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Liquidación y pagos")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_04_resolutions AS
        WITH latest_settlements AS (
            SELECT 
                bet_id,
                leg_no,
                part_no,
                cust_id,
                MAX(settled_at) AS max_settled_at
            FROM {TABLE_SETTLED_BETS}
            WHERE leg_no = 0 AND part_no = 0
            GROUP BY bet_id, leg_no, part_no, cust_id
        )
        SELECT
            sb.settled_at AS settlement_utc_date,
            
            CASE WHEN COALESCE(sb.cash_out_stake, 0.0) + COALESCE(sb.cash_out_win, 0.0) > 0 THEN 1 ELSE 0 END AS is_payback,
            
            CASE 
                WHEN sb.num_lines_lose > 0 
                THEN COALESCE(sb.num_lines_lose, 0.0) * COALESCE(pb.stake_per_line, 0)
                ELSE NULL 
            END AS LostStakes,
            
            CASE 
                WHEN sb.num_lines_win > 0 
                THEN COALESCE(sb.num_lines_win, 0.0) * COALESCE(pb.stake_per_line, 0)
                WHEN sb.cash_out_stake > 0 
                THEN COALESCE(sb.cash_out_stake, 0.0)
                ELSE NULL 
            END AS WonStakes,
            
            CASE 
                WHEN sb.num_lines_void > 0 
                THEN COALESCE(sb.num_lines_void, 0.0) * COALESCE(pb.stake_per_line, 0.0)
                ELSE NULL 
            END AS CancelledStakes,
            
            CASE 
                WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN
                    CASE 
                        WHEN COALESCE(pb.bonus_stake_used, 0) != 0 THEN
                            IF(sb.cash_out_stake != 0,
                            sb.cash_ret - sb.cash_rfd + sb.cash_out_win,
                            sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used)
                        ELSE 
                            sb.cash_ret - sb.cash_rfd + sb.cash_out_win
                    END
                ELSE NULL
            END AS won_amount,
            
            CASE 
                WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN
                    CASE 
                        WHEN COALESCE(pb.bonus_stake_used, 0) != 0 THEN
                            sb.cash_ret - sb.cash_rfd + sb.cash_out_win
                        ELSE
                            IF(sb.cash_out_stake != 0,
                            sb.cash_ret - sb.cash_rfd + sb.cash_out_win,
                            sb.cash_ret - sb.cash_rfd + sb.cash_out_win - 
                            CASE 
                                WHEN sb.num_lines_win > 0 
                                THEN (sb.num_lines_win * pb.stake_per_line) - pb.bonus_balance_used_amount
                                WHEN sb.cash_out_stake > 0 
                                THEN sb.cash_out_stake 
                                ELSE 0.0 
                            END)
                    END
                ELSE NULL
            END AS real_won_amount,
            
            COALESCE(sb.cash_rfd, 0.0) + COALESCE(sb.token_rfd, 0.0) AS cancelled_amount,
            COALESCE(sb.bonus_bal_refund, 0.0) AS bonus_balance_cancelled_amount,
            COALESCE(sb.token_rfd, 0.0) AS freebet_cancelled_amount,
            COALESCE(sb.cash_out_win, 0.0) AS cashout_won_amount,
            COALESCE(sb.bb_ret, 0.0) AS bonus_balance_awarded_amount,
            pb.bet_ticket_id,
            pb.cr_date, 
            pb.modification_bets_date, 
            sb.settled_at  
            
        FROM latest_settlements ls
        INNER JOIN {TABLE_SETTLED_BETS} sb 
            ON sb.bet_id = ls.bet_id
            AND sb.leg_no = ls.leg_no
            AND sb.part_no = ls.part_no
            AND sb.cust_id = ls.cust_id
            AND sb.settled_at = ls.max_settled_at
        INNER JOIN {TMP}_01_ticket_headers pb
            ON pb.bet_ticket_id = sb.bet_id 
            AND pb.leg_no = sb.leg_no
            AND pb.part_no = sb.part_no 
            AND pb.cust_bet_id = sb.cust_id
        WHERE sb.leg_no = 0 AND sb.part_no = 0
    """)
    
    log.info(f"Vista 4 created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 5: Vista final con conversiones de timezone

# COMMAND ----------

try:
    log.info("START - Creating Vista 5: Vista final")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_05_timezone AS
        WITH ticket_final AS (
            SELECT 
                -- Identificadores principales
                pb.cust_bet_id,
                pb.betslip_id,
                pb.bet_ticket_id,
                
                -- FECHAS UTC (originales)
                pb.bet_ticket_creation_date,
                pb.bet_ticket_modification_date,
                aux2.settlement_utc_date AS bet_ticket_settlement_date,
                aux2.settlement_utc_date AS bet_ticket_payment_date,
                
                -- FECHAS BUSINESS (Europe/Madrid)
                convert_timezone('UTC', {SPAIN_TIME}, pb.bet_ticket_creation_date) AS bet_ticket_business_creation_date,
                convert_timezone('UTC', {SPAIN_TIME}, pb.bet_ticket_modification_date) AS bet_ticket_business_modification_date,
                convert_timezone('UTC', {SPAIN_TIME}, aux2.settlement_utc_date) AS bet_ticket_business_settlement_date,
                convert_timezone('UTC', {SPAIN_TIME}, aux2.settlement_utc_date) AS bet_ticket_business_payment_date,
                
                -- FECHAS LOCAL (America/Mexico_City)
                convert_timezone('UTC', {MEXICO_TIME}, pb.bet_ticket_creation_date) AS bet_ticket_local_creation_date,
                convert_timezone('UTC', {MEXICO_TIME}, pb.bet_ticket_modification_date) AS bet_ticket_local_modification_date,
                convert_timezone('UTC', {MEXICO_TIME}, aux2.settlement_utc_date) AS bet_ticket_local_settlement_date,
                convert_timezone('UTC', {MEXICO_TIME}, aux2.settlement_utc_date) AS bet_ticket_local_payment_date,
                
                -- HORAS
                HOUR(CAST(convert_timezone('UTC', {SPAIN_TIME}, pb.bet_ticket_creation_date) - INTERVAL 7 HOURS AS TIMESTAMP)) AS HoraNegocioEmision,
                HOUR(convert_timezone('UTC', {SPAIN_TIME}, pb.bet_ticket_creation_date)) AS HoraEmision,
                
                -- Multiplicadores
                aux1.initial_multiplier,
                CAST(
                    COALESCE(
                        ABS(aux2.won_amount) / NULLIF(pb.bet_ticket_stake - pb.bonus_balance_used_amount, 0),
                        0.0
                    )
                AS DECIMAL(38,13)) AS settlement_multiplier,
                
                -- Tipo de bono
                pb.cod_bonus_type,
                pb.bonus_type,
                
                -- Importes
                CAST(pb.bet_ticket_stake AS DECIMAL(22,2)) AS total_bet_ticket_stake,
                CAST(
                    CASE 
                        WHEN pb.cod_bonus_type = 1 THEN pb.bet_ticket_stake
                        WHEN pb.cod_bonus_type = 2 THEN pb.bet_ticket_stake - pb.bonus_balance_used_amount
                        ELSE pb.bet_ticket_stake 
                    END
                AS DECIMAL(23,2)) AS bet_ticket_stake,
                
                CAST(pb.bonus_balance_used_amount AS DECIMAL(22,2)) AS bonus_balance_used_amount,
                CAST(pb.bonus_used_amount AS DECIMAL(22,2)) AS bonus_used_amount,
                
                CAST(aux2.won_amount AS DECIMAL(25,2)) AS won_amount,
                CAST(aux2.real_won_amount AS DECIMAL(35,2)) AS real_won_amount,
                CAST(aux2.cancelled_amount AS DECIMAL(23,2)) AS cancelled_amount,
                CAST(aux2.cashout_won_amount AS DECIMAL(22,2)) AS cashout_won_amount,
                CAST(aux2.bonus_balance_cancelled_amount AS DECIMAL(22,2)) AS bonus_balance_cancelled_amount,
                CAST(aux2.freebet_cancelled_amount AS DECIMAL(22,2)) AS freebet_cancelled_amount,
                CAST(aux2.bonus_balance_awarded_amount AS DECIMAL(22,2)) AS bonus_balance_awarded_amount,
                
                -- Status
                CASE 
                    WHEN aux2.WonStakes != 0.0 THEN 3001
                    WHEN aux2.LostStakes != 0.0 THEN 3002
                    WHEN aux2.CancelledStakes != 0.0 THEN 3003
                    ELSE 3000
                END AS bet_ticket_status,
                
                pb.bet_ticket_x,
                aux1.NumEvents AS bet_ticket_y,
                aux4.NumLineas AS lines,
                aux1.NumLegs AS selections,
                CAST(COALESCE(aux2.is_payback, 0) AS BOOLEAN) AS is_payback,
                pb.is_freebet,
                pb.unit_bets_number,
                
                CAST(
                    IF(COALESCE(aux1.sport_number, 0) > 1, -1, COALESCE(aux1.sport_id, 0))
                AS BIGINT) AS sport_id,
                
                aux1.sport_number,
                aux3.id_ticket_classification,
                
                IF(COALESCE(aux1.sport_number, 0) > 1, -2, COALESCE(aux1.id_sport, 0)) AS id_sport,
                
                aux3.is_live_number,
                aux3.is_not_live_number,
                
                COALESCE(feed.cod_product, 0) AS cod_product,
                COALESCE(feed.cod_subproduct, 0) AS cod_subproduct,
                
                pb.sq_execution_id,
                
                -- Campo para tracking de date máximo
                GREATEST(
                        pb.cr_date,
                        pb.modification_bets_date,
                        COALESCE(aux2.settled_at, pb.cr_date)
                    ) AS max_checkpoint_date
                
            FROM {TMP}_01_ticket_headers pb
            
            -- Obtener producto con mayor prioridad
            LEFT JOIN LATERAL (
                SELECT
                    cod_product,
                    cod_subproduct
                FROM {TMP}_02_product_classification a
                WHERE a.bet_ticket_id = pb.bet_ticket_id 
                    AND a.betslip_id = pb.betslip_id 
                    AND a.leg_no = pb.leg_no
                    AND a.part_no = pb.part_no
                ORDER BY a.Orden
                LIMIT 1
            ) feed ON TRUE
            
            -- Join con métricas
            LEFT JOIN {TMP}_03_statistics aux1
                ON aux1.bet_ticket_id = pb.bet_ticket_id
            
            -- Join con liquidación
            LEFT JOIN {TMP}_04_resolutions aux2
                ON aux2.bet_ticket_id = pb.bet_ticket_id
            
            -- Join para clasificación de tickets
            LEFT JOIN (
                SELECT 
                    aux.bet_id,
                    SUM(IF(aux.is_inplay = 'Y', 1, 0)) AS is_live_number,
                    SUM(IF(aux.is_inplay != 'Y', 1, 0)) AS is_not_live_number,
                    COUNT(*) AS selections,
                    CAST(
                        CASE 
                            WHEN COUNT(*) = SUM(IF(aux.is_inplay != 'Y', 1, 0)) THEN 1
                            WHEN COUNT(*) = SUM(IF(aux.is_inplay = 'Y', 1, 0)) THEN 2
                            WHEN SUM(IF(aux.is_inplay = 'Y', 1, 0)) > 0 
                            AND SUM(IF(aux.is_inplay != 'Y', 1, 0)) > 0 THEN 3
                            ELSE 0
                        END AS TINYINT
                    ) AS id_ticket_classification
                FROM {TABLE_PLACED_BETS} aux
                GROUP BY aux.bet_id
            ) aux3 ON aux3.bet_id = pb.bet_ticket_id
            
            -- Join para contar líneas
            LEFT JOIN (
                SELECT 
                    bet_id,
                    COUNT(*) AS NumLineas
                FROM {TABLE_PLACED_BETS}
                GROUP BY bet_id
            ) aux4 ON aux4.bet_id = pb.bet_ticket_id
        )
        SELECT * FROM ticket_final
    """)

    log.info(f"Vista 5 (final) created successfully")
        
except Exception as e:
    log.error(f"Error creating Vista 5: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 6: Vista final con campos adicionales de nodo y fechas calculadas

# COMMAND ----------

try:
    log.info("START - Creating Vista 6: Vista final con campos de nodo y fechas")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_06_final_enriched AS
        SELECT 
            -- Campos de nodo/sistema
            t.cust_bet_id,
            {NODO_ROOT_ID} as root_node_id,
            {SISTEMA_ID} as id_system,
            COALESCE(n.customer_system_id, 3) as customer_system_id,
            n.customer_node_id,
            n.customer_cdrid,
            n.username,
            n.src_license_id,
            n.license_system_id,
            
            -- Identificadores
            t.betslip_id,
            t.bet_ticket_id,
            
            -- FECHAS DE EMISION
            t.bet_ticket_creation_date,
            t.bet_ticket_business_creation_date,
            t.bet_ticket_local_creation_date,
            -- CAST(DATE_FORMAT(t.bet_ticket_business_creation_date, 'yyyyMMdd') AS INT) as placement_subkey_date,
            -- CAST(DATE_FORMAT(t.bet_ticket_business_creation_date, 'yyyyMMdd') AS INT) * 100 + HOUR(t.bet_ticket_business_creation_date) as placement_subkey_hour,
            
            -- FECHAS DE MODIFICACION
            t.bet_ticket_modification_date,
            t.bet_ticket_business_modification_date,
            t.bet_ticket_local_modification_date,
            -- CAST(DATE_FORMAT(t.bet_ticket_business_modification_date, 'yyyyMMdd') AS INT) as modification_subkey_date,
            -- CAST(DATE_FORMAT(t.bet_ticket_business_modification_date, 'yyyyMMdd') AS INT) * 100 + HOUR(t.bet_ticket_business_modification_date) as modification_subkey_hour,
            
            -- FECHAS DE RESOLUCION
            t.bet_ticket_settlement_date,
            t.bet_ticket_business_settlement_date,
            t.bet_ticket_local_settlement_date,
            CAST(DATE_FORMAT(t.bet_ticket_business_settlement_date, 'yyyyMMdd') AS INT) as settlement_subkey_date,
            CAST(DATE_FORMAT(t.bet_ticket_business_settlement_date, 'yyyyMMdd') AS INT) * 100 + HOUR(t.bet_ticket_business_settlement_date) as settlement_subkey_hour,
            
            -- FECHAS DE PAGO
            t.bet_ticket_payment_date,
            t.bet_ticket_business_payment_date,
            t.bet_ticket_local_payment_date,
            -- CAST(DATE_FORMAT(t.bet_ticket_business_payment_date, 'yyyyMMdd') AS INT) as payment_subkey_date,
            -- CAST(DATE_FORMAT(t.bet_ticket_business_payment_date, 'yyyyMMdd') AS INT) * 100 + HOUR(t.bet_ticket_business_payment_date) as payment_subkey_hour,
            t.HoraNegocioEmision,
            t.HoraEmision,
            
            -- Resto de campos
            t.initial_multiplier,
            t.settlement_multiplier,
            t.cod_bonus_type,
            t.bonus_type,
            t.total_bet_ticket_stake,
            t.bet_ticket_stake,
            t.bonus_balance_used_amount,
            t.bonus_used_amount,
            t.won_amount,
            t.real_won_amount,
            t.cancelled_amount,
            t.cashout_won_amount,
            t.bonus_balance_cancelled_amount,
            t.freebet_cancelled_amount,
            t.bonus_balance_awarded_amount,
            t.bet_ticket_status,
            t.bet_ticket_x,
            t.bet_ticket_y,
            t.lines,
            t.selections,
            t.is_payback,
            t.is_freebet,
            t.unit_bets_number,
            t.sport_id,
            t.sport_number,
            t.id_ticket_classification,
            t.id_sport,
            t.is_live_number,
            t.is_not_live_number,
            t.cod_product,
            t.cod_subproduct,
            t.sq_execution_id,
            t.max_checkpoint_date    -- Para el checkpoint
            
        FROM {TMP}_05_timezone t
        INNER JOIN {TABLE_PLAYTECH_NODES} n
            ON t.cust_bet_id = n.cust_bet_id
            AND n.is_test = 0
        WHERE 
            t.bet_ticket_id <> 5382205  -- Exclusión específica del procedure original
    """)
    
    log.info(f"Vista 6 (final con nodos) created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista 6: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM {TMP}_06_final_enriched")
    
    # Leer los datos de la vista final
    df_source = spark.sql(f"SELECT * FROM {TMP}_06_final_enriched")
    
    # Obtener el máximo checkpoint_date
    max_checkpoint_date = df_source.agg(max("max_checkpoint_date").alias("max_date")).collect()[0]['max_date']
    
    # Eliminar la columna temporal max_checkpoint_date antes de guardar
    df_source = df_source.drop("max_checkpoint_date")
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    log.info(f"Max checkpoint date found: {max_checkpoint_date}")  
    
except Exception as e:
    log.error(f"ERROR READING FINAL DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    # Aplicamos función para crear las columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
except Exception as e:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    
    log.info(f"FINISH CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
    
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        
        # Usar MERGE para actualizar tickets existentes
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate' and record_count > 0 and max_checkpoint_date:  
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Obtener también el máximo ID para el checkpoint
        max_id_df = spark.sql(f"""
            SELECT MAX(bet_ticket_id) as max_id 
            FROM {TMP}_06_final_enriched
        """)
        max_id = max_id_df.collect()[0]['max_id']
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_PLACED_BETS}, {TABLE_PLACED_BETS_FEED}, {TABLE_SETTLED_BETS}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id=str(max_id) if max_id else '',
            last_data_date=max_checkpoint_date, 
            column_name_data_date="cr_date OR modification_bets_date", 
            load_type=MODE,
            type_key=f"Por columnas cr_date y modification_bets_date" 
        )
        
        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_checkpoint_date}, Last ID: {max_id}") 
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed or no max_checkpoint_date - Checkpoint not updated") 
        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
