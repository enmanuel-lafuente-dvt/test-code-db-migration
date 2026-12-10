# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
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
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Full")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "2021-03-08 18:00:00")  # Fecha de migracion
dbutils.widgets.text("DATE_FIN", "2025-12-31 23:59:59")  # Hasta fin de año
dbutils.widgets.text("MAX_RECURSION", "1000")  # Límite de recursión
dbutils.widgets.text("LIMIT_ROWS", "2147483647")  # Límite de filas en CTE (INT max)

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
MAX_RECURSION = int(dbutils.widgets.get("MAX_RECURSION"))
LIMIT_ROWS = min(int(dbutils.widgets.get("LIMIT_ROWS")), 2147483647)

spark.conf.set("spark.sql.cteRecursionRowLimit", LIMIT_ROWS)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"
TABLE_PLAYTECH_NODES = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"
TABLE_PLAYTECH_TICKETS = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_tickets_mx"
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# PARÁMETROS DE DESTINO
# DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_CATALOG = f"qa_silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_sport_bet_transactions_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['bet_id', 'cust_bet_id', 'transaction_date']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Definir valores constantes del sistema
NODO_ROOT_ID = 23749  # Nodo Online Mexico
SISTEMA_ID = 13  # Sistema ID para México
SRC_SYSTEM_CD = 'MX_PLAYTECH'
FECHA_MIGRACION = '2021-03-08 18:00:00'  # Fecha de migración del sistema

# COMMAND ----------

spark.sql(f""" drop table if exists {DST_FULL_TABLE_NAME}""")

# COMMAND ----------

# Obtener parámetros de zona horaria con comillas incluidas
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# Para España (sistema 1)
SPAIN_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = 1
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
    "01_initial_filter",
    "02_recursive_chain",
    "03_double_entry",
    "04_sistema",
    "05_aggregated",
    "06_with_id"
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
log.info(f"MAX_RECURSION: {MAX_RECURSION}")
log.info(f"LIMIT_ROWS: {LIMIT_ROWS}")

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
            SELECT IFNULL(MAX(last_data_date), CAST("{FECHA_MIGRACION}" AS TIMESTAMP)) AS last_data_date 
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
        START_DATE = FECHA_MIGRACION
        
        # Para Full: sin filtro WHERE
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS}
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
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
# MAGIC ## Vista 1: Filtro inicial de transacciones

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Filtro inicial de transacciones")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_01_initial_filter AS
        SELECT DISTINCT t.bet_id
        FROM (
            SELECT pb.bet_id
            FROM {TABLE_PLACED_BETS} pb
            WHERE pb.leg_no = 0
              AND pb.part_no = 0
              AND pb.bet_status NOT IN ('X')
              AND (pb.stake - pb.bonus_bal_stake) <> 0.0
              AND (
                    (pb.cr_date > CAST('{START_DATE}' AS TIMESTAMP) AND pb.cr_date <= CAST('{END_DATE}' AS TIMESTAMP))
                 OR (pb.modification_bets_date > CAST('{START_DATE}' AS TIMESTAMP) AND pb.modification_bets_date <= CAST('{END_DATE}' AS TIMESTAMP))
              )
            
            UNION ALL
            
            SELECT sb.bet_id
            FROM {TABLE_SETTLED_BETS} sb
            WHERE sb.leg_no = 0
              AND sb.part_no = 0
              AND sb.settled_at > CAST('{START_DATE}' AS TIMESTAMP)
              AND sb.settled_at <= CAST('{END_DATE}' AS TIMESTAMP)
        ) t
    """)
    
    count_initial = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_01_initial_filter").first().cnt
    log.info(f"Vista 1 created successfully with {count_initial} unique bet_ids")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: CTE Recursivo - Cadena completa de transacciones

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: CTE Recursivo para cadena de transacciones")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_02_recursive_chain AS
        WITH RECURSIVE aux_bets (
            betslip_id, cust_id, bet_id, leg_no, part_no, 
            TransactionUtcDate, OrderId, RefOrderId, path, level
        ) AS (
            -- Anchor: Apuestas iniciales
            SELECT 
                pb.betslip_id,
                pb.cust_id,
                pb.bet_id,
                pb.leg_no,
                pb.part_no,
                pb.cr_date AS TransactionUtcDate,
                CAST(0 AS INT) AS OrderId,
                CAST(NULL AS INT) AS RefOrderId,
                ARRAY(CAST(0 AS INT)) AS path,
                1 AS level
            FROM {TABLE_PLACED_BETS} pb
            WHERE pb.leg_no = 0
              AND pb.part_no = 0
              AND pb.bet_status NOT IN ('X')
              AND (pb.stake - pb.bonus_bal_stake) <> 0.0
              AND pb.bet_id IN (SELECT bet_id FROM {TMP}_01_initial_filter)
            
            UNION ALL
            
            -- Recursive: Liquidaciones subsecuentes
            SELECT 
                parent.betslip_id,
                sb.cust_id,
                sb.bet_id,
                parent.leg_no,
                parent.part_no,
                sb.settled_at AS TransactionUtcDate,
                sb.OrderId AS OrderId,
                sb.RefOrderId AS RefOrderId,
                array_union(parent.path, ARRAY(sb.OrderId)) AS path,
                parent.level + 1 AS level
            FROM {TABLE_SETTLED_BETS} sb
            INNER JOIN aux_bets parent
                ON sb.bet_id = parent.bet_id
               AND sb.leg_no = parent.leg_no
               AND sb.part_no = parent.part_no
               AND sb.cust_id = parent.cust_id
               AND sb.RefOrderId = parent.OrderId
            WHERE NOT array_contains(parent.path, sb.OrderId)
              AND parent.level < {MAX_RECURSION}
        )
        SELECT 
            betslip_id,
            cust_id,
            bet_id,
            leg_no,
            part_no,
            TransactionUtcDate,
            OrderId,
            RefOrderId,
            level
        FROM aux_bets
        WHERE TransactionUtcDate >= CAST('{START_DATE}' AS TIMESTAMP)
        LIMIT {LIMIT_ROWS}
    """)
    
    count_recursive = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_02_recursive_chain").first().cnt
    max_level = spark.sql(f"SELECT MAX(level) as max_lvl FROM {TMP}_02_recursive_chain").first().max_lvl
    log.info(f"Vista 2 created successfully with {count_recursive} transactions, max recursion level: {max_level}")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Transacciones con contabilidad de doble entrada

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Transacciones con contabilidad")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_03_double_entry AS
        SELECT 
            t.BetslipId,
            t.BetId,
            t.CustBetId,
            t.TransactionUtcDate,
            t.OrderId,
            t.RefOrderId,
            t.CodTipoBono,
            t.TipoBono,
            t.StakesTaken,
            t.BonusStakes,
            t.CashoutTaken,
            t.BonusBalanceTaken,
            t.OpenStakes,
            t.LostStakes,
            t.WonStakes,
            t.CancelledStakes,
            t.WonAmount,
            t.CancelledAmount,
            t.RealWonAmount,
            t.OpenBonusStakes,
            t.LostBonusStakes,
            t.WonBonusStakes,
            t.CancelledBonusStakes,
            t.WonBonusAmount,
            t.CancelledBonusAmount,
            t.RealWonBonusAmount
        FROM 
        (
            -- =============================================
            -- BLOQUE 1: TOMADA DE APUESTA
            -- =============================================
            SELECT 
                t.betslip_id AS BetslipId,
                t.bet_id AS BetId,
                t.cust_id AS CustBetId,
                t.TransactionUtcDate AS TransactionUtcDate,
                t.OrderId,
                t.RefOrderId,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0.0 THEN 1
                    WHEN pb.bonus_bal_stake <> 0.0 THEN 2
                    ELSE 0 
                END AS CodTipoBono,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0.0 THEN 'FREEBET'
                    WHEN pb.bonus_bal_stake <> 0.0 THEN 'BONUS_BALANCE'
                    ELSE 'N/A' 
                END AS TipoBono,
                
                NULL AS StakesTaken,
                NULL AS BonusStakes,
                NULL AS CashoutTaken,
                NULL AS BonusBalanceTaken,
                (pb.stake - pb.bonus_bal_stake) * 100.0 AS OpenStakes,
                NULL AS LostStakes,
                NULL AS WonStakes,
                NULL AS CancelledStakes,
                NULL AS WonAmount,
                NULL AS CancelledAmount,
                NULL AS RealWonAmount,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN pb.bonus_stake_used * 100.0 
                    ELSE NULL 
                END AS OpenBonusStakes,
                
                NULL AS LostBonusStakes,
                NULL AS WonBonusStakes,
                NULL AS CancelledBonusStakes,
                NULL AS WonBonusAmount,
                NULL AS CancelledBonusAmount,
                NULL AS RealWonBonusAmount
            FROM {TABLE_PLACED_BETS} pb
            INNER JOIN {TMP}_02_recursive_chain t
                ON pb.bet_id = t.bet_id 
                AND pb.leg_no = t.leg_no 
                AND pb.part_no = t.part_no 
                AND pb.cust_id = t.cust_id
                AND t.OrderId = 0
            
            UNION ALL
            
            -- =============================================
            -- BLOQUE 2: RESOLUCION, COMPENSAR APUESTA ABIERTA SI ES PRIMERA RESOLUCION
            -- =============================================
            SELECT 
                t.betslip_id AS BetslipId,
                t.bet_id AS BetId,
                t.cust_id AS CustBetId,
                t.TransactionUtcDate AS TransactionUtcDate,
                t.OrderId,
                t.RefOrderId,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0.0 THEN 1
                    WHEN pb.bonus_bal_stake <> 0.0 THEN 2
                    ELSE 0 
                END AS CodTipoBono,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0.0 THEN 'FREEBET'
                    WHEN pb.bonus_bal_stake <> 0.0 THEN 'BONUS_BALANCE'
                    ELSE 'N/A' 
                END AS TipoBono,
                
                (pb.stake - pb.bonus_bal_stake) * 100.0 AS StakesTaken,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN pb.bonus_stake_used * 100.0 
                    ELSE NULL 
                END AS BonusStakes,
                
                CASE 
                    WHEN sb.cash_out_stake > 0 THEN sb.cash_out_win * 100.0 
                    ELSE NULL 
                END AS CashoutTaken,
                
                CASE 
                    WHEN pb.bonus_bal_stake <> 0 THEN pb.bonus_bal_stake * 100.0 
                    ELSE NULL 
                END AS BonusBalanceTaken,
                
                CASE 
                    WHEN t.OrderId = 1 THEN -(pb.stake - pb.bonus_bal_stake) * 100.0 
                    ELSE NULL 
                END AS OpenStakes,
                
                CASE 
                    WHEN sb.num_lines_lose > 0 THEN ((sb.num_lines_lose * pb.stake_per_line) - pb.bonus_bal_stake) * 100.0 
                    ELSE NULL 
                END AS LostStakes,
                
                CASE 
                    WHEN sb.cash_ret > 0 AND sb.num_lines_win = 0 AND sb.num_lines_lose = 0 AND sb.num_lines_void = 0 AND sb.cash_out_stake = 0 
                        THEN (pb.stake - pb.bonus_bal_stake) * 100.0
                    WHEN sb.num_lines_win > 0 then ((sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake)*100.0
                    WHEN sb.cash_out_stake > 0 then sb.cash_out_stake * 100.0
                    ELSE NULL 
                END AS WonStakes,
                
                CASE 
                    WHEN sb.num_lines_void > 0 THEN ((sb.num_lines_void * pb.stake_per_line) - pb.bonus_bal_stake) * 100.0 
                    ELSE NULL 
                END AS CancelledStakes,
                
                CASE 
                    WHEN sb.cash_ret > 0 AND sb.num_lines_win = 0 AND sb.num_lines_lose = 0 AND sb.num_lines_void = 0 AND sb.cash_out_stake = 0 
                        THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                    WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN
                                CASE 
                                    WHEN sb.cash_out_stake <> 0 THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                                    ELSE -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used) * 100.0
                                END
                            ELSE -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                        END
                    ELSE NULL 
                END AS WonAmount,
                
                -(sb.cash_rfd + sb.token_rfd) * 100.0 AS CancelledAmount,
                
                CASE 
                    WHEN sb.cash_ret > 0 AND sb.num_lines_win = 0 AND sb.num_lines_lose = 0 AND sb.num_lines_void = 0 AND sb.cash_out_stake = 0 
                        THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                    WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN
                                CASE 
                                    WHEN sb.cash_out_stake <> 0 THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                                    ELSE -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                                END
                            ELSE
                                CASE 
                                    WHEN sb.cash_out_stake <> 0 THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                                    ELSE 
                                        -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win - 
                                        (CASE 
                                            WHEN sb.num_lines_win > 0 THEN ((sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake)
                                            WHEN sb.cash_out_stake > 0 THEN sb.cash_out_stake 
                                            ELSE 0.0 
                                        END)) * 100.0
                                END
                        END
                    ELSE NULL 
                END AS RealWonAmount,
                
                CASE 
                    WHEN t.OrderId = 1 THEN 
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN -pb.bonus_stake_used * 100.0 
                            ELSE NULL 
                        END 
                    ELSE NULL 
                END AS OpenBonusStakes,
                
                CASE 
                    WHEN sb.num_lines_lose > 0 THEN 
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN (pb.bonus_stake_used / sb.num_lines) * sb.num_lines_lose * 100.0 
                            ELSE NULL 
                        END 
                    ELSE NULL 
                END AS LostBonusStakes,
                
                CASE 
                    WHEN sb.num_lines_win > 0 THEN 
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN (pb.bonus_stake_used / sb.num_lines) * sb.num_lines_win * 100.0 
                            ELSE NULL 
                        END 
                    ELSE NULL 
                END AS WonBonusStakes,
                
                CASE 
                    WHEN sb.num_lines_void > 0 THEN 
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN (pb.bonus_stake_used / sb.num_lines) * sb.num_lines_void * 100.0 
                            ELSE NULL 
                        END 
                    ELSE NULL 
                END AS CancelledBonusStakes,
                
                CASE 
                    WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN
                                CASE 
                                    WHEN sb.cash_out_stake <> 0 THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                                    ELSE -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used) * 100.0
                                END
                            ELSE NULL
                        END
                    ELSE NULL 
                END AS WonBonusAmount,
                
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN -(sb.token_rfd) * 100.0 
                    ELSE NULL 
                END AS CancelledBonusAmount,
                
                CASE 
                    WHEN sb.num_lines_win > 0 THEN
                        CASE 
                            WHEN pb.bonus_stake_used <> 0 THEN -(sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0 
                            ELSE NULL 
                        END 
                    ELSE NULL 
                END AS RealWonBonusAmount
            FROM {TABLE_SETTLED_BETS} sb
            INNER JOIN {TMP}_02_recursive_chain t
                ON sb.bet_id = t.bet_id 
                AND sb.leg_no = t.leg_no 
                AND sb.part_no = t.part_no 
                AND sb.cust_id = t.cust_id
                AND sb.OrderId = t.OrderId
            INNER JOIN {TABLE_PLACED_BETS} pb
                ON pb.bet_id = sb.bet_id 
                AND pb.leg_no = sb.leg_no 
                AND pb.part_no = sb.part_no 
                AND pb.cust_id = sb.cust_id
            
            UNION ALL
            
        -- =============================================
        -- BLOQUE 3: COMPENSAR RESOLUCION
        -- =============================================
    SELECT 
        t.betslip_id AS BetslipId,
        t.bet_id AS BetId,
        t.cust_id AS CustBetId,
        t.TransactionUtcDate AS TransactionUtcDate,
        t.OrderId,
        t.RefOrderId,
        
        CASE 
            WHEN pb.bonus_stake_used <> 0.0 THEN 1  -- ticket con freebet
            WHEN pb.bonus_bal_stake <> 0.0 THEN 2
            ELSE 0 
        END AS CodTipoBono,
        
        CASE 
            WHEN pb.bonus_stake_used <> 0.0 THEN 'FREEBET'  -- ticket con freebet
            WHEN pb.bonus_bal_stake <> 0.0 THEN 'BONUS_BALANCE'
            ELSE 'N/A' 
        END AS TipoBono,
        
        NULL AS StakesTaken,
        NULL AS BonusStakes,
        NULL AS CashoutTaken,
        NULL AS BonusBalanceTaken,
        NULL AS OpenStakes,
        
        CASE 
            WHEN sb.num_lines_lose > 0 THEN -((sb.num_lines_lose * pb.stake_per_line) - pb.bonus_bal_stake) * 100.0 
            ELSE NULL 
        END AS LostStakes,
        
        CASE 
            WHEN sb.num_lines_win > 0 THEN -((sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake) * 100.0 
            WHEN sb.cash_out_stake > 0.0 THEN -sb.cash_out_stake 
            ELSE NULL 
        END AS WonStakes,
        
        CASE 
            WHEN sb.num_lines_void > 0 THEN -((sb.num_lines_void * pb.stake_per_line) - pb.bonus_bal_stake) * 100.0 
            ELSE NULL 
        END AS CancelledStakes,
        
        CASE 
            WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN  -- ticket con apuestas premiadas
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN  -- ticket con freebet
                        CASE 
                            WHEN sb.cash_out_stake <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0  -- con cancelación anticipada
                            ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.stake) * 100.0  -- sin cancelación anticipada
                        END
                    ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0  -- ticket sin freebet
                END
            ELSE NULL 
        END AS WonAmount,
        
        (sb.cash_rfd + sb.token_rfd) * 100.0 AS CancelledAmount,
        
        CASE 
            WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN  -- ticket con apuestas premiadas
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN  -- ticket con freebet
                        CASE 
                            WHEN sb.cash_out_stake <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0  -- Cashout
                            ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0  -- sin cancelación anticipada
                        END
                    ELSE  -- ticket sin freebet
                        CASE 
                            WHEN sb.cash_out_stake <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0  -- con cancelación anticipada
                            ELSE  -- sin cancelación anticipada
                                (sb.cash_ret - sb.cash_rfd + sb.cash_out_win - 
                                (CASE 
                                    WHEN sb.num_lines_win > 0 THEN sb.num_lines_win * pb.stake_per_line
                                    WHEN sb.cash_out_stake > 0 THEN sb.cash_out_stake 
                                    ELSE 0.0 
                                END)) * 100.0
                        END
                END
            ELSE NULL 
        END AS RealWonAmount,
        
        NULL AS OpenBonusStakes,
        
        CASE 
            WHEN sb.num_lines_lose > 0 THEN 
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN (-pb.bonus_stake_used / sb.num_lines) * sb.num_lines_lose * 100.0 
                    ELSE NULL 
                END 
            ELSE NULL 
        END AS LostBonusStakes,
        
        CASE 
            WHEN sb.num_lines_win > 0 THEN 
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN (-pb.bonus_stake_used / sb.num_lines) * sb.num_lines_win * 100.0 
                    ELSE NULL 
                END 
            ELSE NULL 
        END AS WonBonusStakes,
        
        CASE 
            WHEN sb.num_lines_void > 0 THEN 
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN (-pb.bonus_stake_used / sb.num_lines) * sb.num_lines_void * 100.0 
                    ELSE NULL 
                END 
            ELSE NULL 
        END AS CancelledBonusStakes,
        
        CASE 
            WHEN sb.num_lines_win > 0 THEN
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win + sb.cash_out_stake - pb.bonus_stake_used) * 100.0 
                    ELSE NULL 
                END 
            ELSE NULL 
        END AS WonBonusAmount,
        
        CASE 
            WHEN pb.bonus_stake_used <> 0 THEN (sb.token_rfd) * 100.0 
            ELSE NULL 
        END AS CancelledBonusAmount,
        
        CASE 
            WHEN sb.num_lines_win > 0 THEN
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0 
                    ELSE NULL 
                END 
            ELSE NULL 
        END AS RealWonBonusAmount
    FROM 
        {TABLE_SETTLED_BETS} sb
        INNER JOIN {TMP}_02_recursive_chain t
            ON sb.bet_id = t.bet_id 
            AND sb.leg_no = t.leg_no 
            AND sb.part_no = t.part_no 
            AND sb.cust_id = t.cust_id
            AND sb.OrderId = t.RefOrderId
        INNER JOIN {TABLE_PLACED_BETS} pb
            ON pb.bet_id = sb.bet_id 
            AND pb.leg_no = sb.leg_no 
            AND pb.part_no = sb.part_no 
            AND pb.cust_id = sb.cust_id
) t
    """)

    count_initial = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_03_double_entry").first().cnt
    log.info(f"Vista 3 created successfully with {count_initial} unique bet_ids")
    
except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Obtener Sistema ID

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Sistema ID")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_04_sistema AS
        SELECT 
            MAX(sr.src_system_id) as SistemaId
        FROM {TABLE_SYSTEM_ROOT} sr
        WHERE sr.src_system_cd = '{SRC_SYSTEM_CD}'
    """)
    
    sistema_id = spark.sql(f"SELECT * FROM {TMP}_04_sistema").first().SistemaId
    log.info(f"Vista 4 created successfully - Sistema ID: {sistema_id}")
    
except Exception as e:
    log.error(f"Error creating Vista 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 5: Agregación final con enriquecimiento

# COMMAND ----------

try:
    log.info("START - Creating Vista 5: Agregación final")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_05_aggregated AS
        SELECT  
            t.BetslipId as betslip_id,
            t.BetId as bet_id,
            t.CustBetId as cust_bet_id,
            COALESCE(n.customer_system_id, 3) as customer_system_id,
            n.customer_node_id,
            n.customer_cdrid,
            n.username,
            n.src_license_id,
            {NODO_ROOT_ID} as root_node_id,
            n.license_system_id,
            si.SistemaId as id_system,
            
            -- Fechas con conversión de timezone
            t.TransactionUtcDate as transaction_utc_date,
            convert_timezone('UTC', {SPAIN_TIME}, t.TransactionUtcDate) as transaction_date,
            convert_timezone('UTC', {MEXICO_TIME}, t.TransactionUtcDate) as transaction_local_date,
            CAST(convert_timezone('UTC', {MEXICO_TIME}, t.TransactionUtcDate) - INTERVAL 7 HOURS AS TIMESTAMP) AS transaction_business_day_date,
            
            -- Subkeys para análisis temporal
            CAST(DATE_FORMAT(convert_timezone('UTC', {SPAIN_TIME}, t.TransactionUtcDate), 'yyyyMMdd') AS INT) as transaction_subkey_date,
            -- Campos a ser eliminados según el Excel
            -- CAST(DATE_FORMAT(convert_timezone('UTC', {SPAIN_TIME}, t.TransactionUtcDate), 'yyyyMMdd') AS INT) * 100 + HOUR(convert_timezone('UTC', {SPAIN_TIME}, t.TransactionUtcDate)) as transaction_subkey_hour,
            
            -- Productos
            tc.cod_product,
            tc.cod_subproduct,
            false as is_arc,
            
            -- Agregaciones de importes
            SUM(COALESCE(t.OpenStakes, 0)) AS open_stakes,
            SUM(COALESCE(t.LostStakes, 0)) AS lost_stakes,
            SUM(COALESCE(t.WonStakes, 0)) AS won_stakes,
            SUM(COALESCE(t.CancelledStakes, 0)) AS cancelled_stakes,
            SUM(COALESCE(t.WonAmount, 0)) AS won_amount,
            SUM(COALESCE(t.RealWonAmount, 0)) AS real_won_amount,
            SUM(COALESCE(t.CancelledAmount, 0)) AS cancelled_amount,
            SUM(COALESCE(t.OpenBonusStakes, 0)) AS open_bonus_stakes,
            SUM(COALESCE(t.LostBonusStakes, 0)) AS lost_bonus_stakes,
            SUM(COALESCE(t.WonBonusStakes, 0)) AS won_bonus_stakes,
            SUM(COALESCE(t.CancelledBonusStakes, 0)) AS cancelled_bonus_stakes,
            SUM(COALESCE(t.CancelledBonusAmount, 0)) AS cancelled_bonus_amount,
            SUM(COALESCE(t.WonBonusAmount, 0)) AS won_bonus_amount,
            SUM(COALESCE(t.RealWonBonusAmount, 0)) AS real_won_bonus_amount,
            SUM(COALESCE(t.StakesTaken, 0)) AS stakes_taken,
            SUM(COALESCE(t.BonusStakes, 0)) AS bonus_stakes,
            
            -- Campo para tracking del checkpoint máximo
            MAX(t.TransactionUtcDate) as max_checkpoint_date
            
        FROM {TMP}_03_double_entry t
        CROSS JOIN {TMP}_04_sistema si
        INNER JOIN {TABLE_PLAYTECH_NODES} n
            ON t.CustBetId = n.cust_bet_id
            AND n.is_test = 0
        LEFT JOIN {TABLE_PLAYTECH_TICKETS} tc
            ON t.BetId = tc.bet_ticket_id
        GROUP BY 
            t.BetslipId,
            t.BetId,
            t.CustBetId,
            t.TransactionUtcDate,
            n.customer_system_id,
            n.customer_node_id,
            n.customer_cdrid,
            n.Username,
            n.src_license_id,
            n.license_system_id,
            tc.cod_product,
            tc.cod_subproduct,
            si.SistemaId
    """)
    
    count_aggregated = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_05_aggregated").first().cnt
    log.info(f"Vista 5 created successfully with {count_aggregated} aggregated transactions")
    
except Exception as e:
    log.error(f"Error creating Vista 5: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 6: Añadir TransactionId con ROW_NUMBER()

# COMMAND ----------

try:
    log.info("START - Creating Vista 6: Adding TransactionId")
    
    # Obtener offset para modo incremental
    offset = 0
    if MODE == 'Incremental':
        try:
            existing_max_id = spark.sql(f"""
                SELECT COALESCE(MAX(transaction_id), 0) as max_id 
                FROM {DST_FULL_TABLE_NAME}
            """).first().max_id
            offset = existing_max_id
            log.info(f"Incremental mode: Starting transaction_id from {offset + 1}")
        except:
            log.info("Table doesn't exist or has no transaction_id, starting from 1")
    
    # Crear vista con TransactionId
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_06_with_id AS
        SELECT 
            ROW_NUMBER() OVER (
                ORDER BY 
                    max_checkpoint_date ASC,
                    betslip_id ASC,
                    bet_id ASC
            ) + {offset} as transaction_id,
            *
        FROM {TMP}_05_aggregated
    """)
    
    count_with_id = spark.sql(f"SELECT COUNT(*) as cnt, MIN(transaction_id) as min_id, MAX(transaction_id) as max_id FROM {TMP}_06_with_id").first()
    log.info(f"Vista 6 created successfully - Records: {count_with_id.cnt}, transaction_id range: {count_with_id.min_id} to {count_with_id.max_id}")
    
except Exception as e:
    log.error(f"Error creating Vista 6: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM {TMP}_06_with_id")
    
    # Leer los datos de la vista final
    df_source = spark.sql(f"SELECT * FROM {TMP}_06_with_id")
    
    # Para el checkpoint, necesitamos el máximo de las fechas originales de placed_bets, no de las transacciones procesadas
    if MODE != 'ByDate':
        max_checkpoint_date = END_DATE  # Ya calculado en "Get Last Value Checkpoint and Date Range"
        log.info(f"Will use {max_checkpoint_date} as checkpoint date (from source tables)")
    
    # Eliminar columnas temporales si existen
    columns_to_drop = ["max_checkpoint_date"]
    existing_columns = df_source.columns
    for col in columns_to_drop:
        if col in existing_columns:
            df_source = df_source.drop(col)
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    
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
            SELECT MAX(transaction_id) as max_id
            FROM {DST_FULL_TABLE_NAME}
        """)
        max_id = max_id_df.collect()[0]['max_id']
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_PLACED_BETS}",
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

# Limpiar tablas temporales
try:
    log.info("Cleaning up temporary tables")
    for step in TMP_STEPS:
        spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")
    log.info("Temporary tables cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary tables: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
