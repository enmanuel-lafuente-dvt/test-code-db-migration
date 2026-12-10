# Databricks notebook source
# MAGIC %md
# MAGIC # Debug Playtech Sport Bet Transactions - Databricks
# MAGIC Script para debuguear descuadres numericos campo a campo.
# MAGIC Input: lista de bet_ids + rango de fechas.
# MAGIC Output: raw data, cadena recursiva, desglose de los 3 bloques, agregacion final, comparacion con LHF.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion de parametros

# COMMAND ----------

dbutils.widgets.text("BET_IDS", "")          # Lista de bet_ids separados por coma, ej: 12345,67890
dbutils.widgets.text("DATE_INI", "2025-01-01 00:00:00")
dbutils.widgets.text("DATE_FIN", "2025-01-31 23:59:59")
dbutils.widgets.text("MAX_RECURSION", "100")

BET_IDS_RAW = dbutils.widgets.get("BET_IDS")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
MAX_RECURSION = int(dbutils.widgets.get("MAX_RECURSION"))

# Parsear lista de bet_ids
if BET_IDS_RAW.strip():
    BET_IDS = [int(x.strip()) for x in BET_IDS_RAW.split(",") if x.strip()]
else:
    BET_IDS = []

BET_IDS_STR = ",".join(str(b) for b in BET_IDS) if BET_IDS else "NULL"

print(f"Bet IDs: {BET_IDS}")
print(f"Date range: {DATE_INI} to {DATE_FIN}")
print(f"Max recursion: {MAX_RECURSION}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constantes y nombres de tablas

# COMMAND ----------

# MAGIC %run ../../../../src/python/constants

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"
TABLE_PLAYTECH_NODES = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"
TABLE_PLAYTECH_TICKETS = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_tickets_mx"
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

DST_FULL_TABLE_NAME = "qa_silver_staging.playtech.playtech_sport_bet_transactions_mx"

# LHF (SQL Server legacy)
LHF_TABLE = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionesplaytechmexico"

# Timezone
SPAIN_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = 1
""").collect()[0]['tz']

MEXICO_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = 13
""").collect()[0]['tz']

# 16 campos numericos con mapeo LHF -> Databricks
CAMPOS_NUMERICOS = [
    ("OpenStakes",           "open_stakes"),
    ("LostStakes",           "lost_stakes"),
    ("WonStakes",            "won_stakes"),
    ("CancelledStakes",      "cancelled_stakes"),
    ("WonAmount",            "won_amount"),
    ("RealWonAmount",        "real_won_amount"),
    ("CancelledAmount",      "cancelled_amount"),
    ("OpenBonusStakes",      "open_bonus_stakes"),
    ("LostBonusStakes",      "lost_bonus_stakes"),
    ("WonBonusStakes",       "won_bonus_stakes"),
    ("CancelledBonusStakes", "cancelled_bonus_stakes"),
    ("CancelledBonusAmount", "cancelled_bonus_amount"),
    ("WonBonusAmount",       "won_bonus_amount"),
    ("RealWonBonusAmount",   "real_won_bonus_amount"),
    ("StakesTaken",          "stakes_taken"),
    ("BonusStakes",          "bonus_stakes"),
]

# Filtro de bet_ids (se reutiliza en todas las queries)
BET_FILTER = f"AND bet_id IN ({BET_IDS_STR})" if BET_IDS else ""

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 1: Raw placed_bets

# COMMAND ----------

print("=" * 80)
print("SECCION 1: Raw placed_bets")
print("=" * 80)

df_pb = spark.sql(f"""
    SELECT 
        bet_id, betslip_id, cust_id, leg_no, part_no,
        bet_status, stake, bonus_bal_stake, bonus_stake_used,
        stake_per_line, num_lines, cr_date, modification_bets_date,
        bet_type, sport_code
    FROM {TABLE_PLACED_BETS}
    WHERE leg_no = 0
      AND part_no = 0
      AND bet_status NOT IN ('X')
      AND (stake - bonus_bal_stake) <> 0.0
      {BET_FILTER}
      AND cr_date >= CAST('{DATE_INI}' AS TIMESTAMP)
      AND cr_date <= CAST('{DATE_FIN}' AS TIMESTAMP)
    ORDER BY bet_id, cr_date
""")
display(df_pb)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 2: Raw settled_bets

# COMMAND ----------

print("=" * 80)
print("SECCION 2: Raw settled_bets")
print("=" * 80)

df_sb = spark.sql(f"""
    SELECT 
        bet_id, cust_id, leg_no, part_no,
        settled_at, OrderId, RefOrderId,
        num_lines, num_lines_win, num_lines_lose, num_lines_void,
        cash_ret, cash_rfd, cash_out_stake, cash_out_win,
        token_rfd, bonus_bal_refund, bb_ret
    FROM {TABLE_SETTLED_BETS}
    WHERE leg_no = 0
      AND part_no = 0
      {BET_FILTER}
      AND settled_at >= CAST('{DATE_INI}' AS TIMESTAMP)
      AND settled_at <= CAST('{DATE_FIN}' AS TIMESTAMP)
    ORDER BY bet_id, settled_at
""")
display(df_sb)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 3: Cadena recursiva (Vista 2)

# COMMAND ----------

print("=" * 80)
print("SECCION 3: Cadena recursiva (Vista 2)")
print("=" * 80)

# Paso previo: identificar bet_ids candidatos (igual que Vista 1 / sp_GetAllChildTransactionsPlaytech_Incremental)
# Un bet_id puede ser candidato por su placed_bet (cr_date en rango) O por tener una liquidacion
# (settled_at en rango), aunque la apuesta se creara antes de DATE_INI.
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_01_candidate_bet_ids AS
    SELECT DISTINCT t.bet_id
    FROM (
        SELECT pb.bet_id
        FROM {TABLE_PLACED_BETS} pb
        WHERE pb.leg_no = 0
          AND pb.part_no = 0
          AND pb.bet_status NOT IN ('X')
          AND (pb.stake - pb.bonus_bal_stake) <> 0.0
          {BET_FILTER}
          AND pb.cr_date >= CAST('{DATE_INI}' AS TIMESTAMP)

        UNION ALL

        SELECT sb.bet_id
        FROM {TABLE_SETTLED_BETS} sb
        WHERE sb.leg_no = 0
          AND sb.part_no = 0
          {BET_FILTER}
          AND sb.settled_at >= CAST('{DATE_INI}' AS TIMESTAMP)
          AND sb.settled_at <= CAST('{DATE_FIN}' AS TIMESTAMP)
    ) t
""")

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_02_recursive_chain AS
    WITH RECURSIVE aux_bets (
        betslip_id, cust_id, bet_id, leg_no, part_no,
        TransactionUtcDate, OrderId, RefOrderId, path, level
    ) AS (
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
          AND pb.bet_id IN (SELECT bet_id FROM debug_01_candidate_bet_ids)

        UNION ALL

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
    WHERE TransactionUtcDate >= CAST('{DATE_INI}' AS TIMESTAMP)
""")

df_chain = spark.sql("SELECT * FROM debug_02_recursive_chain ORDER BY bet_id, level, OrderId")
display(df_chain)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 4: Desglose de los 3 bloques de doble entrada (Vista 3)

# COMMAND ----------

print("=" * 80)
print("SECCION 4: Bloque 1 - TOMADA DE APUESTA")
print("=" * 80)

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_03_block1 AS
    SELECT 
        'BLOQUE_1_TOMADA' AS block_label,
        t.betslip_id AS BetslipId,
        t.bet_id AS BetId,
        t.cust_id AS CustBetId,
        t.TransactionUtcDate,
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
    INNER JOIN debug_02_recursive_chain t
        ON pb.bet_id = t.bet_id 
        AND pb.leg_no = t.leg_no 
        AND pb.part_no = t.part_no 
        AND pb.cust_id = t.cust_id
        AND t.OrderId = 0
""")
display(spark.sql("SELECT * FROM debug_03_block1 ORDER BY BetId, OrderId"))

# COMMAND ----------

print("=" * 80)
print("SECCION 4: Bloque 2 - RESOLUCION (compensar apuesta abierta si primera)")
print("=" * 80)

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_03_block2 AS
    SELECT 
        'BLOQUE_2_RESOLUCION' AS block_label,
        t.betslip_id AS BetslipId,
        t.bet_id AS BetId,
        t.cust_id AS CustBetId,
        t.TransactionUtcDate,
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
            WHEN sb.num_lines_win > 0 THEN ((sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake) * 100.0
            WHEN sb.cash_out_stake > 0 THEN sb.cash_out_stake * 100.0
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
    INNER JOIN debug_02_recursive_chain t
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
""")
display(spark.sql("SELECT * FROM debug_03_block2 ORDER BY BetId, OrderId"))

# COMMAND ----------

print("=" * 80)
print("SECCION 4: Bloque 3 - COMPENSAR RESOLUCION")
print("=" * 80)

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_03_block3 AS
    SELECT 
        'BLOQUE_3_COMPENSAR' AS block_label,
        t.betslip_id AS BetslipId,
        t.bet_id AS BetId,
        t.cust_id AS CustBetId,
        t.TransactionUtcDate,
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
            WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN
                        CASE 
                            WHEN sb.cash_out_stake <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                            ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.stake) * 100.0
                        END
                    ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                END
            ELSE NULL 
        END AS WonAmount,
        (sb.cash_rfd + sb.token_rfd) * 100.0 AS CancelledAmount,
        CASE 
            WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
                CASE 
                    WHEN pb.bonus_stake_used <> 0 THEN
                        CASE 
                            WHEN sb.cash_out_stake <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                            ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                        END
                    ELSE
                        CASE 
                            WHEN sb.cash_out_stake <> 0 THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) * 100.0
                            ELSE 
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
    FROM {TABLE_SETTLED_BETS} sb
    INNER JOIN debug_02_recursive_chain t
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
""")
display(spark.sql("SELECT * FROM debug_03_block3 ORDER BY BetId, OrderId"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 5: Union de los 3 bloques (Vista 3 completa)

# COMMAND ----------

print("=" * 80)
print("SECCION 5: Vista 3 completa (3 bloques unidos)")
print("=" * 80)

spark.sql("""
    CREATE OR REPLACE TEMP VIEW debug_03_double_entry AS
    SELECT * FROM debug_03_block1
    UNION ALL
    SELECT * FROM debug_03_block2
    UNION ALL
    SELECT * FROM debug_03_block3
""")

display(spark.sql("SELECT * FROM debug_03_double_entry ORDER BY BetId, block_label, OrderId"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 6: Agregacion final (Vista 5)

# COMMAND ----------

print("=" * 80)
print("SECCION 6: Agregacion final (Vista 5)")
print("=" * 80)

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_05_aggregated AS
    SELECT  
        t.BetslipId as betslip_id,
        t.BetId as bet_id,
        t.CustBetId as cust_bet_id,
        t.TransactionUtcDate as transaction_utc_date,
        convert_timezone('UTC', {SPAIN_TIME}, t.TransactionUtcDate) as transaction_date,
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
        SUM(COALESCE(t.BonusStakes, 0)) AS bonus_stakes
    FROM debug_03_double_entry t
    GROUP BY 
        t.BetslipId,
        t.BetId,
        t.CustBetId,
        t.TransactionUtcDate
""")

display(spark.sql("SELECT * FROM debug_05_aggregated ORDER BY bet_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 7: Reconciliacion por bloque y campo numerico

# COMMAND ----------

print("=" * 80)
print("SECCION 7: Reconciliacion por bloque y campo")
print("=" * 80)

# Para cada campo numerico, mostrar el SUM agrupado por block_label
reconciliation_sqls = []
for lhf_field, dbx_field in CAMPOS_NUMERICOS:
    reconciliation_sqls.append(f"""
        SELECT 
            '{lhf_field}' AS field_name,
            block_label,
            SUM(COALESCE({lhf_field}, 0)) AS total
        FROM debug_03_double_entry
        GROUP BY block_label
    """)

reconciliation_union = " UNION ALL ".join(reconciliation_sqls)
df_recon = spark.sql(f"""
    SELECT 
        field_name,
        block_label,
        total
    FROM ({reconciliation_union}) r
    ORDER BY field_name, block_label
""")
display(df_recon)

# Pivot table: filas = campo, columnas = bloque
df_recon_pivot = spark.sql(f"""
    SELECT 
        field_name,
        SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN total ELSE 0 END) AS bloque_1_tomada,
        SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN total ELSE 0 END) AS bloque_2_resolucion,
        SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN total ELSE 0 END) AS bloque_3_compensar,
        SUM(total) AS total_calculado
    FROM ({reconciliation_union}) r
    GROUP BY field_name
    ORDER BY field_name
""")
display(df_recon_pivot)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 8: Comparacion Databricks vs LHF (SQL Server)

# COMMAND ----------

print("=" * 80)
print("SECCION 8: Comparacion Databricks vs LHF")
print("=" * 80)

# Datos de Databricks (agregacion final)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_dbx_final AS
    SELECT 
        bet_id,
        cust_bet_id,
        transaction_utc_date,
        transaction_date,
        open_stakes, lost_stakes, won_stakes, cancelled_stakes,
        won_amount, real_won_amount, cancelled_amount,
        open_bonus_stakes, lost_bonus_stakes, won_bonus_stakes, cancelled_bonus_stakes,
        cancelled_bonus_amount, won_bonus_amount, real_won_bonus_amount,
        stakes_taken, bonus_stakes
    FROM debug_05_aggregated
""")

# Datos del LHF (SQL Server legacy)
lhf_bet_filter = f"AND BetId IN ({BET_IDS_STR})" if BET_IDS else ""

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW debug_lhf_final AS
    SELECT 
        BetId AS bet_id,
        CustBetId AS cust_bet_id,
        TransactionUtcDate AS transaction_utc_date,
        TransactionDate AS transaction_date,
        OpenStakes AS open_stakes,
        LostStakes AS lost_stakes,
        WonStakes AS won_stakes,
        CancelledStakes AS cancelled_stakes,
        WonAmount AS won_amount,
        RealWonAmount AS real_won_amount,
        CancelledAmount AS cancelled_amount,
        OpenBonusStakes AS open_bonus_stakes,
        LostBonusStakes AS lost_bonus_stakes,
        WonBonusStakes AS won_bonus_stakes,
        CancelledBonusStakes AS cancelled_bonus_stakes,
        CancelledBonusAmount AS cancelled_bonus_amount,
        WonBonusAmount AS won_bonus_amount,
        RealWonBonusAmount AS real_won_bonus_amount,
        StakesTaken AS stakes_taken,
        BonusStakes AS bonus_stakes
    FROM {LHF_TABLE}
    WHERE 1=1
    {lhf_bet_filter}
    AND TransactionDate >= CAST('{DATE_INI}' AS TIMESTAMP)
    AND TransactionDate <= CAST('{DATE_FIN}' AS TIMESTAMP)
""")

# Full outer join para comparar
compare_select = []
for lhf_field, dbx_field in CAMPOS_NUMERICOS:
    compare_select.append(f"""
        COALESCE(d.{dbx_field}, 0) AS {dbx_field}_dbx,
        COALESCE(l.{dbx_field}, 0) AS {dbx_field}_lhf,
        COALESCE(d.{dbx_field}, 0) - COALESCE(l.{dbx_field}, 0) AS {dbx_field}_diff
    """)

compare_cols = ",".join(compare_select)

df_compare = spark.sql(f"""
    SELECT 
        COALESCE(d.bet_id, l.bet_id) AS bet_id,
        COALESCE(d.cust_bet_id, l.cust_bet_id) AS cust_bet_id,
        COALESCE(d.transaction_utc_date, l.transaction_utc_date) AS transaction_utc_date,
        COALESCE(d.transaction_date, l.transaction_date) AS transaction_date,
        CASE 
            WHEN d.bet_id IS NOT NULL AND l.bet_id IS NULL THEN 'SOLO_DBX'
            WHEN d.bet_id IS NULL AND l.bet_id IS NOT NULL THEN 'SOLO_LHF'
            ELSE 'AMBOS'
        END AS match_status,
        {compare_cols}
    FROM debug_dbx_final d
    FULL OUTER JOIN debug_lhf_final l
        ON d.bet_id = l.bet_id
        AND d.cust_bet_id = l.cust_bet_id
        AND d.transaction_utc_date = l.transaction_utc_date
    ORDER BY bet_id
""")

display(df_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SECCION 9: Resumen de descuadres

# COMMAND ----------

print("=" * 80)
print("SECCION 9: Resumen de descuadres (solo campos con diff != 0)")
print("=" * 80)

# Filtrar solo las filas con algun descuadre
diff_conditions = " OR ".join([
    f"{dbx_field}_diff <> 0" 
    for _, dbx_field in CAMPOS_NUMERICOS
])

df_diffs = spark.sql(f"""
    WITH compare AS (
        SELECT 
            COALESCE(d.bet_id, l.bet_id) AS bet_id,
            COALESCE(d.cust_bet_id, l.cust_bet_id) AS cust_bet_id,
            COALESCE(d.transaction_utc_date, l.transaction_utc_date) AS transaction_utc_date,
            COALESCE(d.transaction_date, l.transaction_date) AS transaction_date,
            CASE 
                WHEN d.bet_id IS NOT NULL AND l.bet_id IS NULL THEN 'SOLO_DBX'
                WHEN d.bet_id IS NULL AND l.bet_id IS NOT NULL THEN 'SOLO_LHF'
                ELSE 'AMBOS'
            END AS match_status,
            {compare_cols}
        FROM debug_dbx_final d
        FULL OUTER JOIN debug_lhf_final l
            ON d.bet_id = l.bet_id
            AND d.cust_bet_id = l.cust_bet_id
            AND d.transaction_utc_date = l.transaction_utc_date
    )
    SELECT * FROM compare
    WHERE {diff_conditions}
    ORDER BY bet_id
""")

display(df_diffs)

# COMMAND ----------

print("DEBUG COMPLETADO")
print(f"Revisa las secciones 1-9 para identificar el punto exacto de divergencia.")
print(f"Flujo: Raw (1,2) -> Cadena recursiva (3) -> Bloques (4) -> Union (5) -> Agregacion (6) -> Reconciliacion (7) -> Comparacion LHF (8) -> Descuadres (9)")
