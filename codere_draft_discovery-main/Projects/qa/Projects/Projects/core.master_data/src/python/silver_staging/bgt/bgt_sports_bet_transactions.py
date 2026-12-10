# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("DATE_INI",'',"DATE_INI")
dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])

# COMMAND ----------

LICENSE = dbutils.widgets.get("LICENSE")
MODE = dbutils.widgets.get("MODE")

if LICENSE == "victoria":
    SYSTEM = 2
    BTP_KEYTYPESNR = 22
elif LICENSE == "madrid":
    SYSTEM = 3
    BTP_KEYTYPESNR = 39
elif LICENSE == "valencia":
    SYSTEM = 1
    BTP_KEYTYPESNR = 22
else:
    raise ValueError(f"Unknown LICENSE: {LICENSE}")

# Fix #2: Madrid requires account 2701 for Tax2Amount / PaidOutTax2 / FreeBetTax2Amount
# Fix #3 + #4: Madrid Online nodes (bgt_node_type_name = 'Online') excluded t_BetTicketsNr = -1;
#              non-Online nodes (CustomerCards, Terminals, Shops, etc.) had no BetTicketsNr restriction
ACCOUNT_NAMES_FILTER = "(3,4,9,10,23,11,25,2701,2705,2704,102,105)" if LICENSE == "madrid" else "(3,4,9,10,23,11,25,2705,2704,102,105)"
BET_TICKET_FILTER = "AND (n.bgt_node_type_name <> 'Online' OR p1.t_BetTicketsNr <> -1)" if LICENSE == "madrid" else ""

# Origen
SRC_CATALOG = f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"
SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{LICENSE}_paymentservice.transactions"

# Destino
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "bgt"
DST_TABLE = f"bgt_sports_bet_transactions_{LICENSE}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Fix #1: Madrid excludes tickets migrated to Playtech Mexico from 2021-03-08 18:00
MIGRATED_TICKETS_FILTER = f"""AND NOT EXISTS (
        SELECT 1 FROM {DST_CATALOG}.config.migrted_tickets_mexico_20210308 aux
        WHERE aux.bt_BetTicketsId = t.t_BetTicketsNr
          AND t.t_CreationDate > aux.PlaytechMigrationDate
    )""" if LICENSE == "madrid" else ""

LST_KEY = ["transactions_id", "src_system_id"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

spark.conf.set("spark.databricks.io.cache.enabled", "true")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ensure Checkpoint Table

# COMMAND ----------

try:
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"Checkpoint table ready in {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}")
except Exception as ex:
    log.error(f"ERROR ENSURING CHECKPOINT TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Temp Tables Setup
# MAGIC Prefijo aux_{DST_TABLE} para tablas temporales. Se borran al inicio del script (sin bloques).

# COMMAND ----------

TMP_SCHEMA = f"{DST_CATALOG}.etl"
TMP = f"{TMP_SCHEMA}.aux_{DST_TABLE}"
TMP_STEPS = ("step1", "step2A", "step2B", "step3_debit", "step3_credit", "step3", "final")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TMP_SCHEMA}")

# Borrar tablas de runs anteriores (estrategia sin bloques: DROP al inicio)
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

log.info(f"Temp tables prefix: {TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"MODE = {MODE}")
        log.info(f"GET LAST VALUE FOR {DST_FULL_TABLE_NAME} IN CHECKPOINT AS START DATE")

        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date

        START_DATE = str(last_checkpoint_value)

        log.info(f"GET LAST VALUE PRESENT IN {SRC_FULL_TABLE_NAME} AS END DATE")

        END_DATE = spark.sql(f"""
            SELECT MAX(t_CreationDate) as max_date FROM {SRC_FULL_TABLE_NAME} 
            WHERE t_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
        """).first().max_date

    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        START_DATE = None
        END_DATE = None
        if DATE_INI_str and DATE_FIN_str and DATE_INI_str != 'null' and DATE_FIN_str != 'null':
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA FROM {START_DATE} TO {END_DATE}")
        else:
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")

    else:  # Full Mode
        log.info(f"MODE = {MODE}")
        START_DATE = '1900-01-01'

        END_DATE = spark.sql(f"""
            SELECT MAX(t_CreationDate) as max_date FROM {SRC_FULL_TABLE_NAME}
        """).first().max_date

        END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())

    log.info(f"MODE={MODE} START_DATE={START_DATE} END_DATE={END_DATE}")
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: base join transactions + journalentries

# COMMAND ----------

log.info("Building step1")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_step1 AS
    SELECT
        t.t_TransactionsId,
        t.t_CreationDate AS TransactionUtcDate,
        t.t_TransactionTypesNr,
        t.t_BetTicketsNr,
        j.j_DebitAccountNr,
        j.j_CreditAccountNr,
        j.j_BalanceParam1,
        j.j_BalanceParam2,
        j.j_Amount
    FROM {SRC_CATALOG}.{LICENSE}_paymentservice.journalentries j
    INNER JOIN {SRC_FULL_TABLE_NAME} t
        ON j.j_TransactionsNr = t.t_TransactionsId
    WHERE j.j_StatusNr = 100001
      AND t.t_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
      AND t.t_CreationDate <= CAST('{END_DATE}' AS TIMESTAMP)
      {MIGRATED_TICKETS_FILTER}
""")
log.info(f"{TMP}_step1 created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2A: ARC tickets

# COMMAND ----------

log.info("Building step2A")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_step2A AS
    SELECT DISTINCT
        bt.bt_BetTicketsId AS TicketId,
        CAST(1 AS BOOLEAN) AS IsARC
    FROM {TMP}_step1 aux
    JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.bettickets bt
        ON aux.t_BetTicketsNr = bt.bt_BetTicketsId
    JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.bets be
        ON bt.bt_BetTicketsId = be.be_BetticketsNr
    JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br
        ON be.be_BetsId = br.br_BetsNr
    WHERE aux.j_BalanceParam2 NOT IN (201, 202)
      AND br.br_BetProductSubTypesNr IN (201, 202)
""")
log.info(f"{TMP}_step2A created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2B: nodo reasignado por ticket

# COMMAND ----------

log.info("Building step2B")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_step2B AS
    SELECT
        iv.t_BetTicketsNr AS TicketId,
        t2.CodNodoReasignado
    FROM (SELECT DISTINCT t_BetTicketsNr FROM {TMP}_step1) iv
    LEFT JOIN LATERAL (
        SELECT
            CASE WHEN COALESCE(t2.t_NodesNr2, 0) = 0
                 THEN t2.t_NodesNr1
                 ELSE t2.t_NodesNr2
            END AS CodNodoReasignado
        FROM {SRC_FULL_TABLE_NAME} t2
        WHERE t2.t_transactiontypesnr IN (100, 101)
          AND t2.t_betticketsnr = iv.t_BetTicketsNr
        ORDER BY t2.t_TransactionsId
        LIMIT 1
    ) t2
""")
log.info(f"{TMP}_step2B created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: enriquecimiento + agrupación con accounts y nodes

# COMMAND ----------

log.info("Building step3 - Parte Débito")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_step3_debit AS
    SELECT
        t_TransactionsId, country, time_zone, offset_business_time,
        TransactionUtcDate,
        FROM_UTC_TIMESTAMP(TransactionUtcDate, time_zone) AS TransactionLocalDate,
        TIMESTAMPADD(HOUR, -offset_business_time, FROM_UTC_TIMESTAMP(TransactionUtcDate, time_zone)) AS TransactionJornadaNegocioDate,
        t_TransactionTypesNr, t_BetTicketsNr, j_BalanceParam1, j_BalanceParam2,
        src_system_id, a_NodesNr, a_AccountNamesNr, bgt_node_types_cd,
        SUM(Amount) AS Amount,
        MAX(CASE WHEN arc.TicketId IS NULL THEN 0 ELSE 1 END) AS is_arc
    FROM (
        SELECT
            p1.t_TransactionsId, p1.TransactionUtcDate, p1.t_TransactionTypesNr,
            p1.t_BetTicketsNr, p1.j_BalanceParam1, p1.j_BalanceParam2,
            -p1.j_Amount AS Amount, n.src_system_id, a.a_NodesNr,
            a.a_AccountNamesNr, n.bgt_node_types_cd, n.country,
            n.time_zone, n.offset_business_time
        FROM {TMP}_step1 p1
        INNER JOIN {SRC_CATALOG}.{LICENSE}_paymentservice.Accounts a
            ON p1.j_DebitAccountNr = a.a_AccountsId
        INNER JOIN {DST_CATALOG}.bgt.active_nodes_bgt n
            ON a.a_NodesNr = n.bgt_nodes_id AND n.src_system_id = {SYSTEM} AND n.is_test = false
        WHERE a.a_AccountNamesNr IN {ACCOUNT_NAMES_FILTER}
          AND n.bgt_node_types_cd <> 102
          {BET_TICKET_FILTER}
    ) x
    LEFT JOIN {TMP}_step2A arc ON x.t_BetTicketsNr = arc.TicketId
    GROUP BY t_TransactionsId, src_system_id, country, time_zone, offset_business_time,
        TransactionUtcDate, t_TransactionTypesNr, t_BetTicketsNr,
        j_BalanceParam1, j_BalanceParam2, a_NodesNr, a_AccountNamesNr, bgt_node_types_cd
""")

log.info("Building step3 - Parte Crédito")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_step3_credit AS
    SELECT
        t_TransactionsId, country, time_zone, offset_business_time,
        TransactionUtcDate,
        FROM_UTC_TIMESTAMP(TransactionUtcDate, time_zone) AS TransactionLocalDate,
        TIMESTAMPADD(HOUR, -offset_business_time, FROM_UTC_TIMESTAMP(TransactionUtcDate, time_zone)) AS TransactionJornadaNegocioDate,
        t_TransactionTypesNr, t_BetTicketsNr, j_BalanceParam1, j_BalanceParam2,
        src_system_id, a_NodesNr, a_AccountNamesNr, bgt_node_types_cd,
        SUM(Amount) AS Amount,
        MAX(CASE WHEN arc.TicketId IS NULL THEN 0 ELSE 1 END) AS is_arc
    FROM (
        SELECT
            p1.t_TransactionsId, p1.TransactionUtcDate, p1.t_TransactionTypesNr,
            p1.t_BetTicketsNr, p1.j_BalanceParam1, p1.j_BalanceParam2,
            p1.j_Amount AS Amount, n.src_system_id, a.a_NodesNr,
            a.a_AccountNamesNr, n.bgt_node_types_cd, n.country,
            n.time_zone, n.offset_business_time
        FROM {TMP}_step1 p1
        INNER JOIN {SRC_CATALOG}.{LICENSE}_paymentservice.Accounts a
            ON p1.j_CreditAccountNr = a.a_AccountsId
        INNER JOIN {DST_CATALOG}.bgt.active_nodes_bgt n
            ON a.a_NodesNr = n.bgt_nodes_id AND n.src_system_id = {SYSTEM} AND n.is_test = false
        WHERE a.a_AccountNamesNr IN {ACCOUNT_NAMES_FILTER}
          AND n.bgt_node_types_cd <> 102
          {BET_TICKET_FILTER}
    ) x
    LEFT JOIN {TMP}_step2A arc ON x.t_BetTicketsNr = arc.TicketId
    GROUP BY t_TransactionsId, src_system_id, country, time_zone, offset_business_time,
        TransactionUtcDate, t_TransactionTypesNr, t_BetTicketsNr,
        j_BalanceParam1, j_BalanceParam2, a_NodesNr, a_AccountNamesNr, bgt_node_types_cd
""")

log.info("Uniendo ambas partes en step3 final")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_step3 AS
    SELECT * FROM {TMP}_step3_debit
    UNION ALL
    SELECT * FROM {TMP}_step3_credit
""")
log.info(f"{TMP}_step3 created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step final: agregaciones + free-bet (UNION ALL) + JOIN nodo reasignado

# COMMAND ----------

log.info("Building final")
spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_final AS
    SELECT
        tf.t_TransactionsId AS transactions_id,
        tf.src_system_id,
        tf.a_NodesNr AS bgt_nodes_id,
        tf.t_BetTicketsNr AS bet_ticket_id,
        tf.j_BalanceParam1 AS product_cd,
        tf.j_BalanceParam2 AS subproduct_cd,
        tf.country,
        tf.time_zone,
        tf.offset_business_time,
        tf.is_arc,
        tf.TransactionUtcDate AS transactions_creation_date,
        tf.TransactionLocalDate AS transactions_local_creation_date,
        tf.TransactionJornadaNegocioDate AS transactions_local_business_creation_date,
        date_format(tf.TransactionLocalDate, 'yyyyMMdd') * 100 + hour(tf.TransactionLocalDate) AS transactions_local_creation_date_hour,
        nc.CodNodoReasignado AS bgt_node_channel_id,
        SUM(OpenStakes) AS open_stakes,
        SUM(LostStakes) AS lost_stakes,
        SUM(WonStakes) AS won_stakes,
        SUM(CancelledStakes) AS cancelled_stakes,
        SUM(WonAmount) AS won_amount,
        SUM(BonusAmount) AS bonus_amount,
        SUM(CancelledAmount) AS cancelled_amount,
        SUM(Tax1Amount) AS tax1_amount,
        SUM(Tax2Amount) AS tax2_amount,
        SUM(PaidOutTax1) AS paid_out_tax1,
        SUM(PaidOutTax2) AS paid_out_tax2,
        SUM(FreeBetOpenStakes) AS free_bet_open_stakes,
        SUM(FreeBetLostStakes) AS free_bet_lost_stakes,
        SUM(FreeBetWonStakes) AS free_bet_won_stakes,
        SUM(FreeBetCancelledStakes) AS freebet_cancelled_stakes,
        SUM(RealWonAmount) AS real_won_amount,
        SUM(FreeBetWonAmount) AS free_bet_won_amount,
        SUM(FreeBetCancelledAmount) AS free_bet_cancelled_amount,
        SUM(FreeBetRealWonAmount) AS free_bet_real_won_amount,
        SUM(FreeBetTax1Amount) AS free_bet_tax1_amount,
        SUM(FreeBetTax2Amount) AS free_bet_tax2_amount,
        SUM(FreeBonusAmount) AS free_bonus_amount
    FROM (
        SELECT
            t.t_TransactionsId, t.country, t.time_zone, t.offset_business_time,
            t.TransactionUtcDate, t.TransactionLocalDate, t.TransactionJornadaNegocioDate,
            t.t_BetTicketsNr, t.j_BalanceParam1, t.j_BalanceParam2, t.is_arc,
            t.src_system_id, t.a_NodesNr, t.bgt_node_types_cd,
            SUM(CASE WHEN t.a_accountNamesNr = 3  THEN t.Amount ELSE 0 END) AS OpenStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 9  THEN t.Amount ELSE 0 END) AS LostStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 10 THEN t.Amount ELSE 0 END) AS WonStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 23 THEN t.Amount ELSE 0 END) AS CancelledStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 11 THEN t.Amount ELSE 0 END) AS WonAmount,
            SUM(CASE WHEN t.a_accountNamesNr = 105 THEN t.Amount ELSE NULL END) AS BonusAmount,
            SUM(CASE WHEN t.a_accountNamesNr = 25 THEN t.Amount ELSE 0 END) AS CancelledAmount,
            SUM(CASE WHEN (t.a_accountNamesNr = 11 AND t.Amount < 0)
                          OR (t.a_AccountNamesNr IN (102) AND t.t_TransactionTypesNr IN (150,151) AND t.Amount < 0) THEN t.Amount
                     WHEN (t.a_accountNamesNr = 11 AND t.Amount > 0)
                          OR (t.a_AccountNamesNr IN (102) AND t.t_TransactionTypesNr IN (120,121) AND t.Amount > 0) THEN t.Amount
                     ELSE NULL END) AS RealWonAmount,
            SUM(CASE WHEN (t.a_AccountNamesNr IN (2704) AND t.t_TransactionTypesNr IN (120,150))
                          OR (t.a_AccountNamesNr IN (4) AND t.t_TransactionTypesNr IN (121,151)) THEN t.Amount
                     ELSE 0 END) AS Tax1Amount,
            SUM(CASE WHEN (t.a_AccountNamesNr IN (2705) AND t.t_TransactionTypesNr IN (120,150))
                          OR (t.a_AccountNamesNr IN (2701) AND t.t_TransactionTypesNr IN (121,151)) THEN t.Amount
                     ELSE 0 END) AS Tax2Amount,
            SUM(CASE WHEN (t.a_accountNamesNr = 2704 AND t.t_TransactionTypesNr IN (160,161,170,171,180,181,200,201,210,211,220,221,230,1170,1171) AND t.t_BetTicketsNr > 0)
                          THEN t.Amount * (-1)
                     WHEN (t.a_accountNamesNr = 4 AND t.bgt_node_types_cd = 10111) THEN t.Amount
                     ELSE NULL END) AS PaidOutTax1,
            SUM(CASE WHEN (t.a_accountNamesNr = 2705 AND t.t_TransactionTypesNr IN (160,161,170,171,180,181,200,201,210,211,220,221,230,1170,1171) AND t.t_BetTicketsNr > 0)
                          THEN t.Amount * (-1)
                     WHEN (t.a_accountNamesNr = 2701 AND t.bgt_node_types_cd = 10111) THEN t.Amount
                     ELSE NULL END) AS PaidOutTax2,
            NULL AS FreeBetOpenStakes,
            NULL AS FreeBetLostStakes,
            NULL AS FreeBetWonStakes,
            NULL AS FreeBetCancelledStakes,
            NULL AS FreeBetWonAmount,
            NULL AS FreeBetCancelledAmount,
            NULL AS FreeBetRealWonAmount,
            NULL AS FreeBetTax1Amount,
            NULL AS FreeBetTax2Amount,
            NULL AS FreeBonusAmount
        FROM {TMP}_step3 t
        GROUP BY
            t.t_TransactionsId, t.country, t.time_zone, t.offset_business_time,
            t.TransactionUtcDate, t.TransactionLocalDate, t.TransactionJornadaNegocioDate,
            t.t_BetTicketsNr, t.j_BalanceParam1, t.j_BalanceParam2, t.is_arc,
            t.src_system_id, t.a_NodesNr, t.bgt_node_types_cd

        UNION ALL

        SELECT
            t.t_TransactionsId, t.country, t.time_zone, t.offset_business_time,
            t.TransactionUtcDate, t.TransactionLocalDate, t.TransactionJornadaNegocioDate,
            t.t_BetTicketsNr, t.j_BalanceParam1, t.j_BalanceParam2, t.is_arc,
            t.src_system_id, t.a_NodesNr, t.bgt_node_types_cd,
            NULL AS OpenStakes, NULL AS LostStakes, NULL AS WonStakes,
            NULL AS CancelledStakes, NULL AS WonAmount, NULL AS BonusAmount,
            NULL AS CancelledAmount, NULL AS RealWonAmount,
            NULL AS Tax1Amount, NULL AS Tax2Amount,
            NULL AS PaidOutTax1, NULL AS PaidOutTax2,
            SUM(CASE WHEN t.a_accountNamesNr = 3  THEN t.Amount ELSE 0 END) AS FreeBetOpenStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 9  THEN t.Amount ELSE 0 END) AS FreeBetLostStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 10 THEN t.Amount ELSE 0 END) AS FreeBetWonStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 23 THEN t.Amount ELSE 0 END) AS FreeBetCancelledStakes,
            SUM(CASE WHEN t.a_accountNamesNr = 11 THEN t.Amount ELSE 0 END) AS FreeBetWonAmount,
            SUM(CASE WHEN t.a_accountNamesNr = 25 THEN t.Amount ELSE 0 END) AS FreeBetCancelledAmount,
            SUM(CASE WHEN ((t.a_accountNamesNr = 11 AND t.Amount < 0)
                            OR (t.a_AccountNamesNr IN (102) AND t.t_TransactionTypesNr IN (150,151) AND t.Amount < 0)) THEN t.Amount
                     WHEN ((t.a_accountNamesNr = 11 AND t.Amount > 0)
                            OR (t.a_AccountNamesNr IN (102) AND t.t_TransactionTypesNr IN (120,121) AND t.Amount > 0)) THEN t.Amount
                     ELSE NULL END) AS FreeBetRealWonAmount,
            SUM(CASE WHEN ((t.a_AccountNamesNr IN (2704) AND t.t_TransactionTypesNr IN (120,150))
                            OR (t.a_AccountNamesNr IN (4) AND t.t_TransactionTypesNr IN (121,151))) THEN t.Amount
                     ELSE 0 END) AS FreeBetTax1Amount,
            SUM(CASE WHEN ((t.a_AccountNamesNr IN (2705) AND t.t_TransactionTypesNr IN (120,150))
                            OR (t.a_AccountNamesNr IN (2701) AND t.t_TransactionTypesNr IN (121,151))) THEN t.Amount
                     ELSE 0 END) AS FreeBetTax2Amount,
            SUM(CASE WHEN (t.a_accountNamesNr = 105) THEN t.Amount ELSE NULL END) AS FreeBonusAmount
        FROM {TMP}_step3 t
        JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.betticketproperties btp
            ON t.t_BetTicketsNr = btp.btp_BetTicketsNr
           AND (btp.btp_keyTypesNr = {BTP_KEYTYPESNR} OR btp.btp_Key = 'VoucherCode')
        JOIN {SRC_CATALOG}.{LICENSE}_bonusservice.bonusvouchers bv
            ON btp.btp_Value = bv.bv_BonusVoucherCode
        JOIN {SRC_CATALOG}.{LICENSE}_bonusservice.bonusoffers bo
            ON bv.bv_BonusOfferNr = bo.bo_BonusOfferId AND bo.bo_BonusTypeNr IN (1,2,7,10)
        GROUP BY
            t.t_TransactionsId, t.country, t.time_zone, t.offset_business_time,
            t.TransactionUtcDate, t.TransactionLocalDate, t.TransactionJornadaNegocioDate,
            t.t_BetTicketsNr, t.j_BalanceParam1, t.j_BalanceParam2, t.is_arc,
            t.src_system_id, t.a_NodesNr, t.bgt_node_types_cd
    ) tf
    LEFT JOIN {TMP}_step2B nc
        ON tf.t_BetTicketsNr = nc.TicketId
    GROUP BY
        tf.t_TransactionsId, tf.src_system_id, tf.a_NodesNr, tf.t_BetTicketsNr,
        tf.j_BalanceParam1, tf.j_BalanceParam2, tf.country, tf.time_zone,
        tf.offset_business_time, tf.is_arc, tf.TransactionUtcDate,
        tf.TransactionLocalDate, tf.TransactionJornadaNegocioDate, nc.CodNodoReasignado
""")
log.info(f"{TMP}_final created")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge into destination

# COMMAND ----------

df_final = spark.read.table(f"{TMP}_final")
record_count = df_final.count()
log.info(f"Total records to process: {record_count}")

df_final = functions_delta.add_audit_columns(spark, df_final)
functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)

if record_count == 0:
    log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
else:
    log.info(f"START MERGE INTO {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"Successfully merged {record_count} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if (MODE == 'Incremental' or MODE == 'Full') and record_count > 0:
        log.info(f"START REGISTER CHECKPOINT: {DST_FULL_TABLE_NAME}")

        max_date_df = spark.sql(f"""
            SELECT MAX(transactions_creation_date) as max_date FROM {DST_FULL_TABLE_NAME}
        """).first().max_date

        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{SRC_FULL_TABLE_NAME}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_date_df),
            column_name_data_date="transactions_creation_date",
            load_type=MODE,
            type_key=f"Por columnas {LST_KEY}"
        )
        log.info(f"FINISH REGISTER CHECKPOINT - Last date: {max_date_df}")
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed - Checkpoint not updated")
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


