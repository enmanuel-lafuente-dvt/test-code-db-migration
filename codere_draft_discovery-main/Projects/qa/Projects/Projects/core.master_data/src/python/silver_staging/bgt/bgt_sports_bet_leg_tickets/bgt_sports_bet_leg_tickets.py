# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters

# COMMAND ----------

LICENSE = dbutils.widgets.get("LICENSE")
MODE = dbutils.widgets.get("MODE")

if LICENSE == "victoria":
    SYSTEM = 2
elif LICENSE == "madrid":
    SYSTEM = 3
elif LICENSE == "valencia":
    SYSTEM = 1
else:
    raise ValueError(f"Unknown LICENSE: {LICENSE}")

# Origen
# SRC_CATALOG = f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"
# SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{LICENSE}_bettingservice.bettickets"

SRC_CATALOG = f"pr_silver_bgt_{LICENSE}"
SRC_FULL_TABLE_NAME = f"{SRC_CATALOG}.{LICENSE}_bettingservice.bettickets"

# Destino
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "bgt"
DST_TABLE = f"bgt_sports_bet_leg_tickets_{LICENSE}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["src_system_id", "results_id", "cod_bet_leg_types", "cod_product", "cod_subproduct"]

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
# MAGIC ### Date Range (from calculate_range)

# COMMAND ----------

try:
    # START_DATE = dbutils.widgets.get("start_date")
    # END_DATE = dbutils.widgets.get("end_date")

    if not START_DATE:
        START_DATE = "1900-01-01 00:00:00"
    if not END_DATE:
        raise ValueError("end_date widget is empty; expected from calculate_range")

    log.info(f"MODE={MODE} START_DATE={START_DATE} END_DATE={END_DATE}")

    # Filtro semántico original: OR sobre CreationDate / LastActivityDate
    bt_filter = (
        f"(bt_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP) OR bt_LastActivityDate >= CAST('{START_DATE}' AS TIMESTAMP)) "
        f"AND (bt_CreationDate <= CAST('{END_DATE}' AS TIMESTAMP) OR bt_LastActivityDate <= CAST('{END_DATE}' AS TIMESTAMP))"
    )
except Exception as ex:
    log.error(f"ERROR GETTING DATE RANGE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Temp Tables Setup
# MAGIC Prefijo aux_{DST_TABLE} para tablas temporales. Se borran al inicio del script (sin bloques).

# COMMAND ----------

TMP_SCHEMA = f"{DST_CATALOG}.etl"
TMP = f"{TMP_SCHEMA}.aux_{DST_TABLE}"
TMP_STEPS = (
    "bt", "be", "br", "tr", "aux2", "acp",
    "btai", "br_be", "moac", "moas", "aux1", "asp",
    "result", "auxcab", "nodactivos",
)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TMP_SCHEMA}")

# Borrar tablas de runs anteriores (estrategia sin bloques: DROP al inicio)
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

log.info(f"Temp tables prefix: {TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Process

# COMMAND ----------

try:
    # ---- bt: ventana base de bettickets ----
    log.info("Building bt")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_bt AS
        SELECT
            bt.bt_BetTicketsId,
            bt.bt_PIN,
            bt.bt_CreationDate,
            bt.bt_NodesNr,
            n.time_zone,
            7 AS offset_business_time
        FROM {SRC_FULL_TABLE_NAME} bt
        JOIN {DST_CATALOG}.bgt.active_nodes_bgt n
            ON (bt.bt_NodesNr = n.bgt_nodes_id AND n.src_system_id = {SYSTEM})
        WHERE {bt_filter}
    """)
    log.info(f"{TMP}_bt created")

    # ---- tr: nodo reasignado por ticket ----
    log.info("Building tr")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_tr AS
        SELECT a.t_betticketsnr, a.t_NodesNr2, t3.custum_id
        FROM (
            SELECT t2.t_betticketsnr, t2.t_NodesNr2,
                   row_number() OVER (PARTITION BY t2.t_betticketsnr ORDER BY t2.t_TransactionsId) Orden
            FROM (
                SELECT t2.t_betticketsnr, t2.t_NodesNr2, t2.t_TransactionsId
                FROM {SRC_CATALOG}.{LICENSE}_paymentservice.transactions t2
                INNER JOIN {TMP}_bt bt
                    ON bt.bt_BetTicketsId = t2.t_betticketsnr
                WHERE t2.t_transactiontypesnr IN (100, 101)
                  AND t2.t_NodesNr2 <> 0
            ) t2
        ) a
        LEFT OUTER JOIN {DST_CATALOG}.bgt.layout_careers t3
            ON (a.t_NodesNr2 = t3.bgt_nodes_id AND t3.src_system_id = {SYSTEM})
        WHERE a.Orden = 1
    """)
    log.info(f"{TMP}_tr created")

    # ---- be: bets de los tickets de la ventana ----
    log.info("Building be")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_be AS
        SELECT be.be_X, be.be_Y,
               be.be_NumberOfWays,
               be.be_Stake,
               be.be_BetsId, be.be_BetticketsNr
        FROM {SRC_CATALOG}.{LICENSE}_bettingservice.bets be
        INNER JOIN {TMP}_bt bt
            ON be.be_BetticketsNr = bt.bt_BetTicketsId
    """)
    log.info(f"{TMP}_be created")

    # ---- br: betresults asociados a be ----
    log.info("Building br")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_br AS
        SELECT br.br_odd
              ,br.br_SettlementOdd
              ,br.br_SettlementTimestamp
              ,br.br_BetProductTypesNr
              ,br.br_BetProductSubTypesNr
              ,br.br_TL_Type
              ,br.br_Status
              ,br.br_L_isBankLeg
              ,br.br_Customid
              ,br.br_IsPaybackResult
              ,br.br_BetsNr
              ,br.br_ResultsNr
              ,br.br_BetResultsId
              ,br_BetTypeLegsNr
              ,be.be_BetticketsNr
              ,br.br_VL_Place
        FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br
        INNER JOIN {TMP}_be be
            ON (be.be_BetsId = br.br_BetsNr)
    """)
    log.info(f"{TMP}_br created")

    # ---- vistas auxiliares 1-ref (no se materializan) ----

    # ---- btai ----
    log.info("Building btai")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_btai AS
        SELECT a.*
        FROM (
            SELECT i.btai_GameTypesNr, i.btai_GameName, i.btai_GameShortName, i.btai_GameId,
                   i.btai_EventId, i.btai_EventName,
                   i.btai_CountryId, i.btai_CountryName,
                   i.btai_SportsId, i.btai_SportsName,
                   i.btai_LeagueId, i.btai_LeagueName,
                   i.btai_ResultName, i.btai_BetResultsNr,
                   ROW_NUMBER() OVER (PARTITION BY i.btai_BetResultsNr ORDER BY i.btai_EventId DESC, i.btai_GameName) Orden
            FROM (
                SELECT i.*
                FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos i
                INNER JOIN {TMP}_br br
                    ON br.be_BetticketsNr = i.btai_BetTicketsNr AND br.br_ResultsNr = i.btai_BetResultsNr
            ) i
        ) a
        WHERE a.Orden = 1
    """)
    log.info(f"{TMP}_btai created")

    # ---- br_be ----
    log.info("Building br_be")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_br_be AS
        SELECT br.*
        FROM {TMP}_br br
        INNER JOIN {TMP}_be be
            ON (br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr)
    """)
    log.info(f"{TMP}_br_be created")

    # ---- moac ----
    log.info("Building moac")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_moac AS
        SELECT DISTINCT bt.bt_betticketsid, brp.brp_betresultsnr,
               replace(brp.brp_value, ',', '.') MultiplicadorOriginal
        FROM {TMP}_bt bt
        JOIN {TMP}_be be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br br
            ON (br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr)
        INNER JOIN (
            SELECT brp.*
            FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betresultproperties brp
            INNER JOIN {TMP}_br_be br_be
                ON brp.brp_betresultsnr = br_be.br_betresultsid
            WHERE brp.brp_key = 'OriginalOfferedOdds'
              AND br_be.br_TL_Type <> 12997
        ) brp
            ON brp.brp_betresultsnr = br.br_betresultsid
        WHERE bt.bt_BetTicketsId IS NOT NULL
    """)
    log.info(f"{TMP}_moac created")

    # ---- moas ----
    log.info("Building moas")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_moas AS
        SELECT bt.bt_betticketsid,
               brp_betresultsnr,
               replace(brp.brp_value, ',', '.') MultiplicadorOriginal
        FROM {TMP}_bt bt
        JOIN {TMP}_be be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br br
            ON (br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
                AND be.be_BetsId = br.br_BetsNr)
        LEFT OUTER JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.betresultproperties brp
            ON brp.brp_betresultsnr = br.br_betresultsid
           AND brp.brp_key = 'OriginalOfferedOdds'
    """)
    log.info(f"{TMP}_moas created")

    # ---- aux1 ----
    log.info("Building aux1")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_aux1 AS
        SELECT br_ResultsNr, br_BetTypeLegsNr FROM (
            SELECT br_ResultsNr, br_BetTypeLegsNr,
                   ROW_NUMBER() OVER (PARTITION BY br_BetTypeLegsNr ORDER BY br_ResultsNr) AS rn
            FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betresults R
        ) WHERE rn = 1
    """)
    log.info(f"{TMP}_aux1 created")

    # ---- aux2: usado por acp y asp -> MATERIALIZAR ----
    log.info("Building aux2")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_aux2 AS
        SELECT i.btai_GameTypesNr, i.btai_GameName, i.btai_GameShortName, i.btai_GameId,
               i.btai_EventId, i.btai_EventName,
               i.btai_CountryId, i.btai_CountryName,
               i.btai_SportsId, i.btai_SportsName,
               i.btai_LeagueId, i.btai_LeagueName,
               i.btai_IsLive, i.btai_EventStartDate,
               btai_BetResultsNr,
               btai_BetTicketsNr
        FROM (
            SELECT i.btai_GameTypesNr, i.btai_GameName, i.btai_GameShortName, i.btai_GameId,
                   i.btai_EventId, i.btai_EventName,
                   i.btai_CountryId, i.btai_CountryName,
                   i.btai_SportsId, i.btai_SportsName,
                   i.btai_LeagueId, i.btai_LeagueName,
                   i.btai_IsLive, i.btai_EventStartDate,
                   ROW_NUMBER() OVER (PARTITION BY btai_BetResultsNr ORDER BY btai_EventId DESC) AS rn,
                   btai_BetResultsNr,
                   btai_BetTicketsNr
            FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos i
        ) i WHERE rn = 1
    """)
    log.info(f"{TMP}_aux2 created")

    # ---- acp: apuestas complejas - patas (auto-referenciada en result) -> MATERIALIZAR ----
    log.info("Building acp")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_acp AS
        SELECT DISTINCT
            bt.bt_BetTicketsId AS IdTicket,
            bt.bt_PIN AS Ticket_PIN,
            bt.bt_CreationDate AS FechaEmision,
            YEAR(bt.bt_CreationDate) * 10000 + MONTH(bt.bt_CreationDate) * 100 + DAY(bt.bt_CreationDate) AS FechaEmisionSubkey,
            be.be_X AS X,
            be.be_Y AS Y,
            be.be_NumberOfWays AS NumeroApuestasUnitarias,
            -1 AS CodResults,
            -1 AS IdResults,
            1 AS Selecciones,
            CASE WHEN br.br_VL_Place > -1 THEN 1
                 ELSE {CATALOG_PREFIX}common.bgt.f_getnumberofbetlegcombinations(
                          br.br_TL_Type,
                          count(1) OVER (PARTITION BY be.be_BetTicketsNr, br.br_BetTypeLegsNr, br.br_TL_Type))
            END AS Lineas,
            btl.btl_BetTypeLegsId AS CodBetLegTypes,
            be.be_Stake / 100.00 AS ImporteApostadoTicket,
            CAST(btl.btl_odd AS DECIMAL(38,6)) AS MultiplicadorInicial,
            CAST(btl.btl_SettlementOdd AS DECIMAL(38,6)) AS MultiplicadorResolucion,
            btl.btl_SettlementTimestamp AS FechaResolucion,
            COALESCE(br.br_BetProductTypesNr, -1) AS CodProducto,
            COALESCE(br.br_BetProductSubTypesNr, -1) AS CodSubproducto,
            br.br_TL_Type AS CodTipoPata,
            CAST(btl.btl_Status AS smallint) AS Status,
            SUM(CAST(br.br_L_isBankLeg AS smallint)) OVER (PARTITION BY br.br_BetsNr) AS BankLegs,
            COALESCE(CAST(tr.custum_id AS int), br.br_Customid) AS CodCustom,
            COALESCE(CAST(br.br_IsPaybackResult AS int), 0) AS IsPayBack,
            CASE WHEN br.br_VL_Place < 0 THEN 1 ELSE 0 END AS Combinada,
            CAST(1 AS tinyint) AS TipoComplejidadPata,
            bt.bt_NodesNr AS CodNodo,
            tr.t_NodesNr2 AS CodNodoReasignado,
            COALESCE(btai.btai_GameTypesNr, 0) AS CodTipoMercado,
            COALESCE(btai.btai_GameName, '') AS GameName,
            COALESCE(btai.btai_GameShortName, '') AS GameShortName,
            COALESCE(btai.btai_GameId, '') AS CodGame,
            COALESCE(btai.btai_EventId, 0) AS CodEvento,
            COALESCE(btai.btai_EventName, '') AS EventName,
            COALESCE(btai.btai_CountryId, 0) AS CodCountry,
            COALESCE(btai.btai_CountryName, '') AS CountryName,
            COALESCE(btai.btai_SportsId, 0) AS CodSports,
            COALESCE(btai.btai_SportsName, '') AS SportsName,
            COALESCE(btai.btai_LeagueId, 0) AS CodLeague,
            COALESCE(btai.btai_LeagueName, '') AS LeagueName,
            COALESCE(CAST(btai.btai_IsLive AS int), 0) AS EnDirecto,
            '' AS Pronostico,
            btai.btai_EventStartDate AS EventStartDate,
            CASE WHEN br.br_TL_Type = 12997 THEN CAST(btl.btl_odd AS DECIMAL)
                 ELSE COALESCE(ac.MultiplicadorOriginal, btl.btl_odd) END AS MultiplicadorOriginal,
            bt.time_zone AS time_zone,
            bt.offset_business_time AS offset_business_time
        FROM {TMP}_bt bt
        JOIN {TMP}_be be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br br
            ON (br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr)
        JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.bettypelegs btl
            ON (be_BetsId = btl_BetsNr AND br.br_BetTypeLegsNr = btl_BettypeLegsId)
        LEFT OUTER JOIN {TMP}_aux1 R
            ON R.br_BetTypeLegsNr = btl.btl_BettypeLegsId
        LEFT OUTER JOIN {TMP}_aux2 btai
            ON btai.btai_BetResultsNr = R.br_ResultsNr
        LEFT OUTER JOIN {TMP}_tr tr
            ON tr.t_BetTicketsNr = bt.bt_BetTicketsId
        LEFT OUTER JOIN {TMP}_moac ac
            ON ac.bt_BetTicketsId = bt.bt_BetTicketsId
           AND ac.brp_BetResultsNr = br.br_betresultsid
    """)
    log.info(f"{TMP}_acp created")

    # ---- asp (apuestas simples - patas) ----
    log.info("Building asp")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_asp AS
        SELECT DISTINCT
            bt.bt_BetTicketsId AS IdTicket,
            bt.bt_PIN AS Ticket_PIN,
            bt.bt_CreationDate AS FechaEmision,
            YEAR(bt.bt_CreationDate) * 10000 + MONTH(bt.bt_CreationDate) * 100 + DAY(bt.bt_CreationDate) AS FechaEmisionSubkey,
            be.be_X AS X,
            be.be_Y AS Y,
            be.be_NumberOfWays AS NumeroApuestasUnitarias,
            br.br_ResultsNr AS CodResults,
            br.br_BetResultsId AS IdResults,
            1 AS Selecciones,
            1 AS Lineas,
            -1 AS BetLegTypesId,
            be.be_Stake / 100.00 AS ImporteApostadoTicket,
            CAST(br.br_odd AS DECIMAL(38,6)) AS MultiplicadorInicial,
            CAST(br.br_SettlementOdd AS DECIMAL(38,6)) AS MultiplicadorResolucion,
            br.br_SettlementTimestamp AS FechaResolucion,
            COALESCE(br.br_BetProductTypesNr, 0) AS CodProducto,
            COALESCE(br.br_BetProductSubTypesNr, 0) AS CodSubproducto,
            br.br_TL_Type AS CodTipoPata,
            CAST(br.br_Status AS smallint) AS Status,
            CAST(br.br_L_isBankLeg AS smallint) AS BankLegs,
            COALESCE(tr.custum_id, br.br_Customid) AS CodCustom,
            COALESCE(CAST(br.br_IsPaybackResult AS INTEGER), 0) AS IsPayBack,
            0 AS Combinada,
            CAST(0 AS tinyint) AS TipoComplejidadPata,
            bt.bt_NodesNr AS CodNodo,
            tr.t_NodesNr2 AS CodNodoReasignado,
            COALESCE(btai.btai_GameTypesNr, 0) AS CodTipoMercado,
            COALESCE(btai.btai_GameName, '') AS GameName,
            COALESCE(btai.btai_GameShortName, '') AS GameShortName,
            COALESCE(btai.btai_GameId, '') AS CodGame,
            COALESCE(btai.btai_EventId, 0) AS CodEvento,
            COALESCE(btai.btai_EventName, '') AS EventName,
            COALESCE(btai.btai_CountryId, 0) AS CodCountry,
            COALESCE(btai.btai_CountryName, '') AS CountryName,
            COALESCE(btai.btai_SportsId, 0) AS CodSports,
            COALESCE(btai.btai_SportsName, '') AS SportsName,
            COALESCE(btai.btai_LeagueId, 0) AS CodLeague,
            COALESCE(btai.btai_LeagueName, '') AS LeagueName,
            COALESCE(CAST(btais.btai_IsLive AS INTEGER), 0) AS EnDirecto,
            COALESCE(btai.btai_ResultName, '') AS Pronostico,
            btais.btai_EventStartDate AS EventStartDate,
            moas.MultiplicadorOriginal,
            bt.time_zone AS time_zone,
            bt.offset_business_time AS offset_business_time
        FROM {TMP}_bt bt
        JOIN {TMP}_be be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br br
            ON (br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
                AND be.be_BetsId = br.br_BetsNr)
        LEFT OUTER JOIN {TMP}_btai btai
            ON btai.btai_BetResultsNr = br.br_ResultsNr
        LEFT OUTER JOIN {TMP}_aux2 btais
            ON btais.btai_BetResultsNr = br.br_ResultsNr
           AND btais.btai_BetTicketsNr = bt.bt_BetTicketsId
        LEFT OUTER JOIN {TMP}_tr tr
            ON tr.t_BetTicketsNr = bt.bt_BetTicketsId
        LEFT OUTER JOIN {TMP}_moas moas
            ON moas.bt_BetTicketsId = bt.bt_BetTicketsId
           AND moas.brp_BetResultsNr = br.br_betresultsid
    """)
    log.info(f"{TMP}_asp created")

    # ---- result (UNION ALL de complejas y simples) ----
    log.info("Building result")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_result AS
        SELECT {SYSTEM} Sistema, *
        FROM (
            SELECT a.*
            FROM {TMP}_acp a
            INNER JOIN (
                SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
                       MIN(MultiplicadorOriginal) MultiplicadorOriginal
                FROM {TMP}_acp a
                GROUP BY IdResults, CodBetLegTypes, CodProducto, CodSubproducto
            ) b
                ON b.IdResults = a.IdResults
               AND b.CodBetLegTypes = a.CodBetLegTypes
               AND b.CodProducto = a.CodProducto
               AND b.CodSubproducto = a.CodSubproducto
               AND b.MultiplicadorOriginal = a.MultiplicadorOriginal
            UNION ALL
            SELECT a.*
            FROM {TMP}_asp a
        ) x
    """)
    log.info(f"{TMP}_result created")

    # ---- auxcab (renombrado a snake_case del destino) ----
    log.info("Building auxcab")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_auxcab AS
        SELECT Sistema AS src_system_id,
               IdTicket AS bet_ticket_id,
               Ticket_PIN AS bet_ticket_pin,
               FechaEmision AS bet_ticket_creation_date,
               FechaEmisionSubkey AS bet_ticket_creation_date_subkey,
               X AS bet_ticket_x,
               Y AS bet_ticket_y,
               NumeroApuestasUnitarias AS qty_single_bet,
               CodResults AS cod_results,
               IdResults AS results_id,
               Lineas AS bet_ticket_line,
               Selecciones AS bet_ticket_selection,
               CodBetLegTypes AS cod_bet_leg_types,
               ImporteApostadoTicket AS bet_ticket_amount,
               MultiplicadorInicial AS initial_multiplier,
               MultiplicadorResolucion AS settlement_multiplier,
               FechaResolucion AS settled_date,
               CodProducto AS cod_product,
               CodSubproducto AS cod_subproduct,
               CodTipoPata AS cod_combined_leg_type,
               Status AS cod_status,
               BankLegs AS is_bank,
               CodCustom AS cod_custom,
               IsPayBack AS is_payback,
               Combinada AS is_combined,
               TipoComplejidadPata AS complexity_leg_type,
               CodNodo AS bgt_nodes_id,
               CodNodoReasignado AS bgt_reassigned_nodes_id,
               CodTipoMercado AS cod_market_type,
               GameName AS game,
               GameShortName AS game_short_name,
               CodEvento AS cod_event,
               EventName AS event,
               CodCountry AS cod_country,
               CountryName AS country,
               CodSports AS cod_sport,
               SportsName AS sport,
               CodLeague AS cod_league,
               LeagueName AS league,
               EnDirecto AS is_live,
               Pronostico AS forecast,
               EventStartDate AS event_start_date,
               MultiplicadorOriginal AS original_multiplier,
               CodGame AS cod_game,
               time_zone,
               offset_business_time,
               FROM_UTC_TIMESTAMP(FechaEmision, time_zone) AS bet_ticket_local_creation_date,
               TIMESTAMPADD(HOUR, -(offset_business_time), FROM_UTC_TIMESTAMP(FechaEmision, time_zone)) AS bet_ticket_local_business_creation_date,
               FROM_UTC_TIMESTAMP(FechaResolucion, time_zone) AS settled_local_date,
               TIMESTAMPADD(HOUR, -(offset_business_time), FROM_UTC_TIMESTAMP(FechaResolucion, time_zone)) AS settled_local_business_date,
               FROM_UTC_TIMESTAMP(EventStartDate, time_zone) AS event_start_local_date,
               TIMESTAMPADD(HOUR, -(offset_business_time), FROM_UTC_TIMESTAMP(EventStartDate, time_zone)) AS event_start_local_business_date
        FROM {TMP}_result
    """)
    log.info(f"{TMP}_auxcab created")

    # ---- nodactivos (migrado de TempView a Temp Table) ----
    log.info("Building nodactivos")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_nodactivos AS
        SELECT src_system_id AS SistemaId,
               node_root_bgt_id AS NodoRootId,
               bgt_nodes_id AS NodoId,
               bgt_node_types_cd AS TipoNodo,
               bgt_node_type_name AS nodoTipo
        FROM {DST_CATALOG}.bgt.active_nodes_bgt
        WHERE bgt_node_types_cd != 102
          AND is_test = false
    """)
    log.info(f"{TMP}_nodactivos created")

    # ---- df_final: filtra tickets con nodo activo ----
    df_final = spark.sql(f"""
        SELECT * FROM (
            SELECT a.*, b.NodoId AS LKP_NodoId, b.nodoTipo AS LKP_NodoTipo
            FROM {TMP}_auxcab a
            LEFT JOIN {TMP}_nodactivos b
                ON a.bgt_nodes_id = b.NodoId AND a.src_system_id = b.SistemaId
        ) WHERE LKP_NodoId IS NOT NULL
    """).drop("LKP_NodoId", "LKP_NodoTipo", "time_zone", "offset_business_time").dropDuplicates(LST_KEY)

    # ---- Audit + create dest if missing + MERGE ----
    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")

    df_final = functions_delta.add_audit_columns(spark, df_final)
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)

    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START MERGE INTO {DST_FULL_TABLE_NAME}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
        log.info(f"Successfully merged {record_count} records")
except Exception as e:
    log.error(f"Ha ocurrido un error durante la ejecución: {str(e)}")
    raise e

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
