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
SRC_CATALOG = f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"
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
# MAGIC ### Block Range (dimension: id | date)
# MAGIC
# MAGIC Estrategia A3 (date):
# MAGIC - El bloque se delimita por `bt_LastActivityDate` (sin solapes entre bloques contiguos).
# MAGIC - Dentro del bloque se aplica además el OR global del rango de fecha (cuando se conoce)
# MAGIC   para preservar la semántica del notebook estándar.

# COMMAND ----------

try:
    DIMENSION = dbutils.widgets.get("dimension")
    id_ini = dbutils.widgets.get("id_ini")
    id_fin = dbutils.widgets.get("id_fin")
    date_ini = dbutils.widgets.get("date_ini")
    date_fin = dbutils.widgets.get("date_fin")

    # Rango global de la ejecución (provisto por calculate_range a través del YAML).
    # Permite preservar la semántica OR(creation, activity) del notebook estándar.
    # Si no se proporcionan, se usa el rango propio del bloque como fallback.
    try:
        GLOBAL_START_DATE = dbutils.widgets.get("start_date")
    except Exception:
        GLOBAL_START_DATE = ""
    try:
        GLOBAL_END_DATE = dbutils.widgets.get("end_date")
    except Exception:
        GLOBAL_END_DATE = ""

    log.info(
        f"DIMENSION={DIMENSION} id_ini={id_ini} id_fin={id_fin} "
        f"date_ini={date_ini} date_fin={date_fin} "
        f"global_start={GLOBAL_START_DATE} global_end={GLOBAL_END_DATE}"
    )

    if DIMENSION == "id":
        if not id_ini or not id_fin:
            raise ValueError("dimension=id requires id_ini and id_fin")
        bt_filter = f"bt_BetTicketsId >= {id_ini} AND bt_BetTicketsId < {id_fin}"
    elif DIMENSION == "date":
        if not date_ini or not date_fin:
            raise ValueError("dimension=date requires date_ini and date_fin")
        # Bloque semicerrado [date_ini, date_fin) por LastActivityDate -> sin solapes entre bloques.
        block_clause = f"bt_LastActivityDate >= CAST('{date_ini}' AS TIMESTAMP) AND bt_LastActivityDate < CAST('{date_fin}' AS TIMESTAMP)"
        # OR global preservando la semántica original
        gs = GLOBAL_START_DATE or date_ini
        ge = GLOBAL_END_DATE or date_fin
        global_clause = (
            f"(bt_CreationDate >= CAST('{gs}' AS TIMESTAMP) OR bt_LastActivityDate >= CAST('{gs}' AS TIMESTAMP)) "
            f"AND (bt_CreationDate <= CAST('{ge}' AS TIMESTAMP) OR bt_LastActivityDate <= CAST('{ge}' AS TIMESTAMP))"
        )
        bt_filter = f"{block_clause} AND {global_clause}"
    else:
        raise ValueError(f"UNKNOWN dimension widget value: '{DIMENSION}'")

    log.info(f"bt_filter: {bt_filter}")
except Exception as ex:
    log.error(f"ERROR GETTING RANGE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Temp Tables Setup
# MAGIC Identificador único por iteración (taskRunId del for_each) → tablas temp aisladas.

# COMMAND ----------

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
try:
    RUN_ID = ctx.taskRunId().get()
except Exception:
    import uuid
    RUN_ID = uuid.uuid4().hex[:12]

TMP_SCHEMA = f"{DST_CATALOG}.etl"
TMP = f"{TMP_SCHEMA}.aux_{DST_TABLE}"
TMP_STEPS = (
    "bt", "be", "br", "tr", "aux2", "acp",
    "btai", "br_be", "moac", "moas", "aux1", "asp",
    "result", "auxcab", "nodactivos",
)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TMP_SCHEMA}")
log.info(f"Temp tables prefix: {TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Process

# COMMAND ----------

try:
    # ---- bt: ventana del bloque ----
    log.info("Building bt")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_bt_{RUN_ID} AS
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
    log.info(f"{TMP}_bt_{RUN_ID} created")

    # ---- tr: nodo reasignado por ticket ----
    log.info("Building tr")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_tr_{RUN_ID} AS
        SELECT a.t_betticketsnr, a.t_NodesNr2, t3.custum_id
        FROM (
            SELECT t2.t_betticketsnr, t2.t_NodesNr2,
                   row_number() OVER (PARTITION BY t2.t_betticketsnr ORDER BY t2.t_TransactionsId) Orden
            FROM (
                SELECT t2.t_betticketsnr, t2.t_NodesNr2, t2.t_TransactionsId
                FROM {SRC_CATALOG}.{LICENSE}_paymentservice.transactions t2
                INNER JOIN {TMP}_bt_{RUN_ID} bt
                    ON bt.bt_BetTicketsId = t2.t_betticketsnr
                WHERE t2.t_transactiontypesnr IN (100, 101)
                  AND t2.t_NodesNr2 <> 0
            ) t2
        ) a
        LEFT OUTER JOIN {DST_CATALOG}.bgt.layout_careers t3
            ON (a.t_NodesNr2 = t3.bgt_nodes_id AND t3.src_system_id = {SYSTEM})
        WHERE a.Orden = 1
    """)
    log.info(f"{TMP}_tr_{RUN_ID} created")

    # ---- be ----
    log.info("Building be")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_be_{RUN_ID} AS
        SELECT be.be_X, be.be_Y,
               be.be_NumberOfWays,
               be.be_Stake,
               be.be_BetsId, be.be_BetticketsNr
        FROM {SRC_CATALOG}.{LICENSE}_bettingservice.bets be
        INNER JOIN {TMP}_bt_{RUN_ID} bt
            ON be.be_BetticketsNr = bt.bt_BetTicketsId
    """)
    log.info(f"{TMP}_be_{RUN_ID} created")

    # ---- br ----
    log.info("Building br")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_br_{RUN_ID} AS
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
        INNER JOIN {TMP}_be_{RUN_ID} be
            ON (be.be_BetsId = br.br_BetsNr)
    """)
    log.info(f"{TMP}_br_{RUN_ID} created")

    # ---- vistas auxiliares 1-ref ----
    log.info("Building btai")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_btai_{RUN_ID} AS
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
                INNER JOIN {TMP}_br_{RUN_ID} br
                    ON br.be_BetticketsNr = i.btai_BetTicketsNr AND br.br_ResultsNr = i.btai_BetResultsNr
            ) i
        ) a
        WHERE a.Orden = 1
    """)
    log.info(f"{TMP}_btai_{RUN_ID} created")

    log.info("Building br_be")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_br_be_{RUN_ID} AS
        SELECT br.*
        FROM {TMP}_br_{RUN_ID} br
        INNER JOIN {TMP}_be_{RUN_ID} be
            ON (br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr)
    """)
    log.info(f"{TMP}_br_be_{RUN_ID} created")

    log.info("Building moac")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_moac_{RUN_ID} AS
        SELECT DISTINCT bt.bt_betticketsid, brp.brp_betresultsnr,
               replace(brp.brp_value, ',', '.') MultiplicadorOriginal
        FROM {TMP}_bt_{RUN_ID} bt
        JOIN {TMP}_be_{RUN_ID} be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br_{RUN_ID} br
            ON (br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr)
        INNER JOIN (
            SELECT brp.*
            FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betresultproperties brp
            INNER JOIN {TMP}_br_be_{RUN_ID} br_be
                ON brp.brp_betresultsnr = br_be.br_betresultsid
            WHERE brp.brp_key = 'OriginalOfferedOdds'
              AND br_be.br_TL_Type <> 12997
        ) brp
            ON brp.brp_betresultsnr = br.br_betresultsid
        WHERE bt.bt_BetTicketsId IS NOT NULL
    """)
    log.info(f"{TMP}_moac_{RUN_ID} created")

    log.info("Building moas")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_moas_{RUN_ID} AS
        SELECT bt.bt_betticketsid,
               brp_betresultsnr,
               replace(brp.brp_value, ',', '.') MultiplicadorOriginal
        FROM {TMP}_bt_{RUN_ID} bt
        JOIN {TMP}_be_{RUN_ID} be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br_{RUN_ID} br
            ON (br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
                AND be.be_BetsId = br.br_BetsNr)
        LEFT OUTER JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.betresultproperties brp
            ON brp.brp_betresultsnr = br.br_betresultsid
           AND brp.brp_key = 'OriginalOfferedOdds'
    """)
    log.info(f"{TMP}_moas_{RUN_ID} created")

    log.info("Building aux1")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_aux1_{RUN_ID} AS
        SELECT br_ResultsNr, br_BetTypeLegsNr FROM (
            SELECT br_ResultsNr, br_BetTypeLegsNr,
                   ROW_NUMBER() OVER (PARTITION BY br_BetTypeLegsNr ORDER BY br_ResultsNr) AS rn
            FROM {SRC_CATALOG}.{LICENSE}_bettingservice.betresults R
        ) WHERE rn = 1
    """)
    log.info(f"{TMP}_aux1_{RUN_ID} created")

    # ---- aux2 ----
    log.info("Building aux2")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_aux2_{RUN_ID} AS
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
    log.info(f"{TMP}_aux2_{RUN_ID} created")

    # ---- acp ----
    log.info("Building acp")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_acp_{RUN_ID} AS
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
        FROM {TMP}_bt_{RUN_ID} bt
        JOIN {TMP}_be_{RUN_ID} be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br_{RUN_ID} br
            ON (br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr)
        JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.bettypelegs btl
            ON (be_BetsId = btl_BetsNr AND br.br_BetTypeLegsNr = btl_BettypeLegsId)
        LEFT OUTER JOIN {TMP}_aux1_{RUN_ID} R
            ON R.br_BetTypeLegsNr = btl.btl_BettypeLegsId
        LEFT OUTER JOIN {TMP}_aux2_{RUN_ID} btai
            ON btai.btai_BetResultsNr = R.br_ResultsNr
        LEFT OUTER JOIN {TMP}_tr_{RUN_ID} tr
            ON tr.t_BetTicketsNr = bt.bt_BetTicketsId
        LEFT OUTER JOIN {TMP}_moac_{RUN_ID} ac
            ON ac.bt_BetTicketsId = bt.bt_BetTicketsId
           AND ac.brp_BetResultsNr = br.br_betresultsid
    """)
    log.info(f"{TMP}_acp_{RUN_ID} created")

    # ---- asp ----
    log.info("Building asp")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_asp_{RUN_ID} AS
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
        FROM {TMP}_bt_{RUN_ID} bt
        JOIN {TMP}_be_{RUN_ID} be
            ON (bt.bt_BetTicketsId = be.be_BetticketsNr)
        JOIN {TMP}_br_{RUN_ID} br
            ON (br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
                AND be.be_BetsId = br.br_BetsNr)
        LEFT OUTER JOIN {TMP}_btai_{RUN_ID} btai
            ON btai.btai_BetResultsNr = br.br_ResultsNr
        LEFT OUTER JOIN {TMP}_aux2_{RUN_ID} btais
            ON btais.btai_BetResultsNr = br.br_ResultsNr
           AND btais.btai_BetTicketsNr = bt.bt_BetTicketsId
        LEFT OUTER JOIN {TMP}_tr_{RUN_ID} tr
            ON tr.t_BetTicketsNr = bt.bt_BetTicketsId
        LEFT OUTER JOIN {TMP}_moas_{RUN_ID} moas
            ON moas.bt_BetTicketsId = bt.bt_BetTicketsId
           AND moas.brp_BetResultsNr = br.br_betresultsid
    """)
    log.info(f"{TMP}_asp_{RUN_ID} created")

    # ---- result ----
    log.info("Building result")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_result_{RUN_ID} AS
        SELECT {SYSTEM} Sistema, *
        FROM (
            SELECT a.*
            FROM {TMP}_acp_{RUN_ID} a
            INNER JOIN (
                SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
                       MIN(MultiplicadorOriginal) MultiplicadorOriginal
                FROM {TMP}_acp_{RUN_ID} a
                GROUP BY IdResults, CodBetLegTypes, CodProducto, CodSubproducto
            ) b
                ON b.IdResults = a.IdResults
               AND b.CodBetLegTypes = a.CodBetLegTypes
               AND b.CodProducto = a.CodProducto
               AND b.CodSubproducto = a.CodSubproducto
               AND b.MultiplicadorOriginal = a.MultiplicadorOriginal
            UNION ALL
            SELECT a.*
            FROM {TMP}_asp_{RUN_ID} a
        ) x
    """)
    log.info(f"{TMP}_result_{RUN_ID} created")

    # ---- auxcab ----
    log.info("Building auxcab")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_auxcab_{RUN_ID} AS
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
        FROM {TMP}_result_{RUN_ID}
    """)
    log.info(f"{TMP}_auxcab_{RUN_ID} created")

    # ---- nodactivos (migrado de TempView a Temp Table) ----
    log.info("Building nodactivos")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_nodactivos_{RUN_ID} AS
        SELECT src_system_id AS SistemaId,
               node_root_bgt_id AS NodoRootId,
               bgt_nodes_id AS NodoId,
               bgt_node_types_cd AS TipoNodo,
               bgt_node_type_name AS nodoTipo
        FROM {DST_CATALOG}.bgt.active_nodes_bgt
        WHERE bgt_node_types_cd != 102
          AND is_test = false
    """)
    log.info(f"{TMP}_nodactivos_{RUN_ID} created")

    # ---- df_final ----
    df_final = spark.sql(f"""
        SELECT * FROM (
            SELECT a.*, b.NodoId AS LKP_NodoId, b.nodoTipo AS LKP_NodoTipo
            FROM {TMP}_auxcab_{RUN_ID} a
            LEFT JOIN {TMP}_nodactivos_{RUN_ID} b
                ON a.bgt_nodes_id = b.NodoId AND a.src_system_id = b.SistemaId
        ) WHERE LKP_NodoId IS NOT NULL
    """).drop("LKP_NodoId", "LKP_NodoTipo", "time_zone", "offset_business_time").dropDuplicates(LST_KEY)

    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")

    df_final = functions_delta.add_audit_columns(spark, df_final)
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)

    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START MERGE INTO {DST_FULL_TABLE_NAME}")
        # MERGE (no append) para idempotencia ante reintentos del mismo bloque.
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
        log.info(f"Successfully merged {record_count} records")

finally:
    log.info("Cleaning up temp tables")
    for step in TMP_STEPS:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}_{RUN_ID}")
        except Exception as e:
            log.warning(f"Could not drop {TMP}_{step}_{RUN_ID}: {e}")

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()