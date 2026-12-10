# Databricks notebook source

from __future__ import annotations

# COMMAND ----------
# ─── 00_all_shared — suite ALL: QA ∪ PR Silver deduplicado vs SQL Server ─────
#
# Uso desde cualquier script de la carpeta all/:
#   DOMINIO = dbutils.widgets.get("dominio").lower().strip()
#   %run ./00_all_shared
#
# Silver unificado:
#   · UNION ALL entre qa_silver_bgt_{dominio} y pr_silver_bgt_{dominio}
#   · Deduplicación por PK con ROW_NUMBER; _prio menor = PR gana sobre QA
# Tablas con fecha: filtro fecha < end_date en ambas ramas antes del union.
# Tablas sin fecha: COUNT de PKs únicos tras dedup (equivalente a COUNT DISTINCT pk).
#
# Catálogo: 33 tablas (misma definición que suite full/)

import os, json, time
import pandas as pd
from datetime import datetime
from pyspark.sql import functions as F

SERVICE_KEY_MAP = {
    "bettingservice": "BettingService",
    "paymentservice": "PaymentService",
    "bonusservice":   "BonusService",
    "generalservice": "GeneralService",
    "userservice":    "UserService",
}

def get_conn_str(dominio: str, service: str) -> str:
    key = f"sql-connectionString-bgt-{dominio}-{SERVICE_KEY_MAP[service]}"
    return dbutils.secrets.get(scope="dbx-core-sc", key=key)

def sr(dominio: str, service: str, table: str) -> str:
    """Referencia Silver QA (`qa_silver_bgt_...`)."""
    return f"`qa_silver_bgt_{dominio}`.`{dominio}_{service}`.`{table.lower()}`"

def silver_tbl(dominio: str, service: str, table: str) -> str:
    return f"qa_silver_bgt_{dominio}.{dominio}_{service}.{table.lower()}"

def silver_tbl_pr(dominio: str, service: str, table: str) -> str:
    """Nombre completo tabla Silver PR (sin backticks). Solo lectura desde workspace QA."""
    return f"pr_silver_bgt_{dominio}.{dominio}_{service}.{table.lower()}"

def silver_from_pr(dominio: str, silver_from_qa: str) -> str:
    """Misma cláusula FROM que el catálogo QA pero apuntando a pr_silver_bgt."""
    return silver_from_qa.replace(
        f"`qa_silver_bgt_{dominio}`",
        f"`pr_silver_bgt_{dominio}`",
    )

def query_jdbc(dominio: str, service: str, sql_q: str) -> pd.DataFrame:
    return (
        spark.read.format("jdbc")
        .option("url",    get_conn_str(dominio, service))
        .option("query",  sql_q.strip())
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .load()
        .toPandas()
    )

def query_jdbc_spark(dominio: str, service: str, sql_q: str):
    return (
        spark.read.format("jdbc")
        .option("url",    get_conn_str(dominio, service))
        .option("query",  sql_q.strip())
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .load()
    )

def get_catalog(dominio: str) -> dict:
    return {

        "bettingservice.BetLegs": {
            "has_date": True,
            "pk": "bl_BetLegsId", "pk_alias": "bl",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":
                "[dbo].[BetLegs] bl WITH(NOLOCK) "
                "JOIN [dbo].[Bets] b WITH(NOLOCK)        ON bl.bl_BetsNr = b.be_BetsId "
                "JOIN [dbo].[BetTickets] bt WITH(NOLOCK) ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
            "silver_from":
                f"{sr(dominio,'bettingservice','betlegs')} bl "
                f"JOIN {sr(dominio,'bettingservice','bets')} b        ON bl.bl_BetsNr = b.be_BetsId "
                f"JOIN {sr(dominio,'bettingservice','bettickets')} bt  ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        },

        "bettingservice.BetResults": {
            "has_date": True,
            "pk": "br_BetResultsId", "pk_alias": "br",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":
                "[dbo].[BetResults] br WITH(NOLOCK) "
                "JOIN [dbo].[Bets] b WITH(NOLOCK)        ON br.br_BetsNr = b.be_BetsId "
                "JOIN [dbo].[BetTickets] bt WITH(NOLOCK) ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
            "silver_from":
                f"{sr(dominio,'bettingservice','betresults')} br "
                f"JOIN {sr(dominio,'bettingservice','bets')} b        ON br.br_BetsNr = b.be_BetsId "
                f"JOIN {sr(dominio,'bettingservice','bettickets')} bt  ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        },

        "bettingservice.Bets": {
            "has_date": True,
            "pk": "be_BetsId", "pk_alias": "b",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":
                "[dbo].[Bets] b WITH(NOLOCK) "
                "JOIN [dbo].[BetTickets] bt WITH(NOLOCK) ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
            "silver_from":
                f"{sr(dominio,'bettingservice','bets')} b "
                f"JOIN {sr(dominio,'bettingservice','bettickets')} bt ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        },

        "bettingservice.BetTicketAdditionalInfos": {
            "has_date": True,
            "pk": "btai_BetTicketAdditionalInfosId", "pk_alias": "btai",
            "date_field": "btai_CreationDate", "date_alias": "btai",
            "sql_from":    "[dbo].[BetTicketAdditionalInfos] btai WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','betticketadditionalinfos')} btai",
        },

        "bettingservice.BetTicketBonusOfferInformations": {
            "has_date": True,
            "pk": "btboi_BetTicketBonusOfferInformationsId", "pk_alias": "btboi",
            "date_field": "btboi_CreationTimestamp", "date_alias": "btboi",
            "sql_from":    "[dbo].[BetTicketBonusOfferInformations] btboi WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','betticketbonusofferinformations')} btboi",
        },

        "bettingservice.BetTicketProperties": {
            "has_date": True,
            "pk": "btp_BetTicketPropertiesId", "pk_alias": "btp",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":
                "[dbo].[BetTicketProperties] btp WITH(NOLOCK) "
                "JOIN [dbo].[BetTickets] bt WITH(NOLOCK) ON btp.btp_BetTicketsNr = bt.bt_BetTicketsId",
            "silver_from":
                f"{sr(dominio,'bettingservice','betticketproperties')} btp "
                f"JOIN {sr(dominio,'bettingservice','bettickets')} bt ON btp.btp_BetTicketsNr = bt.bt_BetTicketsId",
        },

        "bettingservice.BetTickets": {
            "has_date": True,
            "pk": "bt_BetTicketsId", "pk_alias": "bt",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":    "[dbo].[BetTickets] bt WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','bettickets')} bt",
        },

        "bettingservice.BetTicketTransactions": {
            "has_date": True,
            "pk": "btt_BetTicketTransactionsId", "pk_alias": "btt",
            "date_field": "btt_CreationDate", "date_alias": "btt",
            "sql_from":    "[dbo].[BetTicketTransactions] btt WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','bettickettransactions')} btt",
        },

        "bettingservice.BetDefinitions": {
            "has_date": True,
            "pk": "bd_BetDefinitionsId", "pk_alias": "bd",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":
                "[dbo].[BetDefinitions] bd WITH(NOLOCK) "
                "JOIN [dbo].[Bets] b WITH(NOLOCK)        ON bd.bd_BetsNr = b.be_BetsId "
                "JOIN [dbo].[BetTickets] bt WITH(NOLOCK) ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
            "silver_from":
                f"{sr(dominio,'bettingservice','betdefinitions')} bd "
                f"JOIN {sr(dominio,'bettingservice','bets')} b        ON bd.bd_BetsNr = b.be_BetsId "
                f"JOIN {sr(dominio,'bettingservice','bettickets')} bt  ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        },

        # original comentado por OOM en origen (JOINs a BetResults→Bets→BetTickets para obtener bt_CreationDate):
        # "bettingservice.BetResultProperties": {
        #     "has_date": True,
        #     "pk": "brp_BetResultPropertiesId", "pk_alias": "brp",
        #     "date_field": "bt_CreationDate", "date_alias": "bt",
        #     "sql_from":
        #         "[dbo].[BetResultProperties] brp WITH(NOLOCK) "
        #         "JOIN [dbo].[BetResults] br WITH(NOLOCK)     ON brp.brp_BetResultsNr = br.br_BetResultsId "
        #         "JOIN [dbo].[Bets] b WITH(NOLOCK)            ON br.br_BetsNr = b.be_BetsId "
        #         "JOIN [dbo].[BetTickets] bt WITH(NOLOCK)     ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        #     "silver_from":
        #         f"{sr(dominio,'bettingservice','betresultproperties')} brp "
        #         f"JOIN {sr(dominio,'bettingservice','betresults')} br  ON brp.brp_BetResultsNr = br.br_BetResultsId "
        #         f"JOIN {sr(dominio,'bettingservice','bets')} b         ON br.br_BetsNr = b.be_BetsId "
        #         f"JOIN {sr(dominio,'bettingservice','bettickets')} bt  ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        # },
        "bettingservice.BetResultProperties": {
            "has_date": False,
            "pk": "brp_BetResultPropertiesId", "pk_alias": "brp",
            "override_where": "brp.brp_BetResultPropertiesId <= 19506860074",
            "sql_from":    "[dbo].[BetResultProperties] brp WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','betresultproperties')} brp",
        },

        "bettingservice.BetTypeLegs": {
            "has_date": True,
            "pk": "btl_BetTypeLegsId", "pk_alias": "btl",
            "date_field": "bt_CreationDate", "date_alias": "bt",
            "sql_from":
                "[dbo].[BetTypeLegs] btl WITH(NOLOCK) "
                "JOIN [dbo].[BetLegs] bl WITH(NOLOCK)    ON btl.btl_BetLegsNr = bl.bl_BetLegsId "
                "JOIN [dbo].[Bets] b WITH(NOLOCK)        ON btl.btl_BetsNr = b.be_BetsId AND bl.bl_BetsNr = b.be_BetsId "
                "JOIN [dbo].[BetTickets] bt WITH(NOLOCK) ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
            "silver_from":
                f"{sr(dominio,'bettingservice','bettypelegs')} btl "
                f"JOIN {sr(dominio,'bettingservice','betlegs')} bl    ON btl.btl_BetLegsNr = bl.bl_BetLegsId "
                f"JOIN {sr(dominio,'bettingservice','bets')} b        ON btl.btl_BetsNr = b.be_BetsId AND bl.bl_BetsNr = b.be_BetsId "
                f"JOIN {sr(dominio,'bettingservice','bettickets')} bt ON b.be_BetTicketsNr = bt.bt_BetTicketsId",
        },

        "bettingservice._BetProductSubTypes": {
            "has_date": False,
            "pk": "bpst_BetProductSubTypesId", "pk_alias": "t",
            "sql_from":    "[dbo].[_BetProductSubTypes] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','_betproductsubtypes')} t",
        },

        "bettingservice._BetProductTypes": {
            "has_date": False,
            "pk": "bpt_BetProductTypesId", "pk_alias": "t",
            "sql_from":    "[dbo].[_BetProductTypes] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bettingservice','_betproducttypes')} t",
        },

        "paymentservice.JOURNALENTRIES": {
            "has_date": True,
            "pk": "j_JournalEntriesId", "pk_alias": "je",
            "date_field": "j_CreationDate", "date_alias": "je",
            "sql_from":    "[dbo].[JOURNALENTRIES] je WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'paymentservice','journalentries')} je",
        },

        "paymentservice.Transactions": {
            "has_date": True,
            "pk": "t_TransactionsId", "pk_alias": "tr",
            "date_field": "t_CreationDate", "date_alias": "tr",
            "sql_from":    "[dbo].[Transactions] tr WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'paymentservice','transactions')} tr",
        },

        "paymentservice.Accounts": {
            "has_date": False,
            "pk": "a_AccountsId", "pk_alias": "t",
            "sql_from":    "[dbo].[Accounts] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'paymentservice','accounts')} t",
        },

        "paymentservice.Currencies": {
            "has_date": False,
            "pk": "cu_CurrenciesId", "pk_alias": "t",
            "sql_from":    "[dbo].[Currencies] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'paymentservice','currencies')} t",
        },

        "paymentservice._TransactionTypes": {
            "has_date": False,
            "pk": "tt_TransactionTypesId", "pk_alias": "t",
            "sql_from":    "[dbo].[_TransactionTypes] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'paymentservice','_transactiontypes')} t",
        },

        "bonusservice.BonusOffers": {
            "has_date": True,
            "pk": "bo_BonusOfferId", "pk_alias": "bo",
            "date_field": "bo_CreationDate", "date_alias": "bo",
            "sql_from":    "[dbo].[BonusOffers] bo WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bonusservice','bonusoffers')} bo",
        },

        "bonusservice.BonusVouchers": {
            "has_date": True,
            "pk": "bv_BonusVoucherId", "pk_alias": "bv",
            "date_field": "bv_CreationDate", "date_alias": "bv",
            "sql_from":    "[dbo].[BonusVouchers] bv WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bonusservice','bonusvouchers')} bv",
        },

        "bonusservice._BonusTypes": {
            "has_date": False,
            "pk": "bt_BonusTypeId", "pk_alias": "t",
            "sql_from":    "[dbo].[_BonusTypes] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'bonusservice','_bonustypes')} t",
        },

        "generalservice.DictionaryEntries": {
            "has_date": True,
            "pk": "di_DictionaryEntriesId", "pk_alias": "de",
            "date_field": "di_CreationDate", "date_alias": "de",
            "sql_from":    "[dbo].[DictionaryEntries] de WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'generalservice','dictionaryentries')} de",
        },

        "generalservice.DictionaryResources": {
            "has_date": True,
            "pk": "dir_DictionaryResourcesId", "pk_alias": "dr",
            "date_field": "dir_CreationDate", "date_alias": "dr",
            "sql_from":    "[dbo].[DictionaryResources] dr WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'generalservice','dictionaryresources')} dr",
        },

        "userservice.UMNodes": {
            "has_date": True,
            "pk": "n_NodesId", "pk_alias": "un",
            "date_field": "n_CreationTimestamp", "date_alias": "un",
            "sql_from":    "[dbo].[UMNodes] un WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umnodes')} un",
        },

        "userservice.UMParameterValues": {
            "has_date": True,
            "pk": "pv_ParameterValuesId", "pk_alias": "pv",
            "date_field": "pv_LastChangedTimestamp", "date_alias": "pv",
            "sql_from":    "[dbo].[UMParameterValues] pv WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umparametervalues')} pv",
        },

        "userservice.DictionaryEntries": {
            "has_date": True,
            "pk": "di_DictionaryEntriesId", "pk_alias": "de",
            "date_field": "di_CreationDate", "date_alias": "de",
            "sql_from":    "[dbo].[DictionaryEntries] de WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','dictionaryentries')} de",
        },

        "userservice.DictionaryResources": {
            "has_date": True,
            "pk": "dir_DictionaryResourcesId", "pk_alias": "dr",
            "date_field": "dir_CreationDate", "date_alias": "dr",
            "sql_from":    "[dbo].[DictionaryResources] dr WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','dictionaryresources')} dr",
        },

        "userservice.UMParameterGroupDefinitions": {
            "has_date": False,
            "pk": "pgd_ParameterGroupDefinitionsId", "pk_alias": "t",
            "sql_from":    "[dbo].[UMParameterGroupDefinitions] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umparametergroupdefinitions')} t",
        },

        "userservice.UMParameterDefinitions": {
            "has_date": False,
            "pk": "p_ParameterDefinitionsId", "pk_alias": "t",
            "sql_from":    "[dbo].[UMParameterDefinitions] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umparameterdefinitions')} t",
        },

        "userservice.UMNodeNodeMappings": {
            "has_date": False,
            "pk": "nnm_NodeNodeMappingsId", "pk_alias": "t",
            "sql_from":    "[dbo].[UMNodeNodeMappings] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umnodenodemappings')} t",
        },

        "userservice.UMNodeParameterGroupDefinitionMappings": {
            "has_date": False,
            "pk": "npgdm_NodeParameterGroupDefinitionMappingsId", "pk_alias": "t",
            "sql_from":    "[dbo].[UMNodeParameterGroupDefinitionMappings] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umnodeparametergroupdefinitionmappings')} t",
        },

        "userservice.UMNodeParameterDefinitionMappings": {
            "has_date": False,
            "pk": "npdm_NodeParameterDefinitionMappingsId", "pk_alias": "t",
            "sql_from":    "[dbo].[UMNodeParameterDefinitionMappings] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','umnodeparameterdefinitionmappings')} t",
        },

        "userservice._UMNodeTypes": {
            "has_date": False,
            "pk": "nt_NodeTypesId", "pk_alias": "t",
            "sql_from":    "[dbo].[_UMNodeTypes] t WITH(NOLOCK)",
            "silver_from": f"{sr(dominio,'userservice','_umnodetypes')} t",
        },
    }

def build_sql_volumetria_queries(dominio: str, end_date: str) -> list:
    catalog = get_catalog(dominio)
    queries = []
    for cat_key, cfg in catalog.items():
        servicio, tabla = cat_key.split(".", 1)
        PA = cfg["pk_alias"]
        PK = cfg["pk"]
        if cfg["has_date"]:
            DA = cfg["date_alias"]
            DF = cfg["date_field"]
            q = f"""
                SELECT '{tabla}'           AS tabla,
                       YEAR({DA}.{DF})     AS año,
                       MONTH({DA}.{DF})    AS mes,
                       DAY({DA}.{DF})      AS dia,
                       COUNT({PA}.{PK})    AS NumeroRegistro
                FROM {cfg['sql_from']}
                WHERE {DA}.{DF} < '{end_date}'
                GROUP BY YEAR({DA}.{DF}), MONTH({DA}.{DF}), DAY({DA}.{DF})
            """
        else:
            extra_where = cfg.get("override_where", "")
            where_clause = f"WHERE {extra_where}" if extra_where else ""
            q = f"""
                SELECT '{tabla}' AS tabla,
                       NULL      AS año,
                       NULL      AS mes,
                       NULL      AS dia,
                       COUNT(1)  AS NumeroRegistro
                FROM {cfg['sql_from']}
                {where_clause}
            """
        queries.append((cat_key, servicio, tabla, q))
    return queries

def build_silver_unified_volumetria_queries(dominio: str, end_date: str) -> list:
    """QA ∪ PR con dedup por PK (_prio: PR=0 gana sobre QA=1)."""
    catalog = get_catalog(dominio)
    queries = []
    for cat_key, cfg in catalog.items():
        servicio, tabla = cat_key.split(".", 1)
        PA = cfg["pk_alias"]
        PK = cfg["pk"]
        sqa = cfg["silver_from"]
        spr = silver_from_pr(dominio, sqa)
        if cfg["has_date"]:
            DA = cfg["date_alias"]
            DF = cfg["date_field"]
            q = f"""
                WITH qa_raw AS (
                  SELECT {PA}.{PK} AS _pk, {DA}.{DF} AS _dt
                  FROM {sqa}
                  WHERE {DA}.{DF} < '{end_date}'
                ),
                pr_raw AS (
                  SELECT {PA}.{PK} AS _pk, {DA}.{DF} AS _dt
                  FROM {spr}
                  WHERE {DA}.{DF} < '{end_date}'
                ),
                unioned AS (
                  SELECT _pk, _dt, 1 AS _prio FROM qa_raw
                  UNION ALL
                  SELECT _pk, _dt, 0 AS _prio FROM pr_raw
                ),
                deduped AS (
                  SELECT _pk, _dt
                  FROM (
                    SELECT _pk, _dt,
                      ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
                    FROM unioned
                  ) z
                  WHERE z._rn = 1
                )
                SELECT '{tabla}' AS tabla,
                       YEAR(_dt) AS `año`,
                       MONTH(_dt) AS mes,
                       DAY(_dt) AS dia,
                       COUNT(_pk) AS NumeroRegistro
                FROM deduped
                GROUP BY YEAR(_dt), MONTH(_dt), DAY(_dt)
            """
        else:
            extra_where = cfg.get("override_where", "")
            where_qa = f"WHERE {extra_where}" if extra_where else ""
            where_pr = f"WHERE {extra_where}" if extra_where else ""
            q = f"""
                WITH qa_raw AS (
                  SELECT {PA}.{PK} AS _pk
                  FROM {sqa}
                  {where_qa}
                ),
                pr_raw AS (
                  SELECT {PA}.{PK} AS _pk
                  FROM {spr}
                  {where_pr}
                ),
                unioned AS (
                  SELECT _pk, 1 AS _prio FROM qa_raw
                  UNION ALL
                  SELECT _pk, 0 AS _prio FROM pr_raw
                ),
                deduped AS (
                  SELECT _pk
                  FROM (
                    SELECT _pk,
                      ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
                    FROM unioned
                  ) z
                  WHERE z._rn = 1
                )
                SELECT '{tabla}' AS tabla,
                       NULL AS `año`,
                       NULL AS mes,
                       NULL AS dia,
                       COUNT(_pk) AS NumeroRegistro
                FROM deduped
            """
        queries.append((cat_key, servicio, tabla, q))
    return queries

def build_silver_unified_with_clause(dominio: str, cfg: dict, end_date: str) -> str:
    """
    Fragmento WITH ... deduped para reutilizar en debug (Nivel C/A/B).
    Tablas con fecha: columnas deduped = _pk, _dt. Sin fecha: solo _pk.
    """
    PA = cfg["pk_alias"]
    PK = cfg["pk"]
    sqa = cfg["silver_from"]
    spr = silver_from_pr(dominio, sqa)
    if cfg["has_date"]:
        DA = cfg["date_alias"]
        DF = cfg["date_field"]
        return f"""
                qa_raw AS (
                  SELECT {PA}.{PK} AS _pk, {DA}.{DF} AS _dt
                  FROM {sqa}
                  WHERE {DA}.{DF} < '{end_date}'
                ),
                pr_raw AS (
                  SELECT {PA}.{PK} AS _pk, {DA}.{DF} AS _dt
                  FROM {spr}
                  WHERE {DA}.{DF} < '{end_date}'
                ),
                unioned AS (
                  SELECT _pk, _dt, 1 AS _prio FROM qa_raw
                  UNION ALL
                  SELECT _pk, _dt, 0 AS _prio FROM pr_raw
                ),
                deduped AS (
                  SELECT _pk, _dt
                  FROM (
                    SELECT _pk, _dt,
                      ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
                    FROM unioned
                  ) z
                  WHERE z._rn = 1
                )
        """.strip()
    return f"""
                qa_raw AS (
                  SELECT {PA}.{PK} AS _pk
                  FROM {sqa}
                ),
                pr_raw AS (
                  SELECT {PA}.{PK} AS _pk
                  FROM {spr}
                ),
                unioned AS (
                  SELECT _pk, 1 AS _prio FROM qa_raw
                  UNION ALL
                  SELECT _pk, 0 AS _prio FROM pr_raw
                ),
                deduped AS (
                  SELECT _pk
                  FROM (
                    SELECT _pk,
                      ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
                    FROM unioned
                  ) z
                  WHERE z._rn = 1
                )
    """.strip()


def sql_from_has_join(cfg: dict) -> bool:
    return "JOIN" in cfg["sql_from"].upper()


def build_sql_full_row_jdbc_query(cfg: dict, window_lo: str | None, window_hi_exclusive: str | None) -> str:
    """
    SELECT * sobre sql_from del catálogo. Ventana semicerrada [window_lo, window_hi_exclusive) en el campo fecha.
    Si has_date=False, no se añade predicado de fecha (tabla completa acotada solo por el scan).
    """
    base = f"SELECT * FROM {cfg['sql_from']}"
    if not cfg["has_date"]:
        return base
    DA, DF = cfg["date_alias"], cfg["date_field"]
    parts = []
    if window_lo:
        parts.append(f"{DA}.{DF} >= '{window_lo}'")
    if window_hi_exclusive:
        parts.append(f"{DA}.{DF} < '{window_hi_exclusive}'")
    if not parts:
        return base
    return base + " WHERE " + " AND ".join(parts)


def build_silver_unified_full_rows_sql(
    dominio: str, cfg: dict, window_lo: str | None, window_hi_exclusive: str | None
) -> str:
    """
    Silver QA ∪ PR: todas las columnas del FROM, dedup por PK (gana PR). Misma ventana de fecha que JDBC.
    """
    PA, PK = cfg["pk_alias"], cfg["pk"]
    sqa, spr = cfg["silver_from"], silver_from_pr(dominio, cfg["silver_from"])
    pred_parts = []
    if cfg["has_date"]:
        DA, DF = cfg["date_alias"], cfg["date_field"]
        if window_lo:
            pred_parts.append(f"{DA}.{DF} >= '{window_lo}'")
        if window_hi_exclusive:
            pred_parts.append(f"{DA}.{DF} < '{window_hi_exclusive}'")
    date_where = ("WHERE " + " AND ".join(pred_parts)) if pred_parts else ""

    return f"""
    WITH qa_raw AS (
      SELECT *, CAST(1 AS INT) AS _prio
      FROM {sqa}
      {date_where}
    ),
    pr_raw AS (
      SELECT *, CAST(0 AS INT) AS _prio
      FROM {spr}
      {date_where}
    ),
    unioned AS (
      SELECT * FROM qa_raw
      UNION ALL
      SELECT * FROM pr_raw
    ),
    ranked AS (
      SELECT *,
        ROW_NUMBER() OVER (PARTITION BY {PA}.{PK} ORDER BY _prio ASC) AS _rn
      FROM unioned
    )
    SELECT * FROM ranked WHERE _rn = 1
    """.strip()
