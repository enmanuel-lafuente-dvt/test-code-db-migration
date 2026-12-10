# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA BGT Sports Shop Ticket Transactions — Batching mensual
# MAGIC
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC **Estrategia**: cada mes se extrae de LHF a una tabla temporal en Databricks (1 sola query al SQL Server),
# MAGIC luego todas las pruebas QA corren contra esa tabla. Al terminar el mes se borra la temporal,
# MAGIC se actualiza el checkpoint y se duerme `SLEEP_SECONDS` antes del siguiente mes.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen por nodo | 5-Solo destino por nodo | 6-Nodos TEST
# MAGIC
# MAGIC Join key: (t_TransactionsId, Sistema, a_NodesNr, t_BetTicketsNr) → (transactions_id, src_system_id, bgt_nodes_id, bet_ticket_id)
# MAGIC
# MAGIC ⚠️ El ETL aplica un filtro `WHERE (<métricas> IS NOT NULL)` que descarta filas
# MAGIC con todas las métricas a cero/NULL. Este QA replica ese filtro en las queries de origen para evitar falsos descuadres.

# COMMAND ----------

import time
from datetime import datetime as _dt

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Configuracion

# COMMAND ----------

# === Parámetros (modificar según necesidad) ===
SLEEP_SECONDS = 60          # Descanso entre meses
FI_GLOBAL     = "2026-01-01" # Fecha inicio global (inclusive)
FF_GLOBAL     = "2026-06-30" # Fecha fin global (inclusive, el último mes llega hasta aquí)

# === Licencias ===
licencias = [
    {"nombre": "Victoria", "sistema": "2", "tbl": "pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_victoria"},
    {"nombre": "Valencia", "sistema": "1", "tbl": "pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_valencia"},
    {"nombre": "Madrid",   "sistema": "3", "tbl": "pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_madrid"},
]

# === Catálogos y tablas ===
CATALOG       = "pr_silver_staging"
T_ORIG        = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionesshopticket"
T_NODOS       = "pr_silver_staging.bgt.active_nodes_bgt"
T_NODOS_ORIG  = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos"
T_NODOS_ORIG_TMP = f"{CATALOG}.etl.temp_lhf_qa_sports_shop_ticket_nodes"
TMP_SCHEMA    = f"{CATALOG}.etl"

# === Mapeo origen → destino (todos los campos, incluidos strings no comparables) ===
mapeo_origen_destino = {
    "t_TransactionsId": "transactions_id",
    "Sistema": "src_system_id",
    "a_NodesNr": "bgt_nodes_id",
    "CodTipoNodoNr": "bgt_node_types_cd",
    "NodoTipo": "bgt_node_type_name",
    "t_NodesNr2": "bgt_nodes_id_2",
    "CodTipoNodoNr2": "bgt_node_types_cd_2",
    "NodoTipo2": "bgt_node_type_name_2",
    "t_BetTicketsNr": "bet_ticket_id",
    "CodProducto": "product_cd",
    "CodSubProducto": "subproduct_cd",
    "IObetsTickets": "io_bets_tickets",
    "BetPayouts": "bet_payouts",
    "StornoPayouts": "storno_payouts",
    "PaidOutTax2": "paid_out_tax_2",
    "PaidOutTax1": "paid_out_tax_1",
    "BetTicket2Cash": "bet_ticket_2_cash",
    "ClaimedPayoutDestination_WonAmountForPayout": "claimed_payout_destination_won_amount_for_payout",
    "ClaimedPayoutDestination_StornoAmountForPayout": "claimed_payout_destination_storno_amount_for_payout",
    "ClaimedPayoutDestination_Balance": "claimed_payout_destination_balance",
    "ClaimedPayoutDestination_TACCashPurse": "claimed_payout_destination_tac_cash_purse",
    "ClaimedPayoutDestination_OpenValueTicket": "claimed_payout_destination_open_value_ticket",
    "ClaimedPayoutDestination_OpenCashTickets": "claimed_payout_destination_open_cash_tickets",
    "ClaimedPayoutDestination_PendingPayoutsHalcash": "claimed_payout_destination_pending_payouts_halcash",
    "ClaimedPayoutDestination_PendingBankTransfer": "claimed_payout_destination_pending_bank_transfer",
    "ClaimedPayoutDestination_CustomerCards": "claimed_payout_destination_customer_cards",
    "ExpiredWinningsStornosSource": "expired_winnings_stornos_source",
    "ClaimedBetPayoutCustomerCardOld": "claimed_bet_payout_customer_card_old",
    "ClaimedBetPayoutCustomerCard": "claimed_bet_payout_customer_card",
    "PlaceBet2OktoBalance": "place_bet_2_okto_balance",
    "BetTicket2OktoBalance": "bet_ticket_2_okto_balance",
    "BetsPaidInCash": "bets_paid_in_cash",
    "CreditTicketPaidInCash": "credit_ticket_paid_in_cash",
    "CashTicketPaidInCash": "cash_ticket_paid_in_cash",
    "RollBackBetsPaidInCash": "roll_back_bets_paid_in_cash",
    "CashPayout": "cash_payout",
    "BetsPaidByValueTicketCard": "bets_paid_by_value_ticket_card",
    "BetsPaidByCustomerCard": "bets_paid_by_customer_card",
    "StornoPayoutsOnTerminalBalance": "storno_payouts_on_terminal_balance",
    "IOBetTicket2Cash": "io_bet_ticket_2_cash",
    "Winnings2CustomersCard": "winnings_2_customers_card",
    "RollBackWinnings2CustomersCard": "roll_back_winnings_2_customers_card",
    "Winnings2ValueTicketCard": "winnings_2_value_ticket_card",
}
PKs = ["transactions_id", "src_system_id", "bgt_nodes_id", "bet_ticket_id"]

# === Campos numericos para las queries de sumatorios ===
_CAMPO_SQL = [
    ("IObetsTickets",                                      "io_bets_tickets"),
    ("BetPayouts",                                         "bet_payouts"),
    ("StornoPayouts",                                      "storno_payouts"),
    ("PaidOutTax2",                                        "paid_out_tax_2"),
    ("PaidOutTax1",                                        "paid_out_tax_1"),
    ("BetTicket2Cash",                                     "bet_ticket_2_cash"),
    ("ClaimedPayoutDestination_WonAmountForPayout",        "claimed_payout_destination_won_amount_for_payout"),
    ("ClaimedPayoutDestination_StornoAmountForPayout",     "claimed_payout_destination_storno_amount_for_payout"),
    ("ClaimedPayoutDestination_Balance",                   "claimed_payout_destination_balance"),
    ("ClaimedPayoutDestination_TACCashPurse",              "claimed_payout_destination_tac_cash_purse"),
    ("ClaimedPayoutDestination_OpenValueTicket",           "claimed_payout_destination_open_value_ticket"),
    ("ClaimedPayoutDestination_OpenCashTickets",           "claimed_payout_destination_open_cash_tickets"),
    ("ClaimedPayoutDestination_PendingPayoutsHalcash",     "claimed_payout_destination_pending_payouts_halcash"),
    ("ClaimedPayoutDestination_PendingBankTransfer",       "claimed_payout_destination_pending_bank_transfer"),
    ("ClaimedPayoutDestination_CustomerCards",             "claimed_payout_destination_customer_cards"),
    ("ExpiredWinningsStornosSource",                        "expired_winnings_stornos_source"),
    ("ClaimedBetPayoutCustomerCardOld",                     "claimed_bet_payout_customer_card_old"),
    ("ClaimedBetPayoutCustomerCard",                        "claimed_bet_payout_customer_card"),
    ("PlaceBet2OktoBalance",                                "place_bet_2_okto_balance"),
    ("BetTicket2OktoBalance",                               "bet_ticket_2_okto_balance"),
    ("BetsPaidInCash",                                      "bets_paid_in_cash"),
    ("CreditTicketPaidInCash",                              "credit_ticket_paid_in_cash"),
    ("CashTicketPaidInCash",                                "cash_ticket_paid_in_cash"),
    ("RollBackBetsPaidInCash",                              "roll_back_bets_paid_in_cash"),
    ("CashPayout",                                          "cash_payout"),
    ("BetsPaidByValueTicketCard",                           "bets_paid_by_value_ticket_card"),
    ("BetsPaidByCustomerCard",                              "bets_paid_by_customer_card"),
    ("StornoPayoutsOnTerminalBalance",                      "storno_payouts_on_terminal_balance"),
    ("IOBetTicket2Cash",                                    "io_bet_ticket_2_cash"),
    ("Winnings2CustomersCard",                              "winnings_2_customers_card"),
    ("RollBackWinnings2CustomersCard",                      "roll_back_winnings_2_customers_card"),
    ("Winnings2ValueTicketCard",                            "winnings_2_value_ticket_card"),
]

# Filtro que replica el WHERE final del ETL: excluye filas donde TODAS las metricas
# son NULL. Se aplica en las queries QA sobre la tabla temporal, NO en la extraccion
# para no ralentizar LHF.
ORIGIN_METRICS_FILTER = """AND (
    tc.IObetsTickets IS NOT NULL OR
    tc.BetPayouts IS NOT NULL OR
    tc.StornoPayouts IS NOT NULL OR
    tc.PaidOutTax2 IS NOT NULL OR
    tc.PaidOutTax1 IS NOT NULL OR
    tc.BetTicket2Cash IS NOT NULL OR
    tc.ClaimedPayoutDestination_WonAmountForPayout IS NOT NULL OR
    tc.ClaimedPayoutDestination_StornoAmountForPayout IS NOT NULL OR
    tc.ClaimedPayoutDestination_Balance IS NOT NULL OR
    tc.ClaimedPayoutDestination_TACCashPurse IS NOT NULL OR
    tc.ClaimedPayoutDestination_OpenValueTicket IS NOT NULL OR
    tc.ClaimedPayoutDestination_OpenCashTickets IS NOT NULL OR
    tc.ClaimedPayoutDestination_PendingPayoutsHalcash IS NOT NULL OR
    tc.ClaimedPayoutDestination_PendingBankTransfer IS NOT NULL OR
    tc.ClaimedPayoutDestination_CustomerCards IS NOT NULL OR
    tc.ExpiredWinningsStornosSource IS NOT NULL OR
    tc.ClaimedBetPayoutCustomerCardOld IS NOT NULL OR
    tc.ClaimedBetPayoutCustomerCard IS NOT NULL OR
    tc.BetsPaidInCash IS NOT NULL OR
    tc.CreditTicketPaidInCash IS NOT NULL OR
    tc.CashTicketPaidInCash IS NOT NULL OR
    tc.RollBackBetsPaidInCash IS NOT NULL OR
    tc.CashPayout IS NOT NULL OR
    tc.BetsPaidByValueTicketCard IS NOT NULL OR
    tc.BetsPaidByCustomerCard IS NOT NULL OR
    tc.StornoPayoutsOnTerminalBalance IS NOT NULL OR
    tc.IOBetTicket2Cash IS NOT NULL OR
    tc.Winnings2CustomersCard IS NOT NULL OR
    tc.RollBackWinnings2CustomersCard IS NOT NULL OR
    tc.Winnings2ValueTicketCard IS NOT NULL OR
    tc.PlaceBet2OktoBalance IS NOT NULL OR
    tc.BetTicket2OktoBalance IS NOT NULL
)"""

# === Generar intervalos mensuales ===
def generate_monthly_intervals(start_str, end_str):
    """Genera lista de (fi, ff) mensuales desde FI_GLOBAL hasta FF_GLOBAL."""
    from datetime import datetime as _dt
    from dateutil.relativedelta import relativedelta
    start = _dt.strptime(start_str, "%Y-%m-%d")
    end   = _dt.strptime(end_str,   "%Y-%m-%d")
    intervals = []
    cursor = start
    while cursor < end:
        nxt = cursor + relativedelta(months=1)
        # El último mes no debe pasarse de FF_GLOBAL
        if nxt > end:
            nxt = end + relativedelta(days=1)
        intervals.append((cursor.strftime("%Y-%m-%d"), nxt.strftime("%Y-%m-%d")))
        cursor = nxt
    return intervals

intervalos = generate_monthly_intervals(FI_GLOBAL, FF_GLOBAL)

# === Paths ===
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_27_test_bgt_shops/qa_migration/staging/bgt/qa_bgt_sports_shop_ticket_transactions"

print(f"Configuracion OK. Licencias: {[l['nombre'] for l in licencias]}")
print(f"Intervalos mensuales: {len(intervalos)} meses ({FI_GLOBAL[:4]}→{FF_GLOBAL[:4]})")
print(f"SLEEP_SECONDS: {SLEEP_SECONDS}s entre meses")
print(f"Campos numericos para sumatorios: {len(_CAMPO_SQL)}")

# === Inicializar QaHtmlReport ===
_CKPT_PATH = f"{_BASE_PATH}/checkpoint_bgt_sports_shop_ticket_transactions.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(_CKPT_PATH, titulo="QA BGT Sports Shop Ticket Transactions", tabla="pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_*") or
    QaHtmlReport(titulo="QA BGT Sports Shop Ticket Transactions", tabla="pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_*")
)
reporte.set_checkpoint(_CKPT_PATH)
print(f"QaHtmlReport listo | completados: {len(reporte.get_completed_intervals())}/{len(intervalos)} meses")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Limpieza inicial de tablas temporales huerfanas

# COMMAND ----------

# Limpiar cualquier tabla temporal de ejecuciones anteriores que pudiera haber quedado
print("Limpiando tablas temporales huerfanas...")
existing_temps = spark.sql(f"SHOW TABLES IN {TMP_SCHEMA} LIKE 'temp_lhf_qa_sports_shop_ticket_*'")
for row in existing_temps.collect():
    tbl = row.tableName
    print(f"  DROP TABLE IF EXISTS {TMP_SCHEMA}.{tbl}")
    spark.sql(f"DROP TABLE IF EXISTS {TMP_SCHEMA}.{tbl}")
print("Limpieza completada.")

# ------------------------------------------------------------------
# Extraer tabla de nodos LHF a temp (1 sola vez, no por mes)
# ------------------------------------------------------------------
print(f"  📥 Extrayendo nodos LHF a {T_NODOS_ORIG_TMP} ...")
spark.sql(f"CREATE OR REPLACE TABLE {T_NODOS_ORIG_TMP} AS SELECT * FROM {T_NODOS_ORIG}")
print(f"  ✅ Nodos LHF migrados a temp local.")
T_NODOS_ORIG = T_NODOS_ORIG_TMP

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔄 Bucle mensual

# COMMAND ----------

for idx, (fi, ff) in enumerate(intervalos):
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Mes {fi} → {ff} ya completado — saltando")
        continue

    t0 = time.time()
    mes_label = fi[:7].replace("-", "_")  # ej: 2022_01
    temp_table = f"{TMP_SCHEMA}.temp_lhf_qa_sports_shop_ticket_{mes_label}"
    fi_dh = int(fi.replace("-", "")) * 100
    ff_dh = int(ff.replace("-", "")) * 100

    print(f"\n{'='*70}")
    print(f"MES {idx+1}/{len(intervalos)}: {fi} → {ff}")
    print(f"{'='*70}")

    # ------------------------------------------------------------------
    # 1. Extraer mes desde LHF a tabla temporal en Databricks
    # ------------------------------------------------------------------
    print(f"  📥 Extrayendo mes {fi}→{ff} desde LHF a {temp_table} ...")
    t_extract = time.time()
    spark.sql(f"""
        CREATE OR REPLACE TABLE {temp_table} AS
        SELECT *
        FROM {T_ORIG}
        WHERE DiaHoraCreacionTransaccion >= {fi_dh}
          AND DiaHoraCreacionTransaccion <  {ff_dh}
    """)
    row_count = spark.sql(f"SELECT COUNT(*) c FROM {temp_table}").first().c
    print(f"  ✅ Extraccion completada: {row_count:,} filas en {time.time() - t_extract:.1f}s")

    # ------------------------------------------------------------------
    # 2. Ejecutar pruebas QA para las 3 licencias
    # ------------------------------------------------------------------
    reporte.add_intervalo_inicio(fi, ff)

    for lic in licencias:
        n, s, t = lic["nombre"], lic["sistema"], lic["tbl"]
        print(f"\n  -- {n} (sistema={s}) --")

        # CTE de nodos validos (is_test=false, alineado con el ETL: sin filtro historico)
        _vn = (f"valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM {T_NODOS} "
               f"WHERE src_system_id={s} AND is_test=false)")

        _join = (f"tc.t_TransactionsId = v.transactions_id "
                 f"AND CAST(tc.Sistema AS INT) = v.src_system_id "
                 f"AND tc.a_NodesNr = v.bgt_nodes_id "
                 f"AND tc.t_BetTicketsNr = v.bet_ticket_id")
        # Filtro de fecha en origen (DiaHoraCreacionTransaccion en hora local ES)
        _orig_date = (
            f"to_date(SUBSTR(CAST(tc.DiaHoraCreacionTransaccion AS STRING), 1, 8), 'yyyyMMdd') >= '{fi}' AND "
            f"to_date(SUBSTR(CAST(tc.DiaHoraCreacionTransaccion AS STRING), 1, 8), 'yyyyMMdd') < '{ff}'"
        )
        # Filtro de fecha en destino: convertir UTC → Europe/Madrid para comparar en la misma zona horaria
        _dest_date = (
            f"to_date(from_utc_timestamp(v.transactions_creation_date, 'Europe/Madrid')) >= '{fi}' AND "
            f"to_date(from_utc_timestamp(v.transactions_creation_date, 'Europe/Madrid')) < '{ff}'"
        )

        # ---- 1. VOLUMETRIA ----
        print("    1. Volumetria")
        df1 = spark.sql(f"""
            WITH {_vn},
            o  AS (SELECT COUNT(*) c FROM {temp_table} tc INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
                   WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}),
            d  AS (SELECT COUNT(*) c FROM {t} v
                   WHERE v.src_system_id={s} AND {_dest_date}),
            so AS (SELECT COUNT(*) c FROM {temp_table} tc
                   INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
                   WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}
                     AND NOT EXISTS (
                         SELECT 1 FROM {t} v WHERE {_join}
                     )),
            sd AS (SELECT COUNT(*) c FROM {t} v
                   WHERE v.src_system_id={s} AND {_dest_date}
                     AND NOT EXISTS (
                         SELECT 1 FROM {temp_table} tc
                         WHERE {_join} AND tc.Sistema='{s}' {ORIGIN_METRICS_FILTER}
                     ))
            SELECT '{n}' licencia,'{fi}' fi,'{ff}' ff,
                   o.c orig, d.c dest,
                   o.c - so.c match,
                   so.c solo_orig, sd.c solo_dest,
                   ROUND(so.c * 100.0 / NULLIF(o.c, 0), 2) AS pct_solo_orig,
                   ROUND(sd.c * 100.0 / NULLIF(d.c, 0), 2) AS pct_solo_dest
            FROM o, d, so, sd""")
        display(df1)
        reporte.add_volumetria(n, df1)

        # ---- 1b. VOLUMETRIA TEMPORAL (por año/mes) ----
        print("    1b. Volumetria temporal")
        df_vt = spark.sql(f"""
            WITH {_vn},
            orig_ym AS (
                SELECT CAST(tc.DiaHoraCreacionTransaccion / 1000000 AS INT) anno,
                       CAST((tc.DiaHoraCreacionTransaccion / 10000) % 100 AS INT) mes,
                       COUNT(*) cnt_orig
                FROM {temp_table} tc INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
                WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}
                GROUP BY 1,2
            ),
            dest_ym AS (
                SELECT YEAR(v.transactions_creation_date) anno,
                       MONTH(v.transactions_creation_date) mes,
                       COUNT(*) cnt_dest
                FROM {t} v WHERE v.src_system_id={s} AND {_dest_date}
                GROUP BY 1,2
            )
            SELECT COALESCE(o.anno,d.anno) anno, COALESCE(o.mes,d.mes) mes,
                   COALESCE(o.cnt_orig,0) cnt_orig, COALESCE(d.cnt_dest,0) cnt_dest,
                   COALESCE(o.cnt_orig,0)-COALESCE(d.cnt_dest,0) diff
            FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
            ORDER BY anno,mes""")
        reporte.add_vol_temporal(n, df_vt)

        # ---- 1c. MUESTRAS TEMPORALES ----
        print("    1c. Muestras temporales solo en origen")
        df_vts_o = spark.sql(f"""
            WITH {_vn},
            ranked AS (
                SELECT tc.t_TransactionsId id_transaccion, tc.a_NodesNr bgt_nodes_id,
                       tc.DiaHoraCreacionTransaccion,
                       CAST(tc.DiaHoraCreacionTransaccion / 1000000 AS INT) anno,
                       CAST((tc.DiaHoraCreacionTransaccion / 10000) % 100 AS INT) mes,
                       ROW_NUMBER() OVER (PARTITION BY CAST(tc.DiaHoraCreacionTransaccion/1000000 AS INT),
                                           CAST((tc.DiaHoraCreacionTransaccion/10000)%100 AS INT)
                                           ORDER BY tc.t_TransactionsId) rn
                FROM {temp_table} tc INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
                WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}
                  AND NOT EXISTS(SELECT 1 FROM {t} v WHERE {_join})
            )
            SELECT id_transaccion,bgt_nodes_id,DiaHoraCreacionTransaccion,anno,mes
            FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
        reporte.add_vt_muestras_orig(n, df_vts_o)

        print("    1c. Muestras temporales solo en destino")
        df_vts_d = spark.sql(f"""
            WITH {_vn},
            ranked2 AS (
                SELECT v.transactions_id id_transaccion, v.bgt_nodes_id,
                       v.transactions_creation_date,
                       YEAR(v.transactions_creation_date) anno,
                       MONTH(v.transactions_creation_date) mes,
                       ROW_NUMBER() OVER (PARTITION BY YEAR(v.transactions_creation_date),
                                           MONTH(v.transactions_creation_date)
                                           ORDER BY v.transactions_id) rn
                FROM {t} v WHERE v.src_system_id={s} AND {_dest_date}
                  AND NOT EXISTS(SELECT 1 FROM {temp_table} tc
                                 WHERE {_join} AND tc.Sistema='{s}' {ORIGIN_METRICS_FILTER})
            )
            SELECT id_transaccion,bgt_nodes_id,transactions_creation_date,anno,mes
            FROM ranked2 WHERE rn<=5 ORDER BY anno,mes""")
        reporte.add_vt_muestras_dest(n, df_vts_d)

        # ---- 2. SUMATORIOS NUMERICOS ----
        print("    2. Sumatorios numericos")
        _cte_cols_o = ",\n                ".join(
            f"SUM(CAST(COALESCE(tc.{co}, 0) AS DECIMAL(38,6))) o{i+1}"
            for i, (co, _cd) in enumerate(_CAMPO_SQL)
        )
        _cte_cols_d = ",\n                ".join(
            f"SUM(CAST(COALESCE(v.{cd}, 0) AS DECIMAL(38,6))) d{i+1}"
            for i, (_co, cd) in enumerate(_CAMPO_SQL)
        )
        _union_selects = "\n        UNION ALL\n        ".join(
            f"SELECT '{n}','{fi}','{ff}','{co}' campo,'{cd}' campo_dest,ROUND(o{i+1},2),ROUND(d{i+1},2),ROUND(o{i+1}-d{i+1},2),ROUND((o{i+1}-d{i+1})*100.0/NULLIF(o{i+1},0),4) pct_diff FROM orig,dest"
            for i, (co, cd) in enumerate(_CAMPO_SQL)
        )

        df2 = spark.sql(f"""
            WITH orig AS (
                SELECT
                    {_cte_cols_o}
                FROM {temp_table} tc INNER JOIN {t} v ON {_join}
                WHERE tc.Sistema='{s}' AND {_dest_date}
            ),
            dest AS (
                SELECT
                    {_cte_cols_d}
                FROM {temp_table} tc INNER JOIN {t} v ON {_join}
                WHERE tc.Sistema='{s}' AND {_dest_date}
            )
            {_union_selects}""")
        display(df2)
        reporte.add_sumarios(n, df2)

        # ---- 2b. MUESTRAS POR CAMPO CON DESCUADRE ----
        print("    2b. Muestras por campo con descuadre")
        for _co, _cd in _CAMPO_SQL:
            _check = spark.sql(f"""
                SELECT ROUND(SUM(CAST(COALESCE(tc.{_co},0) AS DECIMAL(38,6)))
                            -SUM(CAST(COALESCE(v.{_cd},0) AS DECIMAL(38,6))),2) diff
                FROM {temp_table} tc INNER JOIN {t} v ON {_join}
                WHERE tc.Sistema='{s}' AND {_dest_date}""").first()
            if _check and _check.diff == 0:
                continue
            _df_s = spark.sql(f"""
                SELECT tc.t_TransactionsId id_transaccion, tc.a_NodesNr bgt_nodes_id,
                       tc.t_BetTicketsNr bet_ticket_id,
                       CAST(tc.DiaHoraCreacionTransaccion AS STRING) DiaHoraCreacionTransaccion,
                       CAST(COALESCE(tc.{_co}, 0) AS DECIMAL(38,6)) val_origen,
                       CAST(COALESCE(v.{_cd}, 0) AS DECIMAL(38,6)) val_destino,
                       ROUND(CAST(COALESCE(tc.{_co}, 0) AS DECIMAL(38,6))
                             -CAST(COALESCE(v.{_cd}, 0) AS DECIMAL(38,6)),6) diferencia
                FROM {temp_table} tc INNER JOIN {t} v ON {_join}
                WHERE tc.Sistema='{s}' AND {_dest_date}
                  AND (CAST(COALESCE(tc.{_co}, 0) AS DECIMAL(38,6)) != CAST(COALESCE(v.{_cd}, 0) AS DECIMAL(38,6))
                       OR (tc.{_co} IS NOT NULL AND v.{_cd} IS NULL)
                       OR (tc.{_co} IS NULL AND v.{_cd} IS NOT NULL))
                ORDER BY diferencia DESC NULLS LAST LIMIT 5""")
            reporte.add_sumario_muestra(n, _co, _df_s)

        # ---- 3. PKs DUPLICADAS ----
        print("    3. PKs duplicadas")
        df3 = spark.sql(f"""
            WITH {_vn},
            do AS (SELECT COUNT(1) c FROM (
                    SELECT tc.t_TransactionsId,tc.Sistema,tc.a_NodesNr,tc.t_BetTicketsNr FROM {temp_table} tc
                    INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
                    WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}
                    GROUP BY tc.t_TransactionsId,tc.Sistema,tc.a_NodesNr,tc.t_BetTicketsNr HAVING COUNT(1)>1)),
            dd AS (SELECT COUNT(1) c FROM (
                    SELECT v.transactions_id,v.src_system_id,v.bgt_nodes_id,v.bet_ticket_id FROM {t} v
                    WHERE v.src_system_id={s} AND {_dest_date}
                    GROUP BY v.transactions_id,v.src_system_id,v.bgt_nodes_id,v.bet_ticket_id HAVING COUNT(1)>1))
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff, do.c dup_orig, dd.c dup_dest FROM do,dd""")
        display(df3)
        reporte.add_duplicados(n, df3)

        # ---- 4. SOLO EN ORIGEN POR NODO ----
        print("    4. Solo en origen por nodo")
        df4 = spark.sql(f"""
            WITH {_vn}
            SELECT tc.a_NodesNr bgt_nodes_id,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   COUNT(1) solo_orig_count,
                   CAST(MIN(tc.DiaHoraCreacionTransaccion) AS STRING) min_dia_hora,
                   CAST(MAX(tc.DiaHoraCreacionTransaccion) AS STRING) max_dia_hora
            FROM {temp_table} tc
            INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
            LEFT JOIN {T_NODOS_ORIG} no ON tc.a_NodesNr=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            LEFT JOIN {T_NODOS} nd ON tc.a_NodesNr=nd.bgt_nodes_id AND nd.src_system_id={s}
            WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}
              AND NOT EXISTS(SELECT 1 FROM {t} v WHERE {_join})
            GROUP BY tc.a_NodesNr,no.n_Name,no.IsTest,nd.bgt_node_name,nd.is_test
            ORDER BY solo_orig_count DESC""")
        display(df4)
        reporte.add_nodos_solo_orig(n, df4)

        # ---- 4b. MUESTRA SOLO EN ORIGEN ----
        print("    4b. Muestra transacciones solo en origen")
        df4b = spark.sql(f"""
            WITH {_vn}
            SELECT tc.t_TransactionsId id_transaccion, tc.Sistema src_system_id,
                   tc.a_NodesNr bgt_nodes_id, tc.t_BetTicketsNr bet_ticket_id,
                   CAST(tc.DiaHoraCreacionTransaccion AS STRING) DiaHoraCreacionTransaccion,
                   ROUND(CAST(COALESCE(tc.IObetsTickets,0) AS DECIMAL(38,2)),2) io_bets_tickets,
                   ROUND(CAST(COALESCE(tc.CashPayout,0) AS DECIMAL(38,2)),2) cash_payout
            FROM {temp_table} tc INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
            WHERE tc.Sistema='{s}' AND {_orig_date} {ORIGIN_METRICS_FILTER}
              AND NOT EXISTS(SELECT 1 FROM {t} v WHERE {_join})
            LIMIT 20""")
        reporte.add_muestra_orig(n, df4b)

        # ---- 5. SOLO EN DESTINO POR NODO ----
        print("    5. Solo en destino por nodo")
        df5 = spark.sql(f"""
            WITH {_vn}
            SELECT v.bgt_nodes_id,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   COUNT(1) solo_dest_count,
                   MIN(v.transactions_creation_date) min_fecha,
                   MAX(v.transactions_creation_date) max_fecha
            FROM {t} v
            LEFT JOIN {T_NODOS} nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={s}
            LEFT JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            WHERE v.src_system_id={s} AND {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {temp_table} tc
                             WHERE {_join} AND tc.Sistema='{s}' {ORIGIN_METRICS_FILTER})
            GROUP BY v.bgt_nodes_id,nd.bgt_node_name,nd.is_test,no.n_Name,no.IsTest
            ORDER BY solo_dest_count DESC""")
        display(df5)
        reporte.add_nodos_solo_dest(n, df5)

        # ---- 5b. MUESTRA SOLO EN DESTINO ----
        print("    5b. Muestra transacciones solo en destino")
        df5b = spark.sql(f"""
            WITH {_vn}
            SELECT v.transactions_id, v.src_system_id, v.bgt_nodes_id, v.bet_ticket_id,
                   v.transactions_creation_date,
                   ROUND(CAST(COALESCE(v.io_bets_tickets,0) AS DECIMAL(38,2)),2) io_bets_tickets,
                   ROUND(CAST(COALESCE(v.cash_payout,0) AS DECIMAL(38,2)),2) cash_payout
            FROM {t} v
            WHERE v.src_system_id={s} AND {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {temp_table} tc
                             WHERE {_join} AND tc.Sistema='{s}' {ORIGIN_METRICS_FILTER})
            LIMIT 20""")
        reporte.add_muestra_dest(n, df5b)

    # ---- 6. NODOS TEST EN DESTINO (3 licencias juntas) ----
    print("\n  -- 6. Nodos TEST en destino --")
    df6 = spark.sql(f"""
        SELECT 'Victoria' sistema,'{fi}' fi,'{ff}' ff,COUNT(1) transacciones_nodos_test
        FROM pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_victoria v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=2
        WHERE an.is_test=true
          AND to_date(v.transactions_creation_date)>='{fi}' AND to_date(v.transactions_creation_date)<'{ff}'
        UNION ALL
        SELECT 'Valencia','{fi}','{ff}',COUNT(1)
        FROM pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_valencia v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=1
        WHERE an.is_test=true
          AND to_date(v.transactions_creation_date)>='{fi}' AND to_date(v.transactions_creation_date)<'{ff}'
        UNION ALL
        SELECT 'Madrid','{fi}','{ff}',COUNT(1)
        FROM pr_silver_staging.bgt.bgt_sports_shop_ticket_transactions_madrid v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=3
        WHERE an.is_test=true
          AND to_date(v.transactions_creation_date)>='{fi}' AND to_date(v.transactions_creation_date)<'{ff}'
        ORDER BY sistema""")
    display(df6)
    reporte.add_nodos_test(df6)

    # ------------------------------------------------------------------
    # 3. Cerrar intervalo (checkpoint del mes)
    # ------------------------------------------------------------------
    reporte.cerrar_intervalo()
    print(f"  💾 Checkpoint guardado para {fi} → {ff}")

    # ------------------------------------------------------------------
    # 4. Borrar tabla temporal
    # ------------------------------------------------------------------
    print(f"  🗑️ Eliminando tabla temporal {temp_table} ...")
    spark.sql(f"DROP TABLE IF EXISTS {temp_table}")

    # ------------------------------------------------------------------
    # 5. Limpiar cache y dormir
    # ------------------------------------------------------------------
    spark.catalog.clearCache()
    elapsed = time.time() - t0
    print(f"  ⏱️ Mes completado en {elapsed:.1f}s. Durmiendo {SLEEP_SECONDS}s ...")
    time.sleep(SLEEP_SECONDS)

# ------------------------------------------------------------------
# Limpiar tabla temporal de nodos
# ------------------------------------------------------------------
print(f"  🗑️ Eliminando tabla temporal de nodos {T_NODOS_ORIG_TMP} ...")
spark.sql(f"DROP TABLE IF EXISTS {T_NODOS_ORIG_TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📄 Generar y guardar informe HTML

# COMMAND ----------

_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/bgt_sports_shop_ticket_transactions_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()

print(f"\n✅ Proceso completado. {len(reporte.get_completed_intervals())}/{len(intervalos)} meses procesados.")
print(f"   HTML: {_ruta}")