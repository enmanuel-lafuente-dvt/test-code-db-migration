# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Trace ETL — BGT Sports Bet Leg Transactions
# MAGIC
# MAGIC Replica las Vistas 1→2→3 del ETL original filtrando por tickets específicos
# MAGIC para debuguear paso a paso cómo se forman los valores.
# MAGIC
# MAGIC **Uso:** Pon los ticket IDs en `TRACE_TICKET_IDS` y lanza celda a celda.
# MAGIC
# MAGIC | Celda | Descripción |
# MAGIC |---|---|
# MAGIC | Config | LICENSE / TRACE_TICKET_IDS / fechas |
# MAGIC | 1 | LHF crudo — todas las filas del ticket |
# MAGIC | 2 | bgt_sports_bet_transactions — importes originales |
# MAGIC | 3 | bgt_sports_bet_leg_tickets — patas + multiplicadores |
# MAGIC | 4 | Vista 1: transacciones_agregadas (GROUP BY ticket+hora) |
# MAGIC | 5 | leg_ticket_stats (window functions antes del join) |
# MAGIC | 6 | Vista 2: joined (transacciones × leg_tickets) |
# MAGIC | 7 | Vista 2: distributed (cálculo eq vs prop) |
# MAGIC | 8 | Vista 2: SELECT final (elección eq/prop por tipo) |
# MAGIC | 9 | Vista 3: tickets_descuadres |
# MAGIC | 10 | Destino final (leg_transactions) |
# MAGIC | 11 | Master trace: LHF vs destino side-by-side |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Config

# COMMAND ----------

LICENSE = "victoria"    # victoria | madrid | valencia
FI      = "2024-01-01"  # fecha inicio (inclusive)
FF      = "2026-06-15"  # fecha fin    (exclusive)

# Tickets a tracear (pon aquí los que descuadran)
TRACE_TICKET_IDS = [71636160]

# Catálogo (cambia a pr_silver_staging si estás en pro)
CATALOG = "qa_silver_staging"

# --- No tocar abajo ---
if LICENSE == "victoria":
    SISTEMA = 2
elif LICENSE == "madrid":
    SISTEMA = 3
elif LICENSE == "valencia":
    SISTEMA = 1
else:
    raise ValueError(f"LICENSE desconocida: {LICENSE}")

SRC_CATALOG = CATALOG
SRC_SCHEMA  = "bgt"
TABLE_TRANSACTIONS = f"{SRC_CATALOG}.{SRC_SCHEMA}.test_bgt_sports_bet_transactions_{LICENSE}"
TABLE_LEG_TICKETS  = f"{SRC_CATALOG}.{SRC_SCHEMA}.test_3_bgt_sports_bet_leg_tickets_{LICENSE}"

DST_CATALOG = CATALOG
DST_SCHEMA  = "bgt"
DST_TABLE   = f"test_2_bgt_sports_bet_leg_transactions_{LICENSE}"
T_DEST      = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

T_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionespataps"
_LHF_TMP = f"{DST_CATALOG}.etl.temp_lhf_trace_bgt_sports_bet_leg_transactions_{LICENSE}"

# ETL temp tables (mismo prefijo que el ETL real)
T_ETL_PREFIX = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Filtro de tickets para las queries
_ticket_filter = f"bet_ticket_id IN ({','.join(str(t) for t in TRACE_TICKET_IDS)})"
_ticket_filter_lhf = f"TicketId IN ({','.join(str(t) for t in TRACE_TICKET_IDS)})"

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | FI={FI} | FF={FF}")
print(f"Trace tickets: {TRACE_TICKET_IDS}")
print(f"T_ORIG={T_ORIG}")
print(f"T_TRANSACTIONS={TABLE_TRANSACTIONS}")
print(f"T_LEG_TICKETS={TABLE_LEG_TICKETS}")
print(f"T_DEST={T_DEST}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ LHF crudo — todas las filas del ticket (antes de dedup)

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {_LHF_TMP} AS
    SELECT *
    FROM {T_ORIG}
    WHERE Sistema = '{SISTEMA}'
      AND {_ticket_filter_lhf}
""").display()

spark.sql(f"""
    SELECT Sistema, TipoApuesta, TicketId, TicketCreationdate,
           EndDate, ResultsId, ResultsNr, BetLegtypesId,
           SettlementOdd, SettlementStatus, NumberOfLegCombinations,
           ImporteApostadoAbierto, ImporteApostadoGanador,
           ImporteApostadoPerdedor, ImporteApostadoCancelado,
           ImportePremios, ImporteImpuestosFederales, ImporteImpuestosLocales
    FROM {_LHF_TMP}
    ORDER BY ResultsId, EndDate, SettlementStatus
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ bgt_sports_bet_transactions — importes originales por transacción

# COMMAND ----------

spark.sql(f"""
    SELECT transactions_id, src_system_id, bet_ticket_id,
           transactions_local_creation_date,
           product_cd, subproduct_cd,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, bonus_amount, cancelled_amount,
           tax1_amount, tax2_amount
    FROM {TABLE_TRANSACTIONS}
    WHERE src_system_id = {SISTEMA}
      AND {_ticket_filter}
    ORDER BY transactions_local_creation_date, transactions_id
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ bgt_sports_bet_leg_tickets — patas del ticket

# COMMAND ----------

spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results,
           cod_bet_leg_types, initial_multiplier, settlement_multiplier,
           cod_status, cod_event, cod_sport, cod_league, cod_game, cod_country,
           cod_product, cod_subproduct,
           is_bank, is_payback, is_live,
           bet_ticket_x, bet_ticket_y, qty_single_bet,
           bet_ticket_creation_date, bet_ticket_local_creation_date
    FROM {TABLE_LEG_TICKETS}
    WHERE src_system_id = {SISTEMA}
      AND {_ticket_filter}
    ORDER BY results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Vista 1: transacciones_agregadas — GROUP BY ticket + hora
# MAGIC
# MAGIC Replica exactamente el `CREATE TABLE aux_..._transacciones_agregadas` del ETL
# MAGIC pero filtrado por los tickets en `TRACE_TICKET_IDS`.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {T_ETL_PREFIX}_transacciones_agregadas AS
    SELECT
        bet_ticket_id,
        src_system_id,
        DATE_TRUNC('hour', transactions_local_creation_date) AS transactions_local_creation_date,
        SUM(open_stakes)                          AS open_stakes,
        SUM(won_stakes)                           AS won_stakes,
        SUM(lost_stakes)                          AS lost_stakes,
        SUM(cancelled_stakes)                     AS cancelled_stakes,
        SUM(won_amount)      * -1                 AS won_amount,
        SUM(bonus_amount)    * -1                 AS bonus_amount,
        SUM(cancelled_amount)                     AS cancelled_amount,
        SUM(tax1_amount)                          AS tax1_amount,
        SUM(tax2_amount)                          AS tax2_amount,
        MAX(transactions_local_creation_date)     AS max_transaction_date
    FROM {TABLE_TRANSACTIONS}
    WHERE src_system_id = {SISTEMA}
      AND {_ticket_filter}
    GROUP BY bet_ticket_id, src_system_id,
             DATE_TRUNC('hour', transactions_local_creation_date)
""")

spark.sql(f"""
    SELECT bet_ticket_id, src_system_id,
           transactions_local_creation_date,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, bonus_amount, cancelled_amount,
           tax1_amount, tax2_amount,
           max_transaction_date
    FROM {T_ETL_PREFIX}_transacciones_agregadas
    ORDER BY transactions_local_creation_date
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5️⃣ leg_ticket_stats — window functions ANTES del join
# MAGIC
# MAGIC Calcula `number_of_leg_combinations`, `bet_ticket_type_id`,
# MAGIC `total_initial_multiplier`, `total_settlement_multiplier` directamente
# MAGIC sobre `bgt_sports_bet_leg_tickets`, sin el join con transacciones.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {T_ETL_PREFIX}_leg_ticket_stats AS
    SELECT
        tc.src_system_id,
        tc.bet_ticket_id,
        tc.bet_ticket_creation_date,
        tc.bet_ticket_local_creation_date,
        tc.bet_ticket_local_business_creation_date,
        tc.results_id,
        tc.cod_results,
        tc.cod_bet_leg_types,
        tc.initial_multiplier,
        tc.settlement_multiplier,
        tc.cod_status,
        tc.cod_event,
        tc.cod_sport,
        tc.cod_league,
        tc.cod_game,
        tc.cod_country,
        tc.cod_product,
        tc.cod_subproduct,
        tc.is_bank,
        tc.is_payback,
        tc.is_live,
        tc.bet_ticket_x,
        tc.bet_ticket_y,
        tc.qty_single_bet,

        COUNT(*) OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS number_of_leg_combinations,

        CASE WHEN tc.bet_ticket_x = 1 AND tc.is_bank = 0 THEN 1
             WHEN COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0)
               AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN
                 CASE WHEN COALESCE(tc.qty_single_bet, 0) > 1 THEN 2
                      ELSE 3 END
             WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0)
               AND COALESCE(tc.bet_ticket_x, 0) >= 0 THEN 4
             ELSE 0
        END                                                             AS bet_ticket_type_id,

        SUM(tc.initial_multiplier)     OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_initial_multiplier,
        SUM(tc.settlement_multiplier)  OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_settlement_multiplier

    FROM {TABLE_LEG_TICKETS} tc
    WHERE tc.src_system_id = {SISTEMA}
      AND {_ticket_filter}
""")

spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
           initial_multiplier, settlement_multiplier,
           is_bank, bet_ticket_x, bet_ticket_y, qty_single_bet,
           number_of_leg_combinations, bet_ticket_type_id,
           total_initial_multiplier, total_settlement_multiplier
    FROM {T_ETL_PREFIX}_leg_ticket_stats
    ORDER BY results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6️⃣ Vista 2: joined — transacciones_agregadas × leg_ticket_stats
# MAGIC
# MAGIC Inner join por `bet_ticket_id` + `src_system_id`.
# MAGIC Cada pata se replica por cada hora de transacción.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {T_ETL_PREFIX}_joined AS
    SELECT
        tc.src_system_id,
        tc.bet_ticket_id,
        tc.bet_ticket_creation_date,
        tc.bet_ticket_local_creation_date,
        tc.bet_ticket_local_business_creation_date,
        tc.results_id,
        tc.cod_results,
        tc.cod_bet_leg_types,
        tc.initial_multiplier,
        tc.settlement_multiplier,
        tc.cod_status,
        tc.cod_event,
        tc.cod_sport,
        tc.cod_league,
        tc.cod_game,
        tc.cod_country,
        tc.cod_product,
        tc.cod_subproduct,
        tc.is_bank,
        tc.is_payback,
        tc.is_live,
        tc.bet_ticket_x,
        tc.bet_ticket_y,
        tc.qty_single_bet,
        tc.number_of_leg_combinations,
        tc.bet_ticket_type_id,
        tc.total_initial_multiplier,
        tc.total_settlement_multiplier,
        tps.transactions_local_creation_date,
        tps.open_stakes,
        tps.won_stakes,
        tps.lost_stakes,
        tps.cancelled_stakes,
        tps.won_amount,
        tps.bonus_amount,
        tps.cancelled_amount,
        tps.tax1_amount,
        tps.tax2_amount,
        tps.max_transaction_date
    FROM {T_ETL_PREFIX}_transacciones_agregadas tps
    INNER JOIN {T_ETL_PREFIX}_leg_ticket_stats tc
        ON tps.bet_ticket_id = tc.bet_ticket_id
       AND tps.src_system_id = tc.src_system_id
""")

spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
           bet_ticket_type_id, number_of_leg_combinations,
           total_initial_multiplier, total_settlement_multiplier,
           initial_multiplier, settlement_multiplier,
           transactions_local_creation_date,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, bonus_amount, cancelled_amount,
           tax1_amount, tax2_amount
    FROM {T_ETL_PREFIX}_joined
    ORDER BY transactions_local_creation_date, results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7️⃣ Vista 2: distributed — cálculo equitativo vs proporcional
# MAGIC
# MAGIC Muestra los valores `_eq` (importe / COUNT) y `_prop` (importe * multiplicador / SUM(multiplicador))
# MAGIC para cada fila. El paso final elegirá uno u otro según `bet_ticket_type_id`.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {T_ETL_PREFIX}_distributed AS
    SELECT
        *,
        -- Reparto equitativo: importe / COUNT(*)
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(open_stakes      / number_of_leg_combinations, 6)
             ELSE 0.0 END AS open_stakes_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(lost_stakes      / number_of_leg_combinations, 6)
             ELSE 0.0 END AS lost_stakes_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(cancelled_stakes / number_of_leg_combinations, 6)
             ELSE 0.0 END AS cancelled_stakes_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(won_stakes       / number_of_leg_combinations, 6)
             ELSE 0.0 END AS won_stakes_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(won_amount       / number_of_leg_combinations, 6)
             ELSE 0.0 END AS won_amount_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(bonus_amount     / number_of_leg_combinations, 6)
             ELSE 0.0 END AS bonus_amount_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(cancelled_amount / number_of_leg_combinations, 6)
             ELSE 0.0 END AS cancelled_amount_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(tax1_amount      / number_of_leg_combinations, 6)
             ELSE 0.0 END AS tax1_amount_eq,
        CASE WHEN number_of_leg_combinations > 0
             THEN ROUND(tax2_amount      / number_of_leg_combinations, 6)
             ELSE 0.0 END AS tax2_amount_eq,

        -- Reparto proporcional al initial_multiplier (stakes, amounts no-ganador, taxes)
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(open_stakes      * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS open_stakes_prop,
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(lost_stakes      * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS lost_stakes_prop,
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(cancelled_stakes * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS cancelled_stakes_prop,
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(bonus_amount     * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS bonus_amount_prop,
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(cancelled_amount * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS cancelled_amount_prop,
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(tax1_amount      * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS tax1_amount_prop,
        CASE WHEN total_initial_multiplier > 0
             THEN ROUND(tax2_amount      * (initial_multiplier / total_initial_multiplier), 6)
             ELSE 0.0 END AS tax2_amount_prop,

        -- Reparto proporcional al settlement_multiplier (won_stakes, won_amount)
        CASE WHEN total_settlement_multiplier > 0
             THEN ROUND(won_stakes * (settlement_multiplier / total_settlement_multiplier), 6)
             ELSE 0.0 END AS won_stakes_prop,
        CASE WHEN total_settlement_multiplier > 0
             THEN ROUND(won_amount * (settlement_multiplier / total_settlement_multiplier), 6)
             ELSE 0.0 END AS won_amount_prop
    FROM {T_ETL_PREFIX}_joined
""")

spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
           bet_ticket_type_id, number_of_leg_combinations,
           transactions_local_creation_date,
           open_stakes,
           open_stakes_eq, open_stakes_prop,
           won_stakes,
           won_stakes_eq, won_stakes_prop,
           lost_stakes,
           lost_stakes_eq, lost_stakes_prop,
           won_amount,
           won_amount_eq, won_amount_prop,
           bonus_amount,
           bonus_amount_eq, bonus_amount_prop
    FROM {T_ETL_PREFIX}_distributed
    ORDER BY transactions_local_creation_date, results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8️⃣ Vista 2: SELECT final — elección eq/prop por tipo de ticket
# MAGIC
# MAGIC Tipos 1,3 → equitativo. Tipos 2,4 → proporcional.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {T_ETL_PREFIX}_transacciones_pata_result AS
    SELECT
        src_system_id,
        bet_ticket_id,
        bet_ticket_creation_date,
        bet_ticket_local_creation_date,
        bet_ticket_local_business_creation_date,
        results_id,
        cod_results,
        cod_bet_leg_types,
        initial_multiplier,
        settlement_multiplier                                        AS settlement_odd,
        cod_status                                                   AS settlement_status,
        cod_event,
        cod_sport,
        cod_league,
        cod_game,
        cod_country,
        cod_product,
        cod_subproduct,
        is_bank,
        is_payback,
        is_live,
        bet_ticket_x,
        bet_ticket_y,
        qty_single_bet,
        transactions_local_creation_date,
        bet_ticket_type_id,
        number_of_leg_combinations,
        '{FI}'                                                       AS start_date,
        '{FF}'                                                       AS end_date,

        CASE WHEN bet_ticket_type_id IN (1, 3) THEN open_stakes_eq      ELSE open_stakes_prop      END AS open_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN lost_stakes_eq      ELSE lost_stakes_prop      END AS lost_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN cancelled_stakes_eq ELSE cancelled_stakes_prop END AS cancelled_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN won_stakes_eq       ELSE won_stakes_prop       END AS won_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN won_amount_eq       ELSE won_amount_prop       END AS won_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN bonus_amount_eq     ELSE bonus_amount_prop     END AS bonus_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN cancelled_amount_eq ELSE cancelled_amount_prop END AS cancelled_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN tax1_amount_eq      ELSE tax1_amount_prop      END AS tax1_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN tax2_amount_eq      ELSE tax2_amount_prop      END AS tax2_amount,

        max_transaction_date
    FROM {T_ETL_PREFIX}_distributed
""")

spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
           bet_ticket_type_id, number_of_leg_combinations,
           transactions_local_creation_date,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, bonus_amount, cancelled_amount,
           tax1_amount, tax2_amount,
           settlement_status
    FROM {T_ETL_PREFIX}_transacciones_pata_result
    ORDER BY transactions_local_creation_date, results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9️⃣ Vista 3: tickets_descuadres — tickets con transacciones pero sin patas

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {T_ETL_PREFIX}_tickets_descuadres AS
    SELECT
        tps.bet_ticket_id   AS ticket_without_leg,
        tps.src_system_id,
        tps.transactions_local_creation_date,
        tps.max_transaction_date
    FROM {T_ETL_PREFIX}_transacciones_agregadas tps
    LEFT JOIN {TABLE_LEG_TICKETS} tc
        ON tps.bet_ticket_id = tc.bet_ticket_id
       AND tps.src_system_id = tc.src_system_id
    WHERE tc.bet_ticket_id IS NULL
""")

spark.sql(f"""
    SELECT ticket_without_leg, src_system_id,
           transactions_local_creation_date, max_transaction_date
    FROM {T_ETL_PREFIX}_tickets_descuadres
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔟 Destino final — leg_transactions

# COMMAND ----------

spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
           bet_ticket_type_id, number_of_leg_combinations,
           transactions_local_creation_date,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, bonus_amount, cancelled_amount,
           tax1_amount, tax2_amount,
           settlement_status, bet_ticket_creation_date
    FROM {T_DEST}
    WHERE src_system_id = {SISTEMA}
      AND {_ticket_filter}
    ORDER BY transactions_local_creation_date, results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣1️⃣ Master trace — LHF vs destino side-by-side

# COMMAND ----------

spark.sql(f"""
    WITH lhf AS (
        SELECT
            TicketId, ResultsId, ResultsNr, BetLegtypesId,
            EndDate, SettlementStatus,
            CAST(ImporteApostadoAbierto     AS DECIMAL(38,6)) AS lhf_open_stakes,
            CAST(ImporteApostadoGanador     AS DECIMAL(38,6)) AS lhf_won_stakes,
            CAST(ImporteApostadoPerdedor    AS DECIMAL(38,6)) AS lhf_lost_stakes,
            CAST(ImporteApostadoCancelado   AS DECIMAL(38,6)) AS lhf_cancelled_stakes,
            CAST(ImportePremios             AS DECIMAL(38,6)) AS lhf_won_amount,
            CAST(ImporteImpuestosFederales  AS DECIMAL(38,6)) AS lhf_tax1_amount,
            CAST(ImporteImpuestosLocales    AS DECIMAL(38,6)) AS lhf_tax2_amount
        FROM {_LHF_TMP}
        WHERE Sistema = '{SISTEMA}'
    ),
    dest AS (
        SELECT
            bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
            transactions_local_creation_date, settlement_status,
            CAST(open_stakes      AS DECIMAL(38,6)) AS dest_open_stakes,
            CAST(won_stakes       AS DECIMAL(38,6)) AS dest_won_stakes,
            CAST(lost_stakes      AS DECIMAL(38,6)) AS dest_lost_stakes,
            CAST(cancelled_stakes AS DECIMAL(38,6)) AS dest_cancelled_stakes,
            CAST(won_amount       AS DECIMAL(38,6)) AS dest_won_amount,
            CAST(tax1_amount      AS DECIMAL(38,6)) AS dest_tax1_amount,
            CAST(tax2_amount      AS DECIMAL(38,6)) AS dest_tax2_amount
        FROM {T_DEST}
        WHERE src_system_id = {SISTEMA}
          AND {_ticket_filter}
    )
    SELECT
        COALESCE(l.TicketId, d.bet_ticket_id)     AS bet_ticket_id,
        COALESCE(l.ResultsId, d.results_id)       AS results_id,
        COALESCE(l.ResultsNr, d.cod_results)      AS cod_results,
        COALESCE(l.BetLegtypesId, d.cod_bet_leg_types) AS cod_bet_leg_types,
        COALESCE(l.EndDate, d.transactions_local_creation_date) AS transaction_date,
        l.SettlementStatus AS lhf_status,
        d.settlement_status AS dest_status,
        l.lhf_open_stakes,      d.dest_open_stakes,
        ROUND(COALESCE(l.lhf_open_stakes, 0) - COALESCE(d.dest_open_stakes, 0), 6)      AS diff_open_stakes,
        l.lhf_won_stakes,       d.dest_won_stakes,
        ROUND(COALESCE(l.lhf_won_stakes, 0) - COALESCE(d.dest_won_stakes, 0), 6)        AS diff_won_stakes,
        l.lhf_lost_stakes,      d.dest_lost_stakes,
        ROUND(COALESCE(l.lhf_lost_stakes, 0) - COALESCE(d.dest_lost_stakes, 0), 6)      AS diff_lost_stakes,
        l.lhf_cancelled_stakes, d.dest_cancelled_stakes,
        ROUND(COALESCE(l.lhf_cancelled_stakes, 0) - COALESCE(d.dest_cancelled_stakes, 0), 6) AS diff_cancelled_stakes,
        l.lhf_won_amount,       d.dest_won_amount,
        ROUND(COALESCE(l.lhf_won_amount, 0) - COALESCE(d.dest_won_amount, 0), 6)        AS diff_won_amount,
        l.lhf_tax1_amount,      d.dest_tax1_amount,
        ROUND(COALESCE(l.lhf_tax1_amount, 0) - COALESCE(d.dest_tax1_amount, 0), 6)      AS diff_tax1_amount,
        l.lhf_tax2_amount,      d.dest_tax2_amount,
        ROUND(COALESCE(l.lhf_tax2_amount, 0) - COALESCE(d.dest_tax2_amount, 0), 6)      AS diff_tax2_amount
    FROM lhf l
    FULL OUTER JOIN dest d
        ON l.TicketId = d.bet_ticket_id
       AND l.ResultsId = d.results_id
       AND l.ResultsNr = d.cod_results
       AND l.BetLegtypesId = d.cod_bet_leg_types
       AND l.EndDate = d.transactions_local_creation_date
    ORDER BY transaction_date, results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Cleanup tablas temporales trace

# COMMAND ----------

for t in [
    f"{T_ETL_PREFIX}_transacciones_agregadas",
    f"{T_ETL_PREFIX}_leg_ticket_stats",
    f"{T_ETL_PREFIX}_joined",
    f"{T_ETL_PREFIX}_distributed",
    f"{T_ETL_PREFIX}_transacciones_pata_result",
    f"{T_ETL_PREFIX}_tickets_descuadres",
    _LHF_TMP,
]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
print("✅ Tablas temporales de trace eliminadas")
