# Databricks notebook source
# MAGIC %md
# MAGIC # Debug manual — Origen de campos numéricos (Playtech Sport Bet Tickets MX)
# MAGIC
# MAGIC Notebook de **solo lectura**: no modifica ni recrea ninguna tabla `aux_*`.
# MAGIC Requiere que el notebook principal `playtech_sport_bet_tickets_mx` se haya ejecutado
# MAGIC al menos una vez (para que existan las tablas `etl.aux_playtech_sport_bet_tickets_mx_*`).
# MAGIC
# MAGIC Introduce uno o varios `bet_ticket_id` en el widget `BET_IDS` y ejecuta todas las celdas
# MAGIC para ver, paso a paso, cómo se calculan sus campos numéricos (multiplicadores e importes)
# MAGIC desde el dato crudo hasta el registro final.

# COMMAND ----------



# COMMAND ----------

dbutils.widgets.text("BET_IDS", "")  # Ej: 12345678,87654321

# COMMAND ----------

BET_IDS_str = dbutils.widgets.get("BET_IDS").strip()
if not BET_IDS_str:
    raise ValueError("Introduce al menos un bet_ticket_id en el widget BET_IDS (separados por coma)")

BET_IDS = [x.strip() for x in BET_IDS_str.split(",") if x.strip()]
BET_IDS_SQL = ", ".join(BET_IDS)
print(f"Depurando bet_ticket_id: {BET_IDS_SQL}")

# COMMAND ----------

# %run ../../../constants

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

# COMMAND ----------

# Mismas rutas/nombres que en el notebook principal
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"
TABLE_BET_TYPE_CODES = f"{CATALOG_PREFIX}silver_playtech.genbet.bet_type_codes"
TABLE_SPORTS_MAPPING = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sports_mapping_mx"

# DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_CATALOG = f"pr_silver_staging"
DST_TABLE = "playtech_sport_bet_tickets_mx"
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Tabla origen LHF (SQL Server migrado), para comparar valor final si está disponible
T_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Datos RAW origen — `placed_bets` (todas las patas del ticket)
# MAGIC Campos clave para `initial_multiplier`: `dec_prc`, `stake_per_line`, `num_lines`, `ev_id`, `sport_code`, `bet_type` (→ `numproncomb`)

# COMMAND ----------

df_raw_pb = spark.sql(f"""
    SELECT 
        pb.bet_id, pb.leg_no, pb.part_no, pb.betslip_id, pb.cust_id,
        pb.bet_type, btc.numproncomb,
        pb.dec_prc, pb.stake_per_line, pb.num_lines, pb.ev_id, pb.sport_code,
        pb.stake, pb.bonus_stake_used, pb.bonus_bal_stake,
        pb.bet_status, pb.is_inplay,
        pb.cr_date, pb.modification_bets_date
    FROM {TABLE_PLACED_BETS} pb
    LEFT JOIN {TABLE_BET_TYPE_CODES} btc ON pb.bet_type = btc.code
    WHERE pb.bet_id IN ({BET_IDS_SQL})
    ORDER BY pb.bet_id, pb.leg_no, pb.part_no
""")
display(df_raw_pb)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Datos RAW origen — `settled_bets` (todas las liquidaciones del ticket)
# MAGIC Campos clave para `won_amount`/`real_won_amount`: `cash_ret`, `cash_rfd`, `cash_out_win`, `cash_out_stake`, `num_lines_win/lose/void`

# COMMAND ----------

df_raw_sb = spark.sql(f"""
    SELECT 
        sb.bet_id, sb.leg_no, sb.part_no, sb.cust_id, sb.settled_at,
        sb.cash_ret, sb.cash_rfd, sb.cash_out_win, sb.cash_out_stake,
        sb.num_lines_win, sb.num_lines_lose, sb.num_lines_void,
        sb.bonus_bal_refund, sb.token_rfd, sb.bb_ret
    FROM {TABLE_SETTLED_BETS} sb
    WHERE sb.bet_id IN ({BET_IDS_SQL})
    ORDER BY sb.bet_id, sb.settled_at DESC
""")
display(df_raw_sb)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Vista 1 — `01_ticket_headers` (cabecera del ticket ya filtrada)

# COMMAND ----------

df_v1 = spark.sql(f"""
    SELECT * FROM {TMP}_01_ticket_headers
    WHERE bet_ticket_id IN ({BET_IDS_SQL})
""")
display(df_v1)

if df_v1.count() == 0:
    print("⚠️ El ticket NO está presente en Vista 1. Revisar filtros de ventana incremental "
          "(cr_date / modification_bets_date / settled_at) o bet_status / stake-bonus_bal_stake.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Vista 3 — `03_statistics` (ingredientes de `initial_multiplier`, `sport_id`, `id_sport`)

# COMMAND ----------

df_v3 = spark.sql(f"""
    SELECT * FROM {TMP}_03_statistics
    WHERE bet_ticket_id IN ({BET_IDS_SQL})
""")
display(df_v3)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4b. Recalculo manual de `initial_multiplier` a partir del RAW (para contrastar)

# COMMAND ----------

df_v3_manual = spark.sql(f"""
    WITH bet_aggregations AS (
        SELECT 
            aux.bet_id, aux.stake_per_line, aux.dec_prc, aux.ev_id, aux.num_lines, aux.sport_code,
            btc.numproncomb
        FROM {TABLE_PLACED_BETS} aux
        LEFT JOIN {TABLE_BET_TYPE_CODES} btc ON aux.bet_type = btc.code
        WHERE aux.bet_id IN ({BET_IDS_SQL})
    )
    SELECT
        bet_id,
        MIN(numproncomb) AS min_numproncomb,
        COUNT(*) AS num_legs,
        COUNT(DISTINCT ev_id) AS num_events,
        MIN(num_lines) AS min_num_lines,
        SUM(dec_prc) AS sum_dec_prc,
        AVG(dec_prc) AS avg_dec_prc,
        EXP(SUM(LOG(GREATEST(ABS(NULLIF(dec_prc, 0.0)), 0.000001)))) AS exp_sum_log_dec_prc,
        CASE 
            WHEN MIN(numproncomb) = 1 AND COUNT(*) = 1 THEN SUM(dec_prc)
            WHEN MIN(numproncomb) = COUNT(DISTINCT ev_id) AND MIN(numproncomb) > 1 AND MIN(num_lines) < 2 
                THEN EXP(SUM(LOG(GREATEST(ABS(NULLIF(dec_prc, 0.0)), 0.000001))))
            ELSE AVG(dec_prc)
        END AS initial_multiplier_recalculado
    FROM bet_aggregations
    GROUP BY bet_id
""")
display(df_v3_manual)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Vista 4 — `04_resolutions` (ingredientes de `won_amount`, `real_won_amount`, `settlement_multiplier`)

# COMMAND ----------

df_v4 = spark.sql(f"""
    SELECT * FROM {TMP}_04_resolutions
    WHERE bet_ticket_id IN ({BET_IDS_SQL})
""")
display(df_v4)

if df_v4.count() == 0:
    print("⚠️ El ticket NO tiene resolución en Vista 4 (puede ser normal si sigue abierto).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Vista 5 — `05_timezone` (multiplicadores e importes ya calculados/casteados)

# COMMAND ----------

df_v5 = spark.sql(f"""
    SELECT 
        bet_ticket_id, cust_bet_id,
        initial_multiplier, settlement_multiplier,
        cod_bonus_type, bonus_type,
        total_bet_ticket_stake, bet_ticket_stake,
        bonus_balance_used_amount, bonus_used_amount,
        won_amount, real_won_amount, cancelled_amount,
        cashout_won_amount, bonus_balance_cancelled_amount,
        freebet_cancelled_amount, bonus_balance_awarded_amount,
        bet_ticket_status, sport_id, sport_number, id_sport
    FROM {TMP}_05_timezone
    WHERE bet_ticket_id IN ({BET_IDS_SQL})
""")
display(df_v5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Vista 6 — `06_final_enriched` (registro final, incluye join de nodos)

# COMMAND ----------

df_v6 = spark.sql(f"""
    SELECT * FROM {TMP}_06_final_enriched
    WHERE bet_ticket_id IN ({BET_IDS_SQL})
""")
display(df_v6)

if df_v6.count() == 0:
    print("⚠️ El ticket NO llega a Vista 6. Puede ser por: join de nodos (is_test/no encontrado) "
          "o por la exclusión bet_ticket_id = 5382205.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Valor final en destino (Delta) vs. origen LHF (si accesible)

# COMMAND ----------

try:
    df_dest = spark.sql(f"""
        SELECT bet_ticket_id, initial_multiplier, settlement_multiplier,
               total_bet_ticket_stake, bet_ticket_stake,
               won_amount, real_won_amount, cancelled_amount
        FROM {DST_CATALOG}.playtech.{DST_TABLE}
        WHERE bet_ticket_id IN ({BET_IDS_SQL})
    """)
    print("Destino (tabla final Delta):")
    display(df_dest)
except Exception as e:
    print(f"No se pudo leer la tabla destino final: {e}")

try:
    df_orig = spark.sql(f"""
        SELECT IdTicket, MultiplicadorInicial, MultiplicadorResolucion,
               ImporteTotalApostadoTicket, ImporteApostadoTicket,
               ImportePremio, ImporteRealPremio, ImporteCancelado
        FROM {T_ORIG}
        WHERE IdTicket IN ({BET_IDS_SQL})
    """)
    print("Origen (LHF SQL Server migrado):")
    display(df_orig)
except Exception as e:
    print(f"No se pudo leer la tabla origen LHF: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Resumen comparativo lado a lado (si ambas fuentes están disponibles)

# COMMAND ----------

try:
    df_compare = spark.sql(f"""
        SELECT 
            o.IdTicket,
            o.MultiplicadorInicial          AS orig_initial_multiplier,
            d.initial_multiplier            AS dest_initial_multiplier,
            o.MultiplicadorResolucion       AS orig_settlement_multiplier,
            d.settlement_multiplier         AS dest_settlement_multiplier,
            o.ImporteTotalApostadoTicket    AS orig_total_stake,
            d.total_bet_ticket_stake        AS dest_total_stake,
            o.ImporteApostadoTicket         AS orig_adjusted_stake,
            d.bet_ticket_stake              AS dest_adjusted_stake,
            o.ImportePremio                 AS orig_won_amount,
            d.won_amount                    AS dest_won_amount,
            o.ImporteRealPremio             AS orig_real_won_amount,
            d.real_won_amount               AS dest_real_won_amount,
            o.ImporteCancelado              AS orig_cancelled_amount,
            d.cancelled_amount              AS dest_cancelled_amount
        FROM {T_ORIG} o
        FULL OUTER JOIN {DST_CATALOG}.playtech.{DST_TABLE} d
            ON o.IdTicket = d.bet_ticket_id
        WHERE o.IdTicket IN ({BET_IDS_SQL}) OR d.bet_ticket_id IN ({BET_IDS_SQL})
    """)
    display(df_compare)
except Exception as e:
    print(f"No se pudo generar la comparativa lado a lado: {e}")
