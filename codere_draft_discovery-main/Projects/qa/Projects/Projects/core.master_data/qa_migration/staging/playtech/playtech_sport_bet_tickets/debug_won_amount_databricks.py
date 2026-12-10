# Databricks notebook source
# MAGIC %md
# MAGIC ### DEBUG campos numericos - Databricks
# MAGIC Query de debug para comparar los campos origen de placed_bets y settled_bets
# MAGIC que intervienen en el calculo de bet_ticket_stake, won_amount,
# MAGIC real_won_amount, cancelled_amount, initial_multiplier y
# MAGIC settlement_multiplier para comparar con SQL Server registro a registro.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Widgets de parametrizacion

# COMMAND ----------

dbutils.widgets.text("DATE_START", "2024-01-01 00:00:00", "Fecha inicio (UTC)")
dbutils.widgets.text("DATE_END", "2024-12-31 23:59:59", "Fecha fin (UTC)")
dbutils.widgets.text("BET_IDS", "", "Lista de bet_id separados por coma (vacio = todos)")
dbutils.widgets.text("CATALOG_PREFIX", "", "Prefijo del catalogo (ej: codere_)")

DATE_START = dbutils.widgets.get("DATE_START")
DATE_END = dbutils.widgets.get("DATE_END")
BET_IDS = dbutils.widgets.get("BET_IDS")
CATALOG_PREFIX = dbutils.widgets.get("CATALOG_PREFIX")

BET_IDS = BET_IDS.strip() if BET_IDS and BET_IDS.strip() != "" else None

print(f"DATE_START     = {DATE_START}")
print(f"DATE_END       = {DATE_END}")
print(f"BET_IDS        = {BET_IDS if BET_IDS else '(todos)'}")
print(f"CATALOG_PREFIX = {CATALOG_PREFIX}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas fuente y filtro de IDs

# COMMAND ----------

TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"
TABLE_BET_TYPE_CODES = f"{CATALOG_PREFIX}silver_playtech.genbet.bet_type_codes"

print(f"TABLE_PLACED_BETS    = {TABLE_PLACED_BETS}")
print(f"TABLE_SETTLED_BETS   = {TABLE_SETTLED_BETS}")
print(f"TABLE_BET_TYPE_CODES = {TABLE_BET_TYPE_CODES}")


def bet_ids_filter(alias):
    if not BET_IDS:
        return ""
    ids_list = [x.strip() for x in BET_IDS.split(",") if x.strip()]
    ids_formatted = ",".join([f"'{x}'" for x in ids_list])
    print(f"Filtro de IDs activo: {len(ids_list)} IDs (alias={alias})")
    return f"AND CAST({alias}.bet_id AS STRING) IN ({ids_formatted})"


# COMMAND ----------

# MAGIC %md
# MAGIC ## PARTE 1: Campos raw de placed_bets (cabecera del ticket)

# COMMAND ----------

display(spark.sql(f"""
SELECT 
    'PLACED_BETS' AS source_table,
    pb.bet_id,
    pb.cust_id,
    pb.betslip_id,
    pb.leg_no,
    pb.part_no,
    pb.bet_status,
    pb.cr_date,
    pb.modification_bets_date,
    pb.stake,
    pb.bonus_bal_stake,
    pb.bonus_stake_used,
    pb.stake_per_line,
    pb.num_lines,
    pb.bet_type,
    pb.is_inplay,
    pb.sq_execution_id,
    -- Filtro del ETL
    CASE WHEN pb.leg_no = 0 AND pb.part_no = 0 THEN 1 ELSE 0 END AS is_header,
    CASE WHEN pb.bet_status <> 'X' THEN 1 ELSE 0 END AS not_cancelled,
    CASE WHEN (pb.stake - pb.bonus_bal_stake) <> 0.0 THEN 1 ELSE 0 END AS has_real_stake,
    -- Flag incremental
    CASE WHEN pb.cr_date >= CAST('{DATE_START}' AS TIMESTAMP) 
              OR pb.modification_bets_date >= CAST('{DATE_START}' AS TIMESTAMP) 
         THEN 1 ELSE 0 END AS passes_incremental_filter
FROM {TABLE_PLACED_BETS} pb
WHERE pb.leg_no = 0
  AND pb.part_no = 0
  AND pb.bet_status <> 'X'
  AND (pb.stake - pb.bonus_bal_stake) <> 0.0
  AND (pb.cr_date >= CAST('{DATE_START}' AS TIMESTAMP) 
       OR pb.modification_bets_date >= CAST('{DATE_START}' AS TIMESTAMP))
  {bet_ids_filter("pb")}
ORDER BY pb.bet_id ASC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## PARTE 2: Campos raw de settled_bets (liquidacion)

# COMMAND ----------

display(spark.sql(f"""
SELECT 
    'SETTLED_BETS' AS source_table,
    sb.bet_id,
    sb.cust_id,
    sb.leg_no,
    sb.part_no,
    sb.settled_at,
    sb.num_lines_win,
    sb.num_lines_lose,
    sb.num_lines_void,
    sb.cash_ret,
    sb.cash_rfd,
    sb.cash_out_stake,
    sb.cash_out_win,
    sb.token_rfd,
    sb.bonus_bal_refund,
    sb.bb_ret,
    -- Max settled_at por ticket (misma logica que el ETL)
    MAX(sb.settled_at) OVER (
        PARTITION BY sb.bet_id, sb.leg_no, sb.part_no, sb.cust_id
    ) AS max_settled_at,
    CASE WHEN sb.settled_at = MAX(sb.settled_at) OVER (
        PARTITION BY sb.bet_id, sb.leg_no, sb.part_no, sb.cust_id
    ) THEN 1 ELSE 0 END AS is_max_settlement
FROM {TABLE_SETTLED_BETS} sb
WHERE sb.leg_no = 0
  AND sb.part_no = 0
  {bet_ids_filter("sb")}
ORDER BY sb.bet_id ASC, sb.settled_at ASC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## PARTE 3: JOIN placed_bets + settled_bets con calculo paso a paso
# MAGIC Esta es la query principal de debug: muestra cada campo intermedio
# MAGIC del CASE que calcula won_amount y real_won_amount.

# COMMAND ----------

display(spark.sql(f"""
WITH latest_settlements AS (
    SELECT 
        bet_id, leg_no, part_no, cust_id,
        MAX(settled_at) AS max_settled_at
    FROM {TABLE_SETTLED_BETS}
    WHERE leg_no = 0 AND part_no = 0
    GROUP BY bet_id, leg_no, part_no, cust_id
)
SELECT 
    'JOIN_DEBUG' AS source_table,
    
    -- Identificadores
    pb.bet_id AS IdTicket,
    pb.cust_id AS CustBetId,
    pb.betslip_id AS BetSlipId,
    pb.leg_no,
    pb.part_no,
    
    -- Campos origen de placed_bets
    pb.stake,
    pb.bonus_bal_stake,
    pb.bonus_stake_used,
    pb.stake_per_line,
    pb.bet_status,
    pb.cr_date,
    pb.modification_bets_date,
    
    -- Campos origen de settled_bets
    sb.settled_at,
    sb.num_lines_win,
    sb.num_lines_lose,
    sb.num_lines_void,
    sb.cash_ret,
    sb.cash_rfd,
    sb.cash_out_stake,
    sb.cash_out_win,
    sb.token_rfd,
    sb.bonus_bal_refund,
    sb.bb_ret,
    
    -- ===== PASOS INTERMEDIOS del calculo de won_amount =====
    CASE WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN 'YES' ELSE 'NO' END AS step1_has_win_or_cashout,
    CASE WHEN pb.bonus_stake_used != 0 THEN 'YES' ELSE 'NO' END AS step2_is_freebet,
    CASE WHEN sb.cash_out_stake != 0 THEN 'YES' ELSE 'NO' END AS step3_is_cashout,
    (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) AS step4_base_amount,
    pb.bonus_stake_used AS step5_bonus_stake_used,
    
    -- ===== WON_AMOUNT (resultado final) =====
    CASE 
        WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN
            CASE WHEN pb.bonus_stake_used != 0 THEN
                IF(sb.cash_out_stake != 0,
                    sb.cash_ret - sb.cash_rfd + sb.cash_out_win,
                    sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used)
            ELSE sb.cash_ret - sb.cash_rfd + sb.cash_out_win END
    ELSE NULL END AS won_amount,
    
    -- ===== PASOS INTERMEDIOS de real_won_amount =====
    CASE WHEN sb.num_lines_win > 0 
        THEN (sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake
        ELSE NULL END AS step6_won_stake_minus_bonus,
    CASE WHEN sb.cash_out_stake > 0 
        THEN sb.cash_out_stake 
        ELSE 0.0 END AS step7_cashout_stake_or_zero,
    
    -- ===== REAL_WON_AMOUNT (resultado final) =====
    CASE 
        WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN
            CASE WHEN pb.bonus_stake_used != 0 THEN
                sb.cash_ret - sb.cash_rfd + sb.cash_out_win
            ELSE
                IF(sb.cash_out_stake != 0,
                    sb.cash_ret - sb.cash_rfd + sb.cash_out_win,
                    sb.cash_ret - sb.cash_rfd + sb.cash_out_win - 
                    CASE WHEN sb.num_lines_win > 0 
                        THEN (sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake
                        WHEN sb.cash_out_stake > 0 
                        THEN sb.cash_out_stake 
                        ELSE 0.0 END)
            END
    ELSE NULL END AS real_won_amount,
    
    -- ===== Otros campos calculados =====
    CASE WHEN COALESCE(sb.cash_out_stake, 0.0) + COALESCE(sb.cash_out_win, 0.0) > 0 THEN 1 ELSE 0 END AS is_payback,
    
    CASE WHEN sb.num_lines_lose > 0 
        THEN COALESCE(sb.num_lines_lose, 0.0) * COALESCE(pb.stake_per_line, 0) 
        ELSE NULL END AS LostStakes,
    
    CASE WHEN sb.num_lines_win > 0 
        THEN COALESCE(sb.num_lines_win, 0.0) * COALESCE(pb.stake_per_line, 0)
        WHEN sb.cash_out_stake > 0 
        THEN COALESCE(sb.cash_out_stake, 0.0)
        ELSE NULL END AS WonStakes,
    
    CASE WHEN sb.num_lines_void > 0 
        THEN COALESCE(sb.num_lines_void, 0.0) * COALESCE(pb.stake_per_line, 0.0) 
        ELSE NULL END AS CancelledStakes,
    
    COALESCE(sb.cash_rfd, 0.0) + COALESCE(sb.token_rfd, 0.0) AS cancelled_amount,
    COALESCE(sb.bonus_bal_refund, 0.0) AS bonus_balance_cancelled_amount,
    COALESCE(sb.token_rfd, 0.0) AS freebet_cancelled_amount,
    COALESCE(sb.cash_out_win, 0.0) AS cashout_won_amount,
    COALESCE(sb.bb_ret, 0.0) AS bonus_balance_awarded_amount,

    -- ===== BET_TICKET_STAKE (con ajuste por tipo de bono) =====
    IF(pb.bonus_stake_used != 0, 1, IF(pb.bonus_bal_stake != 0, 2, 0)) AS cod_tipo_bono,
    pb.stake AS total_bet_ticket_stake,
    CASE WHEN pb.bonus_stake_used != 0 THEN pb.stake
         WHEN pb.bonus_bal_stake != 0 THEN pb.stake - pb.bonus_bal_stake
         ELSE pb.stake END AS bet_ticket_stake,

    -- ===== SETTLEMENT_MULTIPLIER =====
    CASE 
        WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN
            CASE WHEN pb.bonus_stake_used != 0 THEN
                IF(sb.cash_out_stake != 0,
                    sb.cash_ret - sb.cash_rfd + sb.cash_out_win,
                    sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used)
            ELSE sb.cash_ret - sb.cash_rfd + sb.cash_out_win END
    ELSE NULL END AS won_amount_for_multiplier,
    COALESCE(
        ABS(CASE 
            WHEN sb.num_lines_win > 0 OR sb.cash_out_stake != 0 THEN
                CASE WHEN pb.bonus_stake_used != 0 THEN
                    IF(sb.cash_out_stake != 0,
                        sb.cash_ret - sb.cash_rfd + sb.cash_out_win,
                        sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used)
                ELSE sb.cash_ret - sb.cash_rfd + sb.cash_out_win END
        ELSE NULL END)
        / NULLIF(pb.stake - pb.bonus_bal_stake, 0)
    , 0.0) AS settlement_multiplier

FROM {TABLE_PLACED_BETS} pb
INNER JOIN latest_settlements ls
    ON pb.bet_id = ls.bet_id
    AND pb.leg_no = ls.leg_no
    AND pb.part_no = ls.part_no
    AND pb.cust_id = ls.cust_id
INNER JOIN {TABLE_SETTLED_BETS} sb 
    ON sb.bet_id = ls.bet_id
    AND sb.leg_no = ls.leg_no
    AND sb.part_no = ls.part_no
    AND sb.cust_id = ls.cust_id
    AND sb.settled_at = ls.max_settled_at
WHERE pb.leg_no = 0
  AND pb.part_no = 0
  AND pb.bet_status <> 'X'
  AND (pb.stake - pb.bonus_bal_stake) <> 0.0
  AND sb.leg_no = 0
  AND sb.part_no = 0
  AND (pb.cr_date >= CAST('{DATE_START}' AS TIMESTAMP) 
       OR pb.modification_bets_date >= CAST('{DATE_START}' AS TIMESTAMP))
  {bet_ids_filter("pb")}
ORDER BY pb.bet_id ASC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## PARTE 4: initial_multiplier desde lineas de detalle de placed_bets
# MAGIC Requiere leg_no > 0 (lineas individuales del ticket) + bet_type_codes

# COMMAND ----------

_aux_filter = bet_ids_filter("aux")
display(spark.sql(f"""
SELECT 
    'INITIAL_MULTIPLIER' AS source_table,
    aux.bet_id AS IdTicket,
    -- Campos raw de las lineas
    aux.leg_no,
    aux.part_no,
    aux.stake_per_line,
    aux.dec_prc,
    aux.ev_id,
    aux.sport_code,
    aux.num_lines,
    aux.bet_type,
    btc.numproncomb AS NumPronComb,
    -- Agregados por ticket
    COUNT(DISTINCT aux.ev_id) AS NumEvents,
    COUNT(*) AS NumLegs,
    SUM(aux.stake_per_line * aux.dec_prc) AS PremioPotencial,
    -- Multiplicador inicial (misma logica que Vista 3)
    CAST(
        CASE WHEN MIN(btc.numproncomb) = 1 AND COUNT(*) = 1 THEN SUM(aux.dec_prc)
        WHEN MIN(btc.numproncomb) = COUNT(DISTINCT aux.ev_id) 
             AND MIN(btc.numproncomb) > 1 
             AND MIN(aux.num_lines) < 2 
        THEN COALESCE(EXP(SUM(LOG(ABS(NULLIF(aux.dec_prc, 0.0))))), 0.0)
        ELSE AVG(aux.dec_prc) END
    AS DECIMAL(38,6)) AS initial_multiplier,
    -- Pasos intermedios para debug
    MIN(btc.numproncomb) AS min_numproncomb,
    COUNT(*) AS count_lines,
    COUNT(DISTINCT aux.ev_id) AS count_distinct_evid,
    MIN(aux.num_lines) AS min_num_lines,
    CASE WHEN MIN(btc.numproncomb) = 1 AND COUNT(*) = 1 THEN 'SIMPLES_SUM'
         WHEN MIN(btc.numproncomb) = COUNT(DISTINCT aux.ev_id) 
              AND MIN(btc.numproncomb) > 1 
              AND MIN(aux.num_lines) < 2 THEN 'ACUMULADA_MULT'
         ELSE 'MEDIA' END AS multiplier_branch
FROM {TABLE_PLACED_BETS} aux
LEFT JOIN {TABLE_BET_TYPE_CODES} btc
    ON aux.bet_type = btc.code
WHERE {_aux_filter[4:] if _aux_filter else "1=1"}
GROUP BY aux.bet_id, aux.leg_no, aux.part_no, aux.stake_per_line, aux.dec_prc, aux.ev_id, aux.sport_code, aux.num_lines, aux.bet_type, btc.numproncomb
ORDER BY aux.bet_id ASC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## PARTE 5: Verificar duplicados en settled_bets
# MAGIC Comprueba si hay multiples registros con el mismo MAX(settled_at)
# MAGIC para un mismo ticket, lo que causaria duplicados en el JOIN.

# COMMAND ----------

display(spark.sql(f"""
WITH latest_settlements AS (
    SELECT 
        bet_id, leg_no, part_no, cust_id,
        MAX(settled_at) AS max_settled_at
    FROM {TABLE_SETTLED_BETS}
    WHERE leg_no = 0 AND part_no = 0
    GROUP BY bet_id, leg_no, part_no, cust_id
)
SELECT 
    'DUPLICATE_CHECK' AS source_table,
    sb.bet_id,
    sb.cust_id,
    sb.leg_no,
    sb.part_no,
    sb.settled_at,
    COUNT(*) AS num_rows_same_settlement
FROM latest_settlements ls
INNER JOIN {TABLE_SETTLED_BETS} sb 
    ON sb.bet_id = ls.bet_id
    AND sb.leg_no = ls.leg_no
    AND sb.part_no = ls.part_no
    AND sb.cust_id = ls.cust_id
    AND sb.settled_at = ls.max_settled_at
WHERE sb.leg_no = 0 AND sb.part_no = 0
  {bet_ids_filter("sb")}
GROUP BY sb.bet_id, sb.cust_id, sb.leg_no, sb.part_no, sb.settled_at
HAVING COUNT(*) > 1
ORDER BY sb.bet_id ASC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen
# MAGIC - **PARTE 1**: Campos raw de `placed_bets` con flags de filtro del ETL
# MAGIC - **PARTE 2**: Campos raw de `settled_bets` con flag `is_max_settlement`
# MAGIC - **PARTE 3**: JOIN con calculo paso a paso de `won_amount`, `real_won_amount`, `bet_ticket_stake`, `cancelled_amount` y `settlement_multiplier`
# MAGIC - **PARTE 4**: `initial_multiplier` desde lineas de detalle con pasos intermedios
# MAGIC - **PARTE 5**: Deteccion de duplicados en `settled_bets` con mismo `MAX(settled_at)`
