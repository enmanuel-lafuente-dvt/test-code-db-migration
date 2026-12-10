-- ============================================================
-- DEBUG campos numericos - SQL SERVER
-- Ejecutar contra: PlaytechCodereOnlineMx_STG
-- ============================================================
-- Objetivo: Ver los campos origen de placed_bets y settled_bets
-- que intervienen en el calculo de bet_ticket_stake, won_amount,
-- real_won_amount, cancelled_amount, initial_multiplier y
-- settlement_multiplier para comparar con Databricks registro a registro.
--
-- Reemplazar @DATE_START y @DATE_END con el rango a debuguear.
-- Reemplazar @BET_IDS con NULL para ver todos, o una lista separada por coma.
-- ============================================================

DECLARE @DATE_START datetime = '2024-01-01 00:00:00';
DECLARE @DATE_END   datetime = '2024-12-31 23:59:59';
DECLARE @BET_IDS    varchar(max) = NULL;  -- Lista de bet_id separados por coma (ej: '123,456,789') o NULL para todos

-- Tabla temporal de IDs a filtrar (evita recompilar STRING_SPLIT en cada query)
IF OBJECT_ID('tempdb..#BetIds') IS NOT NULL DROP TABLE #BetIds;
IF @BET_IDS IS NOT NULL
BEGIN
    SELECT TRY_CAST(value AS bigint) AS bet_id
    INTO #BetIds
    FROM STRING_SPLIT(@BET_IDS, ',')
    WHERE TRY_CAST(value AS bigint) IS NOT NULL;
END

-- CTE reutilizable: max settled_at por ticket (pre-calculado una sola vez)
IF OBJECT_ID('tempdb..#MaxSettlements') IS NOT NULL DROP TABLE #MaxSettlements;
SELECT 
    bet_id, leg_no, part_no, cust_id,
    MAX(settled_at) AS max_settled_at
INTO #MaxSettlements
FROM [genbet_stg].[settled_bets] WITH(NOLOCK)
WHERE leg_no = 0 AND part_no = 0
  AND (@BET_IDS IS NULL OR bet_id IN (SELECT bet_id FROM #BetIds))
GROUP BY bet_id, leg_no, part_no, cust_id;

-- Crear indice para acelerar los JOINs
CREATE CLUSTERED INDEX IX_MaxSettlements ON #MaxSettlements (bet_id, leg_no, part_no, cust_id);


-- ============================================================
-- PARTE 1: Campos raw de placed_bets (cabecera del ticket)
-- ============================================================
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
    CASE WHEN pb.cr_date >= @DATE_START OR pb.modification_bets_date >= @DATE_START 
         THEN 1 ELSE 0 END AS passes_incremental_filter
FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
WHERE pb.leg_no = 0
  AND pb.part_no = 0
  AND pb.bet_status <> 'X'
  AND (pb.stake - pb.bonus_bal_stake) <> 0.0
  AND (pb.cr_date >= @DATE_START OR pb.modification_bets_date >= @DATE_START)
  AND (@BET_IDS IS NULL OR pb.bet_id IN (SELECT bet_id FROM #BetIds))
ORDER BY pb.bet_id ASC;


-- ============================================================
-- PARTE 2: Campos raw de settled_bets (liquidacion)
-- ============================================================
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
    -- Max settled_at pre-calculado via JOIN (sin subquery correlacionado)
    ms.max_settled_at,
    CASE WHEN sb.settled_at = ms.max_settled_at THEN 1 ELSE 0 END AS is_max_settlement
FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
INNER JOIN #MaxSettlements ms
    ON sb.bet_id = ms.bet_id
    AND sb.leg_no = ms.leg_no
    AND sb.part_no = ms.part_no
    AND sb.cust_id = ms.cust_id
WHERE sb.leg_no = 0
  AND sb.part_no = 0
ORDER BY sb.bet_id ASC, sb.settled_at ASC;


-- ============================================================
-- PARTE 3: JOIN placed_bets + settled_bets con calculo paso a paso
-- Esta es la query principal de debug: muestra cada campo
-- intermedio del CASE que calcula won_amount y real_won_amount
-- ============================================================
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
    -- Condicion exterior
    CASE WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN 'YES' ELSE 'NO' END AS step1_has_win_or_cashout,
    
    -- Es freebet?
    CASE WHEN pb.bonus_stake_used <> 0 THEN 'YES' ELSE 'NO' END AS step2_is_freebet,
    
    -- Es cashout?
    CASE WHEN sb.cash_out_stake <> 0 THEN 'YES' ELSE 'NO' END AS step3_is_cashout,
    
    -- Componente base: cash_ret - cash_rfd + cash_out_win
    (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) AS step4_base_amount,
    
    -- Componente bonus (solo freebet sin cashout)
    pb.bonus_stake_used AS step5_bonus_stake_used,
    
    -- ===== WON_AMOUNT (resultado final) =====
    CASE 
        WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
            CASE WHEN pb.bonus_stake_used <> 0 THEN
                CASE WHEN sb.cash_out_stake <> 0 
                    THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win)
                    ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used) 
                END
            ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) END
    ELSE NULL END AS won_amount,
    
    -- ===== PASOS INTERMEDIOS de real_won_amount =====
    -- Para no-freebet sin cashout: (num_lines_win * stake_per_line) - bonus_bal_stake
    CASE WHEN sb.num_lines_win > 0 
        THEN (sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake
        ELSE NULL END AS step6_won_stake_minus_bonus,
    
    CASE WHEN sb.cash_out_stake > 0 
        THEN sb.cash_out_stake 
        ELSE 0.0 END AS step7_cashout_stake_or_zero,
    
    -- ===== REAL_WON_AMOUNT (resultado final) =====
    CASE 
        WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
            CASE WHEN pb.bonus_stake_used <> 0 THEN
                (sb.cash_ret - sb.cash_rfd + sb.cash_out_win)
            ELSE
                CASE WHEN sb.cash_out_stake <> 0 THEN
                    (sb.cash_ret - sb.cash_rfd + sb.cash_out_win)
                ELSE
                    (sb.cash_ret - sb.cash_rfd + sb.cash_out_win - 
                    CASE WHEN sb.num_lines_win > 0 
                        THEN (sb.num_lines_win * pb.stake_per_line) - pb.bonus_bal_stake
                        WHEN sb.cash_out_stake > 0 
                        THEN sb.cash_out_stake 
                        ELSE 0.0 END)
                END
            END
    ELSE NULL END AS real_won_amount,
    
    -- ===== Otros campos calculados =====
    CASE WHEN ISNULL(sb.cash_out_stake,0.0) + ISNULL(sb.cash_out_win,0.0) > 0 THEN 1 ELSE 0 END AS is_payback,
    
    CASE WHEN sb.num_lines_lose > 0 
        THEN ISNULL(sb.num_lines_lose,0.0) * ISNULL(pb.stake_per_line,0) 
        ELSE NULL END AS LostStakes,
    
    CASE WHEN sb.num_lines_win > 0 
        THEN ISNULL(sb.num_lines_win,0.0) * ISNULL(pb.stake_per_line,0)
        WHEN sb.cash_out_stake > 0 
        THEN ISNULL(sb.cash_out_stake,0.0)
        ELSE NULL END AS WonStakes,
    
    CASE WHEN sb.num_lines_void > 0 
        THEN ISNULL(sb.num_lines_void,0.0) * ISNULL(pb.stake_per_line,0.0) 
        ELSE NULL END AS CancelledStakes,
    
    ISNULL(sb.cash_rfd,0.0) + ISNULL(sb.token_rfd,0.0) AS cancelled_amount,
    ISNULL(sb.bonus_bal_refund,0.0) AS bonus_balance_cancelled_amount,
    ISNULL(sb.token_rfd,0.0) AS freebet_cancelled_amount,
    ISNULL(sb.cash_out_win,0.0) AS cashout_won_amount,
    ISNULL(sb.bb_ret,0.0) AS bonus_balance_awarded_amount,

    -- ===== BET_TICKET_STAKE (con ajuste por tipo de bono) =====
    -- CodTipoBono: 1=FREEBET, 2=BONUS_BALANCE, 0=N/A
    CASE WHEN pb.bonus_stake_used <> 0.0 THEN 1
         WHEN pb.bonus_bal_stake <> 0.0 THEN 2
         ELSE 0 END AS cod_tipo_bono,
    pb.stake AS total_bet_ticket_stake,
    CASE WHEN pb.bonus_stake_used <> 0.0 THEN pb.stake
         WHEN pb.bonus_bal_stake <> 0.0 THEN pb.stake - pb.bonus_bal_stake
         ELSE pb.stake END AS bet_ticket_stake,

    -- ===== SETTLEMENT_MULTIPLIER =====
    -- ABS(won_amount) / (stake - bonus_bal_stake), con ISNULL(..., 0.0)
    CASE 
        WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
            CASE WHEN pb.bonus_stake_used <> 0 THEN
                CASE WHEN sb.cash_out_stake <> 0 
                    THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win)
                    ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used) 
                END
            ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) END
    ELSE NULL END AS won_amount_for_multiplier,
    ISNULL(
        ABS(CASE 
            WHEN sb.num_lines_win > 0 OR sb.cash_out_stake <> 0 THEN
                CASE WHEN pb.bonus_stake_used <> 0 THEN
                    CASE WHEN sb.cash_out_stake <> 0 
                        THEN (sb.cash_ret - sb.cash_rfd + sb.cash_out_win)
                        ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win + pb.bonus_stake_used) 
                    END
                ELSE (sb.cash_ret - sb.cash_rfd + sb.cash_out_win) END
        ELSE NULL END)
        / (pb.stake - pb.bonus_bal_stake)
    , 0.0) AS settlement_multiplier

FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
INNER JOIN #MaxSettlements ms
    ON pb.bet_id = ms.bet_id
    AND pb.leg_no = ms.leg_no
    AND pb.part_no = ms.part_no
    AND pb.cust_id = ms.cust_id
INNER JOIN [genbet_stg].[settled_bets] sb WITH(NOLOCK)
    ON sb.bet_id = ms.bet_id
    AND sb.leg_no = ms.leg_no
    AND sb.part_no = ms.part_no
    AND sb.cust_id = ms.cust_id
    AND sb.settled_at = ms.max_settled_at
WHERE pb.leg_no = 0
  AND pb.part_no = 0
  AND pb.bet_status <> 'X'
  AND (pb.stake - pb.bonus_bal_stake) <> 0.0
  AND sb.leg_no = 0
  AND sb.part_no = 0
  AND (pb.cr_date >= @DATE_START OR pb.modification_bets_date >= @DATE_START)
  AND (@BET_IDS IS NULL OR pb.bet_id IN (SELECT bet_id FROM #BetIds))
ORDER BY pb.bet_id ASC
OPTION(RECOMPILE);


-- ============================================================
-- PARTE 4: initial_multiplier desde lineas de detalle de placed_bets
-- Requiere leg_no > 0 (lineas individuales del ticket) + bet_type_codes
-- ============================================================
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
    btc.NumPronComb,
    -- Agregados por ticket
    COUNT(DISTINCT aux.ev_id) AS NumEvents,
    COUNT(*) AS NumLegs,
    SUM(aux.stake_per_line * aux.dec_prc) AS PremioPotencial,
    -- Multiplicador inicial (misma logica que sp_TicketsCabeceraPlaytech_CargaDatos_3)
    CAST(
        CASE WHEN MIN(btc.NumPronComb) = 1 AND COUNT(*) = 1 THEN SUM(aux.dec_prc)
        WHEN MIN(btc.NumPronComb) = COUNT(DISTINCT aux.ev_id) 
             AND MIN(btc.NumPronComb) > 1 
             AND MIN(aux.num_lines) < 2 
        THEN COALESCE(EXP(SUM(LOG(ABS(NULLIF(aux.dec_prc, 0.0))))), 0.0)
        ELSE AVG(aux.dec_prc) END
    AS DECIMAL(38,6)) AS initial_multiplier,
    -- Pasos intermedios para debug
    MIN(btc.NumPronComb) AS min_numproncomb,
    COUNT(*) AS count_lines,
    COUNT(DISTINCT aux.ev_id) AS count_distinct_evid,
    MIN(aux.num_lines) AS min_num_lines,
    CASE WHEN MIN(btc.NumPronComb) = 1 AND COUNT(*) = 1 THEN 'SIMPLES_SUM'
         WHEN MIN(btc.NumPronComb) = COUNT(DISTINCT aux.ev_id) 
              AND MIN(btc.NumPronComb) > 1 
              AND MIN(aux.num_lines) < 2 THEN 'ACUMULADA_MULT'
         ELSE 'MEDIA' END AS multiplier_branch
FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
LEFT JOIN [genbet_stg].[bet_type_codes] btc WITH(NOLOCK)
    ON aux.bet_type = btc.code
WHERE (@BET_IDS IS NULL OR aux.bet_id IN (SELECT bet_id FROM #BetIds))
GROUP BY aux.bet_id, aux.leg_no, aux.part_no, aux.stake_per_line, aux.dec_prc, aux.ev_id, aux.sport_code, aux.num_lines, aux.bet_type, btc.NumPronComb
ORDER BY aux.bet_id ASC
OPTION(RECOMPILE);


-- ============================================================
-- PARTE 5: Verificar si hay multiples settled_bets con el mismo
-- max settled_at (potencial causa de duplicados)
-- ============================================================
SELECT 
    'DUPLICATE_CHECK' AS source_table,
    sb.bet_id,
    sb.cust_id,
    sb.leg_no,
    sb.part_no,
    sb.settled_at,
    COUNT(*) AS num_rows_same_settlement
FROM #MaxSettlements ms
INNER JOIN [genbet_stg].[settled_bets] sb WITH(NOLOCK)
    ON sb.bet_id = ms.bet_id
    AND sb.leg_no = ms.leg_no
    AND sb.part_no = ms.part_no
    AND sb.cust_id = ms.cust_id
    AND sb.settled_at = ms.max_settled_at
WHERE sb.leg_no = 0 AND sb.part_no = 0
GROUP BY sb.bet_id, sb.cust_id, sb.leg_no, sb.part_no, sb.settled_at
HAVING COUNT(*) > 1
ORDER BY sb.bet_id ASC;
