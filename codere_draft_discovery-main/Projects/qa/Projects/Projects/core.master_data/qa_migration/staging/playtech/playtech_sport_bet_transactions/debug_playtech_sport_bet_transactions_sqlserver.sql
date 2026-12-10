/*==============================================================================
  DEBUG Playtech Sport Bet Transactions - SQL Server
  Script para debuguear descuadres numericos campo a campo.
  Input: lista de bet_ids + rango de fechas.
  Output: raw data, cadena recursiva, desglose de los 3 bloques, agregacion final,
          comparacion con tabla LHF transaccionesplaytechmexico.

  USO:
    1. Modificar @BetIDs y @DateIni / @DateFin en la seccion de parametros.
    2. Ejecutar bloque por bloque (F5 en cada seccion en SSMS).
==============================================================================*/

USE [PlaytechCodereOnlineMx_STG]
GO

/*==============================================================================
  SECCION 0: Parametros de entrada
==============================================================================*/

DECLARE @BetIDs NVARCHAR(MAX) = '12345,67890';  -- Lista de bet_ids separados por coma. Vacio = todos.
DECLARE @DateIni DATETIME = '2025-01-01 00:00:00';
DECLARE @DateFin DATETIME = '2025-01-31 23:59:59';

-- Parsear lista de bet_ids a tabla temporal
IF OBJECT_ID('tempdb..#BetIDList') IS NOT NULL DROP TABLE #BetIDList;

IF LTRIM(RTRIM(@BetIDs)) <> ''
BEGIN
    SELECT CAST(LTRIM(RTRIM(value)) AS BIGINT) AS bet_id
    INTO #BetIDList
    FROM STRING_SPLIT(@BetIDs, ',');
END
ELSE
BEGIN
    SELECT CAST(0 AS BIGINT) AS bet_id
    INTO #BetIDList
    WHERE 1 = 0;  -- Tabla vacia = sin filtro
END

DECLARE @HasBetFilter BIT = CASE WHEN EXISTS(SELECT 1 FROM #BetIDList) THEN 1 ELSE 0 END;

PRINT 'Bet IDs filter: ' + CAST(@HasBetFilter AS VARCHAR(1));
PRINT 'Date range: ' + CONVERT(VARCHAR, @DateIni) + ' to ' + CONVERT(VARCHAR, @DateFin);

/*==============================================================================
  SECCION 1: Raw placed_bets
==============================================================================*/

PRINT '========== SECCION 1: Raw placed_bets ==========';

SELECT 
    pb.bet_id, pb.betslip_id, pb.cust_id, pb.leg_no, pb.part_no,
    pb.bet_status, pb.stake, pb.bonus_bal_stake, pb.bonus_stake_used,
    pb.stake_per_line, pb.num_lines, pb.cr_date, pb.modification_bets_date,
    pb.bet_type, pb.sport_code
FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
WHERE pb.leg_no = 0
  AND pb.part_no = 0
  AND pb.bet_status NOT IN ('X')
  AND (pb.stake - pb.bonus_bal_stake) <> 0.0
  AND (@HasBetFilter = 0 OR pb.bet_id IN (SELECT bet_id FROM #BetIDList))
  AND pb.cr_date >= @DateIni
  AND pb.cr_date <= @DateFin
ORDER BY pb.bet_id, pb.cr_date;

/*==============================================================================
  SECCION 2: Raw settled_bets
==============================================================================*/

PRINT '========== SECCION 2: Raw settled_bets ==========';

SELECT 
    sb.bet_id, sb.cust_id, sb.leg_no, sb.part_no,
    sb.settled_at, sb.OrderId, sb.RefOrderId,
    sb.num_lines, sb.num_lines_win, sb.num_lines_lose, sb.num_lines_void,
    sb.cash_ret, sb.cash_rfd, sb.cash_out_stake, sb.cash_out_win,
    sb.token_rfd, sb.bonus_bal_refund, sb.bb_ret
FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
WHERE sb.leg_no = 0
  AND sb.part_no = 0
  AND (@HasBetFilter = 0 OR sb.bet_id IN (SELECT bet_id FROM #BetIDList))
  AND sb.settled_at >= @DateIni
  AND sb.settled_at <= @DateFin
ORDER BY sb.bet_id, sb.settled_at;

/*==============================================================================
  SECCION 3: Cadena recursiva (equivalente a sp_GetAllChildTransactionsPlaytech_Incremental)
==============================================================================*/

PRINT '========== SECCION 3: Cadena recursiva (CTE) ==========';

IF OBJECT_ID('tempdb..#DebugAllChildTransactions') IS NOT NULL DROP TABLE #DebugAllChildTransactions;

-- Tabla temporal de bet_ids candidatos (como en el SP original)
IF OBJECT_ID('tempdb..#DebugAuxBetIDs') IS NOT NULL DROP TABLE #DebugAuxBetIDs;

SELECT DISTINCT t.bet_id
INTO #DebugAuxBetIDs
FROM (
    SELECT pb.bet_id
    FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
    WHERE pb.leg_no = 0
      AND pb.part_no = 0
      AND pb.bet_status NOT IN ('X')
      AND (pb.stake - pb.bonus_bal_stake) <> 0.0
      AND pb.cr_date >= @DateIni
      AND (@HasBetFilter = 0 OR pb.bet_id IN (SELECT bet_id FROM #BetIDList))

    UNION ALL

    SELECT sb.bet_id
    FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
    WHERE sb.leg_no = 0
      AND sb.part_no = 0
      AND sb.settled_at >= @DateIni
      AND sb.settled_at <= @DateFin
) t;

-- CTE recursivo (replica exacta del SP original)
WITH aux_bets ([betslip_id],[cust_id],[bet_id],[leg_no],[part_no],[TransactionUtcDate],[OrderId],[RefOrderId])
AS (
    SELECT pb.[betslip_id]
          ,pb.[cust_id]
          ,pb.[bet_id]
          ,pb.[leg_no]
          ,pb.[part_no]
          ,pb.[cr_date] AS [TransactionUtcDate]
          ,0 AS [OrderId]
          ,NULL AS [RefOrderId]
    FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
    WHERE pb.[leg_no] = 0
      AND pb.[part_no] = 0
      AND pb.[bet_status] NOT IN ('X')
      AND (pb.[stake] - pb.[bonus_bal_stake]) <> 0.0
      AND pb.[bet_id] IN (SELECT bet_id FROM #DebugAuxBetIDs)

    UNION ALL

    SELECT parent.[betslip_id]
         , sb.[cust_id]
         , sb.[bet_id]
         , parent.[leg_no]
         , parent.[part_no]
         , sb.[settled_at] AS [TransactionUtcDate]
         , sb.[OrderId] AS [OrderId]
         , sb.[RefOrderId] AS [RefOrderId]
    FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
    INNER JOIN aux_bets parent
    ON(
        sb.[bet_id] = parent.[bet_id]
        AND sb.[leg_no] = parent.[leg_no]
        AND sb.[part_no] = parent.[part_no]
        AND sb.[cust_id] = parent.[cust_id]
        AND sb.[RefOrderId] = parent.[OrderId]
    )
)
SELECT 
     [betslip_id]
    ,[cust_id]
    ,[bet_id]
    ,[leg_no]
    ,[part_no]
    ,[TransactionUtcDate]
    ,[OrderId]
    ,[RefOrderId]
INTO #DebugAllChildTransactions
FROM aux_bets
WHERE [TransactionUtcDate] >= @DateIni
OPTION(RECOMPILE, MAXRECURSION 100);

-- Mostrar la cadena recursiva
SELECT 
    betslip_id, cust_id, bet_id, leg_no, part_no,
    TransactionUtcDate, OrderId, RefOrderId
FROM #DebugAllChildTransactions
ORDER BY bet_id, OrderId;

/*==============================================================================
  SECCION 4: Desglose de los 3 bloques de doble entrada (vTransactions)
==============================================================================*/

PRINT '========== SECCION 4: Bloque 1 - TOMADA DE APUESTA ==========';

SELECT 
    'BLOQUE_1_TOMADA' AS block_label,
    t.[betslip_id] AS BetslipId,
    t.[bet_id] AS BetId,
    t.[cust_id] AS CustBetId,
    t.[TransactionUtcDate],
    t.[OrderId],
    t.[RefOrderId],
    CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 WHEN pb.[bonus_bal_stake] <> 0.0 THEN 2 ELSE 0 END AS CodTipoBono,
    CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 'FREEBET' WHEN pb.[bonus_bal_stake] <> 0.0 THEN 'BONUS_BALANCE' ELSE 'N/A' END AS TipoBono,
    NULL AS StakesTaken,
    NULL AS BonusStakes,
    NULL AS CashoutTaken,
    NULL AS BonusBalanceTaken,
    (pb.[stake] - pb.[bonus_bal_stake]) * 100.0 AS OpenStakes,
    NULL AS LostStakes,
    NULL AS WonStakes,
    NULL AS CancelledStakes,
    NULL AS WonAmount,
    NULL AS CancelledAmount,
    NULL AS RealWonAmount,
    CASE WHEN pb.[bonus_stake_used] <> 0 THEN pb.[bonus_stake_used] * 100.0 ELSE NULL END AS OpenBonusStakes,
    NULL AS LostBonusStakes,
    NULL AS WonBonusStakes,
    NULL AS CancelledBonusStakes,
    NULL AS WonBonusAmount,
    NULL AS CancelledBonusAmount,
    NULL AS RealWonBonusAmount
FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
JOIN #DebugAllChildTransactions t
ON(
    pb.[bet_id] = t.[bet_id]
    AND pb.[leg_no] = t.[leg_no]
    AND pb.[part_no] = t.[part_no]
    AND pb.[cust_id] = t.[cust_id]
    AND t.[OrderId] = 0
)
ORDER BY t.[bet_id], t.[OrderId];

/*---------------------------------------------------------------------------*/

PRINT '========== SECCION 4: Bloque 2 - RESOLUCION ==========';

SELECT 
    'BLOQUE_2_RESOLUCION' AS block_label,
    t.[betslip_id] AS BetslipId,
    t.[bet_id] AS BetId,
    t.[cust_id] AS CustBetId,
    t.[TransactionUtcDate],
    t.[OrderId],
    t.[RefOrderId],
    CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 WHEN pb.[bonus_bal_stake] <> 0.0 THEN 2 ELSE 0 END AS CodTipoBono,
    CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 'FREEBET' WHEN pb.[bonus_bal_stake] <> 0.0 THEN 'BONUS_BALANCE' ELSE 'N/A' END AS TipoBono,
    (pb.[stake] - pb.[bonus_bal_stake]) * 100.0 AS StakesTaken,
    CASE WHEN pb.[bonus_stake_used] <> 0 THEN pb.[bonus_stake_used] * 100.0 ELSE NULL END AS BonusStakes,
    CASE WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_win] * 100.0 ELSE NULL END AS CashoutTaken,
    CASE WHEN pb.[bonus_bal_stake] <> 0 THEN pb.[bonus_bal_stake] * 100.0 ELSE NULL END AS BonusBalanceTaken,
    CASE WHEN t.[OrderId] = 1 THEN -(pb.[stake] - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS OpenStakes,
    CASE WHEN sb.[num_lines_lose] > 0 THEN ((sb.[num_lines_lose] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS LostStakes,
    CASE WHEN sb.[cash_ret] > 0 AND sb.[num_lines_win] = 0 AND sb.[num_lines_lose] = 0 AND sb.[num_lines_void] = 0 AND sb.[cash_out_stake] = 0
         THEN (pb.[stake] - pb.[bonus_bal_stake]) * 100.0
         WHEN sb.[num_lines_win] > 0 THEN ((sb.[num_lines_win] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0
         WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_stake] * 100.0
         ELSE NULL END AS WonStakes,
    CASE WHEN sb.[num_lines_void] > 0 THEN ((sb.[num_lines_void] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS CancelledStakes,
    CASE WHEN sb.[cash_ret] > 0 AND sb.[num_lines_win] = 0 AND sb.[num_lines_lose] = 0 AND sb.[num_lines_void] = 0 AND sb.[cash_out_stake] = 0
         THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
         WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN
           CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + pb.[bonus_stake_used]) * 100.0 END
           ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
        ELSE NULL END AS WonAmount,
    -(sb.[cash_rfd] + sb.[token_rfd]) * 100.0 AS CancelledAmount,
    CASE WHEN sb.[cash_ret] > 0 AND sb.[num_lines_win] = 0 AND sb.[num_lines_lose] = 0 AND sb.[num_lines_void] = 0 AND sb.[cash_out_stake] = 0
         THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
         WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN
             CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                  ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
             ELSE
                 CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                 ELSE
                 -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] +
                                                   (CASE WHEN sb.[num_lines_win] > 0 THEN ((sb.[num_lines_win] * pb.[stake_per_line]) - pb.[bonus_bal_stake])
                                                         WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_stake] ELSE 0.0 END)) * 100.0 END
             END
           ELSE NULL END AS RealWonAmount,
    CASE WHEN t.[OrderId] = 1 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN -pb.[bonus_stake_used] * 100.0 ELSE NULL END) ELSE NULL END AS OpenBonusStakes,
    CASE WHEN sb.[num_lines_lose] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_lose] * 100.0 ELSE NULL END) ELSE NULL END AS LostBonusStakes,
    CASE WHEN sb.[num_lines_win] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_win] * 100.0 ELSE NULL END) ELSE NULL END AS WonBonusStakes,
    CASE WHEN sb.[num_lines_void] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_void] * 100.0 ELSE NULL END) ELSE NULL END AS CancelledBonusStakes,
    CASE WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN
           CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + pb.[bonus_stake_used]) * 100.0 END
           ELSE NULL END
        ELSE NULL END AS WonBonusAmount,
    CASE WHEN pb.[bonus_stake_used] <> 0 THEN -(sb.[token_rfd]) * 100.0 ELSE NULL END AS CancelledBonusAmount,
    CASE WHEN sb.[num_lines_win] > 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 ELSE NULL END
    ELSE NULL END AS RealWonBonusAmount
FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
JOIN #DebugAllChildTransactions t
ON(
    sb.[bet_id] = t.[bet_id]
    AND sb.[leg_no] = t.[leg_no]
    AND sb.[part_no] = t.[part_no]
    AND sb.[cust_id] = t.[cust_id]
    AND sb.[OrderId] = t.[OrderId]
)
JOIN [genbet_stg].[placed_bets] pb WITH(NOLOCK)
ON(
    pb.[bet_id] = sb.[bet_id]
    AND pb.[leg_no] = sb.[leg_no]
    AND pb.[part_no] = sb.[part_no]
    AND pb.[cust_id] = sb.[cust_id]
)
ORDER BY t.[bet_id], t.[OrderId];

/*---------------------------------------------------------------------------*/

PRINT '========== SECCION 4: Bloque 3 - COMPENSAR RESOLUCION ==========';

SELECT 
    'BLOQUE_3_COMPENSAR' AS block_label,
    t.[betslip_id] AS BetslipId,
    t.[bet_id] AS BetId,
    t.[cust_id] AS CustBetId,
    t.[TransactionUtcDate],
    t.[OrderId],
    t.[RefOrderId],
    CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 WHEN pb.[bonus_bal_stake] <> 0.0 THEN 2 ELSE 0 END AS CodTipoBono,
    CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 'FREEBET' WHEN pb.[bonus_bal_stake] <> 0.0 THEN 'BONUS_BALANCE' ELSE 'N/A' END AS TipoBono,
    NULL AS StakesTaken,
    NULL AS BonusStakes,
    NULL AS CashoutTaken,
    NULL AS BonusBalanceTaken,
    NULL AS OpenStakes,
    CASE WHEN sb.[num_lines_lose] > 0 THEN -((sb.[num_lines_lose] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS LostStakes,
    CASE WHEN sb.[num_lines_win] > 0 THEN -((sb.[num_lines_win] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0
         WHEN sb.[cash_out_stake] > 0.0 THEN -sb.[cash_out_stake] ELSE NULL END AS WonStakes,
    CASE WHEN sb.[num_lines_void] > 0 THEN -((sb.[num_lines_void] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS CancelledStakes,
    CASE WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN
           CASE WHEN sb.[cash_out_stake] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                ELSE (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + pb.[stake]) * 100.0 END
           ELSE (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
        ELSE NULL END AS WonAmount,
    (sb.[cash_rfd] + sb.[token_rfd]) * 100.0 AS CancelledAmount,
    CASE WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN
             CASE WHEN sb.[cash_out_stake] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                  ELSE (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
             ELSE
                 CASE WHEN sb.[cash_out_stake] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                 ELSE
                 (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] -
                                                   (CASE WHEN sb.[num_lines_win] > 0 THEN sb.[num_lines_win] * pb.[stake_per_line]
                                                         WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_stake] ELSE 0.0 END)) * 100.0 END
             END
           ELSE NULL END AS RealWonAmount,
    NULL AS OpenBonusStakes,
    CASE WHEN sb.[num_lines_lose] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (-pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_lose] * 100.0 ELSE NULL END) ELSE NULL END AS LostBonusStakes,
    CASE WHEN sb.[num_lines_win] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (-pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_win] * 100.0 ELSE NULL END) ELSE NULL END AS WonBonusStakes,
    CASE WHEN sb.[num_lines_void] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (-pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_void] * 100.0 ELSE NULL END) ELSE NULL END AS CancelledBonusStakes,
    CASE WHEN sb.[num_lines_win] > 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + sb.[cash_out_stake] - pb.[bonus_stake_used]) * 100.0 ELSE NULL END
    ELSE NULL END AS WonBonusAmount,
    CASE WHEN pb.[bonus_stake_used] <> 0 THEN (sb.[token_rfd]) * 100.0 ELSE NULL END AS CancelledBonusAmount,
    CASE WHEN sb.[num_lines_win] > 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 ELSE NULL END
    ELSE NULL END AS RealWonBonusAmount
FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
JOIN #DebugAllChildTransactions t
ON(
    sb.[bet_id] = t.[bet_id]
    AND sb.[leg_no] = t.[leg_no]
    AND sb.[part_no] = t.[part_no]
    AND sb.[cust_id] = t.[cust_id]
    AND sb.[OrderId] = t.[RefOrderId]
)
JOIN [genbet_stg].[placed_bets] pb WITH(NOLOCK)
ON(
    pb.[bet_id] = sb.[bet_id]
    AND pb.[leg_no] = sb.[leg_no]
    AND pb.[part_no] = sb.[part_no]
    AND pb.[cust_id] = sb.[cust_id]
)
ORDER BY t.[bet_id], t.[OrderId];

/*==============================================================================
  SECCION 5: Union de los 3 bloques (vTransactions completa)
==============================================================================*/

PRINT '========== SECCION 5: vTransactions completa (3 bloques unidos) ==========';

IF OBJECT_ID('tempdb..#DebugDoubleEntry') IS NOT NULL DROP TABLE #DebugDoubleEntry;

SELECT * INTO #DebugDoubleEntry FROM (
    SELECT 'BLOQUE_1_TOMADA' AS block_label,
        t.[betslip_id] AS BetslipId, t.[bet_id] AS BetId, t.[cust_id] AS CustBetId,
        t.[TransactionUtcDate], t.[OrderId], t.[RefOrderId],
        CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 WHEN pb.[bonus_bal_stake] <> 0.0 THEN 2 ELSE 0 END AS CodTipoBono,
        CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 'FREEBET' WHEN pb.[bonus_bal_stake] <> 0.0 THEN 'BONUS_BALANCE' ELSE 'N/A' END AS TipoBono,
        NULL AS StakesTaken, NULL AS BonusStakes, NULL AS CashoutTaken, NULL AS BonusBalanceTaken,
        (pb.[stake] - pb.[bonus_bal_stake]) * 100.0 AS OpenStakes,
        NULL AS LostStakes, NULL AS WonStakes, NULL AS CancelledStakes,
        NULL AS WonAmount, NULL AS CancelledAmount, NULL AS RealWonAmount,
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN pb.[bonus_stake_used] * 100.0 ELSE NULL END AS OpenBonusStakes,
        NULL AS LostBonusStakes, NULL AS WonBonusStakes, NULL AS CancelledBonusStakes,
        NULL AS WonBonusAmount, NULL AS CancelledBonusAmount, NULL AS RealWonBonusAmount
    FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
    JOIN #DebugAllChildTransactions t ON pb.[bet_id] = t.[bet_id] AND pb.[leg_no] = t.[leg_no] AND pb.[part_no] = t.[part_no] AND pb.[cust_id] = t.[cust_id] AND t.[OrderId] = 0

    UNION ALL

    SELECT 'BLOQUE_2_RESOLUCION' AS block_label,
        t.[betslip_id] AS BetslipId, t.[bet_id] AS BetId, t.[cust_id] AS CustBetId,
        t.[TransactionUtcDate], t.[OrderId], t.[RefOrderId],
        CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 WHEN pb.[bonus_bal_stake] <> 0.0 THEN 2 ELSE 0 END AS CodTipoBono,
        CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 'FREEBET' WHEN pb.[bonus_bal_stake] <> 0.0 THEN 'BONUS_BALANCE' ELSE 'N/A' END AS TipoBono,
        (pb.[stake] - pb.[bonus_bal_stake]) * 100.0 AS StakesTaken,
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN pb.[bonus_stake_used] * 100.0 ELSE NULL END AS BonusStakes,
        CASE WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_win] * 100.0 ELSE NULL END AS CashoutTaken,
        CASE WHEN pb.[bonus_bal_stake] <> 0 THEN pb.[bonus_bal_stake] * 100.0 ELSE NULL END AS BonusBalanceTaken,
        CASE WHEN t.[OrderId] = 1 THEN -(pb.[stake] - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS OpenStakes,
        CASE WHEN sb.[num_lines_lose] > 0 THEN ((sb.[num_lines_lose] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS LostStakes,
        CASE WHEN sb.[cash_ret] > 0 AND sb.[num_lines_win] = 0 AND sb.[num_lines_lose] = 0 AND sb.[num_lines_void] = 0 AND sb.[cash_out_stake] = 0
             THEN (pb.[stake] - pb.[bonus_bal_stake]) * 100.0
             WHEN sb.[num_lines_win] > 0 THEN ((sb.[num_lines_win] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0
             WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_stake] * 100.0
             ELSE NULL END AS WonStakes,
        CASE WHEN sb.[num_lines_void] > 0 THEN ((sb.[num_lines_void] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS CancelledStakes,
        CASE WHEN sb.[cash_ret] > 0 AND sb.[num_lines_win] = 0 AND sb.[num_lines_lose] = 0 AND sb.[num_lines_void] = 0 AND sb.[cash_out_stake] = 0
             THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
             WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN
               CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                    ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + pb.[bonus_stake_used]) * 100.0 END
               ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
            ELSE NULL END AS WonAmount,
        -(sb.[cash_rfd] + sb.[token_rfd]) * 100.0 AS CancelledAmount,
        CASE WHEN sb.[cash_ret] > 0 AND sb.[num_lines_win] = 0 AND sb.[num_lines_lose] = 0 AND sb.[num_lines_void] = 0 AND sb.[cash_out_stake] = 0
             THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
             WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN
                 CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                      ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
                 ELSE
                     CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                     ELSE
                     -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] +
                                                       (CASE WHEN sb.[num_lines_win] > 0 THEN ((sb.[num_lines_win] * pb.[stake_per_line]) - pb.[bonus_bal_stake])
                                                             WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_stake] ELSE 0.0 END)) * 100.0 END
                 END
               ELSE NULL END AS RealWonAmount,
        CASE WHEN t.[OrderId] = 1 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN -pb.[bonus_stake_used] * 100.0 ELSE NULL END) ELSE NULL END AS OpenBonusStakes,
        CASE WHEN sb.[num_lines_lose] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_lose] * 100.0 ELSE NULL END) ELSE NULL END AS LostBonusStakes,
        CASE WHEN sb.[num_lines_win] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_win] * 100.0 ELSE NULL END) ELSE NULL END AS WonBonusStakes,
        CASE WHEN sb.[num_lines_void] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_void] * 100.0 ELSE NULL END) ELSE NULL END AS CancelledBonusStakes,
        CASE WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN
               CASE WHEN sb.[cash_out_stake] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                    ELSE -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + pb.[bonus_stake_used]) * 100.0 END
               ELSE NULL END
            ELSE NULL END AS WonBonusAmount,
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN -(sb.[token_rfd]) * 100.0 ELSE NULL END AS CancelledBonusAmount,
        CASE WHEN sb.[num_lines_win] > 0 THEN
                CASE WHEN pb.[bonus_stake_used] <> 0 THEN -(sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 ELSE NULL END
        ELSE NULL END AS RealWonBonusAmount
    FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
    JOIN #DebugAllChildTransactions t ON sb.[bet_id] = t.[bet_id] AND sb.[leg_no] = t.[leg_no] AND sb.[part_no] = t.[part_no] AND sb.[cust_id] = t.[cust_id] AND sb.[OrderId] = t.[OrderId]
    JOIN [genbet_stg].[placed_bets] pb WITH(NOLOCK) ON pb.[bet_id] = sb.[bet_id] AND pb.[leg_no] = sb.[leg_no] AND pb.[part_no] = sb.[part_no] AND pb.[cust_id] = sb.[cust_id]

    UNION ALL

    SELECT 'BLOQUE_3_COMPENSAR' AS block_label,
        t.[betslip_id] AS BetslipId, t.[bet_id] AS BetId, t.[cust_id] AS CustBetId,
        t.[TransactionUtcDate], t.[OrderId], t.[RefOrderId],
        CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 WHEN pb.[bonus_bal_stake] <> 0.0 THEN 2 ELSE 0 END AS CodTipoBono,
        CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 'FREEBET' WHEN pb.[bonus_bal_stake] <> 0.0 THEN 'BONUS_BALANCE' ELSE 'N/A' END AS TipoBono,
        NULL AS StakesTaken, NULL AS BonusStakes, NULL AS CashoutTaken, NULL AS BonusBalanceTaken,
        NULL AS OpenStakes,
        CASE WHEN sb.[num_lines_lose] > 0 THEN -((sb.[num_lines_lose] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS LostStakes,
        CASE WHEN sb.[num_lines_win] > 0 THEN -((sb.[num_lines_win] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0
             WHEN sb.[cash_out_stake] > 0.0 THEN -sb.[cash_out_stake] ELSE NULL END AS WonStakes,
        CASE WHEN sb.[num_lines_void] > 0 THEN -((sb.[num_lines_void] * pb.[stake_per_line]) - pb.[bonus_bal_stake]) * 100.0 ELSE NULL END AS CancelledStakes,
        CASE WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN
               CASE WHEN sb.[cash_out_stake] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                    ELSE (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + pb.[stake]) * 100.0 END
               ELSE (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
            ELSE NULL END AS WonAmount,
        (sb.[cash_rfd] + sb.[token_rfd]) * 100.0 AS CancelledAmount,
        CASE WHEN sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 THEN
            CASE WHEN pb.[bonus_stake_used] <> 0 THEN
                 CASE WHEN sb.[cash_out_stake] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                      ELSE (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 END
                 ELSE
                     CASE WHEN sb.[cash_out_stake] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0
                     ELSE
                     (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] -
                                                       (CASE WHEN sb.[num_lines_win] > 0 THEN sb.[num_lines_win] * pb.[stake_per_line]
                                                             WHEN sb.[cash_out_stake] > 0 THEN sb.[cash_out_stake] ELSE 0.0 END)) * 100.0 END
                 END
               ELSE NULL END AS RealWonAmount,
        NULL AS OpenBonusStakes,
        CASE WHEN sb.[num_lines_lose] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (-pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_lose] * 100.0 ELSE NULL END) ELSE NULL END AS LostBonusStakes,
        CASE WHEN sb.[num_lines_win] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (-pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_win] * 100.0 ELSE NULL END) ELSE NULL END AS WonBonusStakes,
        CASE WHEN sb.[num_lines_void] > 0 THEN (CASE WHEN pb.[bonus_stake_used] <> 0 THEN (-pb.[bonus_stake_used] / sb.[num_lines]) * sb.[num_lines_void] * 100.0 ELSE NULL END) ELSE NULL END AS CancelledBonusStakes,
        CASE WHEN sb.[num_lines_win] > 0 THEN
                CASE WHEN pb.[bonus_stake_used] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win] + sb.[cash_out_stake] - pb.[bonus_stake_used]) * 100.0 ELSE NULL END
        ELSE NULL END AS WonBonusAmount,
        CASE WHEN pb.[bonus_stake_used] <> 0 THEN (sb.[token_rfd]) * 100.0 ELSE NULL END AS CancelledBonusAmount,
        CASE WHEN sb.[num_lines_win] > 0 THEN
                CASE WHEN pb.[bonus_stake_used] <> 0 THEN (sb.[cash_ret] - sb.[cash_rfd] + sb.[cash_out_win]) * 100.0 ELSE NULL END
        ELSE NULL END AS RealWonBonusAmount
    FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
    JOIN #DebugAllChildTransactions t ON sb.[bet_id] = t.[bet_id] AND sb.[leg_no] = t.[leg_no] AND sb.[part_no] = t.[part_no] AND sb.[cust_id] = t.[cust_id] AND sb.[OrderId] = t.[RefOrderId]
    JOIN [genbet_stg].[placed_bets] pb WITH(NOLOCK) ON pb.[bet_id] = sb.[bet_id] AND pb.[leg_no] = sb.[leg_no] AND pb.[part_no] = sb.[part_no] AND pb.[cust_id] = sb.[cust_id]
) united;

SELECT * FROM #DebugDoubleEntry ORDER BY BetId, block_label, OrderId;

/*==============================================================================
  SECCION 6: Agregacion final (equivalente a sp_GetTransaccionesPlaytech_Incremental)
==============================================================================*/

PRINT '========== SECCION 6: Agregacion final ==========';

IF OBJECT_ID('tempdb..#DebugAggregated') IS NOT NULL DROP TABLE #DebugAggregated;

SELECT 
    t.[BetslipId] AS betslip_id,
    t.[BetId] AS bet_id,
    t.[CustBetId] AS cust_bet_id,
    t.[TransactionUtcDate] AS transaction_utc_date,
    -- Fecha transformada a Espana (TimeZoneCode = 105)
    (SELECT DATEADD(MINUTE,
        (CASE WHEN t.[TransactionUtcDate] >= tz.[YearPeriodTimeZone1] AND t.[TransactionUtcDate] < tz.[YearPeriodTimeZone2]
              THEN tz.[YearTimeZone1] ELSE tz.[YearTimeZone] END),
        t.[TransactionUtcDate])
     FROM [CodereFrameworkBI_STG].[stg].TimeZone tz WITH(NOLOCK)
     WHERE YEAR(t.[TransactionUtcDate]) = tz.yearKey AND tz.TimeZoneCode = 105) AS transaction_date,
    SUM(t.[OpenStakes]) AS open_stakes,
    SUM(t.[LostStakes]) AS lost_stakes,
    SUM(t.[WonStakes]) AS won_stakes,
    SUM(t.[CancelledStakes]) AS cancelled_stakes,
    SUM(t.[WonAmount]) AS won_amount,
    SUM(t.[RealWonAmount]) AS real_won_amount,
    SUM(t.[CancelledAmount]) AS cancelled_amount,
    SUM(t.[OpenBonusStakes]) AS open_bonus_stakes,
    SUM(t.[LostBonusStakes]) AS lost_bonus_stakes,
    SUM(t.[WonBonusStakes]) AS won_bonus_stakes,
    SUM(t.[CancelledBonusStakes]) AS cancelled_bonus_stakes,
    SUM(t.[CancelledBonusAmount]) AS cancelled_bonus_amount,
    SUM(t.[WonBonusAmount]) AS won_bonus_amount,
    SUM(t.[RealWonBonusAmount]) AS real_won_bonus_amount,
    SUM(t.[StakesTaken]) AS stakes_taken,
    SUM(t.[BonusStakes]) AS bonus_stakes
INTO #DebugAggregated
FROM #DebugDoubleEntry t
GROUP BY t.[BetslipId], t.[BetId], t.[CustBetId], t.[TransactionUtcDate]
ORDER BY t.[BetId], t.[TransactionUtcDate];

SELECT * FROM #DebugAggregated ORDER BY bet_id;

/*==============================================================================
  SECCION 7: Reconciliacion por bloque y campo numerico
==============================================================================*/

PRINT '========== SECCION 7: Reconciliacion por bloque y campo ==========';

-- Pivot: filas = campo, columnas = bloque
SELECT 'OpenStakes' AS field_name,
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(OpenStakes,0) ELSE 0 END) AS bloque_1_tomada,
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(OpenStakes,0) ELSE 0 END) AS bloque_2_resolucion,
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(OpenStakes,0) ELSE 0 END) AS bloque_3_compensar,
    SUM(ISNULL(OpenStakes,0)) AS total_calculado
FROM #DebugDoubleEntry
UNION ALL SELECT 'LostStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(LostStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(LostStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(LostStakes,0) ELSE 0 END),
    SUM(ISNULL(LostStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'WonStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(WonStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(WonStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(WonStakes,0) ELSE 0 END),
    SUM(ISNULL(WonStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'CancelledStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(CancelledStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(CancelledStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(CancelledStakes,0) ELSE 0 END),
    SUM(ISNULL(CancelledStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'WonAmount',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(WonAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(WonAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(WonAmount,0) ELSE 0 END),
    SUM(ISNULL(WonAmount,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'RealWonAmount',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(RealWonAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(RealWonAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(RealWonAmount,0) ELSE 0 END),
    SUM(ISNULL(RealWonAmount,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'CancelledAmount',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(CancelledAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(CancelledAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(CancelledAmount,0) ELSE 0 END),
    SUM(ISNULL(CancelledAmount,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'OpenBonusStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(OpenBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(OpenBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(OpenBonusStakes,0) ELSE 0 END),
    SUM(ISNULL(OpenBonusStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'LostBonusStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(LostBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(LostBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(LostBonusStakes,0) ELSE 0 END),
    SUM(ISNULL(LostBonusStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'WonBonusStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(WonBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(WonBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(WonBonusStakes,0) ELSE 0 END),
    SUM(ISNULL(WonBonusStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'CancelledBonusStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(CancelledBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(CancelledBonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(CancelledBonusStakes,0) ELSE 0 END),
    SUM(ISNULL(CancelledBonusStakes,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'CancelledBonusAmount',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(CancelledBonusAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(CancelledBonusAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(CancelledBonusAmount,0) ELSE 0 END),
    SUM(ISNULL(CancelledBonusAmount,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'WonBonusAmount',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(WonBonusAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(WonBonusAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(WonBonusAmount,0) ELSE 0 END),
    SUM(ISNULL(WonBonusAmount,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'RealWonBonusAmount',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(RealWonBonusAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(RealWonBonusAmount,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(RealWonBonusAmount,0) ELSE 0 END),
    SUM(ISNULL(RealWonBonusAmount,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'StakesTaken',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(StakesTaken,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(StakesTaken,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(StakesTaken,0) ELSE 0 END),
    SUM(ISNULL(StakesTaken,0))
FROM #DebugDoubleEntry
UNION ALL SELECT 'BonusStakes',
    SUM(CASE WHEN block_label = 'BLOQUE_1_TOMADA' THEN ISNULL(BonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_2_RESOLUCION' THEN ISNULL(BonusStakes,0) ELSE 0 END),
    SUM(CASE WHEN block_label = 'BLOQUE_3_COMPENSAR' THEN ISNULL(BonusStakes,0) ELSE 0 END),
    SUM(ISNULL(BonusStakes,0))
FROM #DebugDoubleEntry
ORDER BY field_name;

/*==============================================================================
  SECCION 8: Comparacion SQL Server (calculo) vs LHF (transaccionesplaytechmexico)
==============================================================================*/

PRINT '========== SECCION 8: Comparacion calculo vs LHF ==========';

-- LHF: tabla final persistida en CodereFrameworkBI_STG
IF OBJECT_ID('tempdb..#DebugLHF') IS NOT NULL DROP TABLE #DebugLHF;

SELECT 
    [BetId] AS bet_id,
    [CustBetId] AS cust_bet_id,
    [TransactionUtcDate] AS transaction_utc_date,
    [TransactionDate] AS transaction_date,
    [OpenStakes] AS open_stakes,
    [LostStakes] AS lost_stakes,
    [WonStakes] AS won_stakes,
    [CancelledStakes] AS cancelled_stakes,
    [WonAmount] AS won_amount,
    [RealWonAmount] AS real_won_amount,
    [CancelledAmount] AS cancelled_amount,
    [OpenBonusStakes] AS open_bonus_stakes,
    [LostBonusStakes] AS lost_bonus_stakes,
    [WonBonusStakes] AS won_bonus_stakes,
    [CancelledBonusStakes] AS cancelled_bonus_stakes,
    [CancelledBonusAmount] AS cancelled_bonus_amount,
    [WonBonusAmount] AS won_bonus_amount,
    [RealWonBonusAmount] AS real_won_bonus_amount,
    [StakesTaken] AS stakes_taken,
    [BonusStakes] AS bonus_stakes
INTO #DebugLHF
FROM [CodereFrameworkBI_STG].[stg].[transaccionesplaytechmexico]
WHERE [TransactionDate] >= @DateIni
  AND [TransactionDate] <= @DateFin
  AND (@HasBetFilter = 0 OR [BetId] IN (SELECT bet_id FROM #BetIDList));

-- Full outer join
SELECT 
    ISNULL(d.bet_id, l.bet_id) AS bet_id,
    ISNULL(d.cust_bet_id, l.cust_bet_id) AS cust_bet_id,
    ISNULL(d.transaction_utc_date, l.transaction_utc_date) AS transaction_utc_date,
    ISNULL(d.transaction_date, l.transaction_date) AS transaction_date,
    CASE 
        WHEN d.bet_id IS NOT NULL AND l.bet_id IS NULL THEN 'SOLO_CALC'
        WHEN d.bet_id IS NULL AND l.bet_id IS NOT NULL THEN 'SOLO_LHF'
        ELSE 'AMBOS'
    END AS match_status,
    ISNULL(d.open_stakes,0) AS open_stakes_calc,
    ISNULL(l.open_stakes,0) AS open_stakes_lhf,
    ISNULL(d.open_stakes,0) - ISNULL(l.open_stakes,0) AS open_stakes_diff,
    ISNULL(d.lost_stakes,0) AS lost_stakes_calc,
    ISNULL(l.lost_stakes,0) AS lost_stakes_lhf,
    ISNULL(d.lost_stakes,0) - ISNULL(l.lost_stakes,0) AS lost_stakes_diff,
    ISNULL(d.won_stakes,0) AS won_stakes_calc,
    ISNULL(l.won_stakes,0) AS won_stakes_lhf,
    ISNULL(d.won_stakes,0) - ISNULL(l.won_stakes,0) AS won_stakes_diff,
    ISNULL(d.cancelled_stakes,0) AS cancelled_stakes_calc,
    ISNULL(l.cancelled_stakes,0) AS cancelled_stakes_lhf,
    ISNULL(d.cancelled_stakes,0) - ISNULL(l.cancelled_stakes,0) AS cancelled_stakes_diff,
    ISNULL(d.won_amount,0) AS won_amount_calc,
    ISNULL(l.won_amount,0) AS won_amount_lhf,
    ISNULL(d.won_amount,0) - ISNULL(l.won_amount,0) AS won_amount_diff,
    ISNULL(d.real_won_amount,0) AS real_won_amount_calc,
    ISNULL(l.real_won_amount,0) AS real_won_amount_lhf,
    ISNULL(d.real_won_amount,0) - ISNULL(l.real_won_amount,0) AS real_won_amount_diff,
    ISNULL(d.cancelled_amount,0) AS cancelled_amount_calc,
    ISNULL(l.cancelled_amount,0) AS cancelled_amount_lhf,
    ISNULL(d.cancelled_amount,0) - ISNULL(l.cancelled_amount,0) AS cancelled_amount_diff,
    ISNULL(d.open_bonus_stakes,0) AS open_bonus_stakes_calc,
    ISNULL(l.open_bonus_stakes,0) AS open_bonus_stakes_lhf,
    ISNULL(d.open_bonus_stakes,0) - ISNULL(l.open_bonus_stakes,0) AS open_bonus_stakes_diff,
    ISNULL(d.lost_bonus_stakes,0) AS lost_bonus_stakes_calc,
    ISNULL(l.lost_bonus_stakes,0) AS lost_bonus_stakes_lhf,
    ISNULL(d.lost_bonus_stakes,0) - ISNULL(l.lost_bonus_stakes,0) AS lost_bonus_stakes_diff,
    ISNULL(d.won_bonus_stakes,0) AS won_bonus_stakes_calc,
    ISNULL(l.won_bonus_stakes,0) AS won_bonus_stakes_lhf,
    ISNULL(d.won_bonus_stakes,0) - ISNULL(l.won_bonus_stakes,0) AS won_bonus_stakes_diff,
    ISNULL(d.cancelled_bonus_stakes,0) AS cancelled_bonus_stakes_calc,
    ISNULL(l.cancelled_bonus_stakes,0) AS cancelled_bonus_stakes_lhf,
    ISNULL(d.cancelled_bonus_stakes,0) - ISNULL(l.cancelled_bonus_stakes,0) AS cancelled_bonus_stakes_diff,
    ISNULL(d.cancelled_bonus_amount,0) AS cancelled_bonus_amount_calc,
    ISNULL(l.cancelled_bonus_amount,0) AS cancelled_bonus_amount_lhf,
    ISNULL(d.cancelled_bonus_amount,0) - ISNULL(l.cancelled_bonus_amount,0) AS cancelled_bonus_amount_diff,
    ISNULL(d.won_bonus_amount,0) AS won_bonus_amount_calc,
    ISNULL(l.won_bonus_amount,0) AS won_bonus_amount_lhf,
    ISNULL(d.won_bonus_amount,0) - ISNULL(l.won_bonus_amount,0) AS won_bonus_amount_diff,
    ISNULL(d.real_won_bonus_amount,0) AS real_won_bonus_amount_calc,
    ISNULL(l.real_won_bonus_amount,0) AS real_won_bonus_amount_lhf,
    ISNULL(d.real_won_bonus_amount,0) - ISNULL(l.real_won_bonus_amount,0) AS real_won_bonus_amount_diff,
    ISNULL(d.stakes_taken,0) AS stakes_taken_calc,
    ISNULL(l.stakes_taken,0) AS stakes_taken_lhf,
    ISNULL(d.stakes_taken,0) - ISNULL(l.stakes_taken,0) AS stakes_taken_diff,
    ISNULL(d.bonus_stakes,0) AS bonus_stakes_calc,
    ISNULL(l.bonus_stakes,0) AS bonus_stakes_lhf,
    ISNULL(d.bonus_stakes,0) - ISNULL(l.bonus_stakes,0) AS bonus_stakes_diff
FROM #DebugAggregated d
FULL OUTER JOIN #DebugLHF l
    ON d.bet_id = l.bet_id
    AND d.cust_bet_id = l.cust_bet_id
    AND d.transaction_utc_date = l.transaction_utc_date
ORDER BY ISNULL(d.bet_id, l.bet_id);

/*==============================================================================
  SECCION 9: Solo descuadres (diff != 0)
==============================================================================*/

PRINT '========== SECCION 9: Solo descuadres ==========';

SELECT * FROM (
    SELECT 
        ISNULL(d.bet_id, l.bet_id) AS bet_id,
        ISNULL(d.cust_bet_id, l.cust_bet_id) AS cust_bet_id,
        ISNULL(d.transaction_utc_date, l.transaction_utc_date) AS transaction_utc_date,
        ISNULL(d.transaction_date, l.transaction_date) AS transaction_date,
        CASE 
            WHEN d.bet_id IS NOT NULL AND l.bet_id IS NULL THEN 'SOLO_CALC'
            WHEN d.bet_id IS NULL AND l.bet_id IS NOT NULL THEN 'SOLO_LHF'
            ELSE 'AMBOS'
        END AS match_status,
        ISNULL(d.open_stakes,0) - ISNULL(l.open_stakes,0) AS open_stakes_diff,
        ISNULL(d.lost_stakes,0) - ISNULL(l.lost_stakes,0) AS lost_stakes_diff,
        ISNULL(d.won_stakes,0) - ISNULL(l.won_stakes,0) AS won_stakes_diff,
        ISNULL(d.cancelled_stakes,0) - ISNULL(l.cancelled_stakes,0) AS cancelled_stakes_diff,
        ISNULL(d.won_amount,0) - ISNULL(l.won_amount,0) AS won_amount_diff,
        ISNULL(d.real_won_amount,0) - ISNULL(l.real_won_amount,0) AS real_won_amount_diff,
        ISNULL(d.cancelled_amount,0) - ISNULL(l.cancelled_amount,0) AS cancelled_amount_diff,
        ISNULL(d.open_bonus_stakes,0) - ISNULL(l.open_bonus_stakes,0) AS open_bonus_stakes_diff,
        ISNULL(d.lost_bonus_stakes,0) - ISNULL(l.lost_bonus_stakes,0) AS lost_bonus_stakes_diff,
        ISNULL(d.won_bonus_stakes,0) - ISNULL(l.won_bonus_stakes,0) AS won_bonus_stakes_diff,
        ISNULL(d.cancelled_bonus_stakes,0) - ISNULL(l.cancelled_bonus_stakes,0) AS cancelled_bonus_stakes_diff,
        ISNULL(d.cancelled_bonus_amount,0) - ISNULL(l.cancelled_bonus_amount,0) AS cancelled_bonus_amount_diff,
        ISNULL(d.won_bonus_amount,0) - ISNULL(l.won_bonus_amount,0) AS won_bonus_amount_diff,
        ISNULL(d.real_won_bonus_amount,0) - ISNULL(l.real_won_bonus_amount,0) AS real_won_bonus_amount_diff,
        ISNULL(d.stakes_taken,0) - ISNULL(l.stakes_taken,0) AS stakes_taken_diff,
        ISNULL(d.bonus_stakes,0) - ISNULL(l.bonus_stakes,0) AS bonus_stakes_diff
    FROM #DebugAggregated d
    FULL OUTER JOIN #DebugLHF l
        ON d.bet_id = l.bet_id
        AND d.cust_bet_id = l.cust_bet_id
        AND d.transaction_utc_date = l.transaction_utc_date
) cmp
WHERE open_stakes_diff <> 0
   OR lost_stakes_diff <> 0
   OR won_stakes_diff <> 0
   OR cancelled_stakes_diff <> 0
   OR won_amount_diff <> 0
   OR real_won_amount_diff <> 0
   OR cancelled_amount_diff <> 0
   OR open_bonus_stakes_diff <> 0
   OR lost_bonus_stakes_diff <> 0
   OR won_bonus_stakes_diff <> 0
   OR cancelled_bonus_stakes_diff <> 0
   OR cancelled_bonus_amount_diff <> 0
   OR won_bonus_amount_diff <> 0
   OR real_won_bonus_amount_diff <> 0
   OR stakes_taken_diff <> 0
   OR bonus_stakes_diff <> 0
ORDER BY bet_id;

/*==============================================================================
  LIMPIEZA
==============================================================================*/

IF OBJECT_ID('tempdb..#BetIDList') IS NOT NULL DROP TABLE #BetIDList;
IF OBJECT_ID('tempdb..#DebugAuxBetIDs') IS NOT NULL DROP TABLE #DebugAuxBetIDs;
IF OBJECT_ID('tempdb..#DebugAllChildTransactions') IS NOT NULL DROP TABLE #DebugAllChildTransactions;
IF OBJECT_ID('tempdb..#DebugDoubleEntry') IS NOT NULL DROP TABLE #DebugDoubleEntry;
IF OBJECT_ID('tempdb..#DebugAggregated') IS NOT NULL DROP TABLE #DebugAggregated;
IF OBJECT_ID('tempdb..#DebugLHF') IS NOT NULL DROP TABLE #DebugLHF;

PRINT 'DEBUG COMPLETADO';
PRINT 'Flujo: Raw (1,2) -> Cadena recursiva (3) -> Bloques (4) -> Union (5) -> Agregacion (6) -> Reconciliacion (7) -> Comparacion LHF (8) -> Descuadres (9)';
