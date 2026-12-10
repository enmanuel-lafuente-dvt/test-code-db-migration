USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  View [etl].[vTransactions]    Script Date: 07/07/2026 13:30:41 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO






CREATE VIEW [etl].[vTransactions]
AS 


select 
 t.[BetslipId]
,t.[BetId]
,t.[CustBetId]
,t.[TransactionUtcDate]
,t.[CodTipoBono]
,t.[TipoBono]
,t.[StakesTaken]
,t.[BonusStakes]
,t.[CashoutTaken]
,t.[BonusBalanceTaken]
,t.[OpenStakes]
,t.[LostStakes]
,t.[WonStakes]
,t.[CancelledStakes]
,t.[WonAmount]
,t.[CancelledAmount]
,t.[RealWonAmount]
,t.[OpenBonusStakes]
,t.[LostBonusStakes]
,t.[WonBonusStakes]
,t.[CancelledBonusStakes]
,t.[WonBonusAmount]
,t.[CancelledBonusAmount]
,t.[RealWonBonusAmount]
,t.[$sq_execution_id]

from 
(
/* TOMADA DE APUESTA */
select t.[betslip_id] as [BetslipId]
	, t.[bet_id] as [BetId]
	, t.[cust_id] as [CustBetId]
	, t.[TransactionUtcDate] as [TransactionUtcDate]

	, case when pb.[bonus_stake_used] <> 0.0 then 1/* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 2
		   else 0 end [CodTipoBono]

	, case when pb.[bonus_stake_used] <> 0.0 then 'FREEBET' /* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 'BONUS_BALANCE'
		   else 'N/A' end [TipoBono]

	, null as [StakesTaken]
	, null as [BonusStakes]
	, null as [CashoutTaken]
	, null as [BonusBalanceTaken]
	, (pb.[stake]-pb.[bonus_bal_stake])*100.0 as [OpenStakes]
	, null as [LostStakes]
	, null as [WonStakes]
	, null as [CancelledStakes]
	, null as [WonAmount]
	, null as [CancelledAmount]
	, null as [RealWonAmount]
	, case when pb.[bonus_stake_used] <> 0 then pb.[bonus_stake_used]*100.0 else null end as [OpenBonusStakes]
	, null as [LostBonusStakes]
	, null as [WonBonusStakes]
	, null as [CancelledBonusStakes]
	, null as [WonBonusAmount]
	, null as [CancelledBonusAmount]
	, null as [RealWonBonusAmount]
	, pb.[$sq_execution_id]

FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
JOIN [etl].[AllChildTransactions] t WITH(NOLOCK)
ON(
	pb.[bet_id] = t.[bet_id] 
	and pb.[leg_no] = t.[leg_no] 
	and pb.[part_no] = t.[part_no] 
	and pb.[cust_id] = t.[cust_id]
	and t.[OrderId] = 0
	)

union all

/* RESOLUCION, COMPENSAR APUESTA ABIERTA SI ES PRIMERA RESOLUCION*/

select t.[betslip_id] as [BetslipId]
	, t.[bet_id] as [BetId]
	, t.[cust_id] as [CustBetId]
	, t.[TransactionUtcDate] as [TransactionUtcDate]

	, case when pb.[bonus_stake_used] <> 0.0 then 1/* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 2
		   else 0 end [CodTipoBono]

	, case when pb.[bonus_stake_used] <> 0.0 then 'FREEBET' /* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 'BONUS_BALANCE'
		   else 'N/A' end [TipoBono]

	, (pb.[stake]-pb.[bonus_bal_stake])*100.0 as [StakesTaken]
	, case when pb.[bonus_stake_used] <> 0 then pb.[bonus_stake_used]*100.0 else null end as [BonusStakes]
	, case when sb.[cash_out_stake] > 0 then sb.[cash_out_win]*100.0 else null end [CashoutTaken]
	, case when pb.[bonus_bal_stake] <> 0 then pb.[bonus_bal_stake]*100.0 else null end as [BonusBalanceTaken]

	, case when t.[OrderId] = 1 then -(pb.[stake]-pb.[bonus_bal_stake])*100.0 else null end as [OpenStakes]
	, case when sb.[num_lines_lose] > 0 then ((sb.[num_lines_lose]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 else null end as [LostStakes]

	-- INICIO [BAUBIAADD2613]
	--, case when sb.[num_lines_win] > 0 then ((sb.[num_lines_win]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 
	--	   when sb.[cash_out_stake] > 0 then sb.[cash_out_stake]*100.0 
	--	   when sb.[cash_ret] > 0 then (pb.[stake]-pb.[bonus_bal_stake])*100.0 else null end as [WonStakes]
	, case when sb.[cash_ret] > 0 and sb.[num_lines_win] = 0 and sb.[num_lines_lose] = 0 and sb.[num_lines_void] = 0 and sb.[cash_out_stake] =0 then (pb.[stake]-pb.[bonus_bal_stake])*100.0
	       when sb.[num_lines_win] > 0 then ((sb.[num_lines_win]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 
		   when sb.[cash_out_stake] > 0 then sb.[cash_out_stake]*100.0 
		else null end as [WonStakes]
	-- FIN [BAUBIAADD2613]

	, case when sb.[num_lines_void] > 0 then ((sb.[num_lines_void]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 else null end as [CancelledStakes]
	--, -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 as [WonAmount]
	
	, case when sb.[cash_ret] > 0 and sb.[num_lines_win] = 0 and sb.[num_lines_lose] = 0 and sb.[num_lines_void] = 0 and sb.[cash_out_stake] = 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0
		   when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
		case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
		   case when sb.[cash_out_stake] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*con cancelación anticipada*/
		        /*BUG: 20210818: CAMBIAR STAKE POR BONUS_STAKE (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[stake])*/
				else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[bonus_stake_used])*100.0 end /*sin cancelación anticipada*/
		   else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 end /* ticket sin freebet*/
		else null end as [WonAmount]

	, -(sb.[cash_rfd]+sb.[token_rfd])*100.0 as [CancelledAmount]

	, case when sb.[cash_ret] > 0 and sb.[num_lines_win] = 0 and sb.[num_lines_lose] = 0 and sb.[num_lines_void] = 0 and sb.[cash_out_stake] = 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0
		   when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
		case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
		     case when sb.[cash_out_stake] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*Cashout -> Cancelacion anticipada sin resoluciones.*/
		          else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 end /*sin cancelación anticipada*/
		     else /* ticket sin freebet*/
				 case when sb.[cash_out_stake] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*con cancelación anticipada*/
				 else /*sin cancelación anticipada*/ 
				 -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+-/*Participacion premiada = WonStake*/
													 (case when sb.[num_lines_win] > 0 then ((sb.[num_lines_win]*pb.[stake_per_line])-pb.[bonus_bal_stake])
														   when sb.[cash_out_stake] > 0 then sb.[cash_out_stake] else 0.0 end))*100.0 end
		     end
		   else null end as [RealWonAmount]

	, case when t.[OrderId] = 1 then (case when pb.[bonus_stake_used] <> 0 then -pb.[bonus_stake_used]*100.0 else null end) else null end as [OpenBonusStakes]
	, case when sb.[num_lines_lose] > 0 then (case when pb.[bonus_stake_used] <> 0 then (pb.[bonus_stake_used]/sb.[num_lines])*sb.[num_lines_lose]*100.0 else null end) else null end as [LostBonusStakes]
	, case when sb.[num_lines_win] > 0 then (case when pb.[bonus_stake_used] <> 0 then (pb.[bonus_stake_used]/sb.[num_lines])*sb.[num_lines_win]*100.0 else null end) else null end as [WonBonusStakes]
	, case when sb.[num_lines_void] > 0 then (case when pb.[bonus_stake_used] <> 0 then (pb.[bonus_stake_used]/sb.[num_lines])*sb.[num_lines_void]*100.0 else null end) else null end as [CancelledBonusStakes]
	--, case when pb.[bonus_stake_used] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 else null end as [WonBonusAmount]
	
	--, case when sb.[num_lines_win] > 0 then
	--			case when pb.[bonus_stake_used] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+sb.[cash_out_stake]-pb.[bonus_stake_used])*100.0 else null end 
	--  else null end as [WonBonusAmount]

	--, case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
	--	   case when sb.[cash_out_stake] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*con cancelación anticipada*/
	--	        else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[stake])*100.0 end /*sin cancelación anticipada*/
	--	   else null end /* ticket sin freebet*/ as [WonBonusAmount]

	, case when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
		case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
		   case when sb.[cash_out_stake] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*con cancelación anticipada*/
		        else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[bonus_stake_used])*100.0 end /*sin cancelación anticipada*/
		   else null end /* ticket sin freebet*/
		else null end as [WonBonusAmount]

	, case when pb.[bonus_stake_used] <> 0 then -(sb.[token_rfd])*100.0 else null end as [CancelledBonusAmount]
	, case when sb.[num_lines_win] > 0 then
				case when pb.[bonus_stake_used] <> 0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 else null end 
		else null end as [RealWonBonusAmount]

	, pb.[$sq_execution_id]
FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
JOIN [etl].[AllChildTransactions] t WITH(NOLOCK)
ON(
	sb.[bet_id] = t.[bet_id] 
	and sb.[leg_no] = t.[leg_no] 
	and sb.[part_no] = t.[part_no] 
	and sb.[cust_id] = t.[cust_id]
	and sb.[OrderId] = t.[OrderId]
	)	
JOIN [genbet_stg].[placed_bets] pb WITH(NOLOCK)	
ON(
	pb.[bet_id] = sb.[bet_id] 
	and pb.[leg_no] = sb.[leg_no] 
	and pb.[part_no] = sb.[part_no] 
	and pb.[cust_id] = sb.[cust_id]
	)	

union all

/* COMPENSAR RESOLUCION */

select t.[betslip_id] as [BetslipId]
	, t.[bet_id] as [BetId]
	, t.[cust_id] as [CustBetId]
	, t.[TransactionUtcDate] as [TransactionUtcDate]

	, case when pb.[bonus_stake_used] <> 0.0 then 1/* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 2
		   else 0 end [CodTipoBono]

	, case when pb.[bonus_stake_used] <> 0.0 then 'FREEBET' /* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 'BONUS_BALANCE'
		   else 'N/A' end [TipoBono]

	, null as [StakesTaken]
	, null as [BonusStakes]
	, null as [CashoutTaken]
	, null as [BonusBalanceTaken]

	, null as [OpenStakes]
	, case when sb.[num_lines_lose] > 0 then -((sb.[num_lines_lose]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 else null end as [LostStakes]
	, case when sb.[num_lines_win] > 0  then -((sb.[num_lines_win]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 when sb.[cash_out_stake] > 0.0 then -sb.[cash_out_stake] else null end as [WonStakes]
	, case when sb.[num_lines_void] > 0 then -((sb.[num_lines_void]*pb.[stake_per_line])-pb.[bonus_bal_stake])*100.0 else null end as [CancelledStakes]
	
	, case when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
		case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
		   case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*con cancelación anticipada*/
		        else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[stake]/*+pb.[bonus_stake_used]*/)*100.0 end /*sin cancelación anticipada*/
		   else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 end /* ticket sin freebet*/
		else null end as [WonAmount]

	--, (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 as [WonAmount]
	--, case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[stake]-pb.[bonus_stake_used])*100.0 
	--	   else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 end as [WonAmount]

	, (sb.[cash_rfd]+sb.[token_rfd])*100.0 as [CancelledAmount]
	--, case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 
	--	   when (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]- /*Participacion premiada = WonStake*/
	--											 (case when sb.[num_lines_win] > 0 then sb.[num_lines_win]*pb.[stake_per_line]
	--												   when sb.[cash_out_stake] > 0 then sb.[cash_out_stake] else 0.0 end)
	--	   )*100.0
	--	   else null end as [RealWonAmount]

	, case when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
		case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
		     case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*Cashout -> Cancelacion anticipada sin resoluciones.*/
		          else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 end /*sin cancelación anticipada*/
		     else /* ticket sin freebet*/
				 case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 /*con cancelación anticipada*/
				 else /*sin cancelación anticipada*/ 
				 (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]-/*Participacion premiada = WonStake*/
													 (case when sb.[num_lines_win] > 0 then sb.[num_lines_win]*pb.[stake_per_line]
														   when sb.[cash_out_stake] > 0 then sb.[cash_out_stake] else 0.0 end) )*100.0 end
		     end
		   else null end as [RealWonAmount]


	, null as [OpenBonusStakes]
	, case when sb.[num_lines_lose] > 0 then (case when pb.[bonus_stake_used] <> 0 then (-pb.[bonus_stake_used]/sb.[num_lines])*sb.[num_lines_lose]*100.0 else null end) else null end as [LostBonusStakes]
	, case when sb.[num_lines_win] > 0 then (case when pb.[bonus_stake_used] <> 0 then (-pb.[bonus_stake_used]/sb.[num_lines])*sb.[num_lines_win]*100.0 else null end) else null end as [WonBonusStakes]
	, case when sb.[num_lines_void] > 0 then (case when pb.[bonus_stake_used] <> 0 then (-pb.[bonus_stake_used]/sb.[num_lines])*sb.[num_lines_void]*100.0 else null end) else null end as [CancelledBonusStakes]
	
	--, case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 else null end as [WonBonusAmount]
	--, case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[stake]-pb.[bonus_stake_used])*100.0 else null end as [WonBonusAmount]
	, case when sb.[num_lines_win] > 0 then
				case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+sb.[cash_out_stake]-pb.[bonus_stake_used])*100.0 else null end 
	  else null end as [WonBonusAmount]

	, case when pb.[bonus_stake_used] <> 0 then (sb.[token_rfd])*100.0 else null end as [CancelledBonusAmount]

	--, case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 else null end as [RealWonBonusAmount]
	, case when sb.[num_lines_win] > 0 then
				case when pb.[bonus_stake_used] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0 else null end 
		else null end as [RealWonBonusAmount]

	, pb.[$sq_execution_id]
FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
JOIN [etl].[AllChildTransactions] t WITH(NOLOCK)
ON(
	    sb.[bet_id] = t.[bet_id] 
	and sb.[leg_no] = t.[leg_no] 
	and sb.[part_no] = t.[part_no] 
	and sb.[cust_id] = t.[cust_id]
	and sb.[OrderId] = t.[RefOrderId]
	)	
JOIN [genbet_stg].[placed_bets] pb WITH(NOLOCK)	
ON(
	    pb.[bet_id] = sb.[bet_id] 
	and pb.[leg_no] = sb.[leg_no] 
	and pb.[part_no] = sb.[part_no] 
	and pb.[cust_id] = sb.[cust_id]
	)	
	
) t
	  

GO


