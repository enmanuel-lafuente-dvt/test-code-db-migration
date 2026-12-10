USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_3]    Script Date: 06/07/2026 10:50:52 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO



CREATE procedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_3]
	@CreacionUtcDate datetime
as
Begin

	IF OBJECT_ID('aux.TicketsCabeceraPlaytech_3', 'U') IS NULL
		Begin

			CREATE TABLE [aux].[TicketsCabeceraPlaytech_3](
				[bet_id] [bigint] NOT NULL,
				[PremioPotencial] [decimal](38, 4) NULL,
				[MultiplicadorInicial] [decimal](38, 6) NULL,
				[NumEvents] [int] NULL,
				[NumLegs] [int] NULL,
				[NumberSport] [int] NULL,
				[SportCode] [int] NULL,
				[SportIdBgt_genbet] [bigint] NULL
			) ON [PRIMARY]
		End

	Truncate Table aux.TicketsCabeceraPlaytech_3 
	insert Into aux.TicketsCabeceraPlaytech_3 ( bet_id, PremioPotencial, MultiplicadorInicial, NumEvents, NumLegs, NumberSport, SportCode, SportIdBgt_genbet)
	SELECT aux.[bet_id]
		,SUM(aux.[stake_per_line] * aux.[dec_prc]) as [PremioPotencial]

		/*BUG 20210818: CALCULO DE CUOTA FINAL. ACUMUALDAS SE MULTIPLICAN, SIMPLES SE SUMAN, RESTO MEDIA*/
		,CAST(case when MIN(btc.[NumPronComb]) = 1 and COUNT(*) = 1 then SUM(aux.[dec_prc])
		 else 
			case when MIN(btc.[NumPronComb]) = COUNT(DISTINCT aux.[ev_id]) and MIN(btc.[NumPronComb]) > 1 and MIN(aux.[num_lines]) < 2 then /*ACUMULADA SE MULTIPLICA LAS CUOTAS PARA EL RESTO SE SUMAN */
			COALESCE(EXP(SUM(LOG(ABS(NULLIF(aux.[dec_prc],0.0))))),0.0)
			else AVG(aux.[dec_prc]) end
		 end AS DECIMAL(38,6)) as [MultiplicadorInicial]
		--,SUM(aux.[stake_per_line] * aux.[dec_prc]) / SUM(aux.[stake_per_line]) as [MultiplicadorInicial]

		,COUNT(DISTINCT aux.[ev_id]) as [NumEvents]
		,COUNT(*) as [NumLegs]
		,COUNT(DISTINCT aux.[sport_code]) as [NumberSport]

		-- Jesus Blanco 10/08/2021
		-- A petición de Traders  y para igualar con BGT, el deporte de GenBet 'Apuestas Especiales' se renombra como 'Cuotas Especiales'
		,case when MIN(aux.[sport_code]) = 'SPEC' then 40 else MIN(ts.[SportCode]) end as [SportCode]
		,case when MIN(aux.[sport_code]) = 'SPEC' then 1844138800 else MIN(ts.[SportIdBgt_genbet]) end as [SportIdBgt_genbet]
		--,MIN(ts.[SportCode]) as [SportCode]
		--,MIN(ts.[SportIdBgt_genbet]) as [SportIdBgt_genbet]
		FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
		LEFT JOIN [stg].[TraduccionSports] ts WITH(NOLOCK)
			ON( aux.[sport_code] = ts.[SportCodePlaytech] )
		LEFT JOIN [genbet_stg].[bet_type_codes] btc WITH(NOLOCK)
			ON( aux.[bet_type] = btc.[code] )
		Inner Join aux.TicketsCabeceraPlaytech_1 pb with(nolock)
			on pb.IdTicket = aux.[bet_id]
		GROUP BY aux.[bet_id]


	IF OBJECT_ID('aux.TicketsCabeceraPlaytech_4', 'U') IS NULL
	Begin

		CREATE TABLE [aux].[TicketsCabeceraPlaytech_4](
			[FechaUtcResolucion] [datetime] NOT NULL,
			[IsPayback] [int] NOT NULL,
			[LostStakes] [decimal](33, 2) NULL,
			[WonStakes] [decimal](33, 2) NULL,
			[CancelledStakes] [decimal](33, 2) NULL,
			[WonAmount] [decimal](25, 2) NULL,
			[RealWonAmount] [decimal](35, 2) NULL,
			[CancelledAmount] [decimal](23, 2) NULL,
			[BonoCancelledAmount] [decimal](22, 2) NOT NULL,
			[FreeBetCancelledAmount] [decimal](22, 2) NOT NULL,
			[CashoutWonAmount] [decimal](22, 2) NOT NULL,
			[BonoWonAmount] [decimal](22, 2) NOT NULL,
			[IdTicket] [bigint] NOT NULL
		) ON [PRIMARY]
	End


	Truncate  Table aux.TicketsCabeceraPlaytech_4
	Insert Into aux.TicketsCabeceraPlaytech_4 (FechaUtcResolucion, IsPayback, LostStakes, WonStakes, CancelledStakes, WonAmount, RealWonAmount
		, CancelledAmount, BonoCancelledAmount, FreeBetCancelledAmount, CashoutWonAmount, BonoWonAmount, IdTicket)
	SELECT sb.[settled_at] as [FechaUtcResolucion]
		,case when ISNULL(sb.[cash_out_stake],0.0)+ISNULL(sb.[cash_out_win],0.0) > 0 then 1 else 0 end as [IsPayback]
		, case when sb.[num_lines_lose] > 0 then ISNULL(sb.[num_lines_lose],0.0)*ISNULL(pb.[stake_per_line],0) else null end as [LostStakes]
		, case when sb.[num_lines_win] > 0 then ISNULL(sb.[num_lines_win],0.0)*ISNULL(pb.[stake_per_line],0) 
			   when sb.[cash_out_stake] > 0 then ISNULL(sb.[cash_out_stake],0.0) else null end as [WonStakes]
		, case when sb.[num_lines_void] > 0 then ISNULL(sb.[num_lines_void],0.0)*ISNULL(pb.[stake_per_line],0.0) else null end as [CancelledStakes]
		--, -(ISNULL(sb.[cash_ret],0.0)-ISNULL(sb.[cash_rfd],0.0)+ISNULL(sb.[cash_out_win],0.0)) as [WonAmount]
		, case when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
			case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
			   case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*con cancelación anticipada*/
					else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[bonus_stake_used]) end /*sin cancelación anticipada*/
			   else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) end /* ticket sin freebet*/
			else null end as [WonAmount]

		, case when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
			case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
					case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*Cashout -> Cancelacion anticipada sin resoluciones.*/
						else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) end /*sin cancelación anticipada*/
					else /* ticket sin freebet*/
						case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*con cancelación anticipada*/
						else /*sin cancelación anticipada*/ 
						(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+-/*Participacion premiada = WonStake*/
															(case when sb.[num_lines_win] > 0 then ((sb.[num_lines_win]*pb.[stake_per_line])-pb.ImporteBalanceBonoUsado)
																when sb.[cash_out_stake] > 0 then sb.[cash_out_stake] else 0.0 end)) end
					end
				else null end as [RealWonAmount]
		, ISNULL(sb.[cash_rfd],0.0)+ISNULL(sb.[token_rfd],0.0) as [CancelledAmount]
		, ISNULL(sb.[bonus_bal_refund],0.0) as [BonoCancelledAmount]
		, ISNULL(sb.[token_rfd],0.0) as [FreeBetCancelledAmount]
		, ISNULL(sb.[cash_out_win],0.0) as [CashoutWonAmount]
		, ISNULL(sb.[bb_ret],0.0) as [BonoWonAmount]
		, pb.IdTicket
		FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
		Inner Join aux.TicketsCabeceraPlaytech_1 pb with(nolock)
			on pb.IdTicket = sb.[bet_id] and pb.[leg_no] = sb.[leg_no]
			and pb.[part_no] = sb.[part_no] and pb.CustBetId = sb.[cust_id]
		WHERE sb.[leg_no] = 0 
				AND sb.[part_no] = 0
				AND sb.[settled_at] = (
					SELECT MAX(sb2.[settled_at]) 
					FROM [genbet_stg].[settled_bets] sb2 WITH(NOLOCK)
				    WHERE sb2.[leg_no] = 0 AND sb2.[part_no] = 0
					and pb.IdTicket = sb2.[bet_id] and pb.[leg_no] = sb2.[leg_no]
					and pb.[part_no] = sb2.[part_no] and pb.CustBetId = sb2.[cust_id]
					)
End
GO


