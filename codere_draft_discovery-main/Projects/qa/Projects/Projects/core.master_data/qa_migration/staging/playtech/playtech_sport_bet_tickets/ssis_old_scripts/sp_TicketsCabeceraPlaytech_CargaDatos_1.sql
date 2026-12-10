USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_1]    Script Date: 06/07/2026 10:50:33 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO




CREATE Procedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_1] 
@CreacionUtcDate datetime
as
Begin 

	IF OBJECT_ID('aux.TicketsCabeceraPlaytech_1', 'U') IS NULL
	Begin

		CREATE TABLE [aux].[TicketsCabeceraPlaytech_1](
			[FechaEmisionUtc] [datetime] NOT NULL,
			[FechaModificacionUtc] [datetime] NULL,
			[ImporteApostadoTicket] [decimal](22, 2) NULL,
			[IdTicket] [bigint] NOT NULL,
			[CustBetId] [bigint] NOT NULL,
			[BetSlipId] [bigint] NOT NULL,
			[CodTipoBono] [int] NOT NULL,
			[TipoBono] [varchar](13) NOT NULL,
			[ImporteBalanceBonoUsado] [decimal](22, 2) NULL,
			[ImporteFreeBetUsado] [decimal](22, 2) NULL,
			[X] [int] NULL,
			[IsFreeBet] [bit] NULL,
			[NumeroApuestasUnitarias] [int] NULL,
			[$sq_execution_id] [int] NULL,
			[leg_no] [int] NOT NULL,
			[part_no] [int] NOT NULL,
			[stake_per_line] decimal(22,2),
			[bonus_stake_used] decimal(22,2),
			[is_inplay] nvarchar(1)
		) ON [PRIMARY]
	End

	Truncate Table aux.TicketsCabeceraPlaytech_1

	Insert Into aux.TicketsCabeceraPlaytech_1 (FechaEmisionUtc, FechaModificacionUtc, ImporteApostadoTicket, IdTicket, CustBetId
		, BetSlipId, CodTipoBono, TipoBono, ImporteBalanceBonoUsado, ImporteFreeBetUsado, X, IsFreeBet, NumeroApuestasUnitarias
		, [$sq_execution_id], leg_no, part_no, stake_per_line, bonus_stake_used, is_inplay )
	select
	 pb.[cr_date] as [FechaEmisionUtc]
		, pb.[modification_bets_date] as [FechaModificacionUtc]
		, pb.[stake] as [ImporteApostadoTicket]
		, pb.[bet_id] as [IdTicket]
		, pb.[cust_id] as [CustBetId]
		, pb.[betslip_id] as [BetSlipId]
	
		, case when pb.[bonus_stake_used] <> 0.0 then 1/* ticket con freebet*/
			   when pb.[bonus_bal_stake] <> 0.0 then 2
			   else 0 end [CodTipoBono]

		, case when pb.[bonus_stake_used] <> 0.0 then 'FREEBET' /* ticket con freebet*/
			   when pb.[bonus_bal_stake] <> 0.0 then 'BONUS_BALANCE'
			   else 'N/A' end [TipoBono]

		, (pb.[bonus_bal_stake]) as [ImporteBalanceBonoUsado]
		, (pb.[bonus_stake_used]) as [ImporteFreeBetUsado]
		, btc.[NumPronComb] as [X]
		, CAST(CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 ELSE 0 END as bit) as [IsFreeBet]
		, pb.[num_lines] as [NumeroApuestasUnitarias]
		, pb.[$sq_execution_id]
		, pb.leg_no, pb.part_no
		, pb.stake_per_line, pb.bonus_stake_used
		, pb.is_inplay
	FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
		LEFT JOIN [genbet_stg].[bet_type_codes] btc WITH(NOLOCK)
		ON( pb.[bet_type] = btc.[code] )
	where (pb.[cr_date] >= @CreacionUtcDate
		OR pb.[modification_bets_date] >= @CreacionUtcDate)
		AND pb.[leg_no] = 0
		AND pb.[part_no] = 0
		AND pb.[bet_status] <> 'X' -- QUITAR LAS CANCELADAS DEL SISTEMA
		AND (pb.[stake]-pb.[bonus_bal_stake]) <> 0.0 --QUITAR TICKETS CON TOTAL DE STAKE CON BONUS BALANCE (JUEGO CON EL SALDO DEL BONO DEL CLIENTE)
End
GO


