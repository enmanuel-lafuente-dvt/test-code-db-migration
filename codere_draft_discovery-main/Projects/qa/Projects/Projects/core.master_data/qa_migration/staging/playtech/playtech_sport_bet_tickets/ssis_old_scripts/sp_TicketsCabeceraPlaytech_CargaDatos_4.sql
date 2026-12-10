USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_4]    Script Date: 06/07/2026 10:51:01 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO



create procedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_4]
	@CreacionUtcDate datetime
as
Begin

	IF OBJECT_ID('aux.TicketsCabeceraPlaytech_5', 'U') IS NULL
		Begin

			CREATE TABLE [aux].[TicketsCabeceraPlaytech_5](
				[CustBetId] [bigint] NOT NULL,
				[BetSlipId] [bigint] NOT NULL,
				[IdTicket] [bigint] NOT NULL,
				[FechaEmisionUtc] [datetime] NOT NULL,
				[FechaEmision] [datetime] NULL,
				[FechaEmisionLocal] [datetime] NULL,
				[FechaModificacionUtc] [datetime] NULL,
				[FechaModificacion] [datetime] NULL,
				[FechaModificacionLocal] [datetime] NULL,
				[FechaResolucionUtc] [datetime] NULL,
				[FechaResolucion] [datetime] NULL,
				[FechaResolucionLocal] [datetime] NULL,
				[FechaPagoUtc] [datetime] NULL,
				[FechaPago] [datetime] NULL,
				[FechaPagoLocal] [datetime] NULL,
				[MultiplicadorInicial] [decimal](38, 6) NULL,
				[MultiplicadorResolucion] [decimal](38, 13) NOT NULL,
				[CodTipoBono] [int] NOT NULL,
				[TipoBono] [varchar](13) NOT NULL,
				[ImporteTotalApostadoTicket] [decimal](22, 2) NULL,
				[ImporteApostadoTicket] [decimal](23, 2) NULL,
				[ImporteBalanceBonoUsado] [decimal](22, 2) NULL,
				[ImporteBonoUsado] [decimal](22, 2) NULL,
				[ImportePremio] [decimal](25, 2) NULL,
				[ImporteRealPremio] [decimal](35, 2) NULL,
				[ImporteCancelado] [decimal](23, 2) NULL,
				[ImporteCashoutWon] [decimal](22, 2) NULL,
				[ImporteBalanceBonoCancelado] [decimal](22, 2) NULL,
				[ImporteFreeBetCancelado] [decimal](22, 2) NULL,
				[ImporteBalanceBonoPremiado] [decimal](22, 2) NULL,
				[Status] [int] NOT NULL,
				[X] [int] NULL,
				[Y] [int] NULL,
				[Lineas] [int] NULL,
				[Selecciones] [int] NULL,
				[IsPayback] [bit] NULL,
				[IsFreeBet] [bit] NULL,
				[NumeroApuestasUnitarias] [int] NULL,
				[SportsId] [bigint] NULL,
				[NumberSports] [int] NULL,
				[IdClasificacionTicket] [tinyint] NULL,
				[IdDeporte] [int] NOT NULL,
				[NumIsLive] [int] NULL,
				[NumIsNotLive] [int] NULL,
				[CodProducto] [int] NOT NULL,
				[CodSubproducto] [int] NOT NULL,
				[$sq_execution_id] [int] NULL
			) ON [PRIMARY]
		End

	Truncate table aux.TicketsCabeceraPlaytech_5
	Insert Into aux.TicketsCabeceraPlaytech_5 ([CustBetId], [BetSlipId], [IdTicket], [FechaEmisionUtc], [FechaEmision]
		, [FechaEmisionLocal], [FechaModificacionUtc], [FechaModificacion]
		, [FechaModificacionLocal], [FechaResolucionUtc], [FechaResolucion]
		, [FechaResolucionLocal], [FechaPagoUtc], [FechaPago], [FechaPagoLocal]
		, [MultiplicadorInicial], [MultiplicadorResolucion], [CodTipoBono]
		, [TipoBono], [ImporteTotalApostadoTicket], [ImporteApostadoTicket]
		, [ImporteBalanceBonoUsado], [ImporteBonoUsado], [ImportePremio]
		, [ImporteRealPremio], [ImporteCancelado], [ImporteCashoutWon]
		, [ImporteBalanceBonoCancelado], [ImporteFreeBetCancelado]
		, [ImporteBalanceBonoPremiado], [Status], [X], [Y], [Lineas]
		, [Selecciones], [IsPayback], [IsFreeBet], [NumeroApuestasUnitarias]
		, [SportsId], [NumberSports], [IdClasificacionTicket], [IdDeporte]
		, [NumIsLive], [NumIsNotLive], [CodProducto], [CodSubproducto]
		, [$sq_execution_id])
	 SELECT
	t.[CustBetId]
	,t.[BetSlipId]
	,t.[IdTicket]

	-- FECHAS DE EMISION
	--==================
	,t.[FechaEmisionUtc]
	/* Fecha de Emision transformada a España-Hora Servidor Apuestas*/
	,(Select DATEADD(MINUTE,(case when t.[FechaEmisionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaEmisionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaEmisionUtc])   
		From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
			 where year(t.[FechaEmisionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105) as [FechaEmision]
	/* Fecha de Emision transformada a hora Mexico*/
	,(Select DATEADD(HOUR,
			   (select DATEDIFF(hour,t.[FechaEmisionUtc],(Select DATEADD(MINUTE,(case when t.[FechaEmisionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaEmisionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaEmisionUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaEmisionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105)))
				,
				(Select DATEADD(MINUTE,-(case when t.[FechaEmisionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaEmisionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaEmisionUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaEmisionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 13))
				) as [FechaEmisionLocal]			

	-- FECHAS DE MODIFICACION
	--=======================
	,t.[FechaModificacionUtc]
	/* Fecha de Modificacion transformada a España-Hora Servidor Apuestas*/
	,(Select DATEADD(MINUTE,(case when t.[FechaModificacionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaResolucionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaModificacionUtc])   
			  From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaModificacionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105) as [FechaModificacion]
	 /* Fecha de Modificacion transformada a hora Mexico*/
	,(Select DATEADD(HOUR,
			 (select DATEDIFF(hour,t.[FechaModificacionUtc],(Select DATEADD(MINUTE,(case when t.[FechaModificacionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaModificacionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaModificacionUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaModificacionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105)))
			,
			 (Select DATEADD(MINUTE,-(case when t.[FechaModificacionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaModificacionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaModificacionUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaModificacionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 13))
			) as [FechaModificacionLocal]


	-- FECHAS DE RESOLUCION
	--=====================
	,t.[FechaResolucionUtc]
	/* Fecha de Resolucion transformada a España-Hora Servidor Apuestas*/
	,(Select DATEADD(MINUTE,(case when t.[FechaResolucionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaResolucionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaResolucionUtc])   
			  From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaResolucionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105) as [FechaResolucion]
	 /* Fecha de Resolucion transformada a hora Mexico*/
	,(Select DATEADD(HOUR,
			 (select DATEDIFF(hour,t.[FechaResolucionUtc],(Select DATEADD(MINUTE,(case when t.[FechaResolucionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaResolucionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaResolucionUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaResolucionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105)))
			,
			 (Select DATEADD(MINUTE,-(case when t.[FechaResolucionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaResolucionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaResolucionUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaResolucionUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 13))
			) as [FechaResolucionLocal]

	-- FECHAS DE PAGO
	--===============
	,t.[FechaPagoUtc]
	/* Fecha de Pago transformada a España-Hora Servidor Apuestas*/
	,(Select DATEADD(MINUTE,(case when t.[FechaPagoUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaPagoUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaPagoUtc])   
			  From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaPagoUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105) as [FechaPago]
	 /* Fecha de Pago transformada a hora Mexico*/
	,(Select DATEADD(HOUR,
			 (select DATEDIFF(hour,t.[FechaPagoUtc],(Select DATEADD(MINUTE,(case when t.[FechaPagoUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaPagoUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaPagoUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaPagoUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105)))
			,
			 (Select DATEADD(MINUTE,-(case when t.[FechaPagoUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaPagoUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaPagoUtc])   
				   From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
						where year(t.[FechaPagoUtc]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 13))
			) as [FechaPagoLocal]

	,t.[MultiplicadorInicial]
	,t.[MultiplicadorResolucion]
	,t.[CodTipoBono]
	,t.[TipoBono]
	,t.[ImporteApostadoTicket] AS [ImporteTotalApostadoTicket]
	, CASE WHEN [CodTipoBono] = 1 /* FREEBET */ THEN t.[ImporteApostadoTicket]
		   WHEN [CodTipoBono] = 2 /* BONUS_BALANCE */ THEN t.[ImporteApostadoTicket]-t.[ImporteBalanceBonoUsado] 
		   ELSE t.[ImporteApostadoTicket] END AS [ImporteApostadoTicket]
	,t.[ImporteBalanceBonoUsado]
	,t.[ImporteFreeBetUsado] AS  [ImporteBonoUsado]

	,t.[ImportePremio] as [ImportePremio]
	,t.[ImporteRealPremio] as [ImporteRealPremio]

	--,CASE WHEN ABS(t.[ImportePremio]) > 0.0 THEN 
	--	 CASE WHEN t.[CodTipoBono] = 1 /* FREEBET */ THEN t.[ImportePremio]
	--		  WHEN t.[CodTipoBono] = 2 /* BONUS_BALANCE */ THEN t.[ImportePremio]
	--		  ELSE t.[ImportePremio] END 
	--		  ELSE 0.0
	--		  END  AS [ImportePremio]

	,t.[ImporteCancelado]
	,t.[ImporteCashoutWon]
	,t.[ImporteBalanceBonoCancelado]
	,t.[ImporteFreeBetCancelado]
	,t.[ImporteBalanceBonoPremiado]

	,t.[Status]
	,t.[X]
	,t.[Y]
	,t.[Lineas]
	,t.[Selecciones]
	,t.[IsPayback]
	,t.[IsFreeBet]
	,t.[NumeroApuestasUnitarias]
	,t.[SportsId]
	,t.[NumberSports]
	,t.[IdClasificacionTicket]
	,t.[IdDeporte]
	,t.[NumIsLive]
	,t.[NumIsNotLive]
	,t.[CodProducto]
	,t.[CodSubproducto]
	,t.[$sq_execution_id]

	FROM 

	(SELECT 
		  pb.[FechaEmisionUtc], pb.[FechaModificacionUtc]
		  , aux2.[FechaUtcResolucion] as [FechaResolucionUtc], aux2.[FechaUtcResolucion] as [FechaPagoUtc]
		, pb.[ImporteApostadoTicket], pb.[IdTicket], pb.[CustBetId], pb.[BetSlipId]
		, aux1.[MultiplicadorInicial] as [MultiplicadorInicial]
		, ISNULL((ABS(aux2.[WonAmount])/(pb.[ImporteApostadoTicket]-pb.[ImporteBalanceBonoUsado])),0.0) as [MultiplicadorResolucion]
	
		, case when pb.[bonus_stake_used] <> 0.0 then 1/* ticket con freebet*/
			   when pb.ImporteBalanceBonoUsado <> 0.0 then 2
			   else 0 end [CodTipoBono]

		, case when pb.[bonus_stake_used] <> 0.0 then 'FREEBET' /* ticket con freebet*/
			   when pb.ImporteBalanceBonoUsado <> 0.0 then 'BONUS_BALANCE'
			   else 'N/A' end [TipoBono]
	
		, aux2.[WonAmount] as [ImportePremio]
		, aux2.[RealWonAmount] as [ImporteRealPremio]

		, aux2.[CancelledAmount] as [ImporteCancelado]
		, aux2.[CashoutWonAmount] as [ImporteCashoutWon]
		, pb.[ImporteBalanceBonoUsado]
		, pb.[ImporteFreeBetUsado]
		, (aux2.[BonoCancelledAmount]) as [ImporteBalanceBonoCancelado]
		, (aux2.[FreeBetCancelledAmount]) as [ImporteFreeBetCancelado]
		, aux2.[BonoWonAmount] as [ImporteBalanceBonoPremiado]
		/*Status	Estado Apuesta (BGT)
			3000	Abierta
			3001	Ganadora
			3002	Perdedora
			3003	Cancelada
		*/
		,CASE WHEN aux2.[WonStakes] <> 0.0 THEN 3001 ELSE
			CASE WHEN aux2.[LostStakes] <> 0.0 THEN 3002 ELSE
				CASE WHEN aux2.[CancelledStakes] <> 0.0 THEN 3003 
				ELSE 3000
				END
			END
		 END as [Status]
		, pb.[X]
		, aux1.[NumEvents] as [Y]

		-- Jesus Blanco. 09/08/2021 Sacar el número de líneas
		--, pb.[num_lines] as [Lineas]
		, aux4.[NumLineas] as [Lineas]

		, aux1.[NumLegs] as [Selecciones]
		, CAST(ISNULL(aux2.[IsPayback],0) as bit) as [IsPayback]
		, CAST(CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 ELSE 0 END as bit) as [IsFreeBet]
		, pb.[NumeroApuestasUnitarias]
		, CAST(CASE WHEN ISNULL(aux1.[NumberSport],0) > 1 THEN -1 ELSE ISNULL(aux1.[SportIdBgt_genbet],0) END as bigint) as [SportsId]
		, aux1.[NumberSport] as [NumberSports]
		--, btc.[IdTipoTicket] as [IdClasificacionTicket]
		,aux3.[IdClasificacionTicket]

		, CASE WHEN ISNULL(aux1.[NumberSport],0) > 1 THEN -2 ELSE ISNULL(aux1.[SportCode],0) END as [IdDeporte]

		, aux3.[NumIsLive]
		, aux3.[NumIsNotLive]

		, ISNULL(feed.[CodProducto],0) as [CodProducto]
		, ISNULL(feed.[CodSubproducto],0) as [CodSubproducto]

		, pb.[$sq_execution_id]

		from aux.TicketsCabeceraPlaytech_1 pb with(nolock)
		outer apply (
			select top 1 a.[CodProducto], a.[CodSubproducto]
			FROM (
				select pbf.*
					from aux.TicketsCabeceraPlaytech_2 pbf with (nolock)
					WHERE pbf.IdTicket = pb.IdTicket 
					AND pbf.BetSlipId = pb.BetSlipId 
					AND pbf.[leg_no] = pb.[leg_no]
					AND pbf.[part_no] = pb.[part_no]
			) a
			order by a.Orden
		) feed
		Outer Apply (
			select a.*
				from aux.TicketsCabeceraPlaytech_3 a with(nolock)
				WHERE a.[bet_id] = pb.IdTicket
		) aux1
		Left Outer Join aux.TicketsCabeceraPlaytech_4 aux2 with(nolock)
			On aux2.IdTicket = pb.IdTicket
		left outer join (
			SELECT t.[bet_id], t.[NumIsLive], t.[NumIsNotLive], t.[Selecciones]
			,cast(
				case 
					when (t.Selecciones) = (t.[NumIsNotLive]) then 1 -- Prepartido
					when (t.Selecciones) = (t.[NumIsLive]) then 2 -- Directo
					when (t.[NumIsLive]) > 0 AND (t.[NumIsNotLive]) > 0 then 3 -- Mixto
					else 0 
				end as tinyint) as IdClasificacionTicket --Desconocido
			from (
				SELECT aux.[bet_id]
				, SUM(CASE WHEN aux.[is_inplay] = 'Y' THEN 1 ELSE 0 END) as [NumIsLive]
				, SUM(CASE WHEN aux.[is_inplay] <> 'Y' THEN 1 ELSE 0 END) as [NumIsNotLive]
				, SUM(1) as [Selecciones]
				FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
				GROUP BY aux.[bet_id]
			) t
		) aux3
			on aux3.[bet_id] = pb.IdTicket
		left outer join (
			SELECT aux.[bet_id], COUNT(*) as [NumLineas]
			FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
			GROUP BY aux.[bet_id]
		) aux4
			on aux4.[bet_id] = pb.IdTicket
	) t

End
GO


