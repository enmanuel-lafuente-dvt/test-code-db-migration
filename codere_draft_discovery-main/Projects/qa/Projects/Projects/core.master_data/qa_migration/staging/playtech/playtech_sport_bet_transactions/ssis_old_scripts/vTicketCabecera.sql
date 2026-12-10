USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  View [genbet_stg].[vTicketCabecera]    Script Date: 07/07/2026 13:34:35 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO




CREATE VIEW [genbet_stg].[vTicketCabecera]
AS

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
	  pb.[cr_date] as [FechaEmisionUtc]
	, pb.[modification_bets_date] as [FechaModificacionUtc]
	, aux2.[FechaUtcResolucion] as [FechaResolucionUtc]
	, aux2.[FechaUtcResolucion] as [FechaPagoUtc]
	, pb.[stake] as [ImporteApostadoTicket]
    , pb.[bet_id] as [IdTicket]
	, pb.[cust_id] as [CustBetId]
	, pb.[betslip_id] as [BetSlipId]
	, aux1.[MultiplicadorInicial] as [MultiplicadorInicial]
	, ISNULL((ABS(aux2.[WonAmount])/(pb.[stake]-pb.[bonus_bal_stake])),0.0) as [MultiplicadorResolucion]
	
	, case when pb.[bonus_stake_used] <> 0.0 then 1/* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 2
		   else 0 end [CodTipoBono]

	, case when pb.[bonus_stake_used] <> 0.0 then 'FREEBET' /* ticket con freebet*/
		   when pb.[bonus_bal_stake] <> 0.0 then 'BONUS_BALANCE'
		   else 'N/A' end [TipoBono]
	
	, aux2.[WonAmount] as [ImportePremio]
	, aux2.[RealWonAmount] as [ImporteRealPremio]

	 
	--, case when aux2.[WonAmount] <> 0.0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
	--	case when pb.[bonus_stake_used] <> 0.0 then /* ticket con freebet*/
	--	   case when sb.[cash_out_stake] <> 0.0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*con cancelación anticipada*/
	--	        else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[stake]-pb.[bonus_stake_used]) end /*sin cancelación anticipada*/
	--	   else aux2.[WonAmount] end /* ticket sin freebet*/
	--	else null end as [ImportePremio]

	--, case when aux2.[WonAmount] <> 0.0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
	--	case when pb.[bonus_stake_used] <> 0.0 then /* ticket con freebet*/
	--	     case when sb.[cash_out_stake] <> 0.0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*Cashout -> Cancelacion anticipada sin resoluciones.*/
	--	          else -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) end /*sin cancelación anticipada*/
	--	     else /* ticket sin freebet*/
	--			 case when sb.[cash_out_stake] <> 0.0 then -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*con cancelación anticipada*/
	--			 else /*sin cancelación anticipada*/ 
	--			 -(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]-/*Participacion premiada = WonStake*/
	--												 (case when sb.[num_lines_win] > 0 then sb.[num_lines_win]*pb.[stake_per_line]
	--													   when sb.[cash_out_stake] > 0 then sb.[cash_out_stake] else 0.0 end) ) end
	--	     end
	--	   else null end as [ImporteRealPremio]

	--, case when aux2.[WonAmount] <> 0.0 and pb.[bonus_stake_used] <> 0.0 then aux2.[WonAmount]-(ISNULL(sb.[cash_out_stake],0.0)-(ISNULL(pb.[bonus_stake_used],0.0)-ISNULL(aux2.[BonoCancelledAmount],0.0)))
	--       else aux2.[WonAmount] end as [ImportePremio]
	--, aux2.[WonAmount] as [ImportePremio]
	--, case when aux2.[WonAmount] <> 0.0 and pb.[bonus_stake_used] <> 0.0 then aux2.[WonAmount] 
	--       when aux2.[WonAmount] <> 0.0 then aux2.[WonAmount]+(ISNULL(sb.[cash_out_stake],0.0)-(ISNULL(pb.[bonus_stake_used],0.0)-ISNULL(aux2.[BonoCancelledAmount],0.0))) else 0.0 end as [ImporteRealPremio]


	, aux2.[CancelledAmount] as [ImporteCancelado]
	, aux2.[CashoutWonAmount] as [ImporteCashoutWon]
	, (pb.[bonus_bal_stake]) as [ImporteBalanceBonoUsado]
	, (pb.[bonus_stake_used]) as [ImporteFreeBetUsado]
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
	, btc.[NumPronComb] as [X]
	, aux1.[NumEvents] as [Y]

	-- Jesus Blanco. 09/08/2021 Sacar el número de líneas
	--, pb.[num_lines] as [Lineas]
	, aux4.[NumLineas] as [Lineas]

	, aux1.[NumLegs] as [Selecciones]
	, CAST(ISNULL(aux2.[IsPayback],0) as bit) as [IsPayback]
	, CAST(CASE WHEN pb.[bonus_stake_used] <> 0.0 THEN 1 ELSE 0 END as bit) as [IsFreeBet]
	, pb.[num_lines] as [NumeroApuestasUnitarias]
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

	FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
	LEFT JOIN [genbet_stg].[bet_type_codes] btc WITH(NOLOCK)
	ON( pb.[bet_type] = btc.[code] )

	OUTER APPLY(
		select top 1 a.[CodProducto], a.[CodSubproducto]
			from (
				-- Class_Id
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 1 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
						FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
						inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
							ON ( tf.class_id = pbf.sb_class_id )
						WHERE pbf.[bet_id] = pb.[bet_id] 
						AND pbf.[betslip_id] = pb.[betslip_id] 
						AND pbf.[leg_no] = pb.[leg_no]
						AND pbf.[part_no] = pb.[part_no]

				Union all
				-- NOT Sport. GREY & HORS: [prc_feeds] IS NOT NULL AND [mng_feed] IS NULL
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 2 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
					ON (pbf.[prc_feeds] = tf.[prc_feeds]
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND (ISNULL(pbf.[sport_code],'1') = ISNULL(tf.[sport_code],'1'))
					)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code],'1') IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') IN ('GREY','HORS')
				AND pbf.[prc_feeds] IS NOT NULL
				AND pbf.[mng_feed] IS NULL

				Union all
				-- NOT Sport. GREY & HORS: [mng_feed] IS NOT NULL AND [prc_feeds] IS NULL
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 3 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (pbf.[mng_feed] = tf.[mng_feed]
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND (ISNULL(pbf.[sport_code],'1') = ISNULL(tf.[sport_code],'1'))
					)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code],'1') IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') IN ('GREY','HORS')
				AND pbf.[mng_feed] IS NOT NULL
				AND pbf.[prc_feeds] IS NULL

				Union all
				-- NOT Sport. GREY & HORS: [prc_feeds] & [mng_feed] IS NULL
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 4 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (
					(ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND (ISNULL(pbf.[sport_code],'1') = ISNULL(tf.[sport_code],'1'))
					)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code],'1') IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') IN ('GREY','HORS')
				AND pbf.[mng_feed] IS NULL
				AND pbf.[prc_feeds] IS NULL
				AND tf.[mng_feed] IS NULL
				AND tf.[prc_feeds] IS NULL

				Union all
				-- NOT Sport. GREY & HORS: [prc_feeds] & [mng_feed] NOT NULL
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 5 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (pbf.[prc_feeds] = tf.[prc_feeds]
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND (ISNULL(pbf.[sport_code],'1') = ISNULL(tf.[sport_code],'1'))
					)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code],'1') IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') IN ('GREY','HORS')
				AND pbf.[mng_feed] IS NOT NULL
				AND pbf.[prc_feeds] IS NOT NULL

				/*
				Union all
				-- is_inplay, mng_feed, prc_feeds
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 3 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (ISNULL(pbf.[prc_feeds],'1') = ISNULL(tf.[prc_feeds],'1'))
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND (ISNULL(pbf.mng_feed,'1') = ISNULL(tf.mng_feed,'1'))
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code], '1') NOT IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') NOT IN ('GREY','HORS')
				*/

				/* Cambio de definicion de producto por prioridad: Primero se obtiene el prc_feeds (NOT NULL), Segundo se obtiene el mng_feed (NOT NULL) */
				-- Sport

				Union all
				-- is_inplay, mng_feed
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 6 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (pbf.[prc_feeds] = tf.[prc_feeds]
					AND pbf.[mng_feed] = tf.[mng_feed]
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND pbf.[mng_feed] IS NOT NULL
					AND pbf.[prc_feeds] IS NOT NULL)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code], '1') NOT IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') NOT IN ('GREY','HORS')

				Union all
				-- is_inplay, prc_feeds
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 7 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (pbf.[prc_feeds] = tf.[prc_feeds]
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND pbf.[prc_feeds] IS NOT NULL
					AND tf.[mng_feed] IS NULL)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code], '1') NOT IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') NOT IN ('GREY','HORS')

				Union all
				-- is_inplay, mng_feed
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 8 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (pbf.[mng_feed] = tf.[mng_feed]
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND pbf.[mng_feed] IS NOT NULL
					AND tf.[prc_feeds] IS NULL)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code], '1') NOT IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') NOT IN ('GREY','HORS')

				Union all
				-- is_inplay, mng_feed, prc_feeds SON NULOS - Feed de Codere 1,17
				SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 9 Orden
				, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			        ON (ISNULL(pbf.[prc_feeds],'1') = ISNULL(tf.[prc_feeds],'1')
					AND ISNULL(pbf.[mng_feed],'1') = ISNULL(tf.[mng_feed],'1')
					AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
					AND pbf.[mng_feed] IS NULL
					AND pbf.[prc_feeds] IS NULL)
				WHERE pbf.[bet_id] = pb.[bet_id] 
				AND pbf.[betslip_id] = pb.[betslip_id] 
				AND pbf.[leg_no] = pb.[leg_no]
				AND pbf.[part_no] = pb.[part_no]
				AND isnull(pbf.[sport_code], '1') NOT IN ('GREY','HORS')
				AND isnull(tf.[sport_code], '1') NOT IN ('GREY','HORS')

			) a
			order by a.Orden

	) feed
	OUTER APPLY(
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
		WHERE aux.[bet_id] = pb.[bet_id]
		GROUP BY aux.[bet_id]
	) aux1

	OUTER APPLY(
	SELECT sb.[settled_at] as [FechaUtcResolucion]
		,case when ISNULL(sb.[cash_out_stake],0.0)+ISNULL(sb.[cash_out_win],0.0) > 0 then 1 else 0 end as [IsPayback]
		, case when sb.[num_lines_lose] > 0 then ISNULL(sb.[num_lines_lose],0.0)*ISNULL(pb.[stake_per_line],0) else null end as [LostStakes]
		, case when sb.[num_lines_win] > 0 then ISNULL(sb.[num_lines_win],0.0)*ISNULL(pb.[stake_per_line],0) 
			   when sb.[cash_out_stake] > 0 then ISNULL(sb.[cash_out_stake],0.0) 
			   when sb.[cash_ret] > 0 then (pb.[stake]-pb.[bonus_bal_stake])*100.0 else null end as [WonStakes]
		, case when sb.[num_lines_void] > 0 then ISNULL(sb.[num_lines_void],0.0)*ISNULL(pb.[stake_per_line],0.0) else null end as [CancelledStakes]
		--, -(ISNULL(sb.[cash_ret],0.0)-ISNULL(sb.[cash_rfd],0.0)+ISNULL(sb.[cash_out_win],0.0)) as [WonAmount]
		
		, case when sb.[cash_ret] > 0 and sb.[num_lines_win] = 0 and sb.[num_lines_lose] = 0 and sb.[num_lines_void] = 0 and sb.[cash_out_stake] = 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0
			   when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
			case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
			   case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*con cancelación anticipada*/
					else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+pb.[bonus_stake_used]) end /*sin cancelación anticipada*/
			   else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) end /* ticket sin freebet*/
			else null end as [WonAmount]

		, case when sb.[cash_ret] > 0 and sb.[num_lines_win] = 0 and sb.[num_lines_lose] = 0 and sb.[num_lines_void] = 0 and sb.[cash_out_stake] = 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win])*100.0
			   when sb.[num_lines_win] > 0 OR sb.[cash_out_stake] <> 0 then /* ticket con apuestas premiadas*/
			case when pb.[bonus_stake_used] <> 0 then /* ticket con freebet*/
					case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*Cashout -> Cancelacion anticipada sin resoluciones.*/
						else (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) end /*sin cancelación anticipada*/
					else /* ticket sin freebet*/
						case when sb.[cash_out_stake] <> 0 then (sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) /*con cancelación anticipada*/
						else /*sin cancelación anticipada*/ 
						(sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]+-/*Participacion premiada = WonStake*/
															(case when sb.[num_lines_win] > 0 then ((sb.[num_lines_win]*pb.[stake_per_line])-pb.[bonus_bal_stake])
																when sb.[cash_out_stake] > 0 then sb.[cash_out_stake] else 0.0 end)) end
					end
				else null end as [RealWonAmount]


		, ISNULL(sb.[cash_rfd],0.0)+ISNULL(sb.[token_rfd],0.0) as [CancelledAmount]
		, ISNULL(sb.[bonus_bal_refund],0.0) as [BonoCancelledAmount]
		, ISNULL(sb.[token_rfd],0.0) as [FreeBetCancelledAmount]
		, ISNULL(sb.[cash_out_win],0.0) as [CashoutWonAmount]
		, ISNULL(sb.[bb_ret],0.0) as [BonoWonAmount]
		FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
		WHERE sb.[bet_id] = pb.[bet_id] 
				AND sb.[leg_no] =  pb.[leg_no] 
				AND sb.[part_no] = pb.[part_no] 
				AND sb.[cust_id] = pb.[cust_id]
				AND sb.[leg_no] = 0 
				AND sb.[part_no] = 0
				AND sb.[settled_at] = (SELECT MAX(sb2.[settled_at]) FROM [genbet_stg].[settled_bets] sb2 WITH(NOLOCK)
				                        WHERE sb2.[bet_id] = pb.[bet_id] 
				                              AND sb2.[leg_no] =  pb.[leg_no] 
				                              AND sb2.[part_no] = pb.[part_no] 
				                              AND sb2.[cust_id] = pb.[cust_id]
				                              AND sb2.[leg_no] = 0 
				                              AND sb2.[part_no] = 0)
	) aux2

-- Jesus Blanco 28/05/2021. Nueva forma de buscar el campo IdClasificacionTicket tal y como se hace para el resto de origenes
	--OUTER APPLY(
	--SELECT aux.[bet_id]
	--	, SUM(CASE WHEN aux.[is_inplay] = 'Y' THEN 1 ELSE 0 END) as [NumIsLive]
	--    , SUM(CASE WHEN aux.[is_inplay] <> 'Y' THEN 1 ELSE 0 END) as [NumIsNotLive]
	--	FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
	--	WHERE aux.[bet_id] = pb.[bet_id]
	--	GROUP BY aux.[bet_id]
	--) aux3
	OUTER APPLY(
	SELECT
	 t.[bet_id]
	,t.[NumIsLive]
	,t.[NumIsNotLive]
	,t.[Selecciones]
	,cast(case when (t.Selecciones) = (t.[NumIsNotLive]) then 1 -- Prepartido
		  when (t.Selecciones) = (t.[NumIsLive]) then 2 -- Directo
		  when (t.[NumIsLive]) > 0 AND (t.[NumIsNotLive]) > 0 then 3 -- Mixto
		  else 0 end as tinyint) as IdClasificacionTicket --Desconocido
	from
	(SELECT aux.[bet_id]
		, SUM(CASE WHEN aux.[is_inplay] = 'Y' THEN 1 ELSE 0 END) as [NumIsLive]
	    , SUM(CASE WHEN aux.[is_inplay] <> 'Y' THEN 1 ELSE 0 END) as [NumIsNotLive]
		, SUM(1) as [Selecciones]
		FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
		WHERE aux.[bet_id] = pb.[bet_id]
		GROUP BY aux.[bet_id]) t
	) aux3

	-- Jesus Blanco. 09/08/2021 Sacar el número de líneas
	OUTER APPLY(
	SELECT aux.[bet_id]
		,COUNT(*) as [NumLineas]
		FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
		WHERE aux.[bet_id] = pb.[bet_id]
		GROUP BY aux.[bet_id]
	) aux4

	WHERE 1=1
	AND pb.[leg_no] = 0
	AND pb.[part_no] = 0
	AND pb.[bet_status] <> 'X' -- QUITAR LAS CANCELADAS DEL SISTEMA
	AND (pb.[stake]-pb.[bonus_bal_stake]) <> 0.0 --QUITAR TICKETS CON TOTAL DE STAKE CON BONUS BALANCE (JUEGO CON EL SALDO DEL BONO DEL CLIENTE)
) t

GO


