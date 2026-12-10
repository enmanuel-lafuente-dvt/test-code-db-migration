USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  View [genbet_stg].[vTicketCabeceraPata]    Script Date: 09/07/2026 12:17:58 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO



CREATE VIEW [genbet_stg].[vTicketCabeceraPata]
AS
SELECT pb.[cr_date] as [FechaEmisionUtc]
	, pb.[modification_bets_date] as [FechaModificacionUtc]
	, pb.[bet_id] as [BetId]
	, pb.[betslip_id] as [BetSlipId]
	, pb.[leg_no] as [LegNumber]
	, pb.[part_no] as [PartNumber]
	, pb.[cust_id] as [CustBetId]
	
	, pb.[seln_id] as [CodResults]
	,-1 as [IdResults]
	, 0 as [CodBetLegTypes]

	, ISNULL(feed.[CodProducto],0) as [CodProducto]
	, ISNULL(feed.[CodSubproducto],0) as [CodSubproducto]

	--,-1 as [CodProducto] --PlayerProps
	--,-1 as [CodSubproducto] --PlayerProps

	,pb.[sb_class_id] as [CodCountry] --[CodCountry]
	,CAST(pb.[class_name] as nvarchar(200)) as [CountryName] --[CountryName]

	,pb.[sb_type_id] as [CodLeague] -- [TypeCode] --[LeagueCode]
	,CAST(pb.[type_name] as nvarchar(200)) as [LeagueName] -- [TypeName] --[LeagueName]

	,pb.[mkt_id] as [CodGame]
	,CAST(pb.[mkt_name] as nvarchar(800)) as [GameName]
	,CAST(pb.[mkt_sort] as nvarchar(100)) as [GameShortName]

	-- Jesus Blanco 10/08/2021
	-- A petición de Traders  y para igualar con BGT, el deporte de GenBet 'Apuestas Especiales' se renombra como 'Cuotas Especiales'
	--,(Select IsNull([SportIdBgt_genbet],0) From [stg].[TraduccionSports] WITH(NOLOCK) where [SportCodePlaytech] = pb.[sport_code]) as [SportId]
	--,(Select IsNull([SportCode],0) From [stg].[TraduccionSports] WITH(NOLOCK) where [SportCodePlaytech] = pb.[sport_code]) as [CodSports]
	,aux4.[SportId]
	,aux4.[CodSports]

	,(Select cast([SportDescription] as nvarchar(200)) From [stg].[TraduccionSports] WITH(NOLOCK) where [SportCodePlaytech] = IsNull(pb.[sport_code],0)) as [SportsName]

	,pb.[ev_id] as [CodEvento]
	,CAST(pb.[entity_name] as nvarchar(200)) as [EventName]
	,pb.[start_time] as [EventStartDate]

	,pb.[seln_id] as [CodPronostico]
	,CAST(pb.[seln_name] as nvarchar(800)) as [Pronostico] -- [SelectionName] --[Pronostico]

	, case when pb.[seln_sort] = 'RUN' and pb.[prc_type] = 'SP' and pb.[dec_prc] = 0.00 then -1 else ISNULL(pb.[dec_prc],0.0) end as [MultiplicadorInicial] -- MultiplicadorInicial Carreras en SP = 0 (Debería ser -1 como en BGT)
	, aux2.[MultiplicadorResolucion]
	, isnull(aux2.[Status],3000) as [Status]
	, 0 as [BankLegs]
	, 0 as [TipoComplejidadPata]
	, aux2.[IsPayback]
	, isnull(tipopata.[Combinada],0) as [Combinada]
	, 1 as [CodCustom] -- BrandCodere
	, isnull(tipopata.[CodTipoPata],13000) as [CodTipoPata] -- Default = Pata Estandar
	--, CAST(0 AS INT) as [CodTipoMercado]
	, (Select top 1 [CodGameTypes] from [stg].[TraduccionGameTypes] WITH(NOLOCK) where [CodDeporteGB] = pb.[sport_code] and [CodMercadoGB] = pb.[mkt_sort]) as [CodTipoMercado]

	-- Jesus Blanco. 09/08/2021 Sacar el número de líneas
	--, pb.[num_lines] as [Lineas]
	, aux3.[NumLineas] as [Lineas]

	, aux1.[NumLegs] as [Selecciones]
	, btc.[IdTipoTicket] as [IdClasificacionTicket]
	, CASE WHEN pb.[is_inplay] = 'Y' THEN 1 ELSE 0 END as [EnDirecto]  -- [IsLive]
	, pb.[$sq_execution_id]

	FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
	--LEFT JOIN [genbet_stg].[settled_bets] sb WITH(NOLOCK)
	--ON( pb.[bet_id] = sb.[bet_id] and pb.[leg_no] = sb.[leg_no] and pb.[part_no] = sb.[part_no])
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
		SELECT tf.[CodTipoPata], tf.[Combinada]
		FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
		JOIN [stg].[TraduccionTipoPata] tf WITH(NOLOCK)
		ON ( pbf.[leg_sort] = tf.[leg_sort] )
		WHERE pbf.[bet_id] = pb.[bet_id] 
		AND pbf.[betslip_id] = pb.[betslip_id] 
		AND pbf.[leg_no] = pb.[leg_no]
		AND pbf.[part_no] = pb.[part_no]
		AND tf.[leg_sort] <> 'BB'
		AND (tf.[seln_sort] is null or  tf.[seln_sort] <> 'RUN')

		union 

		SELECT tf.[CodTipoPata], tf.[Combinada]
		FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
		JOIN [stg].[TraduccionTipoPata] tf WITH(NOLOCK)
		ON ( pbf.[leg_sort] = tf.[leg_sort] and pbf.[ew_sort] = tf.[ew_sort])
		WHERE pbf.[bet_id] = pb.[bet_id] 
		AND pbf.[betslip_id] = pb.[betslip_id] 
		AND pbf.[leg_no] = pb.[leg_no]
		AND pbf.[part_no] = pb.[part_no]
		AND tf.[leg_sort] <> 'BB'
		AND pbf.[seln_sort] = 'RUN'

		union
	
		SELECT tf.[CodTipoPata], tf.[Combinada]
		FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
		JOIN [stg].[TraduccionTipoPata] tf WITH(NOLOCK)
		ON ( pbf.[leg_sort] = tf.[leg_sort] )
		WHERE pbf.[bet_id] = pb.[bet_id] 
		AND pbf.[betslip_id] = pb.[betslip_id] 
		AND pbf.[leg_no] = pb.[leg_no]
		AND pbf.[part_no] = pb.[part_no]
		AND tf.[leg_sort] = 'BB'

	) tipopata


	OUTER APPLY(
	SELECT aux.[bet_id]
		,COUNT(DISTINCT aux.[ev_id]) as [NumEvents]
		,COUNT(*) as [NumLegs]
		FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
		LEFT JOIN [stg].[TraduccionSports] ts WITH(NOLOCK)
		ON( aux.[sport_code] = ts.[SportCodePlaytech] ) 
		WHERE aux.[bet_id] = pb.[bet_id] 
		GROUP BY aux.[bet_id]
	) aux1

	OUTER APPLY(
	SELECT 
		 CASE WHEN ISNULL(sb.[cash_out_stake],0.0)+ISNULL(sb.[cash_out_win],0.0) > 0 THEN 1 ELSE 0 END as [IsPayback]
		, CASE WHEN (sb.[num_lines_win] > 0 OR sb.[cash_out_stake] > 0.0 OR sb.[cash_out_win] > 0.0) THEN 3001 
			  WHEN sb.[num_lines_lose] > 0 THEN 3002
			  WHEN sb.[num_lines_void] > 0 THEN 3003
			  ELSE 3000
		 END as [Status]
		 , CASE WHEN sb.[dec_prc] > 0.0 THEN ISNULL(sb.[dec_prc],0.0) 
			ELSE 
			((sb.[cash_ret]-sb.[cash_rfd]+sb.[cash_out_win]) / case when (pb.[stake]-pb.[bonus_stake_used]) > 0.0 then (pb.[stake]-pb.[bonus_stake_used]) else 1.0 end) 
			/aux1.[NumLegs]
			--ISNULL((ABS(-(ISNULL(sb.[cash_ret],0.0)-ISNULL(sb.[cash_rfd],0.0)+ISNULL(sb.[cash_out_win],0.0)))/case when (pb.[stake]-pb.[bonus_stake_used]) > 0.0 then (pb.[stake]-pb.[bonus_stake_used]) else 1 end)/aux1.[NumLegs],0.0) 
			END as [MultiplicadorResolucion]

		FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
		WHERE sb.[bet_id] = pb.[bet_id] 
				AND sb.[leg_no] =  pb.[leg_no] 
				AND sb.[part_no] = pb.[part_no] 
				AND sb.[cust_id] = pb.[cust_id]
				AND sb.[leg_no] = pb.[leg_no] 
				AND sb.[part_no] = pb.[part_no]
				AND sb.[settled_at] = (SELECT MAX(sb2.[settled_at]) FROM [genbet_stg].[settled_bets] sb2 WITH(NOLOCK)
				                        WHERE sb2.[bet_id] = pb.[bet_id] 
				                              AND sb2.[leg_no] =  pb.[leg_no] 
				                              AND sb2.[part_no] = pb.[part_no] 
				                              AND sb2.[cust_id] = pb.[cust_id]
				                              AND sb2.[leg_no] = pb.[leg_no] 
				                              AND sb2.[part_no] = pb.[part_no])
	) aux2

	-- Jesus Blanco. 09/08/2021 Sacar el número de líneas
	OUTER APPLY(
	SELECT aux.[bet_id]
		,COUNT(*) as [NumLineas]
		FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
		WHERE aux.[bet_id] = pb.[bet_id] 
		GROUP BY aux.[bet_id]
	) aux3


	-- Jesus Blanco 10/08/2021
	-- A petición de Traders  y para igualar con BGT, el deporte de GenBet 'Apuestas Especiales' se renombra como 'Cuotas Especiales'
	OUTER APPLY(
	SELECT case when aux.[sport_code] = 'SPEC' then 40 else ts.[SportCode] end as [CodSports]
		  ,case when aux.[sport_code] = 'SPEC' then 1844138800 else ts.[SportIdBgt_genbet] end as [SportId]
	 FROM [genbet_stg].[placed_bets] aux WITH(NOLOCK)
	 LEFT JOIN [stg].[TraduccionSports] ts WITH(NOLOCK)
		ON( aux.[sport_code] = ts.[SportCodePlaytech] ) 
	WHERE aux.[bet_id] = pb.[bet_id] 
	  AND aux.[betslip_id] = pb.[betslip_id] 
	  AND aux.[leg_no] = pb.[leg_no]
	  AND aux.[part_no] = pb.[part_no]
	) aux4


	WHERE 1=1
	AND pb.[bet_status] <> 'X'  -- QUITAR LAS CANCELADAS DEL SISTEMA
	AND (isnull(pb.[stake],0.0)-isnull(pb.[bonus_bal_stake],0.0)) <> 0.0 --QUITAR TICKETS CON TOTAL DE STAKE CON BONUS BALANCE (JUEGO CON EL SALDO DEL BONO DEL CLIENTE)
	--and pb.[cr_date] >= '2021-11-20'




GO


