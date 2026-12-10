USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_2]    Script Date: 06/07/2026 10:50:44 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO



create procedure [stg].[sp_TicketsCabeceraPlaytech_CargaDatos_2]
	@CreacionUtcDate datetime
as
Begin

	IF OBJECT_ID('aux.TicketsCabeceraPlaytech_2', 'U') IS NULL
		Begin

			CREATE TABLE [aux].[TicketsCabeceraPlaytech_2](
				[CodProducto] [int] NULL,
				[CodSubproducto] [int] NULL,
				[Orden] [int] NOT NULL,
				[IdTicket] [bigint] NOT NULL,
				[BetSlipId] [bigint] NOT NULL,
				[leg_no] [int] NOT NULL,
				[part_no] [int] NOT NULL,
				[MaxOrden] [int] NULL
			) ON [PRIMARY]
		End

	Truncate Table aux.TicketsCabeceraPlaytech_2

	Insert into aux.TicketsCabeceraPlaytech_2 (CodProducto, CodSubproducto, Orden, IdTicket, BetSlipId, leg_no, part_no, MaxOrden)
	select a.[CodProducto], a.[CodSubproducto], a.Orden
	, a.IdTicket, a.BetSlipId, a.leg_no, a.part_no, max(a.orden) MaxOrden
	from 
	(
		-- Class_Id
		SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 1 Orden
		, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
		, pb.IdTicket, pb.BetSlipId, pb.leg_no, pb.part_no
				FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
				inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
					ON ( tf.class_id = pbf.sb_class_id )
				inner join aux.TicketsCabeceraPlaytech_1 pb with(nolock)
					on pb.IdTicket = pbf.[bet_id] and pb.BetSlipId = pbf.[betslip_id]
					and pb.leg_no = pbf.leg_no and pb.part_no = pbf.part_no

		Union all
		-- Sport
		SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 2 Orden
		, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
		, pb.IdTicket, pb.BetSlipId, pb.leg_no, pb.part_no
		FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
		inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			ON (ISNULL(pbf.[prc_feeds],'1') = ISNULL(tf.[prc_feeds],'1'))
			AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
			AND (ISNULL(pbf.mng_feed,'1') = ISNULL(tf.mng_feed,'1'))
			AND (ISNULL(pbf.[sport_code],'1') = ISNULL(tf.[sport_code],'1'))
		inner join aux.TicketsCabeceraPlaytech_1 pb with(nolock)
			on pb.IdTicket = pbf.[bet_id] and pb.BetSlipId = pbf.[betslip_id]
			and pb.leg_no = pbf.leg_no and pb.part_no = pbf.part_no
		WHERE isnull(pbf.[sport_code],'1') IN ('GREY','HORS')
		AND isnull(tf.[sport_code], '1') IN ('GREY','HORS')

		Union all
		-- is_inplay, mng_feed, prc_feeds
		SELECT tf.[CodProducto], tf.[CodSubproducto], pbf.sb_class_id, 3 Orden
		, pbf.[prc_feeds], pbf.[is_inplay], pbf.mng_feed
		, pb.IdTicket, pb.BetSlipId, pb.leg_no, pb.part_no
		FROM [genbet_stg].[placed_bets_feed] pbf WITH(NOLOCK)
		inner JOIN [stg].[TraduccionProductoFeed] tf WITH(NOLOCK)
			ON (ISNULL(pbf.[prc_feeds],'1') = ISNULL(tf.[prc_feeds],'1'))
			AND (ISNULL(pbf.[is_inplay],'1') = ISNULL(tf.[is_inplay],'1'))
			AND (ISNULL(pbf.mng_feed,'1') = ISNULL(tf.mng_feed,'1'))
		inner join aux.TicketsCabeceraPlaytech_1 pb with(nolock)
			on pb.IdTicket = pbf.[bet_id] and pb.BetSlipId = pbf.[betslip_id]
			and pb.leg_no = pbf.leg_no and pb.part_no = pbf.part_no
		WHERE isnull(pbf.[sport_code], '1') NOT IN ('GREY','HORS')
		AND isnull(tf.[sport_code], '1') NOT IN ('GREY','HORS')
	) a
	Group by a.[CodProducto], a.[CodSubproducto], a.Orden
	, a.IdTicket, a.BetSlipId, a.leg_no, a.part_no
	order by a.IdTicket, a.BetSlipId, a.leg_no, a.part_no

End
GO


