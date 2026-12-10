USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_GetTicketsCabeceraPataPlaytech_Incremental]    Script Date: 09/07/2026 12:17:25 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO




-- ====================================================
-- Author:		Pablo Martinez
-- Create date: 14-12-2020
-- Description:	Obtener ticket-Pata GenBet Playtech México 
-- Modification date: 17-04-2023 Jesus Blanco
--    Se incluye fecha de finalización
-- ====================================================
CREATE PROCEDURE [stg].[sp_GetTicketsCabeceraPataPlaytech_Incremental]
@CreacionUtcDate datetime, @CreacionUtcFinDate datetime
AS
BEGIN

	-- SET NOCOUNT ON added to prevent extra result sets from
	-- interfering with SELECT statements.
	SET NOCOUNT ON;

	DECLARE @NodoRootId int = 23749;
	DECLARE @CodSistema as nvarchar(20) = 'MX_PLAYTECH';
	DECLARE @SistemaId int = 0;

	select @SistemaId = max(sr.[SistemaId]) 
	FROM [CodereFrameworkBI_STG].[stg].[SistemaRoot] sr with(nolock) 
	WHERE sr.[CodSistema] = @CodSistema
	
	SELECT DISTINCT t.[BetId] as [IdTicket]
	, t.[BetSlipId]
	, t.[LegNumber]
	, t.[PartNumber]
	, t.[FechaEmisionUtc]
	/* Fecha transformada a España-Hora Servidor Apuestas*/
	,(Select DATEADD(MINUTE,(case when t.[FechaEmisionUtc] >= tz_Apertura.[YearPeriodTimeZone1] and t.[FechaEmisionUtc] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[FechaEmisionUtc])   
               From [CodereFrameworkBI_STG].[stg].[TimeZone] as tz_Apertura WITH (NOLOCK)
                    where year(t.[FechaEmisionUtc]) = tz_Apertura.[yearKey] and tz_Apertura.[TimeZoneCode] = 105) as [FechaEmision]
	
	, cast(null as datetime) as [FechaEmisionLocal]
    , cast(null as datetime) as [FechaEmisionJornadaNegocio]
	, t.[CodPronostico] as [CodResults] -- codigo pronostico
	, -1 as [IdResults]
	, -1 as [CodBetLegTypes]
	, t.[CodProducto] as [CodProducto] 
	, t.[CodSubproducto] as [CodSubproducto] 
	, t.[CustBetId]
	, @NodoRootId as [NodoRootId]  -- Nodo Online Mexico
	, @SistemaId as [IdSistema]
	, ISNULL(n.[ContactoSistemaId],3) [ContactoSistemaId] -- Sistema Mexico Online
    , n.[ContactoNodoId]
	, n.[PartnerSistemaId]
	, t.[MultiplicadorInicial]
	, t.[MultiplicadorResolucion]
	, t.[IsPayback]
	, t.[Status]
	, t.[Lineas]
	, t.[Selecciones]
	, t.[BankLegs]
	, t.[TipoComplejidadPata]
	, t.[Combinada]
	, t.[CodTipoPata]
	, t.[CodTipoMercado]
	, t.[IdClasificacionTicket]
	, t.[CodCustom]
	, t.[CodGame]
	, t.[GameName]
	, t.[GameShortName]
	, t.[CodEvento]
	, t.[EventName]
	--, t.[EventStartDate] --hora utc: pasarlo a hora España.
	,(Select DATEADD(MINUTE,(case when t.[EventStartDate] >= tz_Apertura.[YearPeriodTimeZone1] and t.[EventStartDate] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[EventStartDate])   
               From [CodereFrameworkBI_STG].[stg].[TimeZone] as tz_Apertura WITH (NOLOCK)
                    where year(t.[EventStartDate]) = tz_Apertura.[yearKey] and tz_Apertura.[TimeZoneCode] = 105) as [EventStartDate]
	
	, t.[CodCountry]
	, t.[CountryName]
	, t.[SportId] 
	, t.[CodSports] 
	, t.[SportsName] 
	, t.[CodLeague]
	, t.[LeagueName]
	, t.[EnDirecto] 
	, t.[CodPronostico]
	, t.[Pronostico]
	, t.[$sq_execution_id]

	FROM [genbet_stg].[vTicketCabeceraPata] t
	JOIN [stg].[vNodosActivosPlaytechMexico] n with(nolock)
	ON (t.[CustBetId] = n.[CustBetId]  )
	WHERE 1=1 
	AND (t.[FechaEmisionUtc] >= @CreacionUtcDate AND t.[FechaEmisionUtc] <= @CreacionUtcFinDate) OR (t.[FechaModificacionUtc] >= @CreacionUtcDate AND t.[FechaModificacionUtc] <= @CreacionUtcFinDate)
	ORDER BY [IdTicket]

	OPTION(RECOMPILE)
	
	
	SET NOCOUNT OFF;


RETURN


END


GO


