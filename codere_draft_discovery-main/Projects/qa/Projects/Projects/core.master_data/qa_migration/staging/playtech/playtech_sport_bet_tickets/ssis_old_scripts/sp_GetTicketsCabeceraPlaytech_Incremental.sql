USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_GetTicketsCabeceraPlaytech_Incremental]    Script Date: 06/07/2026 11:08:16 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO








-- ====================================================
-- Author:		Jesús Blanco
-- Create date: 01-12-2020
-- Description:	Obtener tickets GenBet Playtech México  
-- Update:  Author, Date, Description
-- Juan Carlos Tejada, 2022-05-06, Trocear la vista de tickets en pasos (stg.sp_TicketsCabeceraPlaytech_CargaDatos 1,2,3,4) para agilizar la carga. 
-- ====================================================
CREATE PROCEDURE [stg].[sp_GetTicketsCabeceraPlaytech_Incremental]
@CreacionUtcDate datetime
AS
BEGIN

	-- SET NOCOUNT ON added to prevent extra result sets from
	-- interfering with SELECT statements.
	SET NOCOUNT ON;

	exec stg.sp_TicketsCabeceraPlaytech_CargaDatos_1 @CreacionUtcDate
	exec stg.sp_TicketsCabeceraPlaytech_CargaDatos_2 @CreacionUtcDate
	exec stg.sp_TicketsCabeceraPlaytech_CargaDatos_3 @CreacionUtcDate
	exec stg.sp_TicketsCabeceraPlaytech_CargaDatos_4 @CreacionUtcDate

	DECLARE @NodoRootId int = 23749;
	DECLARE @CodSistema as nvarchar(20) = 'MX_PLAYTECH';
	DECLARE @SistemaId int = 0;

	select @SistemaId = max(sr.[SistemaId]) 
	FROM [CodereFrameworkBI_STG].[stg].[SistemaRoot] sr with(nolock) 
	WHERE sr.[CodSistema] = @CodSistema
	
	SELECT 
	 t.[CustBetId]
	 , @NodoRootId as [NodoRootId]  -- Nodo Online Mexico
	 , @SistemaId as [IdSistema]
	, ISNULL(n.[ContactoSistemaId],3) [ContactoSistemaId] -- Sistema Mexico Online
	, n.[ContactoNodoId]
	, n.[ContactoCdrId]
	, n.[Username]
	, n.[PartnerDynId]
	, n.[PartnerSistemaId]

	,t.[BetSlipId]
	,t.[IdTicket]

	-- FECHAS DE EMISION
	--==================
	,t.[FechaEmisionUtc]
	,t.[FechaEmision]
	,t. [FechaEmisionLocal]	
	,cast(null as datetime) as [FechaEmisionJornadaNegocio]
	,cast(convert(varchar(8),t.[FechaEmision],112) as int) as [FechaEmisionSubkey]
	,cast(convert(varchar(8),t.[FechaEmision],112) as int)*100+datepart(HOUR,t.[FechaEmision]) as [FechaEmisionSubkeyHour]
	-- FECHAS DE MODIFICACION
	--=======================
	,t.[FechaModificacionUtc]
	,t.[FechaModificacion]
	,t. [FechaModificacionLocal]
	,cast(convert(varchar(8),t.[FechaModificacion],112) as int) as [FechaModificacionSubkey]
	,cast(convert(varchar(8),t.[FechaModificacion],112) as int)*100+datepart(HOUR,t.[FechaModificacion]) as [FechaModificacionSubkeyHour]
	-- FECHAS DE RESOLUCION
	--=====================
	,t.[FechaResolucionUtc]
	,t.[FechaResolucion]
	,t.[FechaResolucionLocal]
	,cast(null as datetime) as [FechaResolucionJornadaNegocio]
	,cast(convert(varchar(8),t.[FechaResolucion],112) as int) as [FechaResolucionSubkey]
	,cast(convert(varchar(8),t.[FechaResolucion],112) as int)*100+datepart(HOUR,t.[FechaResolucion]) as [FechaResolucionSubkeyHour]
	-- FECHAS DE PAGO
	--===============
	,t.[FechaPagoUtc]
	,t.[FechaPago]
	,t.[FechaPagoLocal]
	,cast(null as datetime) as [FechaPagoJornadaNegocio]
	,cast(convert(varchar(8),t.[FechaPago],112) as int) as [FechaPagoSubkey]
	,cast(convert(varchar(8),t.[FechaPago],112) as int)*100+datepart(HOUR,t.[FechaPago]) as [FechaPagoSubkeyHour]

	,t.[MultiplicadorInicial]
	,t.[MultiplicadorResolucion]
	,t.[CodTipoBono]
	,t.[TipoBono]
	,t.[ImporteTotalApostadoTicket]
	,t.[ImporteApostadoTicket]
	,t.[ImporteBalanceBonoUsado]
	,t.[ImporteBonoUsado]
	,t.[ImportePremio]
	,t.[ImporteRealPremio]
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
	from aux.TicketsCabeceraPlaytech_5 t
	JOIN [stg].[vNodosActivosPlaytechMexico] n with(nolock)
			ON (t.[CustBetId] = n.[CustBetId]  )
		WHERE 1=1 
		AND (t.[FechaEmisionUtc] >= @CreacionUtcDate
			OR t.[FechaModificacionUtc] >= @CreacionUtcDate
	-- JBR 31/05/2021
	-- Con Adolfo. No entraban las resoluciones
			OR t.[FechaResolucionUtc] >= @CreacionUtcDate)
			and t.[IdTicket] <> 5382205
	ORDER BY t.[IdTicket], t.[FechaEmisionUtc]

	OPTION(RECOMPILE)
	
	
	SET NOCOUNT OFF;


RETURN


END


GO


