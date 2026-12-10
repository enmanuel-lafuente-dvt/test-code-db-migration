USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_GetTransaccionesPlaytech_Incremental]    Script Date: 07/07/2026 13:28:32 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO






-- =============================================
-- Author:		Pablo Martinez
-- Create date: 2020-12-01
-- Update date: 2022-11-17
-- Description:	Obtener transacciones por fecha y sus compensaciones
-- Update Notes: Optimización de proceso de carga
-- =============================================
CREATE PROCEDURE [stg].[sp_GetTransaccionesPlaytech_Incremental]
@TransactionUtcDate datetime
AS

BEGIN
	-- SET NOCOUNT ON added to prevent extra result sets from
	-- interfering with SELECT statements.
	SET NOCOUNT ON;

--set @TransactionUtcDate = '2025-07-13'
	
	DECLARE @NodoRootId int = 23749;
	DECLARE @CodSistema as nvarchar(20) = 'MX_PLAYTECH';
	DECLARE @SistemaId int = 0;

	select @SistemaId = max(sr.[SistemaId]) 
	FROM [CodereFrameworkBI_STG].[stg].[SistemaRoot] sr with(nolock) 
	WHERE sr.[CodSistema] = @CodSistema

	EXEC [stg].[sp_GetAllChildTransactionsPlaytech_Incremental] @TransactionUtcDate;


	SELECT  t.[BetslipId]
		  , t.[BetId]
		  , t.[CustBetId] 
		  , t.[TransactionUtcDate]
		  , ISNULL(n.[ContactoSistemaId],3) [ContactoSistemaId] -- Sistema Mexico Online
		  , n.[ContactoNodoId]
		  , n.[ContactoCdrId]
		  , n.[Username]
		  , n.[PartnerDynId]
		  , @NodoRootId as [NodoRootId]  -- Nodo Online Mexico
		  , n.[PartnerSistemaId]
		  , @SistemaId as [IdSistema]
          , t.[$sq_execution_id]

		  /* Fecha transformada a España-Hora Servidor Apuestas*/
		  ,(Select DATEADD(MINUTE,(case when t.[TransactionUtcDate] >= tz_Apertura.[YearPeriodTimeZone1] and t.[TransactionUtcDate] < tz_Apertura.[YearPeriodTimeZone2] then tz_Apertura.[YearTimeZone1] else tz_Apertura.[YearTimeZone] end),t.[TransactionUtcDate])   
                From [CodereFrameworkBI_STG].[stg].TimeZone as tz_Apertura WITH (NOLOCK)
                     where year(t.[TransactionUtcDate]) = tz_Apertura.yearKey and tz_Apertura.TimeZoneCode = 105) as [TransactionDate]

		  ,cast(null as datetime) as [TransactionLocalDate]
		  ,cast(null as datetime) as [TransactionJornadaNegocioDate]
		  , tc.[CodProducto] 
		  , tc.[CodSubproducto]
		  , CAST(0 as bit) as IsARC
		  ,SUM(t.[OpenStakes]) AS [OpenStakes]
		  ,SUM(t.[LostStakes]) AS [LostStakes]
		  ,SUM(t.[WonStakes]) AS [WonStakes]
		  ,SUM(t.[CancelledStakes]) AS [CancelledStakes]
		  ,SUM(t.[WonAmount]) AS [WonAmount]
		  ,SUM(t.[RealWonAmount]) AS [RealWonAmount]
		  ,SUM(t.[CancelledAmount]) AS [CancelledAmount]
		  ,SUM(t.[OpenBonusStakes]) AS [OpenBonusStakes]
		  ,SUM(t.[LostBonusStakes]) AS [LostBonusStakes]
		  ,SUM(t.[WonBonusStakes]) AS [WonBonusStakes]
		  ,SUM(t.[CancelledBonusStakes]) AS [CancelledBonusStakes]
		  ,SUM(t.[CancelledBonusAmount]) AS [CancelledBonusAmount]
		  ,SUM(t.[WonBonusAmount]) AS [WonBonusAmount]
		  ,SUM(t.[RealWonBonusAmount]) AS [RealWonBonusAmount]
		  ,SUM(t.[StakesTaken]) AS [StakesTaken]
		  ,SUM(t.[BonusStakes]) AS [BonusStakes]
		  
	FROM [etl].[vTransactions] t
	JOIN [stg].[vNodosActivosPlaytechMexico] n with(nolock)
	ON (t.[CustBetId] = n.[CustBetId] )

	LEFT JOIN [genbet_stg].[vTicketCabecera] tc with(nolock)
	ON (t.BetId = tc.IdTicket)

	WHERE 
	t.[TransactionUtcDate] >= @TransactionUtcDate
	--(t.TransactionUtcDate >= '2025-07-13 00:00' and t.TransactionUtcDate < '2025-07-14 00:00')
	AND t.[TransactionUtcDate] > '2021-03-08 18:00' --CARGA DESDE LA FECHA MIGRACION

	GROUP BY t.[betslipId]
		  , t.[BetId]
		  , t.[CustBetId]
		  , t.[TransactionUtcDate]
		  ,t.[$sq_execution_id]
		  , n.[ContactoSistemaId]
		  , n.[ContactoNodoId]
		  , n.[ContactoCdrId]
		  , n.[Username]
		  , n.[PartnerDynId]
		  , n.[PartnerSistemaId]
		  , tc.[CodProducto] 
		  , tc.[CodSubproducto] 
	ORDER BY t.[betId], t.[TransactionUtcDate]

	OPTION(RECOMPILE);
END


GO


