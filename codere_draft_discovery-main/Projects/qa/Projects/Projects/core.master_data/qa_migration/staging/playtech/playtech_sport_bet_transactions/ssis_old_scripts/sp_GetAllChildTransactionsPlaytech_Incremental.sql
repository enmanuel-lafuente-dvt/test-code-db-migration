USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_GetAllChildTransactionsPlaytech_Incremental]    Script Date: 10/07/2026 9:23:31 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO





-- =============================================
-- Author:		Pablo Martinez
-- Create date: 2022-11-17
-- Update date: 
-- Description:	Obtener todas las transacciones hijas por fecha para la carga [stg].[sp_GetTransaccionesPlaytech_Incremental]
-- Update Notes: 
-- =============================================
CREATE PROCEDURE [stg].[sp_GetAllChildTransactionsPlaytech_Incremental]
@TransactionUtcDate datetime
AS

BEGIN
	
	IF OBJECT_ID(N'etl.AllChildTransactions', N'U') IS NOT NULL

	BEGIN
		TRUNCATE TABLE [etl].[AllChildTransactions]
	END;

	IF OBJECT_ID(N'etl.AuxTempTransccionesPlaytech_placed_settled_bets', N'U') IS NOT NULL 
	BEGIN
		TRUNCATE TABLE [etl].[AuxTempTransccionesPlaytech_placed_settled_bets]
	END;
	
	BEGIN TRANSACTION;

		INSERT INTO [etl].[AuxTempTransccionesPlaytech_placed_settled_bets]
		([bet_id])
		SELECT t.[bet_id]  
		FROM 
		(
			SELECT pb.[bet_id] 
			FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
			WHERE pb.[leg_no] = 0
				  and pb.[part_no] = 0
				  and pb.[bet_status] not in ('X') -- QUITAR LAS CANCELADAS DEL SISTEMA
				  and (pb.[stake]-pb.[bonus_bal_stake]) <> 0.0 --QUITAR TICKETS CON TOTAL DE STAKE CON BONUS BALANCE (JUEGO CON EL SALDO DEL BONO DEL CLIENTE)
				  /* POR FECHA CREACION O RESOLUCION */
				  and pb.[cr_date] >= @TransactionUtcDate
			UNION ALL
			SELECT sb.[bet_id]
			FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
			WHERE sb.[leg_no] = 0
				  AND sb.[part_no] = 0
				  AND sb.[settled_at] >= @TransactionUtcDate
		) t;

		COMMIT TRANSACTION;

		WITH aux_bets ([betslip_id],[cust_id],[bet_id],[leg_no],[part_no],[TransactionUtcDate],[OrderId],[RefOrderId])
		AS (

			SELECT pb.[betslip_id]
				  ,pb.[cust_id]
				  ,pb.[bet_id]
				  ,pb.[leg_no]
				  ,pb.[part_no]
				  ,pb.[cr_date] as [TransactionUtcDate]
				  ,0 as [OrderId]
				  ,null as [RefOrderId]
			FROM [genbet_stg].[placed_bets] pb WITH(NOLOCK)
			where pb.[leg_no] = 0
			  and pb.[part_no] = 0
			  and pb.[bet_status] not in ('X') -- QUITAR LAS CANCELADAS DEL SISTEMA
			  and (pb.[stake]-pb.[bonus_bal_stake]) <> 0.0 --QUITAR TICKETS CON TOTAL DE STAKE CON BONUS BALANCE (JUEGO CON EL SALDO DEL BONO DEL CLIENTE)
			  
			  and pb.[bet_id] in (SELECT [bet_id] FROM [etl].[AuxTempTransccionesPlaytech_placed_settled_bets] WITH(NOLOCK))

			UNION ALL


			SELECT parent.[betslip_id]
				, sb.[cust_id]
				, sb.[bet_id]
				, parent.[leg_no]
				, parent.[part_no]
				, sb.[settled_at] as [TransactionUtcDate]
				, sb.[OrderId] as [OrderId]
				, sb.[RefOrderId] as [RefOrderId]
			FROM [genbet_stg].[settled_bets] sb WITH(NOLOCK)
			INNER JOIN aux_bets parent
			ON(
				sb.[bet_id] = parent.[bet_id] 
				and sb.[leg_no] = parent.[leg_no] 
				and sb.[part_no] = parent.[part_no] 
				and sb.[cust_id] = parent.[cust_id]
				and sb.[RefOrderId] = parent.[OrderId]
				)

		)
		insert into [etl].[AllChildTransactions]
		select 
		 [betslip_id]
		,[cust_id]
		,[bet_id]
		,[leg_no]
		,[part_no]
		,[TransactionUtcDate]
		,[OrderId]
		,[RefOrderId]
		from aux_bets
		WHERE [TransactionUtcDate] >= @TransactionUtcDate
	OPTION(RECOMPILE);

	SET FMTONLY OFF;
END


GO


