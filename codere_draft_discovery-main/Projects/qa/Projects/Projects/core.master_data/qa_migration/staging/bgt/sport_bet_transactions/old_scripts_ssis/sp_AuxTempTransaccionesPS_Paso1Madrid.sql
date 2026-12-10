USE [CodereMadrid_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_AuxTempTransaccionesPS_Paso1Madrid]    Script Date: 16/06/2026 11:29:07 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO




CREATE PROCEDURE [stg].[sp_AuxTempTransaccionesPS_Paso1Madrid]
(@StarDateKey AS int)
AS
BEGIN
	SET NOCOUNT ON;
	
	DECLARE @CodSistema as nvarchar(10) = 'MAD_BGT';
	DECLARE @SistemaId int = 0;

	select @SistemaId = max(sr.[SistemaId]) from [CodereFrameworkBI_STG].[stg].[SistemaRoot] sr with(nolock) where sr.[CodSistema] = @CodSistema

	select 
	t.[$sq_execution_id], 
	t_TransactionsId, 
	t_BetTicketsNr, 
	j_DebitAccountNr, 
	j_CreditAccountNr,
	t_TransactionTypesNr, 
	j_BalanceParam1, 
	j_BalanceParam2, 
	j_Amount, 
	convert(varchar(8), t_CreationDate, 112) * 100 + datepart(HH, t_CreationDate) as DiaHoraCreacionTransaccion, 
	@SistemaId as Sistema
	from [stg].[Madrid_JournalEntries] j  with(nolock) 
	join [stg].[Madrid_Transactions] t with(nolock)  
	on (j_TransactionsNr = t_TransactionsId) 
	where j_StatusNr = 100001 
	and t_CreationDate >= dateadd(hour,cast(RIGHT(@StarDateKey,2) as int),convert(datetime,convert(varchar(8),left(@StarDateKey,8))))
	and not exists(select 1 from [CodereMadrid_STG].[dbo].[migrated_tickets_mexico_20210308] aux
					where aux.[bt_BetTicketsId] = t.[t_BetTicketsNr] and t.[t_CreationDate] > aux.[PlaytechMigrationDate]
					) --Quitar transacciones tickets migrados a playtech mexico desde el día 2021-03-08 18:00



	OPTION(RECOMPILE)

	SET NOCOUNT OFF;

END
GO


