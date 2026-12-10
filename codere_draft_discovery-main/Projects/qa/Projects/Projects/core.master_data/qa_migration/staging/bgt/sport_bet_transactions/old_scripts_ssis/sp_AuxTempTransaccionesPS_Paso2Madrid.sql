USE [CodereMadrid_STG]
GO

/****** Object:  StoredProcedure [stg].[sp_AuxTempTransaccionesPS_Paso2Madrid]    Script Date: 16/06/2026 11:29:13 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO


CREATE PROCEDURE [stg].[sp_AuxTempTransaccionesPS_Paso2Madrid]
AS
BEGIN
			
		SET NOCOUNT ON;

			SELECT	t_TransactionsId,
					a_NodesNr,
					t_BetTicketsNr, 
					a_AccountNamesNr, 
					t_TransactionTypesNr, 
					j_BalanceParam1,
					j_BalanceParam2, 
					Sistema, 
					DiaHoraCreacionTransaccion, 
					max([$sq_execution_id]) as [$sq_execution_id],
					sum(Amount) as Amount,
					CAST(0 as bit) as IsARC
			FROM	(
					SELECT	p1.[$sq_execution_id], 
							t_TransactionsId,
							t_BetTicketsNr, 
							t_TransactionTypesNr, 
							j_BalanceParam1, 
							j_BalanceParam2, 
							-j_Amount Amount, 
							DiaHoraCreacionTransaccion,
							Sistema,
							a_NodesNr,
							a_AccountNamesNr 
					FROM	[CodereFrameworkBI_STG].stg.TSMadridPaso1 p1 with(nolock) inner join
							[stg].[Madrid_Accounts] with(nolock)
								ON (j_DebitAccountNr = a_AccountsId) join
							[CodereFrameworkBI_STG].[stg].[NodosActivos] n with(nolock)
								ON (a_NodesNr = n.[n_NodesId])
					WHERE	a_AccountNamesNr IN (3,4,9,10,23,11,25,2701,2705,2704,102,105) AND n.IdSistema = p1.Sistema
							AND n.n_NodeTypesNr <> 102 AND n.nodoTipo = 'Online' AND t_BetTicketsNr <> -1 AND n.IsTest = 0
		
				UNION ALL
			
					SELECT	p1.[$sq_execution_id], 
							t_TransactionsId,
							t_BetTicketsNr, 
							t_TransactionTypesNr, 
							j_BalanceParam1, 
							j_BalanceParam2, 
							j_Amount Amount, 
							DiaHoraCreacionTransaccion,
							Sistema,
							a_NodesNr,
							a_AccountNamesNr 
					FROM	[CodereFrameworkBI_STG].stg.TSMadridPaso1 p1 with(nolock) inner join
							[stg].[Madrid_Accounts] with(nolock)
								ON (j_CreditAccountNr = a_AccountsId) join
							[CodereFrameworkBI_STG].[stg].[NodosActivos] n with(nolock)
								ON (a_NodesNr = n.[n_NodesId] )
					WHERE	a_AccountNamesNr IN (3,4,9,10,23,11,25,2701,2705,2704,102,105) AND n.IdSistema = p1.Sistema
							AND n.n_NodeTypesNr <> 102 AND n.nodoTipo = 'Online' AND t_BetTicketsNr <> -1 AND n.IsTest = 0
				UNION ALL

					SELECT	p1.[$sq_execution_id], 
							t_TransactionsId,
							t_BetTicketsNr, 
							t_TransactionTypesNr, 
							j_BalanceParam1, 
							j_BalanceParam2, 
							-j_Amount Amount,
							DiaHoraCreacionTransaccion,
							Sistema,
							a_NodesNr,
							a_AccountNamesNr 
					FROM	[CodereFrameworkBI_STG].stg.TSMadridPaso1 p1 with(nolock) inner join
							[stg].[Madrid_Accounts] with(nolock)
								ON (j_DebitAccountNr = a_AccountsId) join
							[CodereFrameworkBI_STG].[stg].[NodosActivos] n with(nolock) 
								ON(a_NodesNr = n.[n_NodesId])
					WHERE	a_AccountNamesNr IN (3,4,9,10,23,11,25,2701,2705,2704,102,105) AND n.IdSistema = p1.Sistema
							AND n.n_NodeTypesNr <> 102 AND n.nodoTipo <> 'Online' AND n.IsTest = 0

				UNION ALL

					SELECT	p1.[$sq_execution_id], 
							t_TransactionsId,
							t_BetTicketsNr, 
							t_TransactionTypesNr, 
							j_BalanceParam1, 
							j_BalanceParam2,
							j_Amount Amount,
							DiaHoraCreacionTransaccion,
							Sistema,
							a_NodesNr,
							a_AccountNamesNr 
					FROM	[CodereFrameworkBI_STG].stg.TSMadridPaso1 p1 with(nolock) inner join
							[stg].[Madrid_Accounts] with(nolock) 
								ON (j_CreditAccountNr = a_AccountsId) join
							[CodereFrameworkBI_STG].[stg].[NodosActivos] n with(nolock) 
								ON (a_NodesNr = n.[n_NodesId])
					WHERE	a_AccountNamesNr IN (3,4,9,10,23,11,25,2701,2705,2704,102,105) AND n.IdSistema = p1.Sistema
							AND n.n_NodeTypesNr <> 102 AND n.nodoTipo <> 'Online' AND n.IsTest = 0
					) x

			GROUP BY t_TransactionsId, a_NodesNr,t_BetTicketsNr, a_AccountNamesNr, t_TransactionTypesNr, j_BalanceParam1, j_BalanceParam2, Sistema, DiaHoraCreacionTransaccion

	OPTION(RECOMPILE)

	SET NOCOUNT OFF;

END
GO


