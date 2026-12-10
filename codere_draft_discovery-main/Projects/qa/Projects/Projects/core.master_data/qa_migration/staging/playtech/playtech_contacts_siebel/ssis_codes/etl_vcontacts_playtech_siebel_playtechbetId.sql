USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  View [etl].[vContactsPlaytechSiebel_PlaytechBetId]    Script Date: 25/06/2026 13:25:57 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO


/*
Creation: 2021-01-01
Update: 
[BAUBIAADD-1315] 2023-06-29 (Pablo Martinez) Las columnas UserName de la tabla ContactBase en PlaytechMx tiene una collation Modern_Spanish_CI_AI y de la tabla ContactsPlaytechSiebel en PlaytechCodereOnlineMx_STG tiene una collation SQL_Latin1_General_CP1_CS_AS.
	Para solventar la busqueda de Contactos en CDRID de la migración, se realiza por cdr_login y ContactId. Se mantiene la collation Modern_Spanish_CI_AI del origen PlaytechMx.
*/
CREATE VIEW [etl].[vContactsPlaytechSiebel_PlaytechBetId]
AS 
select gb_c.[username]  collate Modern_Spanish_CI_AI /*SQL_Latin1_General_CP1_CI_AS*/ as [username]
,gb_c.[cust_id] as [PlaytechBetId]
from [genbet_stg].[customer] as gb_c WITH(NOLOCK)
GO


