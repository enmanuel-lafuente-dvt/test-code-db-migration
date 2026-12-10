USE [CodereCDRID_STG]
GO

/****** Object:  View [playtech_mx].[CDRID_vContacto]    Script Date: 25/06/2026 13:36:01 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO



/*
Creation: 2021-01-01
Update: 
2022-01-24 (Pablo Martinez)
	La base de datos [PlaytechCodereOnlineMx_STG] vs [CodereCDRID_STG] tiene diferente collation.
	conflict between "SQL_Latin1_General_CP1_CI_AS" and "SQL_Latin1_General_CP1_CS_AS" in the equal to operation
[BAUBIAADD-1315] 2023-06-29 (Pablo Martinez) Las columnas UserName de la tabla ContactBase en PlaytechMx tiene una collation Modern_Spanish_CI_AI y de la tabla ContactsPlaytechSiebel en PlaytechCodereOnlineMx_STG tiene una collation SQL_Latin1_General_CP1_CS_AS.
	Para solventar la busqueda de Contactos en CDRID de la migración, se realiza por cdr_login y ContactId. Se mantiene la collation Modern_Spanish_CI_AI del origen PlaytechMx.

*/
CREATE VIEW [playtech_mx].[CDRID_vContacto] as

SELECT CASE WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3 
	        WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
			WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
			ELSE 0 END AS [ContactoSistemaId], 
	   c.[cdr_playernodeid] AS [ContactoNodoId],
	   c.[ContactId] AS [ContactoCdrId],
	   c.[ContactIdPK] AS [MexosPlayerCode],
	   c.[CreatedOn] AS [ContactoCreationDate],
	   CAST(replace(c.[cdr_winLineCard],N'|',N'') AS NVARCHAR(15)) AS [ContactoSiebelId],
	   CAST(replace(c.[cdr_clientcard],N'|',N'') AS NVARCHAR(15))  AS [TarjetaId],
	   CAST(c.[cdr_login] COLLATE Modern_Spanish_CI_AI AS NVARCHAR(100)) AS [Usuario],
	   --CAST(replace(c.[cdr_login] COLLATE Modern_Spanish_CI_AI ,N'|',N'') AS NVARCHAR(100)) AS [Usuario],
	   --CAST(replace(replace(c.[cdr_login] COLLATE Modern_Spanish_CI_AI ,N'|',N''),N' ',N'') AS NVARCHAR(100)) AS [Usuario],
	   --CAST(replace(c.[cdr_login] COLLATE SQL_Latin1_General_CP1_CI_AS ,N'|',N'') AS NVARCHAR(100)) AS [Usuario],
	   --LTRIM(RTRIM(CAST(replace(replace(c.[cdr_login] COLLATE SQL_Latin1_General_CP1_CI_AS ,N'|',N''),N' ',N'') AS NVARCHAR(100)))) AS [Usuario],
	   --SQL_Latin1_General_CP1_CI_AS
	   CAST(c.[FirstName] AS NVARCHAR(50)) AS [ContactoFirstname],
	   CAST(c.[MiddleName] AS NVARCHAR(50)) AS [ContactoLastname1],
	   CAST(c.[LastName] AS NVARCHAR(50)) AS [ContactoLastname2],
	   CAST(CASE c.[GenderCode] WHEN 1 then 'M'
	                       WHEN 2 then 'F'
		END AS NVARCHAR(50)) AS [ContactoSex],
	   c.[BirthDate] AS [ContactoBirthdate],
	   CAST(c.[MobilePhone] AS NVARCHAR(50)) AS [ContactoPhoneNumber],
	   CAST(c.[EMailAddress1] AS NVARCHAR(100)) AS [ContactoEmail],
	   CASE WHEN sl.[iav_CssRecordId] IS NULL THEN cast(cast(0 as BINARY) AS UNIQUEIDENTIFIER) ELSE CAST(sl.[iav_CssRecordId] AS UNIQUEIDENTIFIER) END AS [SalaDynId]
	   
FROM [stg].[CDRID_ContactBase] as c WITH(NOLOCK) 
INNER JOIN [stg].[CDRID_iav_partnerBase] as prtnr WITH(NOLOCK) 
	ON c.[cdr_partnerid] = prtnr.[iav_partnerId] and prtnr.[iav_clave] in ('MEX_OL')
LEFT OUTER JOIN [stg].[CDRID_iav_sistemaBase] AS sstm WITH(NOLOCK) 
	ON sstm.[iav_sistemaid] = prtnr.[iav_sistemaid]
LEFT OUTER JOIN [stg].[CDRID_AccountBase] sl WITH(NOLOCK) 
	ON c.[ParentCustomerId] = sl.[AccountId]























GO


