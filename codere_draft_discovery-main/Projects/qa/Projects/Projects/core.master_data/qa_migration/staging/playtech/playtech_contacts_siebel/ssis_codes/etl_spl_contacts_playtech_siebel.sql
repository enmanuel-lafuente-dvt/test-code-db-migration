USE [PlaytechCodereOnlineMx_STG]
GO

/****** Object:  StoredProcedure [etl].[sp_ContactsPlaytechSiebel]    Script Date: 25/06/2026 13:23:58 ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO





-- =============================================
-- Author:		Pablo Martinez
-- Create date: 2020-09-08
-- Description:	Carga tabla ContactsPlaytechSiebel
-- Update: 2023-06-28, Pablo Martinez, BAUBIAADD-1315: Forzar collation SQL_Latin1_General_CP1_CS_AS para el campo username ya que en el middleware, campo username, el collation es Modern_Spanish_CI_AS y CDRID, campo cdr_login, el collation es SQL_Latin1_General_CP1_CI_AS
-- =============================================
CREATE PROCEDURE [etl].[sp_ContactsPlaytechSiebel]
	-- Add the parameters for the stored procedure here
	@execution_id bigint 
AS
BEGIN
	-- SET NOCOUNT ON added to prevent extra result sets from
	-- interfering with SELECT statements.
	SET NOCOUNT ON;

	BEGIN TRAN
	INSERT INTO [stg].[ContactsPlaytechSiebel]
	([PlaytechCode]
    ,[Username]
    ,[SiebelId]
    ,[Status]
    ,[CodereId]
    ,[CreationDate]
    ,[ModificationDate]
    ,[CardNumber]
	,[BgtNodeId]
    ,[ContactoFirstname]
    ,[ContactoLastname1]
    ,[ContactoLastname2]
    ,[ContactoSex]
    ,[ContactoBirthdate]
    ,[ContactoPhoneNumber]
    ,[ContactoEmail]
	,[ContactoSistemaId]
    ,[ContactoCdrId]
    ,[ContactoNodoId]
    ,[ContactoSiebelId]
    ,[PartnerDynId]
	,[FlagMigracion]
	,[$sq_row_hash]
	,[$sq_execution_id]
	,[audit_creation_date])
	SELECT 
	s.[PlaytechCode]
    ,s.[Username] collate SQL_Latin1_General_CP1_CS_AS -- Case Sensitive al descargar los datos de DER-MYSQL
    ,s.[SiebelId]
    ,s.[Status]
    ,s.[CodereId]
    ,s.[CreationDate]
    ,s.[ModificationDate]
    ,s.[CardNumber]
	,s.[BgtNodeId]
    ,s.[ContactoFirstname]
    ,s.[ContactoLastname1]
    ,s.[ContactoLastname2]
    ,s.[ContactoSex]
    ,s.[ContactoBirthdate]
    ,s.[ContactoPhoneNumber]
    ,s.[ContactoEmail]
	,s.[ContactoSistemaId]
    ,s.[ContactoCdrId]
    ,s.[ContactoNodoId]
    ,s.[ContactoSiebelId]
    ,s.[PartnerDynId]
	,s.[FlagMigracion]
	,s.[$sq_row_hash]
	,s.[$sq_execution_id]
	,s.[audit_creation_date]
	FROM [delta].[ContactsPlaytechSiebelInsert] s
	where s.[$sq_execution_id]=@execution_id

	COMMIT;

	MERGE INTO [stg].[ContactsPlaytechSiebel] t
	USING (select * from [delta].[ContactsPlaytechSiebel] where [$sq_execution_id]=@execution_id) s
	ON (t.[PlaytechCode] = s.[PlaytechCode])
	WHEN NOT MATCHED BY TARGET THEN
	/* INSERT */
	INSERT 
	([PlaytechCode]
    ,[Username]
    ,[SiebelId]
    ,[Status]
    ,[CodereId]
    ,[CreationDate]
    ,[ModificationDate]
    ,[CardNumber]
	,[BgtNodeId]
    ,[ContactoFirstname]
    ,[ContactoLastname1]
    ,[ContactoLastname2]
    ,[ContactoSex]
    ,[ContactoBirthdate]
    ,[ContactoPhoneNumber]
    ,[ContactoEmail]
	,[ContactoSistemaId]
    ,[ContactoCdrId]
    ,[ContactoNodoId]
    ,[ContactoSiebelId]
    ,[PartnerDynId]
	,[FlagMigracion]
	,[$sq_row_hash]
	,[$sq_execution_id]
	,[audit_creation_date])
	VALUES
	(s.[PlaytechCode]
    ,s.[Username] collate SQL_Latin1_General_CP1_CS_AS -- Case Sensitive al descargar los datos de DER-MYSQL
    ,s.[SiebelId]
    ,s.[Status]
    ,s.[CodereId]
    ,s.[CreationDate]
    ,s.[ModificationDate]
    ,s.[CardNumber]
	,s.[BgtNodeId]
    ,s.[ContactoFirstname]
    ,s.[ContactoLastname1]
    ,s.[ContactoLastname2]
    ,s.[ContactoSex]
    ,s.[ContactoBirthdate]
    ,s.[ContactoPhoneNumber]
    ,s.[ContactoEmail]
	,s.[ContactoSistemaId]
    ,s.[ContactoCdrId]
    ,s.[ContactoNodoId]
    ,s.[ContactoSiebelId]
    ,s.[PartnerDynId]
	,s.[FlagMigracion]
	,s.[$sq_row_hash]
	,s.[$sq_execution_id]
	,s.[audit_creation_date])

	/* UPDATE */
	WHEN MATCHED /*AND s.[$sq_row_hash] <> t.[$sq_row_hash]*/ THEN
	UPDATE SET 

	
	 t.[PlaytechCode] = s.[PlaytechCode]
	,t.[Username] = s.[Username] collate SQL_Latin1_General_CP1_CS_AS  -- Case Sensitive al descargar los datos de DER-MYSQL
	,t.[SiebelId] = s.[SiebelId]
	,t.[Status] = s.[Status]
	,t.[CodereId] = s.[CodereId]
	,t.[CreationDate] = s.[CreationDate]
	,t.[ModificationDate] = s.[ModificationDate]
	,t.[CardNumber] = s.[CardNumber]
	,t.[BgtNodeId] = s.[BgtNodeId]
	,t.[ContactoFirstname] = s.[ContactoFirstname]
	,t.[ContactoLastname1] = s.[ContactoLastname1]
	,t.[ContactoLastname2] = s.[ContactoLastname2]
	,t.[ContactoSex] = s.[ContactoSex]
	,t.[ContactoBirthdate] = s.[ContactoBirthdate]
	,t.[ContactoPhoneNumber] = s.[ContactoPhoneNumber]
	,t.[ContactoEmail] = s.[ContactoEmail]
	,t.[ContactoSistemaId] = s.[ContactoSistemaId]
    ,t.[ContactoCdrId] = s.[ContactoCdrId]
    ,t.[ContactoNodoId] = s.[ContactoNodoId]
    ,t.[ContactoSiebelId] = s.[ContactoSiebelId]
    ,t.[PartnerDynId] = s.[PartnerDynId]
	,t.[FlagMigracion] = s.[FlagMigracion]
	,t.[$sq_row_hash] = s.[$sq_row_hash]
	,t.[$sq_execution_id] = s.[$sq_execution_id]
	,t.[audit_modification_date] = s.[audit_modification_date]
	;


END
GO


