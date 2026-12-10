# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
from unicodedata import normalize as _unicode_normalize
import re as _re

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_CONTACTS_PLAYTECH_SIEBEL = f"{CATALOG_PREFIX}silver_dynamics.codereid_playtechmx.ContactsPlaytechSiebel"
TABLE_GENBET_CUSTOMER = f"{CATALOG_PREFIX}silver_playtech.genbet.customer"
TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.ContactBase"
TABLE_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerBase"
TABLE_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemaBase"

# PARÁMETROS DE DESTINO
# DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_contacts_siebel_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['playtech_code']

# Constantes de negocio
PARTNER_DYN_ID = 'A10D79F5-A44D-E611-9410-0050568965B0'  # Partner México Online
PARTNER_CLAVE = 'MEX_OL'  # Clave de partner México Online
FECHA_MIGRACION = '2021-03-09'  # Fecha de migración del sistema

# Schema auxiliar para tablas temporales
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# UDF normalización de strings: case + accent insensitive (equivalente a SQL Server Modern_Spanish_CI_AI)
def _normalize_str(text):
    if text is None:
        return None
    nfkd = _unicode_normalize('NFKD', str(text).upper().strip())
    return _re.sub(r'[\u0300-\u036f]', '', nfkd)

spark.udf.register("normalize_str", _normalize_str)

# Prefijo para tablas temporales
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = ["contactos_base", "datos_cdrid", "contactos_final"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/playtech/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Limpieza de Tablas Temporales

# COMMAND ----------

# Borrar tablas temporales de runs anteriores
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## CTE 2: Contactos Base (Playtech + Siebel + Genbet)

# COMMAND ----------

try:
    log.info("START - Creating CTE 2: Contactos base")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_contactos_base AS
        SELECT 
            c.PlaytechPlayerCode AS PlaytechCode, 
            cust.cust_id AS PlaytechGenityCode,
            c.Username,
            c.SiebelId,
            c.Status,
            c.CodereId,
            c.CreationDate,
            c.ModificationDate,
            c.CardNumber,
            c.BgtNodeId,
            '{PARTNER_DYN_ID}' AS PartnerDynId,
            CASE 
                WHEN c.CreationDate < CAST('{FECHA_MIGRACION}' AS TIMESTAMP) THEN 1 
                ELSE 0 
            END AS FlagMigracion
        FROM {TABLE_CONTACTS_PLAYTECH_SIEBEL} c
        LEFT JOIN {TABLE_GENBET_CUSTOMER} cust
            ON normalize_str(c.username) = normalize_str(cust.username)
        WHERE c.PlaytechPlayerCode IS NOT NULL
    """)
    
    log.info("CTE 2: Contactos base creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating CTE 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CTE 3: Datos CDRID (CRM Dynamics)

# COMMAND ----------

try:
    log.info("START - Creating CTE 3: Datos CDRID")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_datos_cdrid AS
        WITH base AS (
            SELECT 
                c.cdr_login AS Usuario,
                c.ContactId AS ContactoCdrId,
                CASE 
                    WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3 
                    WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                    WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                    ELSE 0 
                END AS ContactoSistemaId,
                c.cdr_playernodeid AS ContactoNodoId,
                c.CreatedOn AS ContactoCreationDate,
                replace(c.cdr_winLineCard,'|','') AS ContactoSiebelId,
                replace(c.cdr_clientcard,'|','') AS TarjetaId,
                c.FirstName AS ContactoFirstname,
                c.MiddleName AS ContactoLastname1,
                c.LastName AS ContactoLastname2,
                CASE c.GenderCode 
                    WHEN 1 THEN 'M' 
                    WHEN 2 THEN 'F' 
                END AS ContactoSex,
                c.BirthDate AS ContactoBirthdate,
                c.MobilePhone AS ContactoPhoneNumber,
                c.EMailAddress1 AS ContactoEmail,
                ROW_NUMBER() OVER (
                    PARTITION BY normalize_str(c.cdr_login)
                    ORDER BY c.CreatedOn DESC
                ) AS _rn
            FROM {TABLE_CONTACT_BASE} c 
            INNER JOIN {TABLE_PARTNER_BASE} prtnr  
                ON c.cdr_partnerid = prtnr.iav_partnerId 
                AND prtnr.iav_clave = '{PARTNER_CLAVE}'
            LEFT OUTER JOIN {TABLE_SISTEMA_BASE} sstm  
                ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        )
        SELECT 
            Usuario, ContactoCdrId, ContactoSistemaId, ContactoNodoId, ContactoCreationDate,
            ContactoSiebelId, TarjetaId, ContactoFirstname, ContactoLastname1, ContactoLastname2,
            ContactoSex, ContactoBirthdate, ContactoPhoneNumber, ContactoEmail
        FROM base
        WHERE _rn = 1
    """)
    
    log.info("CTE 3: Datos CDRID creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating CTE 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista Final: Merge de Contactos con Datos CDRID

# COMMAND ----------

try:
    log.info("START - Creating Vista Final: Merge de contactos")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_contactos_final AS
        SELECT 
            -- Identificadores principales
            cb.PlaytechCode as playtech_code,
            cb.PlaytechGenityCode as playtech_genity_code,
            '0' AS mexos_player_code,
            cb.Username as username,
            cb.SiebelId as siebel_id,
            cb.Status as status,
            cb.CodereId as src_customer_cdr_id,
            
            -- Fechas
            cb.CreationDate as creation_date,
            cb.ModificationDate as modification_date,
            
            -- Tarjetas y nodos
            cb.CardNumber as customercard_number,
            cb.BgtNodeId as bgt_node_id,
            
            -- Datos personales (prioridad: match_usuario > match_id)
            COALESCE(match_usuario.ContactoFirstname, match_id.ContactoFirstname) AS contact_firstname,
            COALESCE(match_usuario.ContactoLastname1, match_id.ContactoLastname1) AS contact_lastname1,
            COALESCE(match_usuario.ContactoLastname2, match_id.ContactoLastname2) AS contact_lastname2,
            COALESCE(match_usuario.ContactoSex, match_id.ContactoSex) AS contact_sex,
            COALESCE(match_usuario.ContactoBirthdate, match_id.ContactoBirthdate) AS contact_birthdate,
            COALESCE(match_usuario.ContactoPhoneNumber, match_id.ContactoPhoneNumber) AS contact_phone_number,
            COALESCE(match_usuario.ContactoEmail, match_id.ContactoEmail) AS contact_email,
            
            -- contact_system_id con lógica de migración
            CASE 
                WHEN COALESCE(match_usuario.ContactoCdrId, match_id.ContactoCdrId) IS NULL THEN 
                    CASE 
                        WHEN cb.FlagMigracion = 0 THEN 13  -- Cliente nuevo → Sistema México
                        ELSE 3  -- Cliente migrado → Sistema Madrid
                    END
                ELSE COALESCE(match_usuario.ContactoSistemaId, match_id.ContactoSistemaId)
            END AS contact_system_id, 
            
            COALESCE(match_usuario.ContactoCdrId, match_id.ContactoCdrId) AS contact_cdr_id,
            
            -- contact_node_id: fallback a PlaytechCode SOLO para clientes nuevos (FlagMigracion = 0).
            -- Para migrados sin nodo CDRID se mantiene NULL (fiel al SSIS).
            CASE 
                WHEN COALESCE(match_usuario.ContactoNodoId, match_id.ContactoNodoId) IS NULL 
                     AND cb.FlagMigracion = 0 
                THEN cb.PlaytechCode
                ELSE COALESCE(match_usuario.ContactoNodoId, match_id.ContactoNodoId)
            END AS contact_node_id,
            
            COALESCE(match_usuario.ContactoSiebelId, match_id.ContactoSiebelId) AS contact_siebel_id,
            cb.PartnerDynId as src_license_id,
            CAST(cb.FlagMigracion AS BOOLEAN) as is_migration
            
        FROM {TMP}_contactos_base cb
        
        -- MATCH 1: Por Username (prioritario, accent-insensitive)
        LEFT JOIN {TMP}_datos_cdrid match_usuario 
            ON normalize_str(cb.Username) = normalize_str(match_usuario.Usuario)
        
        -- MATCH 2: Por CodereId (solo si match_usuario falló)
        LEFT JOIN {TMP}_datos_cdrid match_id 
            ON cb.CodereId = match_id.ContactoCdrId   
            AND match_usuario.Usuario IS NULL
        
        -- NO se filtra por genbet ni CDRID: en el SSIS los lookups usan "Ignore failure"
        -- (errorRowDisposition=IgnoreFailure), por lo que los no-match pasan con NULL.
        -- Se conservan todas las filas con PlaytechPlayerCode no nulo (filtrado en CTE base).
    """)
    
    log.info("Vista Final: Merge de contactos creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista Final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM {TMP}_contactos_final")
    
    # Leer los datos de la tabla temporal final
    df_source = spark.sql(f"SELECT * FROM {TMP}_contactos_final")
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    log.info(f"FINISH READ DATA FOR {DST_FULL_TABLE_NAME}")
    
except Exception as ex:
    log.error(f"READ DATA FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Audit columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    # Aplicamos función para crear las columnas de auditoria
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create destination table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write destination table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
        
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex       

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Limpiar tablas temporales
try:
    log.info("Cleaning up temporary tables")
    for step in TMP_STEPS:
        spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")
    log.info("Temporary tables cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary tables: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
