# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_actives_nodes_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['cust_casino_id']

# Tablas fuente
TABLE_PLAYER_PERSONAL = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_personal"
TABLE_PLAYER_ACCOUNT = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_account"
TABLE_PLAYER_SIGNUP = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_signup"
TABLE_GENBET_CUSTOMER = f"{CATALOG_PREFIX}silver_playtech.genbet.customer"
TABLE_CONTACTS_PLAYTECH_SIEBEL = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_contacts_siebel_mx"

# Tablas CDRID
TABLE_CDRID_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_CDRID_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_CDRID_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"
TABLE_CDRID_ACCOUNT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.accountbase"

# Tablas Framework
# TABLE_NODOS_ROOT_ACTIVOS = f"{CATALOG_PREFIX}silver_staging.config.system_root"
TABLE_NODOS_ROOT_ACTIVOS = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_NODOS_ACTIVOS = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt" 
TABLE_NODOS_ROOT_CALENDARIO_PAISES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# Schema auxiliar para tablas temporales
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Prefijo para tablas temporales
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = ["cdrid_contacto", "nodos_migrados", "nodos_activos"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Business Constants

# COMMAND ----------

# Definir valores constantes
NODO_ROOT_ID = 23749  # Nodo Online Mexico
SISTEMA_ID = 13  # Sistema ID para México
PARTNER_DYN_ID = 'A10D79F5-A44D-E611-9410-0050568965B0'
PARTNER_NODO_ID = 23749
PARTNER_SISTEMA_ID = 3

# COMMAND ----------

# Obtener parámetros de zona horaria con comillas incluidas
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# system_code
SYSTEM_CODE = spark.sql(f"""
    SELECT CONCAT("'", src_system_cd, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID}
""").collect()[0]['tz']

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/playtech/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: CDRID Contactos

# COMMAND ----------

# Borrar tablas temporales de runs anteriores
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

try:
    log.info("START - Creating Vista 1: CDRID Contactos")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_cdrid_contacto AS
    SELECT 
        CASE 
            WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3 
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0 
        END AS customer_system_id,
        c.cdr_playernodeid AS customer_node_id,
        c.ContactId AS customer_cdrid,
        '0' as mexos_player_code,
        c.CreatedOn AS contact_creation_date_cdrid,
        CAST(REGEXP_REPLACE(c.cdr_winLineCard, '\\|', '') AS STRING) AS contact_siebel_id_cdrid,
        CAST(REGEXP_REPLACE(c.cdr_clientcard, '\\|', '') AS STRING) AS card_id_cdrid,
        CAST(c.cdr_login AS STRING) AS username,
        CAST(c.FirstName AS STRING) AS contact_firstname,
        CAST(c.MiddleName AS STRING) AS contact_lastname1,
        CAST(c.LastName AS STRING) AS contact_lastname2,
        CAST(CASE c.GenderCode 
            WHEN 1 THEN 'M'
            WHEN 2 THEN 'F'
            ELSE NULL
        END AS STRING) AS contact_sex,
        c.BirthDate AS contact_birthdate,
        CAST(c.MobilePhone AS STRING) AS contact_phone_number,
        CAST(c.EMailAddress1 AS STRING) AS contact_email,
        CASE 
            WHEN sl.iav_CssRecordId IS NULL THEN CAST('00000000-0000-0000-0000-000000000000' AS STRING)
            ELSE CAST(sl.iav_CssRecordId AS STRING)
        END AS hall_dyn_id
    FROM {TABLE_CDRID_CONTACT_BASE} c
    INNER JOIN {TABLE_CDRID_PARTNER_BASE} prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId 
        AND prtnr.iav_clave IN ('MEX_OL')
    LEFT JOIN {TABLE_CDRID_SISTEMA_BASE} sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    LEFT JOIN {TABLE_CDRID_ACCOUNT_BASE} sl
        ON c.ParentCustomerId = sl.AccountId
    """)

    count = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_cdrid_contacto").first().cnt
    log.info(f"Vista 1: CDRID Contactos creada exitosamente con {count} registros")
    
except Exception as e:
    log.error(f"Error creating Vista 1 - CDRID Contactos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Nodos Migrados

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Nodos Migrados")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_nodos_migrados AS
    SELECT 
        nra.src_system_id AS customer_system_id_migrated,
        CAST(nra.src_system_cd AS STRING) AS customer_system_migrated,
        nra.node_root_bgt_id AS license_id_migrated,
        CAST(nra.node_root_bgt_name AS STRING) AS license_name_migrated,
        na.bgt_nodes_id AS customer_node_id_migrated,
        CAST(na.bgt_node_name AS STRING) AS node_name_migrated,
        na.src_system_id AS provider_id_migrated,
        -- na.IsTest AS is_test_migrated,
        na.bgt_creation_date AS bgt_creation_date
    FROM {TABLE_NODOS_ROOT_ACTIVOS} nra
    LEFT JOIN {TABLE_NODOS_ACTIVOS} na
        ON nra.node_root_bgt_id = na.node_root_bgt_id AND na.is_test = false
    WHERE na.bgt_nodes_id IS NOT NULL
        AND na.bgt_node_types_cd <> 102
        AND nra.node_root_bgt_id = {NODO_ROOT_ID}
    """)

    count = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_nodos_migrados").first().cnt
    log.info(f"Vista 2: Nodos Migrados creada exitosamente con {count} registros")
    
except Exception as e:
    log.error(f"Error creating Vista 2 - Nodos Migrados: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Nodos Activos

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Nodos Activos")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_nodos_activos AS
    SELECT 
        nra.src_system_id AS src_system_id,
        nra.src_system_cd AS src_system_cd,
        nra.node_root_bgt_id AS root_node_id,
        nra.node_root_bgt_name AS root_node_desc,
        na.bgt_nodes_id AS node_id, 
        na.bgt_node_name AS node_name, 
        nra.customer_cards_node_bgt_id AS customer_cards_node_id, 
        nra.customer_cards_node_bgt_name AS customer_cards_name, 
        nra.is_node_online AS node_online,
        na.bgt_node_types_cd AS node_type, 
        na.bgt_parent_nodes_id AS parent_node, 
        na.bgt_node_type_name AS node_type_name,
        CASE 
            WHEN na.bgt_node_types_cd = 10112 THEN CAST('SST' AS STRING)
            WHEN na.bgt_node_types_cd = 10115 THEN CAST('TILL' AS STRING)
            WHEN na.bgt_node_types_cd = 10114 THEN CAST('TAC' AS STRING)
            WHEN na.bgt_node_types_cd = 10118 THEN CAST('TPP' AS STRING)
            WHEN na.bgt_node_types_cd = 10111 AND nra.is_node_online = 0 THEN CAST('CustomerCards' AS STRING)
            WHEN na.bgt_node_types_cd = 10111 AND nra.is_node_online = 1 THEN CAST('OnlineUsers' AS STRING)
            ELSE CAST('Desconocido' AS STRING)
        END AS type,
        na.src_system_id as provider_id,
        nra.type_customer_card_name as card_type,
        na.bgt_creation_date AS creation_date,
        nrca.country AS country,
        nrca.offset_business_time as offset_business_time,
        nrca.time_zone as time_zone
    FROM {TABLE_NODOS_ROOT_CALENDARIO_PAISES} nrca
    JOIN {TABLE_NODOS_ROOT_ACTIVOS} nra
        ON nrca.node_root_bgt_id = nra.node_root_bgt_id
    JOIN {TABLE_NODOS_ACTIVOS} na
        ON nra.node_root_bgt_id = na.node_root_bgt_id AND na.is_test = false
    WHERE na.bgt_nodes_id IS NOT NULL 
    """)
    
    count = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_nodos_activos").first().cnt
    log.info(f"Vista 3: Nodos Activos creada exitosamente con {count} registros")
    
except Exception as e:
    log.error(f"Error creating Vista 3 - Nodos Activos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Source Data - Query Principal Enriquecida

# COMMAND ----------

try:
    log.info(f"START READ DATA FOR {DST_FULL_TABLE_NAME}")
    
    df_source = spark.sql(f"""
    SELECT DISTINCT 
        -- ===== CAMPOS BASE DEL JUGADOR =====
        der_pp.CODE AS cust_casino_id,
        gb_c.cust_id AS cust_bet_id,
        der_pp.USERNAME AS username,
        der_ac.CASINOCODE AS casino_code,
        der_ac.CASINONAME AS casino_name,
        COALESCE(
        CASE WHEN der_ac.INTERNALACCOUNT = 1 OR der_pp.EMAIL = 'test@playtech.com' THEN 1 ELSE 0 END, 
            CASE WHEN gb_c.is_test_cust = 'N' THEN 0 ELSE 1 END
        ) AS is_test,
        der_ps.SIGNUPDATE AS casino_creation_utc_date,
        gb_c.cr_date AS genbet_creation_utc_date,
        
        -- ===== CAMPOS DE SIEBEL/CDRID =====
        COALESCE(CAST(stg_c.contact_siebel_id AS STRING), cdrid.contact_siebel_id_cdrid) AS contact_siebel_id,
        CAST(stg_c.customercard_number AS STRING) AS card_number,
        stg_c.contact_cdr_id AS customer_cdrid,
        CASE 
            WHEN stg_c.contact_cdr_id IS NOT NULL THEN 
                COALESCE(stg_c.contact_node_id, cdrid.customer_node_id, der_pp.CODE)
            ELSE 
                COALESCE(cdrid.customer_node_id, der_pp.CODE)
        END AS customer_node_id,
        CASE 
            WHEN stg_c.contact_cdr_id IS NOT NULL THEN COALESCE(stg_c.contact_system_id, cdrid.customer_system_id, 13)
            ELSE COALESCE(cdrid.customer_system_id, 13)
        END AS customer_system_id,
        
        -- ===== CAMPOS PARTNER =====
        CAST('{PARTNER_DYN_ID}' AS STRING) AS src_license_id,
        {PARTNER_NODO_ID} AS license_node_id,
        {PARTNER_SISTEMA_ID} AS license_system_id,
        
        -- ===== CAMPOS CDRID CONTACTO =====
        '0' AS mexos_player_code,
        cdrid.contact_creation_date_cdrid,
        cdrid.card_id_cdrid,
        cdrid.contact_firstname,
        cdrid.contact_lastname1,
        cdrid.contact_lastname2,
        cdrid.contact_sex,
        cdrid.contact_birthdate,
        cdrid.contact_phone_number,
        cdrid.contact_email,
        cdrid.hall_dyn_id,
        
        -- ===== CAMPOS CONSOLIDADOS NODOS (prioridad: activos > migrados) =====
        COALESCE(na.src_system_id, nm.customer_system_id_migrated, {SISTEMA_ID}) AS src_system_id,
        COALESCE(na.src_system_cd, nm.customer_system_migrated, 'Mexico Online Playtech') AS src_system_cd,
        COALESCE(na.root_node_id, nm.license_id_migrated) AS root_node_id,
        COALESCE(na.root_node_desc, nm.license_name_migrated, 'Mexico Online') AS root_node_desc,
        COALESCE(na.node_id, nm.customer_node_id_migrated) AS node_id,
        COALESCE(na.node_name, nm.node_name_migrated) AS node_name,
        COALESCE(na.provider_id, nm.provider_id_migrated, 6) AS provider_id,
        COALESCE(na.creation_date, nm.bgt_creation_date) AS creation_date,
        
        -- ===== CAMPOS EXCLUSIVOS DE NODOS ACTIVOS =====
        -- customer_cards_node_id: prioridad root 4120, si no existe usa na.customer_cards_node_id
        COALESCE(
            (SELECT DISTINCT node_id 
             FROM {TMP}_nodos_activos 
             WHERE node_type_name = 'CustomerCards' 
             AND root_node_id = 4120
             LIMIT 1),
            na.customer_cards_node_id
        ) AS customer_cards_node_id,
        na.customer_cards_name,
        na.node_online,
        na.node_type,
        na.parent_node,
        na.node_type_name,
        na.type AS node_classification_type,
        na.card_type,
        na.country,
        na.offset_business_time,
        na.time_zone,
        
        -- ===== CAMPOS CALCULADOS =====
        COALESCE(na.node_id, {PARTNER_NODO_ID}) AS hall_node_id,
        COALESCE(na.src_system_id, {PARTNER_SISTEMA_ID}) AS hall_system_id
        
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    JOIN {TABLE_PLAYER_ACCOUNT} der_ac
        ON der_pp.CODE = der_ac.CODE 
        AND der_pp.CASINONAME = der_ac.CASINONAME
    LEFT JOIN {TABLE_PLAYER_SIGNUP} der_ps
        ON der_ps.CODE = der_ac.CODE 
        AND der_ps.CASINONAME = der_ac.CASINONAME
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username 
        AND der_pp.CASINONAME = gb_c.casino_name
    LEFT JOIN {TABLE_CONTACTS_PLAYTECH_SIEBEL} stg_c
        ON stg_c.playtech_code = der_pp.CODE
    
    -- JOIN con vista CDRID
    LEFT JOIN {TMP}_cdrid_contacto cdrid
        ON LOWER(TRIM(cdrid.username)) = LOWER(TRIM(der_pp.USERNAME))
        OR cdrid.customer_cdrid = stg_c.contact_cdr_id
    
    -- JOIN con vista Nodos Migrados
    LEFT JOIN {TMP}_nodos_migrados nm
        ON nm.customer_node_id_migrated = CASE 
            WHEN stg_c.contact_cdr_id IS NOT NULL THEN stg_c.contact_node_id 
            ELSE der_pp.CODE 
        END
    
    -- JOIN con vista Nodos Activos
    LEFT JOIN {TMP}_nodos_activos na
        ON na.node_id = CASE 
            WHEN stg_c.contact_cdr_id IS NOT NULL THEN stg_c.contact_node_id 
            ELSE der_pp.CODE 
        END
        AND na.root_node_id = {NODO_ROOT_ID}
    """)
    
    record_count = df_source.count()
    log.info(f"Total records read: {record_count}")
    log.info(f"FINISH READ DATA FOR {DST_FULL_TABLE_NAME}")
    
except Exception as ex:
    log.error(f"ERROR READING DATA FOR {DST_FULL_TABLE_NAME} --> {ex}")    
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
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create destination table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME} --> {ex}")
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
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME} --> {ex}")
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

# COMMAND ----------


