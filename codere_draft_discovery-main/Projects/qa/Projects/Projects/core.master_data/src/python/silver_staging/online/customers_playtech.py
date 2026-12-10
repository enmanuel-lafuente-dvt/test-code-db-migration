# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta
import builtins

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Incremental")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "")  # Para modo ByDate
dbutils.widgets.text("DATE_FIN", "")  # Para modo ByDate
dbutils.widgets.text("DAYS_BACK", "4")  # Días hacia atrás para incremental

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = int(dbutils.widgets.get("DAYS_BACK"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_PLAYER_ACCOUNT = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_account"
TABLE_PLAYER_PERSONAL = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_personal"
TABLE_PLAYER_SIGNUP = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_signup"
TABLE_PLAYER_TRACKING = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_tracking"
TABLE_DEVICE_CONTEXTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.devicecontexts"
TABLE_PLAYER_LOGIN_SESSIONS = f"{CATALOG_PREFIX}silver_playtech.coderemex.playerloginsessions"
TABLE_NODOS_ACTIVOS = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx" 
TABLE_CUST_RATE_CHANGE_SEGMENTOS = f"{CATALOG_PREFIX}silver_playtech.genbet.custratechangesegmentos"
TABLE_SISTEMA_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "online"
DST_TABLE = "customer_playtech"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['contact_id', 'id_system', 'customer_node_id']

# TABLAS TEMPORALES
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = ["sistema_id", "primer_login", "dimension_contacto"]
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Definir valores constantes del sistema
NODO_ROOT_ID = 23749  # Nodo Online Mexico
COD_SISTEMA = 'MX_PLAYTECH'
SOURCE_CODE = 6  # Playtech MX
CDRID_SOURCE_CODE = 2  # CodereId
CDRID_SISTEMA_ID = 3  # CodereId/BGT Madrid

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE: {MODE}")
log.info(f"DAYS_BACK for incremental: {DAYS_BACK}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXISTS CHECKPOINT IN CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN CREATED OR ALREADY EXISTS")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT FOR {DST_FULL_TABLE_NAME}")
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        # Restar DAYS_BACK para safety margin
        # Manejar checkpoint que puede venir con o sin hora
        last_checkpoint_str = str(last_checkpoint_value)
        if ' ' in last_checkpoint_str:
            # Formato con hora: '2024-10-22 05:59:59'
            checkpoint_base = datetime.strptime(last_checkpoint_str, '%Y-%m-%d %H:%M:%S')
        else:
            # Formato solo fecha: '2024-10-22' o '1900-01-01'
            checkpoint_base = datetime.strptime(last_checkpoint_str, '%Y-%m-%d')
        START_DATE = (checkpoint_base - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        
        # Obtener fecha máxima de las tablas fuente
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(Signupdate) as fecha FROM {TABLE_PLAYER_SIGNUP}
                WHERE Signupdate >= '{START_DATE}'
                UNION ALL
                SELECT MAX(der_update_time) as fecha FROM {TABLE_PLAYER_ACCOUNT}
                WHERE der_update_time >= '{START_DATE}'
                UNION ALL
                SELECT MAX(SYNCDATE) as fecha FROM {TABLE_PLAYER_SIGNUP}
                WHERE SYNCDATE >= '{START_DATE}'
            )
        """).first().max_date
        
        # Convertir a string si es necesario
        END_DATE = str(END_DATE) if END_DATE else datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")
        
        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")
        
        # Check and set default time if not present
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"
        
        # Validaciones
        if DATE_INI_str and DATE_INI_str != '' and DATE_FIN_str and DATE_FIN_str != '':
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        else:
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
            
    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        START_DATE = '1900-01-01 00:00:00'
        
        # Para Full: obtener máxima fecha
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(Signupdate) as fecha FROM {TABLE_PLAYER_SIGNUP}
                UNION ALL
                SELECT MAX(der_update_time) as fecha FROM {TABLE_PLAYER_ACCOUNT}
                UNION ALL
                SELECT MAX(SYNCDATE) as fecha FROM {TABLE_PLAYER_SIGNUP}
            )
        """).first().max_date
        
        END_DATE = str(END_DATE) if END_DATE else datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
    
    # Convertir a string si START_DATE es datetime object
    if isinstance(START_DATE, datetime):
        START_DATE = START_DATE.strftime('%Y-%m-%d %H:%M:%S')
    if isinstance(END_DATE, datetime):
        END_DATE = END_DATE.strftime('%Y-%m-%d %H:%M:%S')
    
    log.info(f"Processing data from {START_DATE} to {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Obtener Sistema ID

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Sistema ID")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_sistema_id AS
        SELECT MAX(src_system_id) as system_id
        FROM {TABLE_SISTEMA_ROOT}
        WHERE src_system_cd = '{COD_SISTEMA}'
    """)
    
    sistema_id = spark.sql(f"SELECT * FROM {TMP}_sistema_id").first().system_id
    log.info(f"Vista 1 created successfully - Sistema ID: {sistema_id}")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Obtener Primera Fecha de Login

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Primera Fecha Login")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_primer_login AS
        SELECT 
            PlayerCode,
            MIN(sessionstarttime) as first_login_date
        FROM {TABLE_PLAYER_LOGIN_SESSIONS}
        GROUP BY PlayerCode
    """)
    
    count_logins = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_primer_login").first().cnt
    log.info(f"Vista 2 created successfully with {count_logins} players with login info")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Dimensión Contacto Principal

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Dimensión Contacto")
    
    # Construir filtro WHERE según el modo
    if MODE == 'Incremental':
        where_clause_contacto = f"""
            WHERE (ps.Signupdate >= CAST('{START_DATE}' AS TIMESTAMP) 
                   OR pa.der_update_time >= CAST('{START_DATE}' AS TIMESTAMP) 
                   OR ps.SYNCDATE >= CAST('{START_DATE}' AS TIMESTAMP))
              AND (ps.Signupdate < CAST('{END_DATE}' AS TIMESTAMP) 
                   OR pa.der_update_time < CAST('{END_DATE}' AS TIMESTAMP) 
                   OR ps.SYNCDATE < CAST('{END_DATE}' AS TIMESTAMP))
        """
    elif MODE == 'ByDate':
        where_clause_contacto = f"""
            WHERE (ps.Signupdate >= CAST('{START_DATE}' AS TIMESTAMP) 
                   OR pa.der_update_time >= CAST('{START_DATE}' AS TIMESTAMP) 
                   OR ps.SYNCDATE >= CAST('{START_DATE}' AS TIMESTAMP))
              AND (ps.Signupdate < CAST('{END_DATE}' AS TIMESTAMP) 
                   OR pa.der_update_time < CAST('{END_DATE}' AS TIMESTAMP) 
                   OR ps.SYNCDATE < CAST('{END_DATE}' AS TIMESTAMP))
        """
    else:  # Full
        where_clause_contacto = ""
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_dimension_contacto AS
        SELECT DISTINCT
            -- Main identifiers
            CAST(n.customer_system_id AS STRING) AS system,
            CAST(
                CASE 
                    WHEN n.customer_system_id IS NOT NULL THEN {CDRID_SISTEMA_ID} 
                    ELSE {sistema_id}
                END AS INT
            ) AS id_system,
            {SOURCE_CODE} AS source_code,
            CASE 
                WHEN n.customer_cdrid IS NOT NULL THEN n.customer_cdrid 
                ELSE CAST(pa.CODE AS STRING) 
            END AS contact_id,
            CAST(n.customer_node_id AS INTEGER) AS customer_node_id,
            n.cust_bet_id AS genbet_id,
            
            -- Contact type
            CAST('OnlineUsers' AS STRING) AS contact_type,
            CAST(10111 AS INTEGER) AS cod_type,
            'Online' AS node_type,
            n.Username AS contact_name,
            
            -- Personal data
            CAST(REPLACE(n.contact_siebel_id, '|', '') AS STRING) AS contact_siebel_id,
            CAST(REPLACE(pp.username, '|', '') AS STRING) AS user,
            CAST(REPLACE(pp.LastName, '|', '') AS STRING) AS lastname,
            CAST(REPLACE(pp.FullSecondSurname, '|', '') AS STRING) AS lastname2,
            CAST(REPLACE(pp.FirstName, '|', '') AS STRING) AS first_name,
            CAST(REPLACE(CONCAT_WS(' ', pp.FirstName, pp.LastName, pp.MiddleName), '|', '') AS STRING) AS full_name,
            CAST(pp.GENDER AS STRING) AS gender,
            
            -- Partner info
            CAST({NODO_ROOT_ID} AS STRING) AS partner_id,
            n.license_system_id,
            n.license_node_id,
            
            -- Contact dates
            pp.birthdate AS birthdate,
            CAST(REPLACE(pp.email, '|', '') AS STRING) AS email,
            CAST(REPLACE(pp.Phone, '|', '') AS STRING) AS phone_mobile,
            
            -- Status
            CAST(
                CASE 
                    WHEN pa.Frozen = 0 THEN 754310008 
                    WHEN pa.Frozen = 1 THEN 754310014 
                    ELSE 754310009 
                END AS INT
            ) AS status_code,
            CAST(
                CASE 
                    WHEN pa.Frozen = 0 THEN 'Activo (A)' 
                    WHEN pa.Frozen = 1 THEN 'Suspendido (S)' 
                    ELSE 'Anulación contrato (AC)' 
                END AS STRING
            ) AS status,
            
            -- Hall info
            n.hall_dyn_id,
            n.hall_system_id,
            n.hall_node_id,
            CAST(0.0 AS DECIMAL(19,4)) AS real_balance,
            
            -- Dates
            ps.Signupdate AS registration_date,
            ps.Signupdate AS creation_date,
            pa.der_update_time AS modification_utc_date,
            
            -- Document
            CAST(NULL AS STRING) AS document_type,
            
            -- Country and nationality
            CAST(NULL AS STRING) AS residence_country,
            CAST(NULL AS STRING) AS residence_country_iso,
            CAST(NULL AS STRING) AS residence_country_iso2,
            CAST(NULL AS STRING) AS residence_country_ison,
            CAST(NULL AS STRING) AS nationality,
            CAST(NULL AS STRING) AS nationality_iso,
            CAST(NULL AS STRING) AS nationality_iso2,
            CAST(NULL AS STRING) AS nationality_ison,
            
            -- Address
            CAST(REPLACE(pp.Province, '|', '') AS STRING) AS province,
            CAST(REPLACE(pp.CountryName, '|', '') AS STRING) AS country,
            CAST(REPLACE(pp.City, '|', '') AS STRING) AS city,
            CAST(REPLACE(pp.Zip, '|', '') AS STRING) AS postcode,
            CAST(REPLACE(pp.Address, '|', '') AS STRING) AS address_1,
            
            -- Occupation
            CAST(pp.Occupation AS STRING) AS occupation,
            
            -- Preferences
            CAST('Si' AS STRING) AS documentary_verification,
            CAST('Enviar' AS STRING) AS accept_promotional_sms,
            CAST('Permitir' AS STRING) AS accept_promotional_email,
            CAST('Enviar' AS STRING) AS accept_email_marketing,
            CAST('Permitir' AS STRING) AS accept_phone_call,
            CAST('Permitir' AS STRING) AS accept_alerts,
            
            -- Test account
            CAST(
                CASE 
                    WHEN pa.INTERNALACCOUNT = false THEN 'No' 
                    ELSE 'Sí' 
                END AS STRING
            ) AS test_account,
            
            -- Registration source
            CAST(NULL AS INTEGER) AS registered_from_value,
            CAST(NULL AS STRING) AS registered_from,
            
            -- Registration device
            CASE 
                WHEN d.OSNAME LIKE '%Windows%' OR d.OSNAME LIKE '%Mac%' OR d.OSNAME LIKE '%Linux%' OR d.OSNAME LIKE '%macintosh%' THEN 'Desktop'
                WHEN d.DEVICETYPE LIKE '%ipad%' OR d.DEVICETYPE LIKE '%note%' OR d.OSNAME LIKE '%Chrome OS%' THEN 'Tablet'
                ELSE 'Mobile'
            END AS registration_device,
            
            -- Other fields
            CAST(NULL AS STRING) AS local_charge,
            CAST(NULL AS STRING) AS tax_region_code,
            CAST(NULL AS TIMESTAMP) AS verification_utc_date,
            CAST(NULL AS TIMESTAMP) AS document_expedition_date,
            CAST(NULL AS STRING) AS fraud_tracking,
            CAST(NULL AS STRING) AS reaffiliated,
            CAST(NULL AS STRING) AS bonus_code,
            CAST(0 AS DECIMAL(23,10)) AS bonus_amount,
            
            -- Card
            n.card_number,
            
            -- Status changes
            CAST(NULL AS STRING) AS status_change_reason,
            CAST(NULL AS TIMESTAMP) AS status_change_utc_date,
            
            -- Mexos tracking
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(pa.ADVERTISERUSERNAME AS STRING) 
            END AS mexos_advertiser,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'ABCDEFGHIJKLMNOPQRSTUVXYZ_TEST_CODERE' 
                ELSE CAST(pt.TRACKINGID1 AS STRING) 
            END AS mexos_btag,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(pt.TRACKINGID10 AS STRING) 
            END AS mexos_acquisition_source,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(pa.PROFILEID AS STRING) 
            END AS mexos_profile_id,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id1,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(pt.TRACKINGID2 AS STRING) 
            END AS mexos_id2,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(pt.TRACKINGID3 AS STRING) 
            END AS mexos_id3,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id4,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id5,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id6,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id7,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id8,
            CASE 
                WHEN pa.INTERNALACCOUNT = true THEN 'TEST_CODERE' 
                ELSE CAST(NULL AS STRING) 
            END AS mexos_id9,
            
            CAST(NULL AS INTEGER) AS node_id_before_license_change,
            CAST(NULL AS TIMESTAMP) AS license_change_date,
            
            -- VIP
            CAST(NULL AS STRING) AS vip_status_2,
            CAST(pa.viplevel AS STRING) AS vip_level,
            CAST(NULL AS STRING) AS vip_manager,
            
            -- Additional dates
            CAST(NULL AS TIMESTAMP) AS auto_exclusion_utc_date,
            CAST(NULL AS TIMESTAMP) AS balance_update_utc_date,
            pa.LASTLOGINDATE AS last_login_utc_date,
            
            -- Audit dates
            ps.SIGNUPDATE AS insert_utc_date,
            ps.SYNCDATE AS update_utc_date,
            ls.first_login_date AS login_utc_date,
            
            -- Account status
            CAST(
                CASE pa.Frozen
                    WHEN 0 THEN 'Cuenta no congelada'
                    WHEN 1 THEN 'Cuenta congelada'
                    WHEN 2 THEN 'Cuenta cerrada sin posibilidad de descongelar'
                END AS STRING
            ) AS account_status,
            CAST(pa.LASTFREEZINGREASON AS STRING) AS account_status_reason,
            
            -- Segments
            seg.SegmentoTradersCustSegmentName as traders_segment_cust_segment_name,
            CAST(seg.SegmentoTradersInplayDelay AS STRING) AS traders_segment_inplat_delay,
            seg.SegmentoTradersAllowOverask AS traders_segment_allow_overask,
            seg.SegmentoTradersLastUpdate AS traders_segment_last_update,
            seg.SegmentoTradersLastUpdateDefault AS traders_segment_last_update_default,
            seg.SegmentoTradersFechaActualizacionSegmento AS traders_segment_user_update_segment,
            
            -- Checkpoint tracking
            GREATEST(ps.Signupdate, pa.der_update_time, ps.SYNCDATE) as max_checkpoint_date

            
        FROM {TABLE_PLAYER_ACCOUNT} pa
        INNER JOIN {TABLE_PLAYER_PERSONAL} pp
            ON pa.CODE = pp.code
        INNER JOIN {TABLE_PLAYER_SIGNUP} ps
            ON pa.CODE = ps.code
        LEFT JOIN {TABLE_PLAYER_TRACKING} pt
            ON pa.CODE = pt.code
        LEFT JOIN {TABLE_DEVICE_CONTEXTS} d
            ON ps.SIGNUPDEVICETYPECODE = d.DEVICECONTEXTCODE
        INNER JOIN {TABLE_NODOS_ACTIVOS} n
            ON pa.CODE = n.cust_casino_id
        LEFT JOIN {TMP}_primer_login ls
            ON ls.PLAYERCODE = pa.CODE
        LEFT JOIN {TABLE_CUST_RATE_CHANGE_SEGMENTOS} seg
            ON (
                CAST(
                    CASE 
                        WHEN n.customer_cdrid IS NOT NULL THEN {CDRID_SISTEMA_ID} 
                        ELSE {sistema_id}
                    END AS INT
                ) = seg.IdSistema 
                AND n.customer_node_id = seg.ContactoNodoId
            )
        {where_clause_contacto}

    """)
    
    count_contactos = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_dimension_contacto").first().cnt
    log.info(f"Vista 3: {count_contactos} contactos procesados (filtered by date range)")
    log.info(f"Vista 3 created successfully") 
    
except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM {TMP}_dimension_contacto")
    
    # Leer los datos de la vista final
    df_source = spark.sql(f"""                    
        SELECT * FROM {TMP}_dimension_contacto
    """)
    
    # Obtener el máximo checkpoint_date para actualizar el checkpoint
    max_checkpoint_date = df_source.agg(max("max_checkpoint_date").alias("max_date")).collect()[0]['max_date']
    
    # Eliminar la columna temporal max_checkpoint_date antes de guardar
    df_source = df_source.drop("max_checkpoint_date")
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    log.info(f"Max checkpoint date found: {max_checkpoint_date}")
    
except Exception as e:
    log.error(f"ERROR READING FINAL DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    # Aplicamos función para crear las columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
except Exception as e:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    
    log.info(f"FINISH CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
    
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:

    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
    
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    # log.info(f"Successfully merged {record_count} records")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate' and record_count > 0 and max_checkpoint_date:
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Registrar checkpoint
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_PLAYER_SIGNUP},{TABLE_PLAYER_ACCOUNT}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=max_checkpoint_date,
            column_name_data_date="Signupdate, der_update_time, SYNCDATE",
            load_type=MODE,
            type_key=f"Por columnas Signupdate, der_update_time y SYNCDATE con DAYS_BACK={DAYS_BACK}"
        )
        
        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_checkpoint_date}")
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed or no max_checkpoint_date - Checkpoint not updated")
        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------