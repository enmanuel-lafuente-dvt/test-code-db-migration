# Databricks notebook source
# MAGIC %md
# MAGIC ### Codere ID Clients
# MAGIC Este notebook migra los procedimientos sp_GetDimensionContacto y relacionados

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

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
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"
TABLE_STRING_MAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase"
TABLE_VOUCHER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_voucherbase"
TABLE_COUNTRY_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_countrybase"
TABLE_CUSTOMER_ADDRESS = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.customeraddressbase"
TABLE_ZIPCODE_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_zipcodebase"
TABLE_ACCOUNT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.accountbase"
TABLE_VIP_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_EXTERNAL_TRACKER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_externaltrackerbase"
TABLE_FORBID_ACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_forbidactionbase" 

TABLE_CDRID_PLAYERMANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"
TABLE_CDRID_CONTACTBASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_CDRID_PARTNERCONFIG = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_partnerconfigurationbase"
TABLE_CDRID_LIMITCHANGES = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_limitchangesbase"
TABLE_CDRID_TRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"

TABLE_TERMS_CONDITIONS = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_termsandconditionsbase"

TABLE_SISTEMA_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"
TABLE_SEGMENTOS_TRADERS = f"{CATALOG_PREFIX}silver_staging.trader.trader_segments_online_users"
TABLE_ROOT_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt" 
TABLE_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "online"
DST_TABLE = "customer_codere_id"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['contact_id', 'customer_node_id', 'id_system']

# TABLAS TEMPORALES
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = ["string_maps_cached", "countries_cached", "sistema_root_cached",
             "dispositivo_registro", "nodos_all", "nodos_sistema",
             "forbidden_actions", "v_mexos_fields", "mexos_fields",
             "contactos_base", "contactos_direcciones", "ultimo_gestor",
             "elegibles_final", "dimension_contacto_final"]
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Definir valores constantes del sistema
SOURCE_CODE_CODERE_ID = 2
SOURCE_CODE_OLD_LICENSE = 0
TRACK_TYPE_REGISTRATION = 754310020
TRACK_TYPE_ALTERNATIVE = 754310018

# COMMAND ----------

# MAGIC %md
# MAGIC ### Promotions Parameters

# COMMAND ----------

# Parámetro opcional - Si se especifica, filtra por un jugador concreto
PLAYER_ID = ""  # Dejar vacío para calcular todos los jugadores

# Partner ID de Nacional
PARTNER_ID_NACIONAL = "05FA5195-9219-E511-941F-005056AB1B85"

# Fecha de referencia (hoy) - Cambiar aquí para simular otra fecha
FECHA_HOY_STR = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
# FECHA_HOY_STR = "2025-01-01 00:00:00"  # Descomenta para usar fecha específica

log.info(f"Fecha de referencia: {FECHA_HOY_STR}")

# Preparar filtro de jugador para SQL
if PLAYER_ID and PLAYER_ID.strip() != "":
    PLAYER_FILTER = f"AND c.ContactId = '{PLAYER_ID}'"
    log.info(f"Procesando jugador individual: {PLAYER_ID}")
else:
    PLAYER_FILTER = ""
    log.info("Procesando TODOS los jugadores")

# Constantes de negocio
LIMIT_TYPE_DAILY = 754310000
LIMIT_TYPE_WEEKLY = 754310001
LIMIT_TYPE_MONTHLY = 754310002
TRANSACTION_TYPE_WITHDRAWAL = 754310000
STATUS_CODE_PENDING = 754310001
STATUS_CODE_PROHIBITED = 754310012
STATUS_CODE_WITHDRAWAL_PENDING = 1
SCORING_CPR_RISK = 3

PAYMENT_METHODS_WITHDRAWAL = [754310022, 754310002, 754310007, 754310001, 754310004, 754310005]
PAYMENT_METHODS_STR = ','.join(map(str, PAYMENT_METHODS_WITHDRAWAL))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXISTS CHECKPOINT IN CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} CREATED OR ALREADY EXISTS")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE CHECKPOINT: {ex}")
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
        
        # END_DATE: máxima fecha de modificación en contactbase
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(CreatedOn) as fecha FROM {TABLE_CONTACT_BASE}
                WHERE CreatedOn >= '{START_DATE}'
                UNION ALL
                SELECT MAX(ModifiedOn) as fecha FROM {TABLE_CONTACT_BASE}
                WHERE ModifiedOn >= '{START_DATE}'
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
                SELECT MAX(CreatedOn) as fecha FROM {TABLE_CONTACT_BASE}
                UNION ALL
                SELECT MAX(ModifiedOn) as fecha FROM {TABLE_CONTACT_BASE}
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
# MAGIC ## Vista 1: Cache de catálogos y mapeos

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Cache de catálogos")
    
    # Cache de StringMaps (optimización para múltiples JOINs)
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_string_maps_cached AS
        SELECT 
            ObjectTypeCode,
            AttributeName,
            AttributeValue,
            Value
        FROM {TABLE_STRING_MAP}
        WHERE ObjectTypeCode = 2
    """)
    spark.sql(f"CACHE TABLE {TMP}_string_maps_cached")
    
    # Cache de países
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_countries_cached AS
        SELECT 
            cdr_countryId,
            cdr_name,
            cdr_ISO_CODE,
            cdr_isocode2,
            cdr_IsoCodeN3,
            cdr_Nacionalidad
        FROM {TABLE_COUNTRY_BASE}
    """)
    spark.sql(f"CACHE TABLE {TMP}_countries_cached")
    
    # Cache de Sistema Root
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_sistema_root_cached AS
        SELECT 
            src_system_id,
            src_system_dyn_cdr_id,
            src_system_cd,
            src_system_time_zone
        FROM {TABLE_SISTEMA_ROOT}
        WHERE src_system_dyn_cdr_id IS NOT NULL
    """)
    spark.sql(f"CACHE TABLE {TMP}_sistema_root_cached")
    
    log.info("Vista 1: Catálogos cacheados exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Dispositivo de registro (sin tabla auxiliar)

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Dispositivo de registro")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_dispositivo_registro AS
        WITH first_tracker AS (
            -- Primer tracker de registro tipo 754310020 que no sea 'web'
            SELECT 
                cdr_playerid,
                MIN(cdr_externaltrackerId) as cdr_externaltrackerId
            FROM {TABLE_EXTERNAL_TRACKER}
            WHERE cdr_tracktype = {TRACK_TYPE_REGISTRATION} 
                AND cdr_exttrackerid <> 'web'
            GROUP BY cdr_playerid
            
            UNION ALL
            
            -- Alternativa: tipo 754310018 cuando existe uno 'web' en 754310020
            SELECT 
                t2.cdr_playerid,
                MIN(t2.cdr_externaltrackerId) as cdr_externaltrackerId
            FROM {TABLE_EXTERNAL_TRACKER} t2
            WHERE t2.cdr_tracktype = {TRACK_TYPE_ALTERNATIVE}
                AND EXISTS (
                    SELECT 1 
                    FROM {TABLE_EXTERNAL_TRACKER} ax
                    WHERE ax.cdr_tracktype = {TRACK_TYPE_REGISTRATION}
                        AND ax.cdr_exttrackerid = 'web'
                        AND ax.cdr_playerid = t2.cdr_playerid
                )
            GROUP BY t2.cdr_playerid
        ),
        dispositivo_final AS (
            SELECT 
                et.cdr_playerid,
                MAX(
                    CASE 
                        WHEN et.cdr_exttrackerid IS NULL 
                            OR et.cdr_exttrackerid RLIKE '(?i)mobile|phone|tactil|robot' 
                            THEN 'Mobile'
                        WHEN et.cdr_exttrackerid IN ('PC', 'Desktop') 
                            THEN 'Desktop'
                        WHEN et.cdr_exttrackerid = 'Smart-TV' 
                            OR et.cdr_exttrackerid RLIKE '(?i)TV' 
                            THEN 'Smart-TV'
                        WHEN et.cdr_exttrackerid = 'Tablet' 
                            THEN 'Tablet'
                        WHEN et.cdr_exttrackerid IN ('Native', 'ANDROID', 'IOS') 
                            THEN 'Native'
                        ELSE 'Mobile'
                    END
                ) as registration_device
            FROM {TABLE_EXTERNAL_TRACKER} et
            INNER JOIN first_tracker ft 
                ON et.cdr_playerid = ft.cdr_playerid 
                AND et.cdr_externaltrackerId = ft.cdr_externaltrackerId
            GROUP BY et.cdr_playerid
        )
        SELECT * FROM dispositivo_final
    """)
    
    count_dispositivos = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_dispositivo_registro").first().cnt
    log.info(f"Vista 2: {count_dispositivos} dispositivos de registro procesados")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Nodos del sistema

# COMMAND ----------

try:
    log.info("START - Creating Vista Auxiliar 3: Nodos ALL")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_nodos_all AS
    SELECT      nra.src_system_id AS system_id,
                nra.src_system_name AS system_desc,
                nra.node_root_bgt_id AS node_root_id,
                nra.node_root_bgt_name AS node_root_desc,
                na.bgt_nodes_id AS node_id, 
                na.bgt_node_name AS node_name, 
                nra.customer_cards_node_bgt_id AS customer_cards_node_id, 
                nra.customer_cards_node_bgt_name AS customer_cards_name, 
                nra.is_node_online AS node_online,
                na.bgt_node_types_cd AS node_type_code, 
                na.bgt_parent_nodes_id AS parent_node, 
                na.bgt_node_type_name AS node_type,
                na.src_system_id AS provider_id,
                nra.type_customer_card_name as card_type,
                na.bgt_creation_date as creation_date
                FROM  {TABLE_ROOT_ACTIVES_NODES_BGT} AS nra 
                LEFT JOIN
                {TABLE_ACTIVES_NODES_BGT} AS na 
                ON nra.node_root_bgt_id = na.node_root_bgt_id AND na.is_test = false

    """)
    
    log.info("Vista Auxiliar 3: Nodos created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar 3: {e}")
    raise e

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Nodos del sistema")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_nodos_sistema AS
        SELECT 
            system_id as id_system,
            CAST(system_desc AS STRING) as system,
            provider_id,
            node_root_id as partner_node_id,
            node_id as customer_node_id,
            REPLACE(node_name, '|', '') as contact_name,
            node_type,
            node_type_code as cod_type,
            CASE 
                WHEN node_type_code = 10112 THEN 'SST'
                WHEN node_type_code = 10115 THEN 'TILL'
                WHEN node_type_code = 10114 THEN 'TAC'
                ELSE 'N/A'
            END as contact_type
        FROM {TMP}_nodos_all
        WHERE node_type = 'Online'
    """)
    
    count_nodos = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_nodos_sistema").first().cnt
    log.info(f"Vista 3: {count_nodos} nodos procesados")
    
except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Acciones prohibidas (España)

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Acciones prohibidas")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_forbidden_actions AS
        SELECT DISTINCT 
            fb.cdr_playerid as contact_id
        FROM {TABLE_FORBID_ACTION} fb
        INNER JOIN {TABLE_CONTACT_BASE} c 
            ON fb.cdr_playerid = c.ContactId
        INNER JOIN {TABLE_PARTNER_BASE} p 
            ON c.cdr_partnerid = p.iav_partnerId
        WHERE c.cdr_IsTestAccount = false
            AND c.cdr_playernodeid IS NOT NULL
            AND c.cdr_playernodeid <> 0
            AND c.statuscode IS NOT NULL
            AND c.lastname NOT LIKE '%X_TEST%'
            AND c.cdr_login IS NOT NULL
            AND p.iav_clave = 'NAC_OL'
            AND fb.statuscode = 1
            AND (fb.cdr_dateend IS NULL OR fb.cdr_dateend >= current_timestamp())
        GROUP BY fb.cdr_playerid
        HAVING COUNT(DISTINCT 
            CASE 
                WHEN fb.cdr_userforbiddenaction IN (754310025, 754310008, 754310026, 754310006) 
                THEN fb.cdr_userforbiddenaction 
            END
        ) = 4
    """)
    
    count_forbidden = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_forbidden_actions").first().cnt
    log.info(f"Vista 4: {count_forbidden} contactos con acciones prohibidas")
    
except Exception as e:
    log.error(f"Error creating Vista 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 5: Campos Mexos

# COMMAND ----------

try:
    log.info("START - Creating Vista 5.1: Vista Campos Mexos")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_v_mexos_fields AS
    SELECT 
        etb.cdr_playerid,
        MAX(CASE WHEN etb.cdr_tracktype = 754310003 THEN etb.cdr_exttrackerid END) AS MexosAdvertiser,
        MAX(CASE WHEN etb.cdr_tracktype = 754310004 THEN etb.cdr_exttrackerid END) AS MexosProfileID,
        MAX(CASE WHEN etb.cdr_tracktype = 754310005 THEN etb.cdr_exttrackerid END) AS MexosAquisitionSource,
        MAX(CASE WHEN etb.cdr_tracktype = 754310006 THEN etb.cdr_exttrackerid END) AS MexosBTAG,
        MAX(CASE WHEN etb.cdr_tracktype = 754310007 THEN etb.cdr_exttrackerid END) AS MexosID1,
        MAX(CASE WHEN etb.cdr_tracktype = 754310008 THEN etb.cdr_exttrackerid END) AS MexosID2,
        MAX(CASE WHEN etb.cdr_tracktype = 754310009 THEN etb.cdr_exttrackerid END) AS MexosID3,
        MAX(CASE WHEN etb.cdr_tracktype = 754310012 THEN etb.cdr_exttrackerid END) AS MexosID4,
        MAX(CASE WHEN etb.cdr_tracktype = 754310013 THEN etb.cdr_exttrackerid END) AS MexosID5,
        MAX(CASE WHEN etb.cdr_tracktype = 754310014 THEN etb.cdr_exttrackerid END) AS MexosID6,
        MAX(CASE WHEN etb.cdr_tracktype = 754310015 THEN etb.cdr_exttrackerid END) AS MexosID7,
        MAX(CASE WHEN etb.cdr_tracktype = 754310016 THEN etb.cdr_exttrackerid END) AS MexosID8,
        MAX(CASE WHEN etb.cdr_tracktype = 754310017 THEN etb.cdr_exttrackerid END) AS MexosID9,
        MAX(CASE WHEN etb.cdr_tracktype = 754310055 THEN etb.cdr_exttrackerid END) AS MexosProduct
    FROM {TABLE_EXTERNAL_TRACKER} etb
    WHERE etb.cdr_tracktype IN (
        754310003,
        754310004,
        754310005,
        754310006,
        754310007,
        754310008,
        754310009,
        754310012,
        754310013,
        754310014,
        754310015,
        754310016,
        754310017,
        754310055
    )
    GROUP BY etb.cdr_playerid
    """)

    count_nexo = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_v_mexos_fields").first().cnt
    log.info(f"Vista 5.1: {count_nexo} contactos con campos mexos")

    
except Exception as e:
    log.error(f"Error creating Vista 5: {e}")
    raise e

# COMMAND ----------

try:
    log.info("START - Creating Vista 5.2: Campos Mexos")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_mexos_fields AS
        SELECT 
            CAST(sstm.iav_name AS STRING) AS system,
            CAST(sr.src_system_id AS INT) AS id_system,
            c.ContactId AS contact_id,
            c.cdr_playernodeid AS customer_node_id,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosAdvertiser AS STRING) 
            END AS MexosAdvertiser,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'ABCDEFGHIJKLMNOPQRSTUVXYZ_TEST_CODERE' 
                ELSE CAST(etb.MexosBTAG AS STRING) 
            END AS MexosBTAG,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosAquisitionSource AS STRING) 
            END AS MexosAquisitionSource,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosProfileID AS STRING) 
            END AS MexosProfileID,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID1 AS STRING) 
            END AS MexosID1,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID2 AS STRING) 
            END AS MexosID2,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID3 AS STRING) 
            END AS MexosID3,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID4 AS STRING) 
            END AS MexosID4,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID5 AS STRING) 
            END AS MexosID5,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID6 AS STRING) 
            END AS MexosID6,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID7 AS STRING) 
            END AS MexosID7,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID8 AS STRING) 
            END AS MexosID8,
            CASE 
                WHEN c.cdr_IsTestAccount = true THEN 'TEST_CODERE' 
                ELSE CAST(etb.MexosID9 AS STRING) 
            END AS MexosID9
        FROM {TABLE_CONTACT_BASE} c
        INNER JOIN {TABLE_PARTNER_BASE} prtnr 
            ON c.cdr_partnerid = prtnr.iav_partnerId
        INNER JOIN {TABLE_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        INNER JOIN {TABLE_SISTEMA_ROOT} sr 
            ON LOWER(TRIM(sr.src_system_dyn_cdr_id)) = LOWER(TRIM(sstm.iav_sistemaid))
            AND sr.src_system_dyn_cdr_id IS NOT NULL
        INNER JOIN {TMP}_v_mexos_fields etb 
            ON c.ContactId = etb.cdr_playerid
    """)

    count_mexos_fields = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_mexos_fields").first().cnt
    log.info(f"Vista 5: {count_mexos_fields} contactos con campos mexos")

    
except Exception as e:
    log.error(f"Error creating Vista 5: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 6: Contactos principales con enriquecimiento

# COMMAND ----------

try:
    log.info("START - Creating Vista 6: Contactos principales")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_contactos_base AS
        SELECT 
            -- Main identifiers
            sstm.iav_name as system,
            CAST(sr.src_system_id AS INT) as id_system,
            {SOURCE_CODE_CODERE_ID} as source_code,
            c.ContactId as contact_id,
            c.cdr_playernodeid as customer_node_id,
            CAST(REPLACE(c.cdr_code, '|', '') AS STRING) as contact_siebel_id,
            CAST(REPLACE(c.cdr_login, '|', '') AS STRING) as user,
            
            -- Personal data
            CAST(REPLACE(c.LastName, '|', '') AS STRING) as lastname,
            CAST(REPLACE(c.MiddleName, '|', '') AS STRING) as lastname2,
            CAST(REPLACE(c.FirstName, '|', '') AS STRING) as first_name,
            CAST(REPLACE(c.fullname, '|', '') AS STRING) as full_name,
            -- jtejada 20260122: Para Nacional, fallback a cdr_docnumber si cdr_NIF es NULL
            CASE 
                WHEN c.cdr_partnerid = '05FA5195-9219-E511-941F-005056AB1B85'
                THEN CAST(COALESCE(c.cdr_NIF, c.cdr_docnumber) AS STRING)
                ELSE CAST(c.cdr_NIF AS STRING)
            END as nif_nie,
            c.cdr_partnerid as partner_id,
            c.birthdate as birthdate,
            CAST(REPLACE(c.emailaddress1, '|', '') AS STRING) as email,
            CAST(REPLACE(c.MobilePhone, '|', '') AS STRING) as phone_mobile,
            c.GenderCode,
            
            -- Status and balance
            CAST(c.statuscode AS INT) as status_code,
            CAST(c.ManagerName AS STRING) as reporting_status,
            CAST(c.cdr_balance AS DECIMAL(19,4)) as real_balance,
            c.ManagerName AS regulator_player_status,
            
            -- Important dates
            c.CreatedOn as registration_date,
            c.CreatedOn as creation_date,
            c.ModifiedOn as modification_utc_date,
            c.cdr_lastBalanceUpdate as balance_update_utc_date,
            c.cdr_verificationdate as verification_utc_date,
            c.cdr_doccreationdate as document_expedition_date,
            c.cdr_changestatusdate as status_change_utc_date,
            c.cdr_selfexclusiondate as auto_exclusion_utc_date,
            c.cdr_leaveDate as unsubscribe_date,
            c.cdr_licensechangedate as license_change_date,
            
            -- Communication preferences
            c.donotpostalmail as donotpostalmail,
            c.doNotSendMM as doNotSendMM,
            c.DoNotPhone as DoNotPhone,
            c.DoNotFax as DoNotFax,
            c.cdr_donotsendsms as cdr_donotsendsms,
            
            -- Verifications and limits
            c.cdr_docverification as cdr_docverification,
            CAST(c.cdr_DayLimit AS DECIMAL(23,10)) as daily_deposit_limit,
            CAST(c.cdr_WeekLimit AS DECIMAL(23,10)) as weekly_deposit_limit,
            CAST(c.cdr_MonthLimit AS DECIMAL(23,10)) as monthly_deposit_limit,
            TRY_CAST(c.spousesname AS DECIMAL(18,2)) as spending_limit,
            TRY_CAST(c.ChildrensNames AS DECIMAL(18,2)) as lost_limit,
            CAST(c.NumberOfChildren AS INT) as session_time_limit,
            CAST(c.PaymentTermsCode AS INT) as risk_level,
            
            -- Other important fields
            CAST(c.cdr_registratedFrom AS INT) as registered_from_value,
            c.cdr_IsTestAccount as cdr_IsTestAccount,
            c.cdr_shopwidraw as cdr_shopwidraw,
            c.cdr_taxregion as cdr_taxregion,
            c.cdr_documenttype as cdr_documenttype,
            c.ParentCustomerId as ParentCustomerId,
            c.cdr_localvip as cdr_localvip,
            c.cdr_voucherid as cdr_voucherid,
            c.cdr_clientcard as card_number,
            TRY_CAST(c.cdr_coderecardnodeid AS INT) as card_node_id,
            c.cdr_winLineCard as cdr_winLineCard,
            CAST(REPLACE(REPLACE(c.cdr_statuschangereason, '|', ''), CHR(10), '') AS STRING) as status_change_reason,
            c.cdr_oldplayernodeid as node_id_before_license_change,
            c.cdr_vipstatus as cdr_vipstatus,
            c.cdr_viplevel as vip_level,
            c.cdr_vipmanagerid as cdr_vipmanagerid,
            COALESCE(CAST(c.new_AlertaTrader AS INT), 0) AS trader_alert_flag,
            c.cdr_vipestado as cdr_vipestado,
            c.cdr_bonushunters as cdr_bonushunters,
            c.cdr_aceptacioncomunicacionesauditoria as accept_communication_audit,
            c.cdr_noverificado30 as not_verified_30,
            CAST(c.cdr_scoringcpr AS INT) as scoring_cpr,
            c.cdr_valorriesgo as risk_value,
            c.cdr_barrio as cdr_barrio,
            c.parentcustomeridname,
            
            -- New fields 2026 (BAUBIAADD-2679, BAUBIAADD-2640)
            c.cdr_incomerange as cdr_incomerange,
            c.cdr_TermsAndConditionsId as cdr_terms_and_conditions_id,
            c.Anniversary as limit_change_date,
            
            -- Additional address fields
            c.JobTitle as occupation,
            c.salutation as cuit,
            c.FamilyStatusCode as civil_status,
            c.EmployeeId as repet,
            CAST(c.IsBackOfficeCustomer as BOOLEAN) as sworn_statement,
            c.cdr_PasId as cdr_pas_id,
            c.cdr_NationalityId as cdr_nationality_id,
            c.cdr_registrationdevice as cdr_registration_device,
            
            -- Partner info
            prtnr.iav_clave as partner_clave,
            
            -- Checkpoint tracking
           GREATEST(c.CreatedOn, c.ModifiedOn) as max_checkpoint_date
            
        FROM {TABLE_CONTACT_BASE} c
        INNER JOIN {TABLE_PARTNER_BASE} prtnr 
            ON c.cdr_partnerid = prtnr.iav_partnerId
        INNER JOIN {TABLE_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        INNER JOIN {TMP}_sistema_root_cached sr 
            ON TRIM(LOWER(sr.src_system_dyn_cdr_id)) = TRIM(LOWER(sstm.iav_sistemaid))
        WHERE (
            '{MODE}' = 'Full'
            OR (
                (c.ModifiedOn >= CAST('{START_DATE}' AS TIMESTAMP) OR c.CreatedOn >= CAST('{START_DATE}' AS TIMESTAMP))
                AND (c.ModifiedOn < CAST('{END_DATE}' AS TIMESTAMP) OR c.CreatedOn < CAST('{END_DATE}' AS TIMESTAMP))
            )
        )
    """)

    count_contactos = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_contactos_base").first().cnt
    log.info(f"Vista 6: {count_contactos} contactos base procesados (filtered by date range)")
    
except Exception as e:
    log.error(f"Error creating Vista 6: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 7: Enriquecimiento con direcciones

# COMMAND ----------

try:
    log.info("START - Creating Vista 7: Enriquecimiento con direcciones")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_contactos_direcciones AS
        SELECT 
            c.*,
            
            -- Main address (AddressNumber = 1)
            ctmAdd1.StateOrProvince as state_or_province_1,
            ctmAdd1.Country as country_1,
            ctmAdd1.City as city_1,
            ctmAdd1.PostalCode as postal_code_1,
            ctmAdd1.Line1 as line_1_1,
            ctmAdd1.PrimaryContactName as primary_contact_name_1,
            
            -- Secondary address (AddressNumber = 2)
            ctmAdd2.Line3 as line_3_2,
            ctmAdd2.StateOrProvince as state_or_province_2,
            ctmAdd2.County as country_2,
            ctmAdd2.postofficebox as post_office_box,
            ctmAdd2.fax as fraud_tracking,
            ctmAdd2.Telephone3 as reaffiliated,
            ctmAdd2.UPSZone as ups_zone_2,
            
            -- Postal code
            zpcd.cdr_stateProv as cdr_state_prov
            
        FROM {TMP}_contactos_base c
        LEFT JOIN {TABLE_CUSTOMER_ADDRESS} ctmAdd1
            ON ctmAdd1.ParentId = c.contact_id AND ctmAdd1.AddressNumber = 1
        LEFT JOIN {TABLE_CUSTOMER_ADDRESS} ctmAdd2
            ON ctmAdd2.ParentId = c.contact_id AND ctmAdd2.AddressNumber = 2
        LEFT JOIN {TABLE_ZIPCODE_BASE} zpcd
            ON zpcd.cdr_code = ctmAdd1.PostalCode
    """)
    
    count_direcciones = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_contactos_base").first().cnt
    log.info(f"Vista 7: Direcciones enriquecidas {count_direcciones}")
    
except Exception as e:
    log.error(f"Error creating Vista 7: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista 8 - Contacto Último Gestor

# COMMAND ----------


try:
    log.info("START - Creando vista de último gestor asignado")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_ultimo_gestor AS
        
        WITH ultima_asignacion AS (
            -- Get last manager assignment per player
            SELECT 
                MAX(ply.cdr_stardate) as assignment_date,
                MAX(ply.ModifiedOn) as update_date,
                ply.cdr_playerid as contact_dyn_id,
                c.cdr_playernodeid as node_code
            FROM {TABLE_CDRID_PLAYERMANAGER} ply
            INNER JOIN {TABLE_CDRID_CONTACTBASE} c
                ON ply.cdr_playerid = c.ContactId
            WHERE ply.cdr_stardate IS NOT NULL
            GROUP BY ply.cdr_playerid, c.cdr_playernodeid
        )
        
        -- Final result with manager info
        SELECT 
            ply.cdr_vipmanagerid as manager_dyn_id,
            ua.contact_dyn_id,
            ua.node_code,
            ua.assignment_date as manager_assignment_date,
            ply.cdr_FechaFin as manager_unsubscribe_date
        FROM {TABLE_CDRID_PLAYERMANAGER} ply
        INNER JOIN ultima_asignacion ua
            ON ua.assignment_date = ply.cdr_stardate
            AND ua.update_date = ply.ModifiedOn
            AND ua.contact_dyn_id = ply.cdr_playerid
    """)
    
    log.info("Vista de último gestor creada exitosamente")
    
except Exception as e:
    log.error(f"Error creando vista de último gestor: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista 9.1 Promociones - Obtener límites generales del partner

# COMMAND ----------

try:
    log.info("START - Obteniendo límites generales del partner")
    
    df_limits = spark.sql(f"""
        SELECT 
            MAX(CASE WHEN cdr_name = 'DayLimit' THEN CAST(cdr_value AS INT) END) as LimiteDiarioGeneral,
            MAX(CASE WHEN cdr_name = 'WeekLimit' THEN CAST(cdr_value AS INT) END) as LimiteSemanalGeneral,
            MAX(CASE WHEN cdr_name = 'MonthLimit' THEN CAST(cdr_value AS INT) END) as LimiteMensualGeneral
        FROM {TABLE_CDRID_PARTNERCONFIG}
        WHERE (cdr_PartnerId = '{PARTNER_ID_NACIONAL}' OR cdr_PartnerId = '')
            AND cdr_name IN ('DayLimit', 'WeekLimit', 'MonthLimit')
    """)
    
    limits = df_limits.collect()[0]
    LIMITE_DIARIO = limits['LimiteDiarioGeneral'] if limits['LimiteDiarioGeneral'] else 0
    LIMITE_SEMANAL = limits['LimiteSemanalGeneral'] if limits['LimiteSemanalGeneral'] else 0
    LIMITE_MENSUAL = limits['LimiteMensualGeneral'] if limits['LimiteMensualGeneral'] else 0
    
    log.info(f"Límites generales - Diario: {LIMITE_DIARIO}, Semanal: {LIMITE_SEMANAL}, Mensual: {LIMITE_MENSUAL}")
    
except Exception as e:
    log.error(f"Error obteniendo límites generales: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista 9.2 - Promociones - Calcular elegibilidad completa (PROMO y VIP)

# COMMAND ----------

try:
    log.info("START - Calculando elegibilidad completa")
    
    df_elegibles = spark.sql(f"""
        WITH base_contacts AS (
            -- Selección base de contactos elegibles
            SELECT
                c.ContactId,
                c.cdr_login,
                c.createdon,
                c.cdr_docverification as doc_verification,
                c.statuscode,
                c.cdr_selfexclusiondate as self_exclusion_date,
                c.cdr_scoringcpr as scoring_cpr
            FROM {TABLE_CDRID_CONTACTBASE} c
            WHERE c.cdr_PartnerId = '{PARTNER_ID_NACIONAL}'
                AND c.cdr_playernodeid IS NOT NULL
                AND c.cdr_playernodeid <> 0
                AND c.statuscode IS NOT NULL
                AND c.statuscode <> {STATUS_CODE_PENDING}
                AND c.cdr_IsTestAccount = false
                AND c.lastname NOT LIKE '%X_TEST%'
                AND c.cdr_login IS NOT NULL
                AND c.cdr_login <> ''
                AND (c.cdr_licensechangedate IS NULL 
                     OR c.cdr_licensechangedate < CAST('{FECHA_HOY_STR}' AS TIMESTAMP))
                {PLAYER_FILTER}
        ),
        promo_calculation AS (
            -- Calcular elegibilidad PROMO y razones
            SELECT
                ContactId,
                cdr_login,
                createdon,
                doc_verification,
                statuscode,
                self_exclusion_date,
                scoring_cpr,
                CASE 
                    WHEN createdon > date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30) THEN 0
                    WHEN doc_verification IS NULL OR doc_verification = 0 THEN 0
                    WHEN statuscode = {STATUS_CODE_PROHIBITED} THEN 0
                    WHEN self_exclusion_date IS NOT NULL AND self_exclusion_date > CAST('{FECHA_HOY_STR}' AS TIMESTAMP) THEN 0
                    WHEN scoring_cpr = {SCORING_CPR_RISK} THEN 0
                    ELSE 1
                END AS promo,
                CASE
                    WHEN createdon > date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30) THEN '30'
                    WHEN doc_verification IS NULL OR doc_verification = 0 THEN 'documents'
                    WHEN statuscode = {STATUS_CODE_PROHIBITED} THEN 'prohibited'
                    WHEN self_exclusion_date IS NOT NULL AND self_exclusion_date > CAST('{FECHA_HOY_STR}' AS TIMESTAMP) THEN 'selfexcluded'
                    WHEN scoring_cpr = {SCORING_CPR_RISK} THEN 'risk'
                    ELSE ''
                END AS reason_promo
            FROM base_contacts
        )
        -- Resultado final con VIP
        SELECT
            p.ContactId,
            p.cdr_login,
            p.promo,
            CASE
                WHEN p.promo = 0 THEN 0
                -- Verificar aumentos de límites
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_LIMITCHANGES} lc
                    WHERE lc.cdr_Playerid = p.ContactId
                        AND lc.cdr_type IN ({LIMIT_TYPE_DAILY}, {LIMIT_TYPE_WEEKLY}, {LIMIT_TYPE_MONTHLY})
                        AND lc.createdOn >= date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30)
                        AND (
                            (lc.cdr_type = {LIMIT_TYPE_DAILY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_DIARIO} AND lc.cdr_newvalue > {LIMITE_DIARIO}) OR
                              (lc.cdr_oldvalue > {LIMITE_DIARIO} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_WEEKLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_SEMANAL} AND lc.cdr_newvalue > {LIMITE_SEMANAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_SEMANAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_MONTHLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_MENSUAL} AND lc.cdr_newvalue > {LIMITE_MENSUAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_MENSUAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                        )
                ) THEN 0
                -- Verificar retiros pendientes
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_TRANSACTION} t
                    WHERE t.cdr_TranactionId = p.ContactId
                        AND t.cdr_TransactionType = {TRANSACTION_TYPE_WITHDRAWAL}
                        AND t.cdr_paymentMethod IN ({PAYMENT_METHODS_STR})
                        AND t.statuscode = {STATUS_CODE_WITHDRAWAL_PENDING}
                ) THEN 0
                ELSE 1
            END AS promoVIP,
            CASE
                WHEN p.reason_promo <> '' THEN p.reason_promo
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_LIMITCHANGES} lc
                    WHERE lc.cdr_Playerid = p.ContactId
                        AND lc.cdr_type IN ({LIMIT_TYPE_DAILY}, {LIMIT_TYPE_WEEKLY}, {LIMIT_TYPE_MONTHLY})
                        AND lc.createdOn >= date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30)
                        AND (
                            (lc.cdr_type = {LIMIT_TYPE_DAILY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_DIARIO} AND lc.cdr_newvalue > {LIMITE_DIARIO}) OR
                              (lc.cdr_oldvalue > {LIMITE_DIARIO} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_WEEKLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_SEMANAL} AND lc.cdr_newvalue > {LIMITE_SEMANAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_SEMANAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_MONTHLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_MENSUAL} AND lc.cdr_newvalue > {LIMITE_MENSUAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_MENSUAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                        )
                ) THEN CONCAT(
                    CASE WHEN p.reason_promo <> '' THEN CONCAT(p.reason_promo, ';') ELSE '' END,
                    'limits')
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_TRANSACTION} t
                    WHERE t.cdr_TranactionId = p.ContactId
                        AND t.cdr_TransactionType = {TRANSACTION_TYPE_WITHDRAWAL}
                        AND t.cdr_paymentMethod IN ({PAYMENT_METHODS_STR})
                        AND t.statuscode = {STATUS_CODE_WITHDRAWAL_PENDING}
                ) THEN CONCAT(
                    CASE WHEN p.reason_promo <> '' THEN CONCAT(p.reason_promo, ';') ELSE '' END,
                    'withdrawals')
                ELSE ''
            END AS Reasons
        FROM promo_calculation p
    """)
    
    # Registrar como tabla temporal
    df_elegibles.write.mode("overwrite").saveAsTable(f"{TMP}_elegibles_final")
    
    log.info("## END PROCESS ##")
    
except Exception as e:
    log.error(f"Error en el proceso de elegibilidad: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 10: Agregación final con todos los enriquecimientos

# COMMAND ----------

try:
    log.info("START - Creating Vista 8: Agregación final")
    
    spark.sql(f"""
        CREATE OR REPLACE TABLE {TMP}_dimension_contacto_final AS
        SELECT 
            -- Identifiers
            c.system,
            c.id_system,
            c.source_code,
            c.contact_id,
            c.customer_node_id,
            c.contact_siebel_id,
            c.user,
            
            -- Personal data
            c.lastname,
            c.lastname2,
            c.first_name,
            c.full_name,
            smb_gndr.Value as gender,
            c.nif_nie,
            c.partner_id,
            c.birthdate,
            c.email,
            c.phone_mobile,
            
            -- Status
            c.status_code,
            smb_sts.Value as status,
            c.reporting_status,
            
            -- Hall info
            CASE 
                WHEN sl.iav_CssRecordId IS NULL 
                THEN '00000000-0000-0000-0000-000000000000'
                ELSE CAST(sl.iav_CssRecordId AS STRING)
            END as hall_dyn_css_id,
            REPLACE(c.parentcustomeridname, '|', '') as hall_name,
            CAST(sl.iav_nodo AS INT) as hall_node_id,
            c.real_balance,
            
            -- Dates
            c.registration_date,
            c.creation_date,
            c.modification_utc_date,
            
            -- Document type
            smb_dctpy.Value as document_type,
            
            -- Country info
            cntry.cdr_name as residence_country,
            cntry.cdr_ISO_CODE as residence_country_iso,
            cntry.cdr_isocode2 as residence_country_iso2,
            cntry.cdr_IsoCodeN3 as residence_country_ison,
            ntnlty.cdr_Nacionalidad as nationality,
            ntnlty.cdr_ISO_CODE as nationality_iso,
            ntnlty.cdr_isocode2 as nationality_iso2,
            ntnlty.cdr_IsoCodeN3 as nationality_ison,
            
            -- Province (special logic for Madrid Online and Nacional)
            CASE c.partner_id
                WHEN '01FA5195-9219-E511-941F-005056AB1B85' THEN c.cdr_state_prov
                WHEN '05FA5195-9219-E511-941F-005056AB1B85' THEN c.cdr_state_prov
                ELSE c.state_or_province_1
            END as province,
            
            c.country_1 as country,
            
            -- City (special logic for Colombia)
            CASE c.partner_id
                WHEN 'D231330C-7B26-E711-9435-005056AB1B85' THEN c.line_3_2
                ELSE c.city_1
            END as city,
            
            c.postal_code_1 as postcode,
            c.line_1_1 as address_1,
            
            -- Municipality and Department (Colombia and Panama)
            CASE c.partner_id
                WHEN 'D231330C-7B26-E711-9435-005056AB1B85' THEN c.state_or_province_2
                ELSE NULL
            END as municipality,
            
            CASE c.partner_id
                WHEN 'D231330C-7B26-E711-9435-005056AB1B85' THEN c.country_2
                WHEN '586B8667-2262-E711-9435-005056AB1B85' THEN c.country_2
                ELSE NULL
            END as department,
            
            -- Neighborhood (Panama only)
            CASE c.partner_id
                WHEN '586B8667-2262-E711-9435-005056AB1B85' THEN c.cdr_barrio
                ELSE ''
            END as neighborhood,
            
            -- Other personal data
            c.occupation,
            c.cuit,
            c.civil_status,
            c.post_office_box AS pep,
            c.primary_contact_name_1 as primary_contact_name,
            c.repet,
            c.sworn_statement,
            
            -- Limits
            c.daily_deposit_limit,
            c.weekly_deposit_limit,
            c.monthly_deposit_limit,
            COALESCE(c.spending_limit, TRY_CAST(c.ups_zone_2 AS DECIMAL(18,2))) as spending_limit,
            c.lost_limit,
            c.session_time_limit,
            c.risk_level,
            c.regulator_player_status,
            
            -- Verifications
            smb_dcvrf.Value as documentary_verification,
            smb_dnsms.Value as accept_promotional_sms,
            smb_dntemail.Value as accept_promotional_email,
            smb_dntemailMM.Value as accept_email_marketing,
            smb_dnphone.Value as accept_phone_call,
            smb_dnfax.Value as accept_alerts,
            smb_tstac.Value as test_account,
            
            -- Additional dates
            c.balance_update_utc_date,
            c.verification_utc_date,
            c.document_expedition_date,
            c.status_change_utc_date,
            c.auto_exclusion_utc_date,
            
            -- Registration info
            smb_rgfrm.Value as registered_from,
            COALESCE(
                disp.registration_device,
                CASE 
                    WHEN c.cdr_registration_device IS NULL 
                        OR c.cdr_registration_device RLIKE '(?i)mobile|phone|tactil|robot' THEN 'Mobile'
                    WHEN c.cdr_registration_device IN ('PC','Desktop') THEN 'Desktop'
                    WHEN c.cdr_registration_device = 'Smart-TV' 
                        OR c.cdr_registration_device RLIKE '(?i)TV' THEN 'Smart-TV'
                    WHEN c.cdr_registration_device = 'Tablet' THEN 'Tablet'
                    WHEN c.cdr_registration_device IN ('Native','ANDROID','IOS') THEN 'Native'
                    ELSE 'Mobile'
                END
            ) as registration_device,
            
            -- Charge and tax
            smb_shpdrw.Value as local_charge,
            smb_txrgn.Value as tax_region_code,
            
            -- Fraud and reaffiliated
            c.fraud_tracking,
            c.reaffiliated,
            
            -- Voucher/Bonus
            vchr.cdr_code as bonus_code,
            CAST(COALESCE(vchr.cdr_amount, 0) AS DECIMAL(23,10)) as bonus_amount,
            
            -- Tarjetas
            c.card_number,
            c.card_node_id,
            CASE 
                WHEN c.partner_clave = 'COL_OL' THEN c.nif_nie 
                ELSE c.cdr_winLineCard
            END as space_customer_number,
            
            -- Status change
            c.status_change_reason,
            
            -- Mexos fields
            mx.MexosAdvertiser AS mexos_advertiser,
            mx.MexosBTAG AS mexos_btag,
            mx.MexosAquisitionSource AS mexos_acquisition_source,
            mx.MexosProfileID AS mexos_profile_id,
            mx.MexosID1 AS mexos_id1,
            mx.MexosID2 AS mexos_id2,
            mx.MexosID3 AS mexos_id3,
            mx.MexosID4 AS mexos_id4,
            mx.MexosID5 AS mexos_id5,
            mx.MexosID6 AS mexos_id6,
            mx.MexosID7 AS mexos_id7,
            mx.MexosID8 AS mexos_id8,
            mx.MexosID9 AS mexos_id9,
            
            -- License change
            c.node_id_before_license_change,
            c.license_change_date,
            
            -- VIP
            smb_vipstatus.Value as vip_status_2,
            c.vip_level,
            vip.cdr_name as vip_manager,
            smb_vipestado.Value as vip_status,
            
            -- Alerts and config
            CAST(COALESCE(c.trader_alert_flag, 0) AS INT) as trader_alert_flag, 
            smb_alertaTrader.Value as trader_alert,
            sl_redp.Name as own_network,
            
            -- Node info
            CAST(nd.provider_id AS STRING) AS provider_id,
            nd.partner_node_id,
            nd.contact_name,
            nd.node_type,
            nd.cod_type,
            nd.contact_type,
            
            -- Audit
            c.creation_date as insert_utc_date,
            c.modification_utc_date as update_utc_date,
            
            -- Additional fields
            c.accept_communication_audit,
            c.not_verified_30,
            smb_bonushunters.Value as bonus,
            c.unsubscribe_date,
            CASE WHEN c.unsubscribe_date IS NULL THEN 0 ELSE 1 END as unsubscribe_flag,
            CAST(NULL AS STRING) as status_reason,
            
            -- Segments traders
            seg.traders_segment_cust_segment_name,
            CAST(seg.traders_segment_inplat_delay AS STRING) AS traders_segment_inplay_delay,
            seg.traders_segment_allow_overask,
            seg.traders_segment_last_update,
            seg.traders_segment_last_update_default,
            seg.traders_segment_update_date,
            seg.traders_segment_user_update_segment AS traders_segment_update_user,
            
            -- Forbidden actions
            CASE WHEN fba.contact_id IS NOT NULL THEN 1 ELSE 0 END as forbidden_actions_flag,
            
            -- Segment (Argentina only for now)
            CAST(NULL AS STRING) as segment,
            
            -- Scoring
            c.scoring_cpr,
            smb_sco.Value as scoring_cpr_name,
            
            -- Risk value (Panama)
            c.risk_value,

            -- Last manager
            ug.manager_dyn_id,
            ug.contact_dyn_id,
            ug.manager_assignment_date,
            ug.manager_unsubscribe_date,

            -- promociones
            vw_ef.promo,
            vw_ef.promoVIP AS promo_vip,
            
            -- New fields 2026 (BAUBIAADD-2679, BAUBIAADD-2640)
            CAST(smb_incomerange.Value AS STRING) AS income_range,
            CAST(tcb.cdr_name AS STRING) AS terms_and_conditions_version,
            c.limit_change_date,
            
            -- Campo para tracking de checkpoint
            c.max_checkpoint_date

            
        FROM {TMP}_contactos_direcciones c
        
        -- JOINs con catálogos cacheados
        LEFT JOIN {TMP}_string_maps_cached smb_gndr 
            ON c.GenderCode = smb_gndr.AttributeValue 
            AND smb_gndr.AttributeName = 'gendercode'
        LEFT JOIN {TMP}_string_maps_cached smb_sts 
            ON c.status_code = smb_sts.AttributeValue 
            AND smb_sts.AttributeName = 'statuscode'
        LEFT JOIN {TMP}_string_maps_cached smb_dctpy 
            ON c.cdr_documenttype = smb_dctpy.AttributeValue 
            AND smb_dctpy.AttributeName = 'cdr_documenttype'
        LEFT JOIN {TMP}_string_maps_cached smb_dcvrf 
            ON c.cdr_docverification = smb_dcvrf.AttributeValue 
            AND smb_dcvrf.AttributeName = 'cdr_docverification'
        LEFT JOIN {TMP}_string_maps_cached smb_dnsms 
            ON c.cdr_donotsendsms = smb_dnsms.AttributeValue 
            AND smb_dnsms.AttributeName = 'cdr_donotsendsms'
        LEFT JOIN {TMP}_string_maps_cached smb_dntemail 
            ON c.donotpostalmail = smb_dntemail.AttributeValue 
            AND smb_dntemail.AttributeName = 'donotpostalmail'
        LEFT JOIN {TMP}_string_maps_cached smb_dntemailMM 
            ON c.doNotSendMM = smb_dntemailMM.AttributeValue 
            AND smb_dntemailMM.AttributeName = 'donotsendmm'
        LEFT JOIN {TMP}_string_maps_cached smb_dnphone 
            ON c.DoNotPhone = smb_dnphone.AttributeValue 
            AND smb_dnphone.AttributeName = 'donotphone'
        LEFT JOIN {TMP}_string_maps_cached smb_dnfax 
            ON c.DoNotFax = smb_dnfax.AttributeValue 
            AND smb_dnfax.AttributeName = 'donotfax'
        LEFT JOIN {TMP}_string_maps_cached smb_shpdrw 
            ON c.cdr_shopwidraw = smb_shpdrw.AttributeValue 
            AND smb_shpdrw.AttributeName = 'cdr_shopwidraw'
        LEFT JOIN {TMP}_string_maps_cached smb_txrgn 
            ON c.cdr_taxregion = smb_txrgn.AttributeValue 
            AND smb_txrgn.AttributeName = 'cdr_taxregion'
        LEFT JOIN {TMP}_string_maps_cached smb_rgfrm 
            ON c.registered_from_value = smb_rgfrm.AttributeValue 
            AND smb_rgfrm.AttributeName = 'cdr_registratedFrom'
        LEFT JOIN {TMP}_string_maps_cached smb_vipstatus 
            ON c.cdr_vipstatus = smb_vipstatus.AttributeValue 
            AND smb_vipstatus.AttributeName = 'cdr_vipstatus'
        LEFT JOIN {TMP}_string_maps_cached smb_alertaTrader 
            ON c.trader_alert_flag = smb_alertaTrader.AttributeValue 
            AND smb_alertaTrader.AttributeName = 'new_AlertaTrader'
        LEFT JOIN {TMP}_string_maps_cached smb_vipestado 
            ON c.cdr_vipestado = smb_vipestado.AttributeValue 
            AND smb_vipestado.AttributeName = 'cdr_vipestado'
        LEFT JOIN {TMP}_string_maps_cached smb_bonushunters 
            ON c.cdr_bonushunters = smb_bonushunters.AttributeValue 
            AND smb_bonushunters.AttributeName = 'cdr_bonushunters'
        LEFT JOIN {TMP}_string_maps_cached smb_tstac 
            ON c.cdr_IsTestAccount = smb_tstac.AttributeValue 
            AND smb_tstac.AttributeName = 'cdr_IsTestAccount'
        LEFT JOIN {TMP}_string_maps_cached smb_sco 
            ON c.scoring_cpr = smb_sco.AttributeValue 
            AND smb_sco.AttributeName = 'cdr_scoringcpr'
            
        -- Joins with other tables
        LEFT JOIN {TABLE_VOUCHER_BASE} vchr 
            ON c.cdr_voucherid = vchr.cdr_voucherid
        LEFT JOIN {TMP}_countries_cached cntry 
            ON c.cdr_pas_id = cntry.cdr_countryId
        LEFT JOIN {TMP}_countries_cached ntnlty 
            ON c.cdr_nationality_id = ntnlty.cdr_countryId
        LEFT JOIN {TABLE_ACCOUNT_BASE} sl 
            ON c.ParentCustomerId = sl.AccountId
        LEFT JOIN {TABLE_ACCOUNT_BASE} sl_redp 
            ON c.cdr_localvip = sl_redp.AccountId
        LEFT JOIN {TABLE_VIP_MANAGER} vip 
            ON c.cdr_vipmanagerid = vip.cdr_vipmanagerId
        LEFT JOIN {TMP}_mexos_fields mx 
            ON c.contact_id = mx.contact_id
        LEFT JOIN {TMP}_dispositivo_registro disp 
            ON c.contact_id = disp.cdr_playerid
        LEFT JOIN {TMP}_nodos_sistema nd 
            ON c.id_system = nd.id_system 
            AND c.node_id_before_license_change = nd.customer_node_id
        LEFT JOIN {TABLE_SEGMENTOS_TRADERS} seg 
            ON c.id_system = seg.src_system_id 
            AND nd.partner_node_id = seg.license_node_id 
            AND c.node_id_before_license_change = seg.bgt_node_id
        LEFT JOIN {TMP}_forbidden_actions fba 
            ON c.contact_id = fba.contact_id
        LEFT JOIN {TMP}_ultimo_gestor ug
            ON ug.contact_dyn_id = c.contact_id 
        LEFT JOIN {TMP}_elegibles_final vw_ef 
            ON c.contact_id = vw_ef.ContactId
        -- New JOINs 2026 (BAUBIAADD-2679)
        LEFT JOIN {TMP}_string_maps_cached smb_incomerange
            ON c.cdr_incomerange = smb_incomerange.AttributeValue
            AND smb_incomerange.AttributeName = 'cdr_incomerange'
        LEFT JOIN {TABLE_TERMS_CONDITIONS} tcb
            ON tcb.cdr_TermsAndConditionsId = c.cdr_terms_and_conditions_id

    """)
    
    count_final = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_dimension_contacto_final").first().cnt
    log.info(f"Vista 8: {count_final} registros finales procesados")
    
except Exception as e:
    log.error(f"Error creating Vista 8: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM {TMP}_dimension_contacto_final")
    
    # Leer los datos de la vista final
    df_source = spark.sql(f"""
        SELECT * FROM {TMP}_dimension_contacto_final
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

# INFO ; 11-12-2025-12:09:40 ; START READ FINAL DATA FROM tmp_dimension_contacto_final
# INFO ; 11-12-2025-12:10:19 ; Total records to process: 5171
# INFO ; 11-12-2025-12:10:19 ; Max checkpoint date found: 2025-10-28 09:31:30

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
    
    
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
    
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)

        log.info(f"Successfully merged {record_count} records")
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    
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
        
        # Get max ID for checkpoint
        max_id_df = spark.sql(f"""
            SELECT MAX(contact_id) as max_id 
            FROM {TMP}_dimension_contacto_final
        """)
        max_id = max_id_df.collect()[0]['max_id']
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_CONTACT_BASE}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id=str(max_id) if max_id else '',
            last_data_date=max_checkpoint_date,
            column_name_data_date="CreatedOn OR ModifiedOn",
            load_type=MODE,
            type_key=f"Por columnas CreatedOn y ModifiedOn con DAYS_BACK={DAYS_BACK}"
        )
        
        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_checkpoint_date}, Last ID: {max_id}")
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