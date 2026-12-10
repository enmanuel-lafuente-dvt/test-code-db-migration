# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.window import Window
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

# PARÁMETROS DE SISTEMA
COD_SISTEMA = 'MAD_BGT'
SISTEMA_ID = 0  # Se calculará dinámicamente
SOURCE_CODE = 5  # CABA CodereId

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"
TABLE_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_partnerbase" 
TABLE_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_sistemabase" 
TABLE_SISTEMA_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root" 
TABLE_STRING_MAP = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.stringmapbase"
TABLE_VOUCHER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_voucherbase"
TABLE_COUNTRY = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_countrybase"
TABLE_ADDRESS = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.customeraddressbase"
TABLE_ZIPCODE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_zipcodebase" 
TABLE_ACCOUNT = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.accountbase"
TABLE_VIP_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_vipmanagerbase"
TABLE_FORBID_ACTION = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_forbidactionbase"
TABLE_EXTERNAL_TRACKER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_externaltrackerbase"
TABLE_DOC_VERIFICATION = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_docverificationbase"
TABLE_SEGMENTOS_TRADERS = f"{CATALOG_PREFIX}silver_staging.trader.trader_segments_online_users"
TABLE_ROOT_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt" 
TABLE_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_PLAYERMANAGER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_playermanagerbase"
TABLE_CONTACTBASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"
TABLE_PARTNERCONFIG = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_partnerconfigurationbase"
TABLE_LIMITCHANGES = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_limitchangesbase"
TABLE_TRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_transactionbase"
TABLE_TERMS_CONDITIONS = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_termsandconditionsbase"


# COMMAND ----------

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "online"
DST_TABLE = "customer_caba"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['id_system', 'customer_node_id', 'contact_id']

# TABLAS TEMPORALES
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"
TMP_STEPS = ["v_mexos_fields", "contacto_mexos_fields", "external_tracker_first",
             "dispositivo_registro", "nodos_all", "contacto_nodos",
             "verificacion_datos", "verificacion_ultimo", "verificacion_razon_estado",
             "ultimo_gestor", "dimension_contacto"]
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")

# COMMAND ----------

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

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
# MAGIC ### Get Sistema ID

# COMMAND ----------

try:
    log.info(f"Getting Sistema ID for {COD_SISTEMA}")
    
    sistema_id_df = spark.sql(f"""
        SELECT MAX(src_system_id) as SistemaId 
        FROM {TABLE_SISTEMA_ROOT}
        WHERE src_system_cd = '{COD_SISTEMA}'
    """)
    
    SISTEMA_ID = sistema_id_df.collect()[0]['SistemaId']
    log.info(f"Sistema ID found: {SISTEMA_ID}")
    
except Exception as e:
    log.error(f"Error getting Sistema ID: {e}")
    raise e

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
# MAGIC ## Vista Auxiliar: Mexos Fields

# COMMAND ----------

try:
    log.info("START - Creating Vista Auxiliar: Mexos Fields")
    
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
    
    log.info("Vista Auxiliar: Mexos Fields created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar Mexos Fields: {e}")
    raise e

# COMMAND ----------

try:
    log.info("START - Creating Vista Auxiliar 1: Mexos Fields")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_contacto_mexos_fields AS
    SELECT 
        c.ContactId AS contact_id,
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
        ON  TRIM(LOWER(sr.src_system_dyn_cdr_id)) = TRIM(LOWER(sstm.iav_sistemaid))
        AND sr.src_system_dyn_cdr_id IS NOT NULL
    INNER JOIN {TMP}_v_mexos_fields etb
        ON c.ContactId = etb.cdr_playerid
    """)
    
    log.info("Vista Auxiliar 1: Mexos Fields created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar 1: {e}")
    raise e


# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista Auxiliar 2: GetDimensionContacto_DispositivoRegistro

# COMMAND ----------

try:
    log.info("START - Creating Vista Auxiliar 2: Dispositivo Registro")
    
    # Paso 1: Obtener primer external tracker
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_external_tracker_first AS
    SELECT 
        cdr_playerid, 
        MIN(cdr_externaltrackerId) as cdr_externaltrackerId
    FROM (
        SELECT 
            t1.cdr_playerid,
            MIN(t1.cdr_externaltrackerId) as cdr_externaltrackerId
        FROM {TABLE_EXTERNAL_TRACKER} t1
        WHERE t1.cdr_tracktype = 754310020 
            AND t1.cdr_exttrackerid <> 'web'
        GROUP BY t1.cdr_playerid
        
        UNION ALL
        
        SELECT 
            t2.cdr_playerid,
            MIN(t2.cdr_externaltrackerId) as cdr_externaltrackerId
        FROM {TABLE_EXTERNAL_TRACKER} t2
        WHERE t2.cdr_tracktype = 754310018
            AND EXISTS (
                SELECT 1 
                FROM {TABLE_EXTERNAL_TRACKER} ax 
                WHERE ax.cdr_tracktype = 754310020 
                    AND ax.cdr_exttrackerid = 'web' 
                    AND ax.cdr_playerid = t2.cdr_playerid
            )
        GROUP BY t2.cdr_playerid
    ) t
    GROUP BY cdr_playerid
    """)
    
    # Map device types
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_dispositivo_registro AS
    SELECT DISTINCT 
        et.cdr_playerid,
        MAX(CASE 
            WHEN et.cdr_exttrackerid IS NULL 
                OR et.cdr_exttrackerid LIKE '%mobile%' 
                OR et.cdr_exttrackerid LIKE '%phone%' 
                OR et.cdr_exttrackerid LIKE '%tactil%' 
                OR et.cdr_exttrackerid LIKE '%robot%' 
            THEN 'Mobile'
            WHEN et.cdr_exttrackerid IN ('PC', 'Desktop') 
            THEN 'Desktop'
            WHEN et.cdr_exttrackerid = 'Smart-TV' 
                OR et.cdr_exttrackerid LIKE '%TV%' 
            THEN 'Smart-TV'
            WHEN et.cdr_exttrackerid = 'Tablet' 
            THEN 'Tablet'
            WHEN et.cdr_exttrackerid IN ('Native', 'ANDROID', 'IOS') 
            THEN 'Native'
            ELSE 'Mobile' 
        END) AS registration_device
    FROM {TABLE_EXTERNAL_TRACKER} et
    INNER JOIN {TMP}_external_tracker_first aux
        ON et.cdr_playerid = aux.cdr_playerid  
        AND et.cdr_externaltrackerId = aux.cdr_externaltrackerId
    GROUP BY et.cdr_playerid
    """)
    
    log.info("Vista Auxiliar 2: Dispositivo Registro created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar 2: {e}")
    raise e


# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista Auxiliar 3: GetDimensionContacto_Nodos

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
                CAST(REPLACE(na.bgt_node_name, '|', '') AS STRING) AS contact_name,
                nra.customer_cards_node_bgt_id AS customer_cards_node_id, 
                nra.customer_cards_node_bgt_name AS customer_cards_name, 
                nra.is_node_online AS node_online,
                na.bgt_node_types_cd AS node_type_code, 
                na.bgt_parent_nodes_id AS parent_node, 
                na.bgt_node_type_name AS node_type,
                na.src_system_id AS provider_id,
                nra.type_customer_card_name as card_type,
                na.bgt_creation_date as creation_date
FROM            {TABLE_ROOT_ACTIVES_NODES_BGT} AS nra 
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
    log.info("START - Creating Vista Auxiliar 3: Nodos")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_contacto_nodos AS
    SELECT DISTINCT 
        system_id AS id_system,
        CAST(system_desc AS STRING) AS system,
        "falta" AS provider_id,
        node_root_id as partner_node_id,
        node_id as customer_node_id,
        contact_name,
        node_type,
        node_type_code as cod_type,
        CASE 
            WHEN node_type_code = 10112 THEN 'SST'
            WHEN node_type_code = 10115 THEN 'TILL'
            WHEN node_type_code = 10114 THEN 'TAC'
            ELSE 'N/A'
        END AS contact_type
        
    FROM {TMP}_nodos_all
    WHERE node_type = 'Online'
    AND node_root_id IN (1721584, 3462595)  -- CABA, ArgentinaMendoza
    """)
    
    log.info("Vista Auxiliar 3: Nodos created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista Auxiliar 4: GetDimensionContacto_VerificacionDocumentalRazonEstado

# COMMAND ----------

try:
    log.info("START - Creating Vista Auxiliar 4: Verificacion Documental Razon Estado")
    
    # Paso 1: Obtener datos de verificación
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_verificacion_datos AS
    SELECT 
        a.cdr_playerid,
        a.CreatedOn,
        a.ModifiedOn,
        a.statuscode,
        smb_stc.Value AS EstadoVerificacion,
        a.cdr_type,
        a.cdr_documenttypedescription,
        smb_sts.Value AS TipoDocumento,
        a.cdr_name,
        a.cdr_docface
    FROM {TABLE_DOC_VERIFICATION} a
    LEFT JOIN {TABLE_STRING_MAP} smb_stc
        ON smb_stc.ObjectTypeCode = 10022 
        AND smb_stc.AttributeName = 'statuscode'
        AND smb_stc.AttributeValue = a.statuscode
    LEFT JOIN {TABLE_STRING_MAP} smb_sts
        ON smb_sts.ObjectTypeCode = 10022 
        AND smb_sts.AttributeName = 'cdr_type'
        AND smb_sts.AttributeValue = a.cdr_type
    WHERE a.cdr_type IN (754310000, 754310005, 754310003)  -- DNI/NIE, Selfie, VeridasAutomaticID
    """)
    
    # Paso 2: Obtener último documento por tipo
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_verificacion_ultimo AS
    SELECT 
        a.cdr_playerid,
        a.cdr_type,
        a.cdr_docface,
        a.EstadoVerificacion,
        ROW_NUMBER() OVER (
            PARTITION BY a.cdr_playerid, a.cdr_type, a.cdr_docface 
            ORDER BY a.ModifiedOn DESC, a.CreatedOn DESC
        ) AS rn
    FROM {TMP}_verificacion_datos a
    """)
    
    # Paso 3: Usar Window Functions para calcular estado consolidado
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_verificacion_razon_estado AS
    SELECT 
        cdr_playerid,
        CASE 
            -- All unique statuses are "Aprobada"
            WHEN size(estados_distintos) = 1 
                AND estados_distintos[0] = 'Aprobada' 
            THEN 'Estado Verificado'
            -- Multiple different statuses
            WHEN size(estados_distintos) > 1 
            THEN 'Estado Pendiente'
            -- None approved
            ELSE 'Estado no verificado'
        END AS status_reason
    FROM (
        SELECT 
            cdr_playerid,
            collect_set(EstadoVerificacion) AS estados_distintos
        FROM {TMP}_verificacion_ultimo
        WHERE rn = 1
        GROUP BY cdr_playerid
    )
    """)
    
    log.info("Vista Auxiliar 4: Verificacion Documental created successfully using Window Functions")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista - Contacto Último Gestor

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
            FROM {TABLE_PLAYERMANAGER} ply
            INNER JOIN {TABLE_CONTACTBASE} c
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
        FROM {TABLE_PLAYERMANAGER} ply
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
# MAGIC ## Vista Principal: Dimension Contacto

# COMMAND ----------

try:
    log.info("START - Creating Vista Principal: Dimension Contacto")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {TMP}_dimension_contacto AS
    SELECT 
        -- System identifiers
        CAST(sstm.iav_name AS STRING) AS system,
        CAST(sr.src_system_id AS INT) AS id_system,
        {SOURCE_CODE} AS source_code,
        
        -- Contact identifiers
        c.ContactId AS contact_id,
        CAST(c.cdr_playernodeid AS INT) AS customer_node_id,
        CAST(REPLACE(c.cdr_code, '|', '') AS STRING) AS contact_siebel_id,
        CAST(REPLACE(c.cdr_login, '|', '') AS STRING) AS user,
        
        -- Personal data
        CAST(REPLACE(c.LastName, '|', '') AS STRING) AS lastname,
        CAST(REPLACE(c.MiddleName, '|', '') AS STRING) AS lastname2,
        CAST(REPLACE(c.FirstName, '|', '') AS STRING) AS first_name,
        CAST(REPLACE(c.fullname, '|', '') AS STRING) AS full_name,
        CAST(smb_gndr.Value AS STRING) AS gender,
        CAST(c.cdr_NIF AS STRING) AS nif_nie,
        
        c.cdr_partnerid AS partner_id,
        c.birthdate AS birthdate,
        CAST(REPLACE(c.emailaddress1, '|', '') AS STRING) AS email,
        CAST(REPLACE(c.MobilePhone, '|', '') AS STRING) AS phone_mobile,
        
        -- Status
        CAST(c.statuscode AS INT) AS status_code,
        CAST(smb_sts.Value AS STRING) AS status,
        
        -- Reporting status with timeout logic
        CAST(
            CASE 
                WHEN c.ManagerName = 'Tiempo fuera' 
                    AND NOT EXISTS (
                        SELECT 1 
                        FROM {TABLE_FORBID_ACTION} fa 
                        WHERE fa.cdr_playerid = c.ContactId 
                            AND fa.cdr_reason = 'Tiempo fuera' 
                            AND current_timestamp() BETWEEN fa.cdr_datestart AND fa.cdr_dateend
                    )
                THEN 'Activo'
                ELSE c.ManagerName 
            END AS STRING
        ) AS reporting_status,
        
        -- Hall
        CASE 
            WHEN sl.iav_CssRecordId IS NULL 
            THEN '00000000-0000-0000-0000-000000000000'
            ELSE CAST(sl.iav_CssRecordId AS STRING) 
        END AS hall_dyn_css_id,
        CAST(REPLACE(c.parentcustomeridname, '|', '') AS STRING) AS hall_name,
        CAST(sl.iav_nodo AS INT) AS hall_node_id,
        CAST(c.cdr_balance AS DECIMAL(19,4)) AS real_balance,
        
        -- Dates
        c.CreatedOn AS registration_date,
        c.CreatedOn AS creation_date,
        c.ModifiedOn AS modification_utc_date,
        
        -- Document
        CAST(REPLACE(smb_dctpy.Value, '|', '') AS STRING) AS document_type,
        
        -- Residence country
        CAST(REPLACE(cntry.cdr_name, '|', '') AS STRING) AS residence_country,
        CAST(REPLACE(cntry.cdr_ISO_CODE, '|', '') AS STRING) AS residence_country_iso,
        CAST(REPLACE(cntry.cdr_isocode2, '|', '') AS STRING) AS residence_country_iso2,
        CAST(REPLACE(cntry.cdr_IsoCodeN3, '|', '') AS STRING) AS residence_country_ison,
        
        -- Nationality
        CAST(REPLACE(ntnlty.cdr_Nacionalidad, '|', '') AS STRING) AS nationality,
        CAST(REPLACE(ntnlty.cdr_ISO_CODE, '|', '') AS STRING) AS nationality_iso,
        CAST(REPLACE(ntnlty.cdr_isocode2, '|', '') AS STRING) AS nationality_iso2,
        CAST(REPLACE(ntnlty.cdr_IsoCodeN3, '|', '') AS STRING) AS nationality_ison,
        
        -- Address
        CASE 
            WHEN c.cdr_partnerid IN ('01FA5195-9219-E511-941F-005056AB1B85','05FA5195-9219-E511-941F-005056AB1B85') 
            THEN CAST(REPLACE(zpcd.cdr_stateProv, '|', '') AS STRING) 
            ELSE CAST(REPLACE(ctmAdd.StateOrProvince, '|', '') AS STRING) 
        END AS province,
        CAST(REPLACE(ctmAdd.Country, '|', '') AS STRING) AS country,
        CAST(REPLACE(ctmAdd.City, '|', '') AS STRING) AS city,
        CAST(REPLACE(ctmAdd.PostalCode, '|', '') AS STRING) AS postcode,
        CAST(REPLACE(ctmAdd.Line1, '|', '') AS STRING) AS address_1,
        
        -- Additional Argentina data
        CAST(c.JobTitle AS STRING) AS occupation,
        CAST(c.salutation AS STRING) AS cuit,
        CAST(c.FamilyStatusCode AS INTEGER) AS civil_status,
        CAST(ctmAdd2.postofficebox AS STRING) AS pep,
        CAST(c.suffix AS STRING) AS pep_reason,
        CAST(c.EmployeeId AS STRING) AS repet,
        CAST(c.IsBackOfficeCustomer AS BOOLEAN) AS sworn_statement,
        
        -- Limits
        CAST(c.cdr_DayLimit AS DECIMAL(23,10)) AS daily_deposit_limit,
        CAST(c.cdr_WeekLimit AS DECIMAL(23,10)) AS weekly_deposit_limit,
        CAST(c.cdr_MonthLimit AS DECIMAL(23,10)) AS monthly_deposit_limit,
        TRY_CAST(c.spousesname AS DECIMAL(18,2)) AS spending_limit,
        TRY_CAST(c.ChildrensNames AS DECIMAL(18,2)) AS lost_limit,
        CAST(c.NumberOfChildren AS INT) AS session_time_limit,
        CAST(c.PaymentTermsCode AS INT) AS risk_level,
        CAST(c.ManagerName AS STRING) AS regulator_player_status,
        
        -- Verification and communications
        CAST(smb_dcvrf.Value AS STRING) AS documentary_verification,
        CAST(smb_dnsms.Value AS STRING) AS accept_promotional_sms,
        CAST(smb_dntemail.Value AS STRING) AS accept_promotional_email,
        CAST(smb_dntemailMM.Value AS STRING) AS accept_email_marketing,
        CAST(smb_dnphone.Value AS STRING) AS accept_phone_call,
        CAST(smb_dnfax.Value AS STRING) AS accept_alerts,
        
        -- Account flags
        CAST(smb_tstac.Value AS STRING) AS test_account,
        c.cdr_lastBalanceUpdate AS balance_update_utc_date,
        
        -- Registration
        CAST(c.cdr_registratedFrom AS INT) AS registered_from_value,
        CAST(REPLACE(smb_rgfrm.Value, '|', '') AS STRING) AS registered_from,
        
        -- Registration device
        COALESCE(
            ext.registration_device,
            CAST(CASE 
                WHEN c.cdr_registrationdevice IS NULL 
                    OR c.cdr_registrationdevice LIKE '%mobile%' 
                    OR c.cdr_registrationdevice LIKE '%phone%' 
                    OR c.cdr_registrationdevice LIKE '%tactil%' 
                    OR c.cdr_registrationdevice LIKE '%robot%' 
                THEN 'Mobile'
                WHEN c.cdr_registrationdevice IN ('PC', 'Desktop') THEN 'Desktop'
                WHEN c.cdr_registrationdevice = 'Smart-TV' OR c.cdr_registrationdevice LIKE '%TV%' THEN 'Smart-TV'
                WHEN c.cdr_registrationdevice = 'Tablet' THEN 'Tablet'
                WHEN c.cdr_registrationdevice = 'Native' THEN 'Native'
                ELSE 'Mobile' 
            END AS STRING)
        ) AS registration_device,
        
        -- Charge and tax
        CAST(smb_shpdrw.Value AS STRING) AS local_charge,
        CAST(REPLACE(smb_txrgn.Value, '|', '') AS STRING) AS tax_region_code,
        c.cdr_verificationdate AS verification_utc_date,
        
        -- Documents and fraud
        c.cdr_doccreationdate AS document_expedition_date,
        CAST(REPLACE(ctmAdd2.fax, '|', '') AS STRING) AS fraud_tracking,
        CAST(REPLACE(ctmAdd2.Telephone3, '|', '') AS STRING) AS reaffiliated,
        
        -- Bonus
        CAST(REPLACE(vchr.cdr_code, '|', '') AS STRING) AS bonus_code,
        CAST(COALESCE(vchr.cdr_amount, 0) AS DECIMAL(23,10)) AS bonus_amount,
        
        -- Cards
        CAST(REPLACE(c.cdr_clientcard, '|', '') AS STRING) AS card_number,
        TRY_CAST(c.cdr_coderecardnodeid AS INT) AS card_node_id,
        
        -- Space customer number
        CAST(REPLACE(
            CASE 
                WHEN prtnr.iav_clave = 'COL_OL' THEN c.cdr_NIF 
                ELSE c.cdr_winLineCard 
            END, '|', ''
        ) AS STRING) AS space_customer_number,
        
        -- Status changes
        CAST(REPLACE(c.cdr_statuschangereason, '|', '') AS STRING) AS status_change_reason,
        c.cdr_changestatusdate AS status_change_utc_date,
        
        -- Mexos fields
        etb.MexosAdvertiser AS mexos_advertiser,
        etb.MexosBTAG AS mexos_btag,
        etb.MexosAquisitionSource AS mexos_acquisition_source,
        etb.MexosProfileID AS mexos_profile_id,
        etb.MexosID1 AS mexos_id1,
        etb.MexosID2 AS mexos_id2,
        etb.MexosID3 AS mexos_id3,
        etb.MexosID4 AS mexos_id4,
        etb.MexosID5 AS mexos_id5,
        etb.MexosID6 AS mexos_id6,
        etb.MexosID7 AS mexos_id7,
        etb.MexosID8 AS mexos_id8,
        etb.MexosID9 AS mexos_id9,
        
        -- License change
        CAST(c.cdr_oldplayernodeid AS INT) AS node_id_before_license_change,
        c.cdr_licensechangedate AS license_change_date,
        
        -- VIP
        CAST(smb_vipstatus.Value AS STRING) AS vip_status_2,
        CAST(c.cdr_viplevel AS STRING) AS vip_level,
        CAST(vip.cdr_name AS STRING) AS vip_manager,
        CAST(smb_vipestado.Value AS STRING) AS vip_status,
        
        -- Auto exclusion and alerts
        c.cdr_selfexclusiondate AS auto_exclusion_utc_date,
        COALESCE(CAST(c.new_AlertaTrader AS INT), 0) AS trader_alert_flag,
        CAST(smb_alertaTrader.Value AS STRING) AS trader_alert,
        
        -- Node data
        nd.provider_id,
        nd.partner_node_id,
        nd.contact_name,
        nd.node_type,
        nd.cod_type,
        nd.contact_type,
                
        -- Audit timestamps
        c.CreatedOn AS insert_utc_date,
        c.ModifiedOn AS update_utc_date,
        
        -- Argentina specific fields
        CAST(c.Telephone1 AS STRING) AS area,
        CAST(REPLACE(
            CASE 
                WHEN SUBSTRING(c.MobilePhone, 1, LENGTH(CAST(CAST(c.Telephone1 AS INT) AS STRING))) = CAST(CAST(c.Telephone1 AS INT) AS STRING)
                THEN c.MobilePhone
                ELSE CONCAT(COALESCE(CAST(CAST(c.Telephone1 AS INT) AS STRING), ''), c.MobilePhone)
            END, '|', ''
        ) AS STRING) AS phone_mobile_sms,
        
        -- Verification status reason
        CAST(vdre.status_reason AS STRING) AS status_reason,
        
        -- Unsubscribe date and flag
        c.cdr_leaveDate AS unsubscribe_date,
        CASE WHEN c.cdr_leaveDate IS NULL THEN 0 ELSE 1 END AS unsubscribe_flag,
        
        -- Trader segments
        seg.traders_segment_cust_segment_name,
        CAST(seg.traders_segment_inplat_delay AS STRING) AS traders_segment_inplay_delay,
        seg.traders_segment_allow_overask,
        seg.traders_segment_last_update,
        seg.traders_segment_last_update_default,
        seg.traders_segment_update_date,
        seg.traders_segment_user_update_segment AS traders_segment_update_user,
        
        -- New fields 2025
        c.cdr_promoaux3 AS segment,
        CAST(c.cdr_scoringcpr AS INT) AS scoring_cpr,
        CAST(smb_sco.Value AS STRING) AS scoring_cpr_name,

        -- Last manager
        ug.manager_dyn_id,
        ug.contact_dyn_id,
        ug.manager_assignment_date,
        ug.manager_unsubscribe_date,
        
        -- New fields 2025-2026 (BAUBIAADD-2640, BAUBIAADD-2679)
        c.cdr_elegiblepromo AS eligible_promo,
        c.cdr_elegiblepromovip AS eligible_promo_vip,
        c.Anniversary AS limit_change_date,
        CAST(smb_incomerange.Value AS STRING) AS income_range,
        CAST(tcb.cdr_name AS STRING) AS terms_and_conditions_version,
        
        -- Checkpoint tracking
        GREATEST(c.CreatedOn, c.ModifiedOn) as max_checkpoint_date

    FROM {TABLE_CONTACT_BASE} c
    
    -- Joins principales
    INNER JOIN {TABLE_PARTNER_BASE} prtnr 
        ON c.cdr_partnerid = prtnr.iav_partnerId
    INNER JOIN {TABLE_SISTEMA_BASE} sstm 
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    INNER JOIN {TABLE_SISTEMA_ROOT} sr 
        ON LOWER(TRIM(sr.src_system_dyn_cdr_id)) = LOWER(TRIM(sstm.iav_sistemaid))
        AND sr.src_system_dyn_cdr_id IS NOT NULL
   
    -- String Maps para decodificación de valores (todos los LEFT JOINs)
    LEFT JOIN {TABLE_STRING_MAP} smb_gndr 
        ON c.GenderCode = smb_gndr.AttributeValue 
        AND smb_gndr.ObjectTypeCode = 2 
        AND smb_gndr.AttributeName = 'gendercode'
    LEFT JOIN {TABLE_STRING_MAP} smb_sts 
        ON c.statuscode = smb_sts.AttributeValue 
        AND smb_sts.ObjectTypeCode = 2 
        AND smb_sts.AttributeName = 'statuscode'
    LEFT JOIN {TABLE_STRING_MAP} smb_dctpy 
        ON c.cdr_documenttype = smb_dctpy.AttributeValue 
        AND smb_dctpy.ObjectTypeCode = 2 
        AND smb_dctpy.AttributeName = 'cdr_documenttype'
    LEFT JOIN {TABLE_STRING_MAP} smb_dcvrf 
        ON c.cdr_docverification = smb_dcvrf.AttributeValue 
        AND smb_dcvrf.ObjectTypeCode = 2 
        AND smb_dcvrf.AttributeName = 'cdr_docverification'
    LEFT JOIN {TABLE_STRING_MAP} smb_dnsms 
        ON c.cdr_donotsendsms = smb_dnsms.AttributeValue 
        AND smb_dnsms.ObjectTypeCode = 2 
        AND smb_dnsms.AttributeName = 'cdr_donotsendsms'
    LEFT JOIN {TABLE_STRING_MAP} smb_dntemail 
        ON c.donotpostalmail = smb_dntemail.AttributeValue 
        AND smb_dntemail.ObjectTypeCode = 2 
        AND smb_dntemail.AttributeName = 'donotpostalmail'
    LEFT JOIN {TABLE_STRING_MAP} smb_dntemailMM 
        ON c.doNotSendMM = smb_dntemailMM.AttributeValue 
        AND smb_dntemailMM.ObjectTypeCode = 2 
        AND smb_dntemailMM.AttributeName = 'donotsendmm'
    LEFT JOIN {TABLE_STRING_MAP} smb_dnphone 
        ON c.DoNotPhone = smb_dnphone.AttributeValue 
        AND smb_dnphone.ObjectTypeCode = 2 
        AND smb_dnphone.AttributeName = 'donotphone'
    LEFT JOIN {TABLE_STRING_MAP} smb_dnfax 
        ON c.DoNotFax = smb_dnfax.AttributeValue 
        AND smb_dnfax.ObjectTypeCode = 2 
        AND smb_dnfax.AttributeName = 'donotfax'
    LEFT JOIN {TABLE_STRING_MAP} smb_tstac 
        ON c.cdr_IsTestAccount = smb_tstac.AttributeValue 
        AND smb_tstac.ObjectTypeCode = 2 
        AND smb_tstac.AttributeName = 'cdr_IsTestAccount'
    LEFT JOIN {TABLE_STRING_MAP} smb_shpdrw 
        ON c.cdr_shopwidraw = smb_shpdrw.AttributeValue 
        AND smb_shpdrw.ObjectTypeCode = 2 
        AND smb_shpdrw.AttributeName = 'cdr_shopwidraw'
    LEFT JOIN {TABLE_STRING_MAP} smb_txrgn 
        ON c.cdr_taxregion = smb_txrgn.AttributeValue 
        AND smb_txrgn.ObjectTypeCode = 2 
        AND smb_txrgn.AttributeName = 'cdr_taxregion'
    LEFT JOIN {TABLE_STRING_MAP} smb_rgfrm 
        ON c.cdr_registratedFrom = smb_rgfrm.AttributeValue 
        AND smb_rgfrm.ObjectTypeCode = 2 
        AND smb_rgfrm.AttributeName = 'cdr_registratedFrom'
    LEFT JOIN {TABLE_STRING_MAP} smb_vipstatus 
        ON c.cdr_vipstatus = smb_vipstatus.AttributeValue 
        AND smb_vipstatus.ObjectTypeCode = 2 
        AND smb_vipstatus.AttributeName = 'cdr_vipstatus'
    LEFT JOIN {TABLE_STRING_MAP} smb_alertaTrader 
        ON c.new_AlertaTrader = smb_alertaTrader.AttributeValue 
        AND smb_alertaTrader.ObjectTypeCode = 2 
        AND smb_alertaTrader.AttributeName = 'new_AlertaTrader'
    LEFT JOIN {TABLE_STRING_MAP} smb_vipestado 
        ON c.cdr_vipestado = smb_vipestado.AttributeValue 
        AND smb_vipestado.ObjectTypeCode = 2 
        AND smb_vipestado.AttributeName = 'cdr_vipestado'
    LEFT JOIN {TABLE_STRING_MAP} smb_sco 
        ON c.cdr_scoringcpr = smb_sco.AttributeValue 
        AND smb_sco.ObjectTypeCode = 2 
        AND smb_sco.AttributeName = 'cdr_scoringcpr'
    
    -- Otras tablas de negocio
    LEFT JOIN {TABLE_VOUCHER} vchr 
        ON c.cdr_voucherid = vchr.cdr_voucherid
    LEFT JOIN {TABLE_COUNTRY} cntry 
        ON c.cdr_PasId = cntry.cdr_countryId
    LEFT JOIN {TABLE_COUNTRY} ntnlty 
        ON c.cdr_NationalityId = ntnlty.cdr_countryId
    LEFT JOIN {TABLE_ADDRESS} ctmAdd 
        ON ctmAdd.ParentId = c.ContactId 
        AND ctmAdd.AddressNumber = 1
    LEFT JOIN {TABLE_ADDRESS} ctmAdd2 
        ON ctmAdd2.ParentId = c.ContactId 
        AND ctmAdd2.AddressNumber = 2
    LEFT JOIN {TABLE_ZIPCODE} zpcd 
        ON zpcd.cdr_code = ctmAdd.PostalCode
    LEFT JOIN {TABLE_ACCOUNT} sl 
        ON c.ParentCustomerId = sl.AccountId
    LEFT JOIN {TABLE_VIP_MANAGER} vip 
        ON c.cdr_vipmanagerid = vip.cdr_vipmanagerId
    
    -- Auxiliary views
    LEFT JOIN {TMP}_contacto_mexos_fields etb 
        ON c.ContactId = etb.contact_id
    LEFT JOIN {TMP}_dispositivo_registro ext 
        ON c.ContactId = ext.cdr_playerid
    INNER JOIN {TMP}_contacto_nodos nd
        ON sr.src_system_id = nd.id_system 
        AND c.cdr_playernodeid = nd.customer_node_id
    LEFT JOIN {TMP}_verificacion_razon_estado vdre 
        ON vdre.cdr_playerid = c.ContactId
    LEFT JOIN {TABLE_SEGMENTOS_TRADERS} seg 
        ON sr.src_system_id = seg.src_system_id
        AND nd.partner_node_id = seg.license_node_id 
        AND c.cdr_playernodeid = seg.bgt_node_id
    LEFT JOIN {TMP}_ultimo_gestor ug
        ON ug.contact_dyn_id = c.ContactId 
    -- New JOINs 2026 (BAUBIAADD-2679)
    LEFT JOIN {TABLE_STRING_MAP} smb_incomerange
        ON c.cdr_incomerange = smb_incomerange.AttributeValue
        AND smb_incomerange.ObjectTypeCode = 2
        AND smb_incomerange.AttributeName = 'cdr_incomerange'
    LEFT JOIN {TABLE_TERMS_CONDITIONS} tcb
        ON tcb.cdr_TermsAndConditionsId = c.cdr_TermsAndConditionsId
    WHERE (
        '{MODE}' = 'Full'
        OR (
            (c.ModifiedOn >= CAST('{START_DATE}' AS TIMESTAMP) OR c.CreatedOn >= CAST('{START_DATE}' AS TIMESTAMP))
            AND (c.ModifiedOn < CAST('{END_DATE}' AS TIMESTAMP) OR c.CreatedOn < CAST('{END_DATE}' AS TIMESTAMP))
        )
    )
    """)
    
    count_contactos = spark.sql(f"SELECT COUNT(*) as cnt FROM {TMP}_dimension_contacto").first().cnt
    log.info(f"Vista Principal: {count_contactos} contactos procesados (filtered by date range)")
    log.info("Vista Principal: Dimension Contacto created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Principal: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read data table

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
# MAGIC ### Add audit columns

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
# MAGIC ### Create destination table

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
# MAGIC ### Write destination table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, 
            DST_FULL_TABLE_NAME, 
            df_source, 
            LST_KEY
        )
        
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
            FROM {TMP}_dimension_contacto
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