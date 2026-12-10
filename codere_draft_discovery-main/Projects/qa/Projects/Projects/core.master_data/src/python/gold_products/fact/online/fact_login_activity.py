# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Login Activity - Proceso Incremental
# MAGIC
# MAGIC Gestión incremental de la actividad de accesos (logins) online desde CodereId (CRM Dynamics).
# MAGIC
# MAGIC **Fuente:**
# MAGIC - CodereId (CRM Dynamics)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar logins del período desde CodereId
# MAGIC 2. Aplicar lógica de cambio de licencia (Madrid → Nacional)
# MAGIC 3. Clasificar dispositivos y sistema operativo
# MAGIC 4. Filtrar por país y esquema (online/sportbook)
# MAGIC 5. Enriquecer con dimensiones (nodos, gestores VIP)
# MAGIC 6. Merge en tabla destino
# MAGIC
# MAGIC **Destino:** gold_products.{online|sportbook}.fact_login_activity_{country}

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta
import builtins

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DAYS_BACK", "3")               # Fallback si no hay checkpoint

# Parámetros de segmentación por país y esquema
dbutils.widgets.text("COUNTRY", "ESP")               # Código de país: ESP, MEX, COL, PAN, ARG, etc.
dbutils.widgets.dropdown("SCHEMA", "online", ["online", "sportbook"])  # Esquema: online o sportbook

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = int(dbutils.widgets.get("DAYS_BACK"))
COUNTRY = dbutils.widgets.get("COUNTRY")
SCHEMA = dbutils.widgets.get("SCHEMA")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# === TABLAS ORIGEN - CODERE ID (CRM DYNAMICS) ===
TABLE_LOGIN_TRACE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_logintracebase" 
TABLE_CONTACT = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_PARTNER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"
TABLE_STRING_MAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase"
TABLE_VIP_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_PLAYER_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase" 

# === TABLAS DE LOOKUP PAÍS ===
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"
TABLE_ROOT_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# === TABLAS DE ENRIQUECIMIENTO ===
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_VIP_MANAGERS = f"{CATALOG_PREFIX}gold_products.online.dim_managers_online"

# === TABLA DE REASIGNACIONES HISTÓRICAS ===
TABLE_USUARIO_SALA_HISTORICO = f"{CATALOG_PREFIX}gold_products.online.fact_historical_halls"  # TODO: Ajustar nombre correcto

# === TABLA DE ROOT ===
TABLE_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# === DESTINO (dinámico por país y esquema) ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = SCHEMA  # "online" o "sportbook" del parámetro
DST_TABLE = f"fact_login_activity_{COUNTRY.lower()}"  # Ej: fact_login_activity_esp
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge
LST_KEY = ["login_dyn_id", "src_system_id"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "login_creation_date_utc"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{SCHEMA}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/{SCHEMA}/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | SCHEMA={SCHEMA}")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN} | DAYS_BACK={DAYS_BACK}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constantes de Sistema

# COMMAND ----------

# Constante de sistema (igual que SQL original: DECLARE @SourceCode int = 2)
SOURCE_CODE = 2  # CodereId

log.info(f"Sistema CodereId: ID = {SOURCE_CODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y rangos de fechas

# COMMAND ----------

try:
    log.info("Creando tabla checkpoint si no existe")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    if MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE = ini
        END_DATE = fin
        
        start_dt = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        end_dt = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        
        if start_dt > end_dt:
            raise ValueError("START_DATE > END_DATE")
        
        log.info(f"Modo ByDate: Reprocesando rango {START_DATE} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE = '1900-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando todas las transacciones")

    else:  # Incremental
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = '{CHECKPOINT_DATE_COLUMN}'
        """).first().last_date
        
        START_DATE = str(cp_result) if cp_result else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Rango fechas: {START_DATE} -> {END_DATE}")

except Exception as ex:
    log.error(f"ERROR en checkpoint: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lookups de País y Esquema

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO LOOKUPS DE PAÍS Y ESQUEMA")
    log.info("=" * 80)
    
    FILTER_IS_NODE_ONLINE = 1 if SCHEMA == "online" else 0
    log.info(f"Filtro is_node_online: {FILTER_IS_NODE_ONLINE} (esquema={SCHEMA})")

    # ===================================================================
    # 1. Lookup maestro: qué país tiene cada node_root
    # ===================================================================
    log.info("Cargando mapeo maestro de node_root -> país")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_root_to_country_master AS
        SELECT DISTINCT
            src_system_id,
            node_root_bgt_id,
            cod_country,
            country
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    spark.sql("CACHE TABLE v_root_to_country_master")
    
    cnt_master = spark.sql("SELECT COUNT(DISTINCT src_system_id, node_root_bgt_id) AS cnt FROM v_root_to_country_master").first().cnt
    log.info(f"Raíces maestras filtradas por país {COUNTRY}: {cnt_master}")

    if cnt_master == 0:
        log.warning(f"No se encontró ningún node_root para {COUNTRY}")

    # ===================================================================
    # 2. Nodos raíz activos + filtro online/sportbook + filtro por país
    # ===================================================================
    log.info("Filtrando nodos raíz activos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_root_active_nodes AS
        SELECT 
            r.src_system_id,
            r.node_root_bgt_id,
            m.cod_country,
            m.country,
            r.is_node_online
        FROM {TABLE_ROOT_ACTIVE_NODES} r
        INNER JOIN v_root_to_country_master m
          ON CAST(r.src_system_id AS INT) = CAST(m.src_system_id AS INT)
          AND CAST(r.node_root_bgt_id AS STRING) = CAST(m.node_root_bgt_id AS STRING)
        WHERE r.is_node_online = {FILTER_IS_NODE_ONLINE}
    """)
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    cnt_root_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_root_active_nodes").first().cnt
    log.info(f"Nodos raíz activos para {COUNTRY}-{SCHEMA}: {cnt_root_nodes}")

    if cnt_root_nodes == 0:
        log.warning(f"No hay nodos raíz activos para {COUNTRY}-{SCHEMA}")

    # ===================================================================
    # 3. Lookup de jerarquía: nodos hijos → nodo raíz
    # ===================================================================
    log.info("Cargando jerarquía de nodos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT 
            bgt_nodes_id,
            src_system_id,
            node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES}
        WHERE is_test = false

    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes")
    
    cnt_active = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_active_nodes").first().cnt
    log.info(f"Lookup active_nodes cacheado: {cnt_active} registros")

    # ===================================================================
    # 4. Lookup final: node_id → país + canal
    # ===================================================================
    log.info("Creando lookup final: node_id -> (cod_country, country, is_node_online)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT 
            an.bgt_nodes_id,
            an.src_system_id,
            rn.country,
            rn.cod_country,
            rn.is_node_online
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """)
    
    cnt_lookup = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_node_to_country").first().cnt
    log.info(f"Nodos mapeados para {COUNTRY}-{SCHEMA}: {cnt_lookup}")

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache de StringMaps (catálogos de valores)

# COMMAND ----------

try:
    log.info("Creando caché de StringMaps (estados, tipos)")
    
    # StringMap para statuscode (estado del login)
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_stringmap_statuscode AS
        SELECT 
            AttributeValue,
            Value
        FROM {TABLE_STRING_MAP}
        WHERE ObjectTypeCode = 10023 
          AND AttributeName = 'statuscode'
    """)
    spark.sql("CACHE TABLE v_stringmap_statuscode")
    
    # StringMap para cdr_logofftype (tipo de logoff)
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_stringmap_logofftype AS
        SELECT 
            AttributeValue,
            Value
        FROM {TABLE_STRING_MAP}
        WHERE ObjectTypeCode = 10023 
          AND AttributeName = 'cdr_logofftype'
    """)
    spark.sql("CACHE TABLE v_stringmap_logofftype")
    
    # StringMap para cdr_loginresponse (respuesta del login)
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_stringmap_loginresponse AS
        SELECT 
            AttributeValue,
            Value
        FROM {TABLE_STRING_MAP}
        WHERE ObjectTypeCode = 10023 
          AND AttributeName = 'cdr_loginresponse'
    """)
    spark.sql("CACHE TABLE v_stringmap_loginresponse")
    
    log.info("StringMaps cacheados correctamente")
    
except Exception as e:
    log.error(f"ERROR creando cache de StringMaps: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cargar datos de LOGIN con lógica de negocio

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CARGANDO DATOS DE LOGIN (FILTRADOS POR PAÍS)")
    log.info("=" * 80)
    
    # Optimizacion: Combinamos la lectura raw con el filtro de pais/nodo
    # para permitir Predicate Pushdown y evitar materializar el full scan.
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_logins_filtered AS
        WITH raw_logins AS (
            SELECT 
                -- =====================================================
                -- IDs y referencias
                -- =====================================================
                -- ltb.cdr_logintracePK AS login_id,
                ltb.cdr_logintraceId AS login_dyn_id,
                ltb.CreatedOn AS login_creation_date_utc,
                ltb.cdr_JugadorId AS contact_dyn_id,
                
                -- =====================================================
                -- Lógica de cambio de licencia (Madrid → Nacional 2019)
                -- =====================================================
                CASE 
                    WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                    WHEN ltb.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid
                    ELSE c.cdr_oldplayernodeid
                END AS contact_node_id,
                
                -- =====================================================
                -- Sistema y proveedor
                -- =====================================================
                root.src_system_id AS src_system_id,
                {SOURCE_CODE} AS source_code,
                {SOURCE_CODE} AS provider_id,
                
                -- =====================================================
                -- Estado del login
                -- =====================================================
                ltb.statuscode AS status_code,
                CAST(sts.Value AS STRING) AS status_description,
                
                -- =====================================================
                -- Información técnica
                -- =====================================================
                ltb.cdr_IPAddress AS ip_address,
                ltb.cdr_loginresponse AS login_response_code,
                CAST(rpns.Value AS STRING) AS login_response_description,
                ltb.cdr_logoffdate AS logoff_date_utc,
                ltb.cdr_logofftype AS logoff_type_code,
                CAST(smp.Value AS STRING) AS logoff_type_description,
                CAST(ltb.cdr_browser AS STRING) AS browser,
                ltb.cdr_UserAgent AS user_agent,
                
                -- =====================================================
                -- Clasificación de dispositivo
                -- =====================================================
                CAST(
                    CASE 
                        WHEN ltb.cdr_browser IS NULL 
                             OR LOWER(ltb.cdr_browser) LIKE '%mobile%' 
                             OR LOWER(ltb.cdr_browser) LIKE '%phone%' 
                             OR LOWER(ltb.cdr_browser) LIKE '%tactil%' 
                             OR LOWER(ltb.cdr_browser) LIKE '%robot%' 
                            THEN 'Mobile'
                        WHEN ltb.cdr_browser IN ('PC', 'Desktop') 
                            THEN 'Desktop'
                        WHEN ltb.cdr_browser = 'Smart-TV' 
                             OR LOWER(ltb.cdr_browser) LIKE '%tv%' 
                            THEN 'Smart-TV'
                        WHEN ltb.cdr_browser = 'Tablet' 
                            THEN 'Tablet'
                        WHEN ltb.cdr_browser IN ('Native', 'ANDROID', 'IOS') 
                            THEN 'Native'
                        ELSE 'Mobile'
                    END AS STRING
                ) AS device_type_online,
                
                -- =====================================================
                -- Clasificación de sistema operativo
                -- =====================================================
                CAST(
                    CASE 
                        WHEN INSTR(ltb.cdr_UserAgent, 'Android') > 0 THEN 'Android'
                        WHEN INSTR(ltb.cdr_UserAgent, 'iPhone') > 0 THEN 'iPhone'
                        WHEN INSTR(ltb.cdr_UserAgent, 'Windows') > 0 THEN 'Windows'
                        WHEN INSTR(ltb.cdr_UserAgent, 'X11') > 0 
                             OR INSTR(ltb.cdr_UserAgent, 'Linux') > 0 
                             OR INSTR(ltb.cdr_UserAgent, 'Ubuntu') > 0 
                            THEN 'Linux'
                        WHEN INSTR(ltb.cdr_UserAgent, 'Mac OS') > 0 
                             OR INSTR(ltb.cdr_UserAgent, 'Macintosh') > 0 
                            THEN 'Macintosh'
                        ELSE 'N/A'
                    END AS STRING
                ) AS operating_system,
                
                -- =====================================================
                -- Contadores
                -- =====================================================
                CASE WHEN ltb.statuscode = 1 THEN 1 ELSE 0 END AS num_login_successful,
                CASE WHEN ltb.statuscode = 754310000 THEN 1 ELSE 0 END AS num_login_error,
                CASE WHEN ltb.statuscode = 754310001 THEN 1 ELSE 0 END AS num_login_blocked_prohibited,
                CASE WHEN ltb.statuscode = 2 THEN 1 ELSE 0 END AS num_login_blocked_inactive,
                
                -- =====================================================
                -- Período
                -- =====================================================
                CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
                CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date
                
            FROM {TABLE_LOGIN_TRACE} ltb
            
            LEFT JOIN {TABLE_CONTACT} c
              ON ltb.cdr_JugadorId = c.ContactId
            INNER JOIN {TABLE_PARTNER} prtnr
              ON prtnr.iav_partnerId = c.cdr_partnerid
            INNER JOIN {TABLE_SISTEMA_BASE} sstm
              ON sstm.iav_sistemaid = prtnr.iav_sistemaid
            LEFT JOIN {TABLE_ROOT} root
              ON root.src_system_dyn_cdr_id = sstm.iav_sistemaid AND root.src_system_dyn_cdr_id IS NOT NULL
            LEFT JOIN v_stringmap_logofftype smp
              ON ltb.cdr_logofftype = smp.AttributeValue
            LEFT JOIN v_stringmap_loginresponse rpns
              ON CAST(ltb.cdr_loginresponse AS STRING) = CAST(rpns.AttributeValue AS STRING)
            LEFT JOIN v_stringmap_statuscode sts
              ON ltb.statuscode = sts.AttributeValue
            
            WHERE ltb.CreatedOn >= '{START_DATE}'
              AND ltb.CreatedOn < '{END_DATE}'
        )
        SELECT 
            r.* 
        FROM raw_logins r
        INNER JOIN v_lookup_node_to_country lkp
          ON CAST(r.contact_node_id AS INT) = CAST(lkp.bgt_nodes_id AS INT)
          AND CAST(r.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)
    """)
    
    
    cnt_logins_filtered = spark.sql("SELECT COUNT(*) AS cnt FROM v_logins_filtered").first().cnt
    log.info(f"Logins cargados y filtrados por {COUNTRY}-{SCHEMA}: {cnt_logins_filtered}")
    
    if cnt_logins_filtered == 0:
        log.warning(f"No se encontraron logins para {COUNTRY}-{SCHEMA} en el período {START_DATE} -> {END_DATE}")
    
except Exception as e:
    log.error(f"ERROR cargando logins: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Obtener Gestor VIP para cada login (OUTER APPLY equivalente)

# COMMAND ----------

try:
    log.info("Obteniendo gestores VIP para cada login")
    
    # Primero creamos una ventana con el gestor vigente en la fecha del login
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_login_vip_managers AS
        SELECT 
            l.login_dyn_id,
            l.src_system_id,
            mgr.cdr_vipmanagerId AS vip_manager_pk,
            ROW_NUMBER() OVER (
                PARTITION BY l.login_dyn_id, l.src_system_id
                ORDER BY ply.cdr_stardate DESC
            ) AS rn
        FROM v_logins_filtered l
        LEFT JOIN {TABLE_CONTACT} c
          ON l.contact_dyn_id = c.ContactId
        LEFT JOIN {TABLE_PLAYER_MANAGER} ply
          ON ply.cdr_playerid = c.ContactId
        LEFT JOIN {TABLE_VIP_MANAGER} mgr
          ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
        LEFT JOIN {TABLE_PARTNER} prtnr
          ON c.cdr_partnerid = prtnr.iav_partnerId
        LEFT JOIN {TABLE_SISTEMA_BASE} sstm
          ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        WHERE l.login_creation_date_utc BETWEEN ply.cdr_stardate 
                                            AND COALESCE(ply.cdr_FechaFin, CURRENT_TIMESTAMP())
    """)
    
    # Filtrar solo el gestor más reciente (rn = 1)
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_login_vip_managers_top AS
        SELECT 
            login_dyn_id,
            src_system_id,
            vip_manager_pk
        FROM v_login_vip_managers
        WHERE rn = 1
    """)
    
    
    cnt_with_managers = spark.sql("SELECT COUNT(*) AS cnt FROM v_login_vip_managers_top").first().cnt
    
    log.info(f"Logins con gestor VIP asignado: {cnt_with_managers}")
    
except Exception as e:
    log.error(f"ERROR obteniendo gestores VIP: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache de dimensiones para enriquecimiento

# COMMAND ----------

try:
    log.info("Creando caché de nodos para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_nodes AS
        SELECT 
            id_node,
            nodes_id,
            id_terminal,
            id_customercard,
            id_client as id_customer,
            id_license,
            id_hall,
            id_partnership,
            id_thirdparties,
            id_geography,

            CAST(system_id AS INT) AS src_system_id
        FROM {TABLE_DIM_NODES}
        WHERE system_id = {SOURCE_CODE}
    """)
    spark.sql("CACHE TABLE v_cache_dim_nodes")
    cnt_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dim_nodes").first().cnt
    log.info(f"Cache dim_nodes: {cnt_nodes} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de nodos: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Creando caché de gestores VIP para enriquecimiento")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_vip_managers AS
        SELECT 
            id_manager_online,
            manager_online_id,
            src_manager_online_id

        FROM {TABLE_DIM_VIP_MANAGERS}
    """)
    spark.sql("CACHE TABLE v_cache_dim_vip_managers")
    cnt_managers = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dim_vip_managers").first().cnt
    log.info(f"Cache dim_vip_managers: {cnt_managers} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de gestores VIP: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento con dimensiones

# COMMAND ----------

try:
    log.info("Enriqueciendo logins con dimensiones")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_logins_enriched AS
        SELECT 
            -- =====================================================
            -- CAMPOS BASE
            -- =====================================================
            "FALTA CAMPO" AS login_id,
            l.login_dyn_id,
            l.login_creation_date_utc,
            l.contact_dyn_id,
            l.contact_node_id,
            l.src_system_id,
            l.source_code,
            l.provider_id,
            
            -- =====================================================
            -- ESTADO Y RESPUESTA
            -- =====================================================
            l.status_code,
            l.status_description,
            l.login_response_code,
            l.login_response_description,
            
            -- =====================================================
            -- INFORMACIÓN TÉCNICA
            -- =====================================================
            l.ip_address,
            l.logoff_date_utc,
            l.logoff_type_code,
            l.logoff_type_description,
            l.browser,
            l.user_agent,
            l.device_type_online,
            l.operating_system,
            
            -- =====================================================
            -- CONTADORES
            -- =====================================================
            l.num_login_successful,
            l.num_login_error,
            l.num_login_blocked_prohibited,
            l.num_login_blocked_inactive,
            
            -- =====================================================
            -- PERÍODO PROCESADO
            -- =====================================================
            l.period_start_date,
            l.period_end_date,
            
            -- =====================================================
            -- CLAVES DE FECHA / SUBKEYS
            -- =====================================================
            CAST(DATE_FORMAT(l.login_creation_date_utc, 'yyyyMMdd') AS INT) AS login_creation_date_key,
            CAST(DATE_FORMAT(l.period_start_date, 'yyyyMMddHH') AS BIGINT) AS period_start_date_key,
            CAST(DATE_FORMAT(l.period_end_date, 'yyyyMMddHH') AS BIGINT) AS period_end_date_key,
            CAST(DATE_FORMAT(l.logoff_date_utc, 'yyyyMMdd') AS INT) AS logoff_date_key,
            
            -- =====================================================
            -- DURACIÓN SESIÓN (minutos)
            -- =====================================================
            CASE 
                WHEN l.logoff_date_utc IS NOT NULL 
                THEN CAST((UNIX_TIMESTAMP(l.logoff_date_utc) - UNIX_TIMESTAMP(l.login_creation_date_utc)) / 60.0 AS DECIMAL(10,2))
                ELSE NULL
            END AS session_duration_minutes,
            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIM_NODES
            -- =====================================================
            COALESCE(dn.id_node, 0) AS id_node,
            COALESCE(dn.nodes_id, 0) AS nodes_id,
            COALESCE(dn.id_terminal, 0) AS id_terminal,
            COALESCE(dn.id_customercard, 0) AS id_customercard,
            COALESCE(dn.id_customer, 0) AS id_customer,
            COALESCE(dn.id_license, 0) AS id_license,
            COALESCE(dn.id_hall, 0) AS id_hall,
            COALESCE(dn.id_partnership, 0) AS id_partnership,
            COALESCE(dn.id_thirdparties, 0) AS id_thirdparties,
            COALESCE(dn.id_geography, 0) AS id_geography,

            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIM_MANAGERS
            -- =====================================================
            COALESCE(mng.id_manager_online, 0) AS id_manager_online
            
        FROM v_logins_filtered l
        
        -- JOIN con gestor VIP
        LEFT JOIN v_login_vip_managers_top vm
          ON l.login_dyn_id = vm.login_dyn_id
         AND l.src_system_id = vm.src_system_id
        
        -- JOIN con dim_nodes
        LEFT JOIN v_cache_dim_nodes dn
          ON l.contact_node_id = dn.nodes_id
         AND l.src_system_id = dn.src_system_id
        
        -- -- JOIN con dim_vip_managers
        -- LEFT JOIN v_cache_dim_vip_managers dvm
        --   ON vm.vip_manager_pk = dvm.vip_manager_pk
        --  AND l.src_system_id = dvm.src_system_id

        -- JOIN con dim_managers_online
        LEFT JOIN v_cache_dim_vip_managers mng
          ON vm.vip_manager_pk = mng.src_manager_online_id

    """)
    
    spark.sql("CACHE TABLE v_logins_enriched")
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_logins_enriched").first().cnt
    log.info(f"Registros enriquecidos: {cnt_enriched}")
    
    # Obtener fecha máxima para checkpoint
    max_creation_date = spark.sql("SELECT MAX(login_creation_date_utc) AS mx FROM v_logins_enriched").first().mx
    log.info(f"Fecha máxima de creación: {max_creation_date}")
    
except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Aplicar reasignaciones históricas de sala

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("APLICANDO REASIGNACIONES HISTÓRICAS")
    log.info("=" * 80)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_logins_con_reasignaciones AS
        SELECT 
            -- =====================================================
            -- TODOS LOS CAMPOS ORIGINALES (sin reasignar)
            -- =====================================================
            l.login_id,
            l.login_dyn_id,
            l.login_creation_date_utc,
            l.contact_dyn_id,
            l.contact_node_id,
            l.src_system_id,
            l.source_code,
            l.provider_id,
            l.status_code,
            l.status_description,
            l.login_response_code,
            l.login_response_description,
            l.ip_address,
            l.logoff_date_utc,
            l.logoff_type_code,
            l.logoff_type_description,
            l.browser,
            l.user_agent,
            l.device_type_online,
            l.operating_system,
            l.num_login_successful,
            l.num_login_error,
            l.num_login_blocked_prohibited,
            l.num_login_blocked_inactive,
            l.period_start_date,
            l.period_end_date,
            l.login_creation_date_key,
            l.period_start_date_key,
            l.period_end_date_key,
            l.logoff_date_key,
            l.session_duration_minutes,
            l.id_node,
            l.nodes_id,
            l.id_terminal,
            l.id_customercard,
            l.id_customer,
            l.id_license,
            l.id_manager_online,
            
            -- =====================================================
            -- CAMPOS CON REASIGNACIONES HISTÓRICAS
            -- Lógica: Si hay reasignación histórica vigente en la fecha del login, usarla; 
            --         sino, usar valor original de dim_nodes
            -- =====================================================
            COALESCE(uosh.id_hall, l.id_hall) AS id_hall,
            COALESCE(uosh.id_partnership, l.id_partnership) AS id_partnership,
            -- COALESCE(uosh.id_thirdparties, l.id_thirdparties) AS id_thirdparties, -- FALTA CAMPO
            COALESCE(uosh.id_geography, l.id_geography) AS id_geography
            
        FROM v_logins_enriched l
        
        -- LEFT JOIN con tabla de reasignaciones históricas
        -- Similar a la lógica del gestor VIP: busca la sala/sociedad/etc. vigente en la fecha del login
        LEFT JOIN {TABLE_USUARIO_SALA_HISTORICO} uosh
          ON l.contact_dyn_id = uosh.contact_dyn_id
         AND CAST(l.login_creation_date_utc AS DATE) >= CAST(uosh.start_utc_date AS DATE)
         AND CAST(l.login_creation_date_utc AS DATE) < CAST(COALESCE(uosh.end_utc_date, '2100-01-01') AS DATE)
    """)
    
    cnt_reasignaciones = spark.sql("SELECT COUNT(*) AS cnt FROM v_logins_con_reasignaciones").first().cnt
    log.info(f"Registros con reasignaciones aplicadas: {cnt_reasignaciones}")
    
    # Contar cuántos tuvieron reasignación histórica
    cnt_con_historico = spark.sql(f"""
        SELECT COUNT(*) AS cnt 
        FROM v_logins_enriched l
        INNER JOIN {TABLE_USUARIO_SALA_HISTORICO} uosh
          ON l.contact_dyn_id = uosh.contact_dyn_id
         AND CAST(l.login_creation_date_utc AS DATE) >= CAST(uosh.start_utc_date AS DATE)
         AND CAST(l.login_creation_date_utc AS DATE) < CAST(COALESCE(uosh.end_utc_date, '2100-01-01') AS DATE)
    """).first().cnt
    log.info(f"Logins con reasignación histórica aplicada: {cnt_con_historico}")
    log.info(f"Logins sin reasignación (usan valores originales): {cnt_reasignaciones - cnt_con_historico}")
    
except Exception as e:
    log.error(f"ERROR aplicando reasignaciones históricas: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge en tabla destino

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM v_logins_con_reasignaciones

# COMMAND ----------

try:
    log.info(f"Preparando merge en {DST_FULL_TABLE_NAME}")
    
    df_source = spark.sql("SELECT * FROM v_logins_con_reasignaciones")
    df_source = df_source.repartition(200, *LST_KEY)
    
    # Añadir columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info("Columnas de auditoría añadidas")
    
    # Crear tabla destino si no existe
    functions_delta.create_table_uc_if_notExist_from_df(
        spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
    )
    log.info("Tabla destino creada/verificada")

except Exception as e:
    log.error(f"ERROR preparando merge: {e}")
    raise e

# COMMAND ----------

try:
    log.info("Ejecutando merge")
    
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
        spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
    )
    
    log.info(f"Merge completado: {cnt_enriched} registros procesados")
   
except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Actualización de checkpoint

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_enriched > 0:
        log.info("Actualizando checkpoint")
        
        max_date = spark.sql("SELECT MAX(login_creation_date_utc) AS mx FROM v_logins_con_reasignaciones").first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="LOGIN_ACTIVITY",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_date),
                column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date}")
    else:
        log.info(f"Checkpoint no actualizado (modo {MODE} o sin registros)")
        
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas y cachés")
    
    cache_tables = [
        "v_logins_raw",
        "v_logins_filtered",
        "v_login_vip_managers_top",
        "v_logins_enriched",
        "v_cache_dim_nodes",
        "v_cache_dim_vip_managers",
        "v_stringmap_statuscode",
        "v_stringmap_logofftype",
        "v_stringmap_loginresponse",
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except:
            pass
    
    temp_views = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country",
        "v_cache_dim_nodes",
        "v_cache_dim_vip_managers",
        "v_stringmap_statuscode",
        "v_stringmap_logofftype",
        "v_stringmap_loginresponse",
        "v_logins_raw",
        "v_logins_filtered",
        "v_login_vip_managers",
        "v_login_vip_managers_top",
        "v_logins_enriched",
        "v_logins_con_reasignaciones"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except:
            pass
    
    log.info("Limpieza completada")
    
except Exception as e:
    log.warning(f"Warning en limpieza: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"País: {COUNTRY}")
log.info(f"Esquema: {SCHEMA}")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados: {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()


# COMMAND ----------


