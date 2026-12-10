# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Session Casino Online - Proceso Incremental
# MAGIC
# MAGIC Gestión incremental de la actividad de sesiones de juego (Slots/Casino) desde CodereId (CRM Dynamics).
# MAGIC
# MAGIC **Fuente:**
# MAGIC - CodereId Global (codereid_cdrid_mscrm)
# MAGIC - CABA Argentina (codereid_caba_mscrm)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar sesiones del período (Bloque CodereID + Bloque CABA) en celdas separadas
# MAGIC 2. Filtrar automáticamente por nodos activos del país (Union Strategy)
# MAGIC 3. Aplicar lógica de negocio específica (Cambio de licencia en CodereID)
# MAGIC 4. Enriquecer con dimensiones
# MAGIC 5. Merge en tabla destino
# MAGIC
# MAGIC **Destino:** gold_products.{online|sportbook}.fact_session_casino_online_{country}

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

# === IDs DE SISTEMA ===
SOURCE_CODE_CDRID = 2
SOURCE_CODE_CABA = 5

# === TABLAS ORIGEN - CODERE ID (GLOBAL) ===
TABLE_GAMESESSION_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gamesessionbase"
TABLE_CONTACT_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_PARTNER_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_SISTEMA_BASE_CDRID = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"

# === TABLAS ORIGEN - CABA (ARGENTINA) ===
# TODO: Verificar nombre exacto del schema de CABA
TABLE_GAMESESSION_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_gamesessionbase"
TABLE_CONTACT_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"
TABLE_PARTNER_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_partnerbase"
TABLE_SISTEMA_BASE_CABA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_sistemabase"

# === TABLAS COMUNES ===
TABLE_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# === TABLAS DE LOOKUP PAÍS ===
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"
TABLE_ROOT_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# === TABLAS DE ENRIQUECIMIENTO ===
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"

# === DESTINO ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = SCHEMA
DST_TABLE = f"casino_game_sessions_{COUNTRY.lower()}"  
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge
LST_KEY = ["game_session_dyn_id", "src_system_id"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "session_start_date_utc"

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
# MAGIC ### Checkpoints

# COMMAND ----------

try:
    log.info("Creando tabla checkpoint si no existe")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    if MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10: ini += " 00:00:00"
        if fin and len(fin) == 10: fin += " 23:59:59"
        if not ini or not fin: raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE = ini
        END_DATE = fin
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
    log.info("Creando Lookups de País y Esquema")
    FILTER_IS_NODE_ONLINE = 1 if SCHEMA == "online" else 0
    
    # 1. Lookup maestro: qué país tiene cada node_root
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_root_to_country_master AS
        SELECT DISTINCT src_system_id, node_root_bgt_id, cod_country, country
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    spark.sql("CACHE TABLE v_root_to_country_master")
    
    # Check rápido
    cnt_master = spark.sql("SELECT COUNT(*) AS cnt FROM v_root_to_country_master").first().cnt
    if cnt_master == 0: log.warning(f"No hay raíces para {COUNTRY}")

    # 2. Lookups de nodos activos
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_root_active_nodes AS
        SELECT r.src_system_id, r.node_root_bgt_id, m.cod_country, m.country, r.is_node_online
        FROM {TABLE_ROOT_ACTIVE_NODES} r
        INNER JOIN v_root_to_country_master m 
          ON CAST(r.src_system_id AS INT) = CAST(m.src_system_id AS INT)
          AND CAST(r.node_root_bgt_id AS STRING) = CAST(m.node_root_bgt_id AS STRING)
        WHERE r.is_node_online = {FILTER_IS_NODE_ONLINE}
    """)
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    # 3. Lookup final: node_id → país
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT bgt_nodes_id, src_system_id, node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES}
        WHERE is_test = false
    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes") 
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT an.bgt_nodes_id, an.src_system_id, rn.country, rn.cod_country
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """) 

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Sesiones: Bloque CodereID (Global)

# COMMAND ----------

try:
    log.info("Cargando Sesiones CodereID (Global)")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sessions_codereid AS
        SELECT 
            -- =====================================================
            -- IDs y referencias
            -- =====================================================
           --  gs.cdr_gamesessionIdPK AS game_session_id, ¿QUE HACMOS CON ESTO?
            gs.cdr_gamesessionId AS game_session_dyn_id,
            gs.cdr_sessionid AS provider_session_id,
            gs.cdr_sesionid AS login_dyn_id,
            
            -- =====================================================
            -- Lógica de cambio de licencia (CodereID - Compleja)
            -- =====================================================
            CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE 
                    CASE 
                        WHEN gs.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid
                        ELSE c.cdr_oldplayernodeid
                    END
            END AS contact_node_id,
            
            gs.cdr_contactid AS contact_dyn_id,
            gs.cdr_GameId AS game_dyn_id,
            
            -- =====================================================
            -- Sistema y proveedor
            -- =====================================================
            CAST(sr.src_system_id AS INT) AS src_system_id,
            {SOURCE_CODE_CDRID} AS source_code,
            {SOURCE_CODE_CDRID} AS provider_id,
            
            -- =====================================================
            -- Métricas y Tiempos
            -- =====================================================
            gs.CreatedOn AS session_start_date_utc,
            gs.cdr_closesessiondate AS session_end_date_utc,
            gs.cdr_sessiontimelimit AS duration_max_limit,
            
            -- Duración en minutos
            ROUND((UNIX_TIMESTAMP(gs.cdr_closesessiondate) - UNIX_TIMESTAMP(gs.CreatedOn)) / 60.0, 2) AS session_duration_minutes,
            
            gs.cdr_advicefrequency AS advice_frequency,
            gs.cdr_betsinday AS bets_in_day_limit,
            gs.cdr_initialbalance AS balance_initial,
            gs.cdr_CurrentBalance AS balance_current,
            gs.cdr_bets AS amount_bet,
            gs.cdr_wins AS amount_win,
            
            -- =====================================================
            -- Período Procesado
            -- =====================================================
            CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
            CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date

        FROM {TABLE_GAMESESSION_CDRID} gs
        
        -- JOIN con Contact
        INNER JOIN {TABLE_CONTACT_CDRID} c 
          ON gs.cdr_contactid = c.ContactId
          
        -- JOIN con Partner
        INNER JOIN {TABLE_PARTNER_CDRID} prtnr 
          ON prtnr.iav_partnerId = c.cdr_partnerid
          
        -- JOIN con Sistema
        INNER JOIN {TABLE_SISTEMA_BASE_CDRID} sstm 
          ON sstm.iav_sistemaid = prtnr.iav_sistemaid
          
        -- JOIN con Root
        INNER JOIN {TABLE_ROOT} sr 
          ON sr.src_system_dyn_cdr_id = sstm.iav_sistemaid 
          AND sr.src_system_dyn_cdr_id IS NOT NULL

        -- FILTER: PUSH DOWN de Pais/Nodo
        INNER JOIN v_lookup_node_to_country lkp
          ON CAST(
              CASE 
                  WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                  ELSE 
                      CASE 
                          WHEN gs.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid
                          ELSE c.cdr_oldplayernodeid
                      END
              END 
          AS INT) = CAST(lkp.bgt_nodes_id AS INT)
          AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)

        WHERE gs.CreatedOn >= '{START_DATE}' 
          AND gs.CreatedOn < '{END_DATE}'
    """)
    
except Exception as e:
    log.error(f"ERROR cargando CodereID: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Sesiones: Bloque CABA (Argentina)

# COMMAND ----------

try:
    log.info("Cargando Sesiones CABA (Argentina)")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sessions_caba AS
        SELECT 
            -- =====================================================
            -- IDs y referencias
            -- =====================================================
            -- gs.cdr_gamesessionIdPK AS game_session_id,
            gs.cdr_gamesessionId AS game_session_dyn_id,
            gs.cdr_sessionid AS provider_session_id,
            gs.cdr_sesionid AS login_dyn_id,
            
            -- =====================================================
            -- Lógica de cambio de licencia (CABA - Simple)
            -- =====================================================
            c.cdr_playernodeid AS contact_node_id,
            
            gs.cdr_contactid AS contact_dyn_id,
            gs.cdr_GameId AS game_dyn_id,
            
            -- =====================================================
            -- Sistema y proveedor
            -- =====================================================
            CAST(sr.src_system_id AS INT) AS src_system_id,
            {SOURCE_CODE_CABA} AS source_code,
            {SOURCE_CODE_CABA} AS provider_id,
            
            -- =====================================================
            -- Métricas y Tiempos
            -- =====================================================
            gs.CreatedOn AS session_start_date_utc,
            gs.cdr_closesessiondate AS session_end_date_utc,
            gs.cdr_sessiontimelimit AS duration_max_limit,
            
            -- Duración en minutos
            ROUND((UNIX_TIMESTAMP(gs.cdr_closesessiondate) - UNIX_TIMESTAMP(gs.CreatedOn)) / 60.0, 2) AS session_duration_minutes,
            
            gs.cdr_advicefrequency AS advice_frequency,
            gs.cdr_betsinday AS bets_in_day_limit,
            gs.cdr_initialbalance AS balance_initial,
            gs.cdr_CurrentBalance AS balance_current,
            gs.cdr_bets AS amount_bet,
            gs.cdr_wins AS amount_win,
            
            -- =====================================================
            -- Período Procesado
            -- =====================================================
            CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
            CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date

        FROM {TABLE_GAMESESSION_CABA} gs
        
        -- JOIN con Contact
        INNER JOIN {TABLE_CONTACT_CABA} c 
          ON gs.cdr_contactid = c.ContactId
          
        -- JOIN con Partner
        INNER JOIN {TABLE_PARTNER_CABA} prtnr 
          ON prtnr.iav_partnerId = c.cdr_partnerid
          
        -- JOIN con Sistema
        INNER JOIN {TABLE_SISTEMA_BASE_CABA} sstm 
          ON sstm.iav_sistemaid = prtnr.iav_sistemaid
          
        -- JOIN con Root
        INNER JOIN {TABLE_ROOT} sr 
          ON sr.src_system_dyn_cdr_id = sstm.iav_sistemaid 
          AND sr.src_system_dyn_cdr_id IS NOT NULL

        -- FILTER: PUSH DOWN de Pais/Nodo
        INNER JOIN v_lookup_node_to_country lkp
          ON CAST(c.cdr_playernodeid AS INT) = CAST(lkp.bgt_nodes_id AS INT)
          AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)

        WHERE gs.CreatedOn >= '{START_DATE}' 
          AND gs.CreatedOn < '{END_DATE}'
    """)
    
except Exception as e:
    log.error(f"ERROR cargando CABA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Unión y Filtrado por Nodo

# COMMAND ----------

try:
    log.info(f"Unificando orígenes (Union All)")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sessions_filtered AS
        SELECT * FROM v_sessions_codereid
        UNION ALL
        SELECT * FROM v_sessions_caba
    """)
    
    cnt_sessions_filtered = spark.sql("SELECT COUNT(*) AS cnt FROM v_sessions_filtered").first().cnt
    log.info(f"Sesiones cargadas para {COUNTRY}: {cnt_sessions_filtered}")
    
    if cnt_sessions_filtered == 0:
        log.warning(f"No se encontraron sesiones para {COUNTRY}")
        
except Exception as e:
    log.error(f"ERROR en Union/Filter: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Dim Nodes

# COMMAND ----------

try:
    log.info("Cacheando dimensión Dim Nodes")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_nodes AS
        SELECT * FROM {TABLE_DIM_NODES}
    """)
    
    log.info("Cache de Dim Nodes creado correctamente")
    
except Exception as e:
    log.error(f"ERROR al cachear Dim Nodes: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento

# COMMAND ----------

try:
    log.info("Enriqueciendo sesiones con claves temporales y Dim Nodes")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sessions_enriched AS
        SELECT 
            s.*,
            -- Claves temporales
            CAST(DATE_FORMAT(s.session_start_date_utc, 'yyyyMMdd') AS INT) AS session_date_key,
            CAST(DATE_FORMAT(s.session_start_date_utc, 'yyyyMMddHH') AS BIGINT) AS session_hour_key,
            
            -- Dimensión Nodes
            COALESCE(dn.id_node, 0) AS id_node,
            COALESCE(dn.nodes_id, 0) AS nodes_id,
            COALESCE(dn.id_terminal, 0) AS id_terminal,
            COALESCE(dn.id_customercard, 0) AS id_customercard,
            COALESCE(dn.id_customer, 0) AS id_customer,
            COALESCE(dn.id_license, 0) AS id_license,
            COALESCE(dn.id_hall, 0) AS id_hall,
            COALESCE(dn.id_partnership, 0) AS id_partnership,
            COALESCE(dn.id_thirdparties, 0) AS id_thirdparties,
            COALESCE(dn.id_geography, 0) AS id_geography
            
        FROM v_sessions_filtered s
        LEFT JOIN v_cache_dim_nodes dn
          ON s.contact_node_id = dn.nodes_id
         AND s.src_system_id = dn.system_id
    """)
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_sessions_enriched").first().cnt
    log.info(f"Registros enriquecidos: {cnt_enriched:,}")
    
except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add audit columns

# COMMAND ----------

try:
    log.info("Preparando DataFrame con particionamiento y columnas de auditoría")
    
    df_source = spark.sql("SELECT * FROM v_sessions_enriched")
    df_source = df_source.repartition(200, *LST_KEY)
    df_source = functions_delta.add_audit_columns(spark, df_source)
    
    log.info(f"DataFrame preparado con {df_source.count():,} registros")
    
except Exception as e:
    log.error(f"ERROR al preparar DataFrame: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Creación de tabla y merge

# COMMAND ----------

try:
    log.info(f"Ejecutando MERGE en {DST_FULL_TABLE_NAME}")
    
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(
        spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
    )
    
    # Merge con schema evolution
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
        spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
    )
    
    log.info("✓ Merge completado exitosamente")
    
except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento y Merge

# COMMAND ----------

try:
    log.info("Enriqueciendo con Dim Nodes")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_nodes AS
        SELECT * FROM {TABLE_DIM_NODES}
    """)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sessions_enriched AS
        SELECT 
            s.*,
            -- Keys
            CAST(DATE_FORMAT(s.session_start_date_utc, 'yyyyMMdd') AS INT) AS session_date_key,
            CAST(DATE_FORMAT(s.session_start_date_utc, 'yyyyMMddHH') AS BIGINT) AS session_hour_key,
            
            -- Dim Nodes
            COALESCE(dn.id_node, 0) AS id_node,
            COALESCE(dn.nodes_id, 0) AS nodes_id,
            COALESCE(dn.id_terminal, 0) AS id_terminal,
            COALESCE(dn.id_customercard, 0) AS id_customercard,
            COALESCE(dn.id_customer, 0) AS id_customer,
            COALESCE(dn.id_license, 0) AS id_license,
            COALESCE(dn.id_hall, 0) AS id_hall,
            COALESCE(dn.id_partnership, 0) AS id_partnership,
            COALESCE(dn.id_thirdparties, 0) AS id_thirdparties,
            COALESCE(dn.id_geography, 0) AS id_geography
            
        FROM v_sessions_filtered s
        LEFT JOIN v_cache_dim_nodes dn
          ON s.contact_node_id = dn.nodes_id
         AND s.src_system_id = dn.system_id
    """)
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_sessions_enriched").first().cnt
    log.info(f"Registros listos para merge: {cnt_enriched}")
    
    # Merge
    log.info(f"Ejecutando MERGE en {DST_FULL_TABLE_NAME}")
    
    df_source = spark.sql("SELECT * FROM v_sessions_enriched")
    df_source = df_source.repartition(200, *LST_KEY)
    df_source = functions_delta.add_audit_columns(spark, df_source)
    
    functions_delta.create_table_uc_if_notExist_from_df(
        spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
    )
    
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
        spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
    )
    
    log.info("Merge completado")

except Exception as e:
    log.error(f"ERROR en enriched/merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y Cierre

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_enriched > 0:
        max_date = spark.sql("SELECT MAX(session_start_date_utc) AS mx FROM v_sessions_enriched").first().mx
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT, source_name="SESSION_CASINO_ONLINE",
                schema_name=DST_SCHEMA, table_name=DST_TABLE, last_id='',
                last_data_date=str(max_date), column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE, type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date}")
            
except Exception as e:
    log.error(f"ERROR checkpoint: {e}")

log.info("Limpieza final y cierre")
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
