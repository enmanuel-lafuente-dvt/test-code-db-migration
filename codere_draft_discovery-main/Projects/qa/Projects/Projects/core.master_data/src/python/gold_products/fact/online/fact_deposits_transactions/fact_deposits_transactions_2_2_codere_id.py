# Databricks notebook source
# MAGIC %md
# MAGIC ### Depósitos CDRID (ADWH) - Proceso Incremental
# MAGIC
# MAGIC Migración del proceso SSIS a Databricks.
# MAGIC
# MAGIC **Cachés en memoria:**
# MAGIC - v_stringmaps_tx: mapeo códigos a textos
# MAGIC - v_sistema_root: mapeo sistemas Dynamics
# MAGIC - v_dim_nodos: dimensión de nodos (cache contactos del SSIS)
# MAGIC - v_cache_primer_deposito: primer depósito con bono por jugador
# MAGIC - v_nodos_online_produccion: filtro de nodos activos de producción
# MAGIC - v_cache_dispositivos: clasificación dispositivos (Mobile/Desktop/etc)
# MAGIC
# MAGIC **Tablas Delta requeridas:**
# MAGIC - cache_siebel: mapeo SiebelIDs desde BGT (creada en notebook separado)
# MAGIC - dim_nodes: dimensión de nodos con todos los IDs
# MAGIC - dim_estado_cobro_deposito, dim_medio_deposito, dim_proveedor_dinero, dim_dispositivo_online
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Setup y checkpoint
# MAGIC 2. Creación de cachés
# MAGIC 3. Query principal con joins a cachés y dimensiones
# MAGIC 4. Merge a fact_deposito_cdrid
# MAGIC 5. Optimize y actualización checkpoint
# MAGIC
# MAGIC **Destino:** gold_products.online.fact_deposits_cdrid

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

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS
dbutils.widgets.text("ACTION_CODE", "U")             # 'U' => ModifiedOn; otro => CreatedOn

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
ACTION_CODE = dbutils.widgets.get("ACTION_CODE")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE={MODE} | ACTION_CODE={ACTION_CODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes de negocio

# COMMAND ----------

# === TABLAS ORIGEN DYNAMICS CDRID (Unity Catalog) ===
TABLE_TRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"
TABLE_CONTACT = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_PARTNER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_SISTEMA = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"
TABLE_STRINGMAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase"
TABLE_ACCOUNT = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.accountbase"
TABLE_VIP_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_PLAYER_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"
TABLE_LOGIN_TRACE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_logintracebase"

# === TABLAS BGT (Nodos activos de producción) ===
TABLE_ROOT_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt" 
TABLE_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# === TABLAS CONFIG Y AUXILIARES ===
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"
TABLE_COMMISSIONS = f"{CATALOG_PREFIX}silver_staging.online.deposit_payment_method_fees_mapping"
TABLE_CACHE_SIEBEL = f"{CATALOG_PREFIX}silver_staging.etl.aux_fact_deposits_siebel" 

# === DIMENSIONES DWH (Lookups para IDs surrogate) ===
TABLE_DIM_NODOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_ESTADO = f"{CATALOG_PREFIX}gold_products.online.dim_transaction_status"
TABLE_DIM_MEDIO = f"{CATALOG_PREFIX}gold_products.online.dim_deposit_method" 
TABLE_DIM_PROVEEDOR = f"{CATALOG_PREFIX}gold_products.online.dim_payment_provider"
TABLE_DIM_DISPOSITIVO_ONLINE = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"

# Destino
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_deposits_codere_id"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge key
LST_KEY = ["id_deposit_dyn"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_CHECKPOINT = "load_checkpoint"

# Constantes
SOURCE_CODE = 0                      # Según procedure CDRID
DEPOSIT_TYPE = 754310001             # cdr_TransactionType
STRINGMAP_OBJECTTYPE = 10030         # ObjectTypeCode para CDRID

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y rango de fechas

# COMMAND ----------

try:
    log.info("CREATE TABLE CHECKPOINT IF NOT EXISTS")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    date_column = "ModifiedOn" if ACTION_CODE == "U" else "CreatedOn"

    if MODE == "Incremental":
        last_cp = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' AND table_name = '{DST_TABLE}'
        """).first().last_data_date

        START_DATE = str(last_cp) if last_cp else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        END_DATE = spark.sql(f"""
            SELECT MAX({date_column}) AS max_date
            FROM {TABLE_TRANSACTION}
            WHERE cdr_TransactionType = {DEPOSIT_TYPE}
              AND cdr_PaymentMethod IS NOT NULL
              AND {date_column} >= '{START_DATE}'
        """).first().max_date

        END_DATE = str(END_DATE) if END_DATE else datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    elif MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        START_DATE = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        END_DATE = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        if START_DATE > END_DATE:
            raise ValueError("START_DATE > END_DATE")

    else:  # Full
        START_DATE = '1900-01-01 00:00:00'
        END_DATE = '2099-12-31 23:59:59'

    log.info(f"Rango de proceso: {START_DATE} -> {END_DATE} usando {date_column}")
except Exception as ex:
    log.error(f"ERROR checkpoint/rango fechas: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Caches de catálogos pequeños

# COMMAND ----------

# Del SSIS: cachés de catálogos (StringMaps + Sistema Root)
# Para descripciones de códigos y mapeo de sistemas

try:
    log.info("Creando cachés de catálogos")
    
    # StringMaps - mapea códigos Dynamics a textos descriptivos
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_stringmaps_tx AS
        SELECT AttributeName, AttributeValue, Value
        FROM {TABLE_STRINGMAP}
        WHERE ObjectTypeCode = {STRINGMAP_OBJECTTYPE}
    """)
    spark.sql("CACHE TABLE v_stringmaps_tx")
    log.info("Cache stringmaps creada")

    # Sistema root - mapea IDs de sistema Dynamics a IDs internos
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sistema_root AS
        SELECT src_system_id, LOWER(TRIM(src_system_dyn_cdr_id)) AS dyn_id
        FROM {TABLE_SYSTEM_ROOT}
        WHERE src_system_dyn_cdr_id IS NOT NULL
    """)
    spark.sql("CACHE TABLE v_sistema_root")
    log.info("Cache sistema_root creada")

    log.info("Cachés de catálogos listos")
except Exception as e:
    log.error(f"ERROR creando caches de catálogos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache: Dimensión Nodos (Online Users)

# COMMAND ----------

# Del SSIS: Buscar Nodo Jugador (Cache Contactos)
# Dimensión de nodos con todos los IDs relacionados al contacto
# Join por ContactoNodoId + IdSistema

try:
    log.info("Creando caché de nodos")
    
    # Trae todos los IDs de dimensiones del nodo del jugador
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_dim_nodos AS
        SELECT 
            id_node,
            CAST(system_id AS INT) AS system_id,
            id_terminal,
            id_customercard,
            id_customer,
            id_license,
            id_hall,
            id_partnership,
            id_geography,
            id_thirdparties,
            nodes_id
        FROM {TABLE_DIM_NODOS}
        WHERE id_node <> 0 
          AND node_type = 'OnlineUsers'
    """)
    spark.sql("CACHE TABLE v_dim_nodos")
    
    cnt_nodos = spark.sql("SELECT COUNT(*) AS cnt FROM v_dim_nodos").first().cnt
    log.info(f"Cache nodos: {cnt_nodos} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de nodos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache: Fecha Primer Depósito con Bono (Trans Punto Venta)

# COMMAND ----------

# Del SSIS: Primer Deposito - Bono (Cache Fecha Primer Deposito)
# Identifica el primer depósito con bono (trans punto venta) por jugador
# Solo últimos 365 días, join por ContactoNodoId + SistemaId

try:
    log.info("Creando caché de primer depósito con bono")
    
    # Busca el primer depósito tipo 754310001 con método 754310005 confirmado
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_primer_deposito AS
        SELECT
            sstm.iav_name AS system_name,
            CAST(CASE 
                WHEN sstm.iav_name = 'Madrid' THEN 3
                WHEN sstm.iav_name = 'Valencia' THEN 1
                WHEN sstm.iav_name IN ('Victoria', 'PaisVasco') THEN 2
                ELSE 0 
            END AS TINYINT) AS id_system,
            c.cdr_playernodeid AS id_contact_node,
            CAST(DATE_FORMAT(MIN(COALESCE(d.cdr_dateconfirmed, d.CreatedOn)), 'yyyyMMdd') AS BIGINT) * 1000000 + 
            HOUR(MIN(COALESCE(d.cdr_dateconfirmed, d.CreatedOn))) * 10000 + 
            MINUTE(MIN(COALESCE(d.cdr_dateconfirmed, d.CreatedOn))) * 100 + 
            SECOND(MIN(COALESCE(d.cdr_dateconfirmed, d.CreatedOn))) AS first_deposit_date_key,
            1 AS is_bonus,
            MIN(COALESCE(d.cdr_dateconfirmed, d.CreatedOn)) AS creation_date_utc
        FROM {TABLE_TRANSACTION} d
        INNER JOIN {TABLE_CONTACT} c 
            ON c.ContactId = d.cdr_TranactionId
            AND d.cdr_TransactionType = 754310001 
            AND d.cdr_PaymentMethod = 754310005
            AND d.statuscode = 754310001
        INNER JOIN {TABLE_PARTNER} prtnr 
            ON c.cdr_partnerid = prtnr.iav_partnerId
        LEFT OUTER JOIN {TABLE_SISTEMA} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        WHERE COALESCE(d.cdr_dateconfirmed, d.CreatedOn) >= DATE_SUB(CURRENT_DATE(), 365)
        GROUP BY c.cdr_playernodeid, sstm.iav_name
    """)

    
    cnt_pbono = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_primer_deposito").first().cnt
    log.info(f"Cache primer depósito: {cnt_pbono} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de primer depósito: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache: Nodos Online Producción (Filtro de nodos activos)

# COMMAND ----------

# Del SSIS: Nodos Online Produccion (Lookup) + Conditional Split
# Filtra solo nodos activos de producción online, excluye test y desarrollo
# INNER JOIN a esta caché = filtro automático

try:
    log.info("Creando caché de nodos online producción")
    
    # Nodos activos de BGT filtrados por tipo 'online'
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW v_nodos_online_produccion AS
    SELECT      nra.src_system_id AS id_system,
                nra.src_system_name AS system_desc,
                nra.node_root_bgt_id AS id_node_root,
                nra.node_root_bgt_name AS node_root_desc,
                na.bgt_nodes_id AS id_node,
                CAST(REPLACE(na.bgt_node_name, '|', '') AS STRING) AS contact_name,
                nra.customer_cards_node_bgt_id AS id_customer_cards_node, 
                nra.customer_cards_node_bgt_name AS customer_cards_name, 
                nra.is_node_online AS node_online,
                na.bgt_node_types_cd AS type_code, 
                na.bgt_parent_nodes_id AS id_parent_node, 
                na.bgt_node_type_name AS node_type,
                na.src_system_id AS id_provider,
                nra.type_customer_card_name as card_type,
                na.bgt_creation_date as creation_date
FROM            {TABLE_ROOT_ACTIVES_NODES_BGT} AS nra 
LEFT JOIN       
                {TABLE_ACTIVES_NODES_BGT} AS na 
                ON nra.node_root_bgt_id = na.node_root_bgt_id AND na.is_test = false
WHERE LOWER(TRIM(na.bgt_node_type_name)) = 'online'
    """)
    spark.sql("CACHE TABLE v_nodos_online_produccion")
    
    cnt_nprod = spark.sql("SELECT COUNT(*) AS cnt FROM v_nodos_online_produccion").first().cnt
    log.info(f"Cache nodos producción: {cnt_nprod} registros (solo tipo 'Online')")
    
except Exception as e:
    log.error(f"ERROR creando cache de nodos online producción: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tabla Siebel IDs (precalculada)

# COMMAND ----------

# Del SSIS: Buscar Sala Siebel ID
# Mapeo de códigos Siebel desde BGT para identificar salas
# Join por CDRID_Code, devuelve SalaNodoId desde BGT
# Tabla creada en notebook separado (depositos_cache_siebel.py)

try:
    log.info("Verificando tabla Siebel IDs")
    cnt_siebel = spark.table(TABLE_CACHE_SIEBEL).count()
    log.info(f"Tabla Siebel: {cnt_siebel} registros")
except Exception as e:
    log.error(f"ERROR - Tabla Siebel no existe o no es accesible: {e}")
    log.error("Ejecuta 'depositos_cache_siebel.py' primero")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache: Dispositivos Online

# COMMAND ----------

# Del SSIS: DispositivoId + Control Dispositivo + Buscar DispositivoOnline
# Clasifica dispositivo según browser del login trace
# Devuelve: DispositivoOnline (Mobile/Desktop/Tablet/Smart-TV/Native) + Browser

try:
    log.info("Creando caché de dispositivos")
    
    # Equivale a 3 componentes SSIS: DispositivoId, Control Dispositivo, Buscar DispositivoOnline
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dispositivos AS
        SELECT 
            t.CreatedOn AS creation_date_utc,
            t.cdr_transactionId AS id_deposit_dyn,
            t.cdr_TranactionId AS contact_dyn_id,
            c.cdr_playernodeid AS contact_node_id,
            COALESCE(lt.cdr_browser, 'Unknown') AS browser,
            CAST(CASE 
                WHEN lt.cdr_browser IS NULL THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%mobile%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%phone%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%tactil%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%robot%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) IN ('pc','desktop') THEN 'Desktop'
                WHEN LOWER(lt.cdr_browser) = 'smart-tv' THEN 'Smart-TV'
                WHEN LOWER(lt.cdr_browser) LIKE '%tv%' THEN 'Smart-TV'
                WHEN LOWER(lt.cdr_browser) = 'tablet' THEN 'Tablet'
                WHEN LOWER(lt.cdr_browser) IN ('native','android','ios') THEN 'Native'
                ELSE 'Mobile' 
            END AS STRING) AS online_device,
            {SOURCE_CODE} AS source_code
        FROM {TABLE_TRANSACTION} t
        LEFT JOIN {TABLE_LOGIN_TRACE} lt
            ON t.cdr_logintraceid = lt.cdr_logintraceId 
            AND t.cdr_TransactionType = 754310001
        INNER JOIN {TABLE_CONTACT} c
            ON t.cdr_TranactionId = c.ContactId
        WHERE t.{date_column} BETWEEN '{START_DATE}' AND '{END_DATE}'
    """)
    spark.sql("CACHE TABLE v_cache_dispositivos")
    
    cnt_disp = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dispositivos").first().cnt
    log.info(f"Cache dispositivos: {cnt_disp} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache de dispositivos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Comisiones y gestor

# COMMAND ----------

# Del SSIS: vistas de comisiones y gestor VIP por transacción

try:
    # Del SSIS: vista de comisiones por medio de cobro
    log.info("Creando vista de comisiones")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_comisiones AS
        SELECT 
            CAST(method_value AS INT) AS method_value,
            CAST(cod_tipo AS INT) AS type_code,
            CAST(partner_id AS STRING) AS id_partner,
            CAST(start_date AS TIMESTAMP) AS start_date,
            CAST(end_date AS TIMESTAMP) AS end_date,
            CAST(fixed_fee AS DECIMAL(18,4)) AS fixed_fee,
            CAST(percentage_fee AS DECIMAL(18,4)) AS percentage_fee
        FROM {TABLE_COMMISSIONS}
    """)

    # Del SSIS: Buscar Gestor - última asignación vigente por transacción
    log.info("Creando vista de gestores")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_gestor_tx AS
        SELECT cdr_transactionId, id_manager
        FROM (
            SELECT 
                tb.cdr_transactionId,
                mgr.cdr_vipmanagerId AS id_manager,
                ROW_NUMBER() OVER (
                    PARTITION BY tb.cdr_transactionId
                    ORDER BY ply.cdr_stardate DESC
                ) rn
            FROM {TABLE_TRANSACTION} tb
            INNER JOIN {TABLE_PLAYER_MANAGER} ply
                ON tb.cdr_TranactionId = ply.cdr_playerid
            INNER JOIN {TABLE_VIP_MANAGER} mgr
                ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
            WHERE tb.cdr_TransactionType = {DEPOSIT_TYPE}
              AND tb.{date_column} BETWEEN '{START_DATE}' AND '{END_DATE}'
              AND tb.CreatedOn BETWEEN ply.cdr_stardate AND COALESCE(ply.cdr_FechaFin, current_timestamp())
        ) q
        WHERE rn = 1
    """)
    
    cnt_gestor = spark.sql("SELECT COUNT(*) AS cnt FROM v_gestor_tx").first().cnt
    log.info(f"Vista gestores: {cnt_gestor} asignaciones")
    log.info("Comisiones y gestor listos")
except Exception as e:
    log.error(f"ERROR creando vistas comisiones/gestor: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Query principal

# COMMAND ----------

# Del SSIS: query principal con todos los joins y transformaciones
# Une cachés, aplica lógica de negocio, control nulos, fechas INT, etc

try:
    log.info("Creando vista final de depósitos")
    
    # Regla licencia: si hay cambio usa nodo según fecha efectiva, sino usa nodo actual
    # Fecha efectiva: CreatedOn < 2015-07-01 → CreatedOn, sino → cdr_dateconfirmed o ModifiedOn
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_depositos_cdrid AS
        WITH origen AS (
            SELECT 
                tbo.cdr_transactionId,
                tbo.cdr_TransactionType,
                tbo.cdr_amount,
                tbo.cdr_PaymentMethod,
                tbo.cdr_transactionreference,
                CASE WHEN ccd.start_date <= tbo.CreatedOn AND ccd.end_date > tbo.CreatedOn THEN ccd.fixed_fee END AS original_fixed_fee,
                CASE WHEN ccd.start_date <= tbo.CreatedOn AND ccd.end_date > tbo.CreatedOn THEN ccd.percentage_fee END AS original_percentage_fee
            FROM {TABLE_TRANSACTION} tbo
            LEFT JOIN {TABLE_CONTACT} cb ON tbo.cdr_TranactionId = cb.ContactId
            INNER JOIN {TABLE_PARTNER} prtnrb ON cb.cdr_partnerid = prtnrb.iav_partnerId
            LEFT JOIN v_comisiones ccd 
                ON tbo.cdr_PaymentMethod = ccd.method_value
               AND ccd.type_code = tbo.cdr_TransactionType
               AND prtnrb.iav_partnerId = ccd.id_partner
        )
        SELECT 
            -- Clave principal
            tb.cdr_transactionId AS id_deposit_dyn,

            -- Fechas UTC
            tb.CreatedOn AS creation_date_utc,
            tb.ModifiedOn AS modification_date_utc,
            CASE 
                WHEN tb.CreatedOn < TIMESTAMP('2015-07-01') THEN tb.CreatedOn 
                ELSE COALESCE(tb.cdr_dateconfirmed, tb.ModifiedOn) 
            END AS confirmation_date_utc,

            -- Del SSIS: Convertir fechas a INT - claves para dim tiempo
            CAST(DATE_FORMAT(tb.CreatedOn, 'yyyyMMdd') AS INT) AS creation_date_key,
            CAST(DATE_FORMAT(tb.ModifiedOn, 'yyyyMMdd') AS INT) AS modification_date_key,
            CAST(DATE_FORMAT(
                CASE 
                    WHEN tb.CreatedOn < TIMESTAMP('2015-07-01') THEN tb.CreatedOn 
                    ELSE COALESCE(tb.cdr_dateconfirmed, tb.ModifiedOn) 
                END, 
                'yyyyMMdd'
            ) AS INT) AS confirmation_date_key,

            -- Del SSIS: fechas locales (placeholders, conversión timezone pendiente)
            CAST(NULL AS TIMESTAMP) AS creation_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS creation_date_local_natural,
            CAST(NULL AS TIMESTAMP) AS modification_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS modification_date_local_natural,
            CAST(NULL AS TIMESTAMP) AS confirmation_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS confirmation_date_local_natural,

            {SOURCE_CODE} AS source_code,

            -- Contacto y nodo con regla de cambio de licencia
            tb.cdr_TranactionId AS id_contact,
            CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE CASE 
                    WHEN (CASE WHEN tb.CreatedOn < TIMESTAMP('2015-07-01') THEN tb.CreatedOn ELSE COALESCE(tb.cdr_dateconfirmed, tb.ModifiedOn) END) >= c.cdr_licensechangedate 
                         THEN c.cdr_playernodeid 
                    ELSE c.cdr_oldplayernodeid 
                END 
            END AS id_contact_node,

            -- Del SSIS: Buscar Nodo Jugador - IDs de dimensiones del contacto
            -- Campos solo del jugador:
            COALESCE(nodos.id_node, 0) AS id_node_dwh,
            COALESCE(nodos.id_customer, 0) AS id_contact_dwh,
            COALESCE(nodos.id_terminal, 0) AS id_terminal,
            COALESCE(nodos.id_customercard, 0) AS id_card,
            
            -- Del SSIS: Buscar Sala - prioriza sala física sobre jugador
            -- Si es trans punto de venta usa IDs de la sala, sino usa del jugador
            COALESCE(salas.id_hall, nodos.id_hall, 0) AS id_hall_dwh,
            COALESCE(salas.id_thirdparties, nodos.id_thirdparties, 0) AS id_partner_dwh,
            COALESCE(salas.id_partnership, nodos.id_partnership, 0) AS id_partnership,
            COALESCE(salas.id_geography, nodos.id_geography, 0) AS id_geography,
            COALESCE(salas.id_license, nodos.id_license, 0) AS id_license,

            -- Sala desde Dynamics (Control Sala en SSIS)
            COALESCE(a.AccountId, '') AS id_hall,
            COALESCE(CAST(a.iav_nodo AS INT), 0) AS id_hall_node,
            COALESCE(sl_sr.src_system_id, 0) AS id_hall_system,

            -- Del SSIS: Buscar Sala Siebel ID - nodo de sala desde BGT
            COALESCE(siebel.code_node, 0) AS id_hall_node_siebel,

            -- Del SSIS: Buscar Gestor
            COALESCE(g.id_manager, 0) AS id_manager,

            -- Sistema
            sstm.iav_name AS system_name,
            sr.src_system_id AS id_system,

            -- Del SSIS: Buscar Medio Deposito + Buscar Estado
            COALESCE(tb.cdr_PaymentMethod, 0) AS deposit_method_value,
            COALESCE(smb_pmt.Value, 'Desconocido') AS deposit_method_desc,
            COALESCE(tb.cdr_Code, '') AS cdrid_code,
            COALESCE(tb.cdr_amount, 0) AS amount,
            COALESCE(tb.statuscode, 0) AS status_value,
            COALESCE(smb_sts.Value, 'Desconocido') AS status_desc,

            -- Del SSIS: Control Nulos - datos bancarios y comentarios
            COALESCE(CAST(tb.cdr_bankAccount AS STRING), '') AS bank_account,
            COALESCE(CAST(tb.cdr_bankAccountOwner AS STRING), '') AS account_owner,
            COALESCE(CAST(tb.cdr_details AS STRING), '') AS deposit_comment,
            COALESCE(CAST(tb.cdr_transactionreference AS STRING), '') AS transaction_ref,
            
            -- Del SSIS: Bono Sala + Es un Bono de Trans Punto de venta?
            -- Si es primer depósito con bono → 'BONO_SALA', sino lógica original
            CASE 
                WHEN pbono.is_bonus IS NOT NULL THEN 'BONO_SALA'
                WHEN tb.cdr_PaymentMethod IN (754310008, 754310014) THEN COALESCE(CAST(tb.cdr_details AS STRING), 'CODERE')
                ELSE NULL 
            END AS bonus_desc,
            
            CAST(pbono.is_bonus AS INT) AS is_first_deposit_bonus,
            COALESCE(pbono.first_deposit_date_key, 0) AS first_deposit_date_key,
            
            -- Del SSIS: Mayor que el Bono? - clasifica bonos por umbral
            CASE 
                WHEN pbono.is_bonus IS NOT NULL THEN
                    CASE 
                        WHEN tb.cdr_amount <= 30 THEN 'Menor_o_igual_Bono'
                        WHEN tb.cdr_amount > 30 THEN 'Mayor_que_Bono'
                        ELSE 'Sin_Clasificar'
                    END
                ELSE NULL
            END AS bonus_classification,

            -- Del SSIS: Buscar DispositivoOnline
            COALESCE(disp.online_device, 'Mobile') AS online_device,
            COALESCE(disp.browser, 'Unknown') AS browser,
            COALESCE(dim_disp_online.id_online_device, 0) AS id_online_device,

            -- Transacción origen (con control nulos)
            tb.cdr_originaltransactionid AS id_original_transaction_dyn,
            COALESCE(o.cdr_TransactionType, 0) AS original_transaction_type_code,
            COALESCE(o.cdr_PaymentMethod, 0) AS original_transaction_method,
            COALESCE(o.cdr_amount, 0.0) AS original_transaction_amount,
            COALESCE(CAST(o.cdr_transactionreference AS STRING), '') AS original_transaction_ref,
            COALESCE(o.original_fixed_fee, 0.0) AS original_fixed_fee,
            COALESCE(o.original_percentage_fee, 0.0) AS original_percentage_fee,

            -- Del SSIS: Buscar Proveedor
            COALESCE(tb.cdr_paymentProvider, 0) AS provider_value,
            COALESCE(smb_tppr.Value, 'Desconocido') AS provider_desc,

            -- -- Del SSIS: Lookups a dimensiones DWH para IDs surrogate
            COALESCE(dim_estado.id_transaction_status, 0) AS id_status,
            COALESCE(dim_medio.id_deposit_method, 0) AS id_deposit_method,
            CASE 
                WHEN dim_medio.cd_deposit_method IN (-1,754310013,754310004,754310005) THEN 'Vinculados a presencial'
                WHEN dim_medio.cd_deposit_method IN (754310008,754310014) THEN 'Bonos'
                WHEN dim_medio.cd_deposit_method IN (754310003,754310009,754310006,754310010,754310012,754310015,754310007,754310016,754310002) THEN 'Electrónicos'
                WHEN dim_medio.cd_deposit_method IN (754310011) THEN 'Premio apuesta ganadora'
                WHEN dim_medio.cd_deposit_method IN (0) THEN 'Desconocido'
            END AS deposit_type,

            COALESCE(dim_prov.id_payment_provider, 0) AS id_payment_provider,

            -- Comisiones aplicadas (con control nulos)
            COALESCE(CASE WHEN cm.start_date IS NOT NULL AND cm.end_date IS NOT NULL 
                 AND tb.CreatedOn BETWEEN cm.start_date AND cm.end_date 
                 THEN cm.fixed_fee END, 0.0) AS fixed_fee,
            COALESCE(CASE WHEN cm.start_date IS NOT NULL AND cm.end_date IS NOT NULL 
                 AND tb.CreatedOn BETWEEN cm.start_date AND cm.end_date 
                 THEN cm.percentage_fee END, 0.0) AS percentage_fee,

            -- Saldos (con control nulos)
            COALESCE(tb.cdr_previousbalanace, 0.0) AS initial_balance,
            COALESCE(tb.cdr_postbalance, 0.0) AS final_balance,

            -- Impuestos y neto (con control nulos)
            COALESCE(tb.cdr_withholding, 0.0) AS tax,
            COALESCE(tb.cdr_netamount, 0.0) AS net_amount,

            -- Incluir cdr_gamevertical
            tb.cdr_gamevertical AS game_vertical,
            smb_ver.Value as game_vertical_desc,

            -- Columna para checkpoint
            tb.{date_column} AS filter_date

        FROM {TABLE_TRANSACTION} tb
        
        -- Joins base de Dynamics
        LEFT JOIN {TABLE_CONTACT} c
            ON tb.cdr_TranactionId = c.ContactId
           AND c.cdr_IsTestAccount = 0
        INNER JOIN {TABLE_PARTNER} prtnr
            ON c.cdr_partnerid = prtnr.iav_partnerId
        INNER JOIN {TABLE_SISTEMA} sstm
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        INNER JOIN v_sistema_root sr
            ON LOWER(TRIM(sstm.iav_sistemaid)) = sr.dyn_id

        -- Sala desde Dynamics
        LEFT JOIN {TABLE_ACCOUNT} a
            ON tb.cdr_LocalId = a.AccountId
        LEFT JOIN {TABLE_PARTNER} sl_prtnr
            ON a.cdr_partnerid = sl_prtnr.iav_partnerId
        LEFT JOIN {TABLE_SISTEMA} sl_sstm
            ON sl_sstm.iav_sistemaid = sl_prtnr.iav_sistemaid
        LEFT JOIN v_sistema_root sl_sr
            ON LOWER(TRIM(sl_sstm.iav_sistemaid)) = sl_sr.dyn_id

        -- StringMaps para descripciones
        LEFT JOIN v_stringmaps_tx smb_pmt
            ON tb.cdr_PaymentMethod = smb_pmt.AttributeValue 
           AND smb_pmt.AttributeName = 'cdr_paymentmethod'
        LEFT JOIN v_stringmaps_tx smb_sts
            ON tb.statuscode = smb_sts.AttributeValue 
           AND smb_sts.AttributeName = 'statuscode'
        LEFT JOIN v_stringmaps_tx smb_tppr
            ON tb.cdr_paymentprovider = smb_tppr.AttributeValue 
           AND smb_tppr.AttributeName = 'cdr_paymentprovider'
        LEFT JOIN v_stringmaps_tx smb_ver
            ON tb.cdr_gamevertical = smb_ver.AttributeValue 
           AND smb_ver.AttributeName = 'cdr_gamevertical'
           

        -- Joins a cachés y dimensiones
        
        -- Del SSIS: Buscar Nodo Jugador - trae IDs de dimensiones del contacto
        LEFT JOIN v_dim_nodos nodos
            ON CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE CASE 
                    WHEN (CASE WHEN tb.CreatedOn < TIMESTAMP('2015-07-01') THEN tb.CreatedOn ELSE COALESCE(tb.cdr_dateconfirmed, tb.ModifiedOn) END) >= c.cdr_licensechangedate 
                         THEN c.cdr_playernodeid 
                    ELSE c.cdr_oldplayernodeid 
                END 
            END = nodos.nodes_id
            AND sr.src_system_id = nodos.system_id
        
        -- Del SSIS: Buscar Sala - segundo lookup a nodos para sala física
        -- Solo para trans punto de venta, prioriza valores de sala sobre jugador
        LEFT JOIN (
            SELECT *
            FROM {TABLE_DIM_NODOS}
            WHERE cod_node_type = 102  -- Solo salas
        ) salas
            ON CAST(a.iav_nodo AS INT) = salas.nodes_id
            AND sl_sr.src_system_id = salas.system_id
        
        -- Del SSIS: Nodos Online Produccion + Conditional Split
        -- INNER JOIN filtra solo producción, equivale al split "Si" del SSIS
        INNER JOIN v_nodos_online_produccion nprod
            ON CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE CASE 
                    WHEN (CASE WHEN tb.CreatedOn < TIMESTAMP('2015-07-01') THEN tb.CreatedOn ELSE COALESCE(tb.cdr_dateconfirmed, tb.ModifiedOn) END) >= c.cdr_licensechangedate 
                         THEN c.cdr_playernodeid 
                    ELSE c.cdr_oldplayernodeid 
                END 
            END = nprod.id_node
            AND sr.src_system_id = nprod.id_system
        
        -- Del SSIS: Primer Deposito - Bono
        LEFT JOIN v_cache_primer_deposito pbono
            ON CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE CASE 
                    WHEN (CASE WHEN tb.CreatedOn < TIMESTAMP('2015-07-01') THEN tb.CreatedOn ELSE COALESCE(tb.cdr_dateconfirmed, tb.ModifiedOn) END) >= c.cdr_licensechangedate 
                         THEN c.cdr_playernodeid 
                    ELSE c.cdr_oldplayernodeid 
                END 
            END = pbono.id_contact_node
            AND sr.src_system_id = pbono.id_system
        
        -- Del SSIS: Buscar Sala Siebel ID
        LEFT JOIN {TABLE_CACHE_SIEBEL} siebel
            ON tb.cdr_Code = siebel.id_siebel
            AND sr.src_system_id = siebel.id_system
        
        -- Del SSIS: DispositivoId + Control Dispositivo + Buscar DispositivoOnline
        LEFT JOIN v_cache_dispositivos disp
            ON tb.cdr_transactionId = disp.id_deposit_dyn
        
        -- Lookup a dim DispositivoOnline para ID surrogate
        LEFT JOIN {TABLE_DIM_DISPOSITIVO_ONLINE} dim_disp_online
            ON disp.online_device = dim_disp_online.online_device

        -- Comisiones
        LEFT JOIN v_comisiones cm
            ON tb.cdr_PaymentMethod = cm.method_value
           AND cm.type_code = tb.cdr_TransactionType
           AND prtnr.iav_partnerId = cm.id_partner

        -- Del SSIS: Buscar Gestor
        LEFT JOIN v_gestor_tx g
            ON g.cdr_transactionId = tb.cdr_transactionId

        -- Transacción origen
        LEFT JOIN origen o
            ON o.cdr_transactionId = tb.cdr_originaltransactionid

        -- Del SSIS: Lookups a dimensiones DWH para IDs surrogate
        LEFT JOIN {TABLE_DIM_ESTADO} dim_estado
            ON tb.statuscode = dim_estado.cod_transaction_status
        
        LEFT JOIN {TABLE_DIM_MEDIO} dim_medio
            ON tb.cdr_PaymentMethod = dim_medio.cd_deposit_method
        
        LEFT JOIN {TABLE_DIM_PROVEEDOR} dim_prov
            ON tb.cdr_paymentProvider = dim_prov.payment_provider

        WHERE tb.cdr_TransactionType = {DEPOSIT_TYPE}
          AND tb.cdr_PaymentMethod IS NOT NULL
          AND tb.{date_column} BETWEEN '{START_DATE}' AND '{END_DATE}'
    """)

    nrows = spark.sql("SELECT COUNT(*) cnt FROM tmp_depositos_cdrid").first().cnt
    log.info(f"Vista final: {nrows} registros")
except Exception as e:
    log.error(f"ERROR creando vista final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lectura y escritura

# COMMAND ----------

# Del SSIS: Row Count + lectura final

try:
    log.info("Leyendo vista final")
    df_source = spark.sql("SELECT * FROM tmp_depositos_cdrid")

    record_count = nrows
    
    # record_count = df_source.count()
    log.info(f"Registros a procesar: {record_count}")
    log.info(f"Rango: {START_DATE} -> {END_DATE}, columna: {date_column}")

    max_checkpoint_date = spark.sql("SELECT MAX(filter_date) AS mx FROM tmp_depositos_cdrid").first().mx
    if record_count > 0:
        df_source = df_source.repartition(200, *LST_KEY)

    # Añadir columnas de auditoría (fecha carga, usuario, etc.)
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info("Columnas de auditoría añadidas")

    # Crear tabla destino si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)

    # SSIS: Delta (ADO NET Destination)
    # Descripción: Escritura final a tabla de hechos con MERGE
    if record_count > 0:
        log.info(f"START - MERGE de {record_count} registros en {DST_FULL_TABLE_NAME}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
        )
        log.info(f"MERGE completado: {record_count} filas escritas/actualizadas")
    else:
        log.info("No hay datos para escribir")
except Exception as e:
    log.error(f"ERROR escribiendo datos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint + Limpieza

# COMMAND ----------


try:
    if MODE != 'ByDate' and max_checkpoint_date is not None:
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_CHECKPOINT,
            source_name=TABLE_TRANSACTION,
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_checkpoint_date),
            column_name_data_date=date_column,
            load_type=MODE,
            type_key="Single date column"
        )
        log.info(f"Checkpoint actualizado: {max_checkpoint_date}")
    else:
        log.info("Checkpoint no actualizado (ByDate o sin datos)")
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

try:
    log.info("START - Limpieza de cachés y vistas temporales")
    
    # Uncache todas las tablas cacheadas (solo las que creamos en memoria)
    cache_tables = [
        "v_stringmaps_tx",
        "v_sistema_root", 
        "v_dim_nodos",
        "v_cache_primer_deposito",
        "v_nodos_online_produccion",  
        "v_cache_dispositivos"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
            log.info(f"Uncached: {table}")
        except Exception as e:
            log.warning(f"Warning uncaching {table}: {e}")
    
    # Drop todas las vistas temporales
    temp_views = [
        "v_stringmaps_tx",
        "v_sistema_root",
        "v_dim_nodos",
        "v_cache_primer_deposito",
        "v_nodos_online_produccion",  
        "v_cache_dispositivos",
        "v_comisiones",
        "v_gestor_tx",
        "tmp_depositos_cdrid"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except Exception as e:
            log.warning(f"Warning dropping view {view}: {e}")
    
    log.info("Limpieza de vistas y cachés completada")
    log.info(f"Total cachés limpiadas: {len(cache_tables)}")
    log.info(f"Total vistas eliminadas: {len(temp_views)}")
except Exception as e:
    log.warning(f"Limpieza con warnings: {e}")

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


