# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Customer Balance Online - Simplified Flow
# MAGIC
# MAGIC **Objetivo:** Crear snapshots históricos del balance de usuarios online por país.
# MAGIC
# MAGIC **Flujo simplificado:**
# MAGIC - STEP 1: Leer snapshot anterior de la fact (día N-1)
# MAGIC - STEP 2: Leer y enriquecer datos de Wallet (transacciones del día N)
# MAGIC - STEP 3: Leer CDRID Snapshot (usuarios nuevos sin historial)
# MAGIC - STEP 4: Combinar fuentes (Wallet > anterior > CDRID)
# MAGIC - STEP 5: Escribir nuevo snapshot a la fact
# MAGIC
# MAGIC **Lógica funcional:**
# MAGIC - Cada ejecución crea una "foto" del saldo de todos los usuarios
# MAGIC - Usuarios con actividad Wallet → saldo de Wallet
# MAGIC - Usuarios sin actividad → saldo del snapshot anterior
# MAGIC - Usuarios nuevos → saldo de CDRID

# COMMAND ----------

# MAGIC %md
# MAGIC ### Imports

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from utils.logs import Log
from utils import functions_util, functions_delta
from datetime import datetime, timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters

# COMMAND ----------

COUNTRY = dbutils.widgets.get("COUNTRY")
transaction_date_hour_str = dbutils.widgets.get("transaction_date_hour")
transaction_date_hour = datetime.strptime(transaction_date_hour_str, "%Y-%m-%d %H:%M:%S")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Country Configuration (Unified)

# COMMAND ----------

# Configuración unificada por país - ÚNICA FUENTE DE VERDAD
COUNTRY_CONFIG = {
    'ESP': {
        'fact_suffix': 'esp',
        'crm_schema': 'codereid_cdrid_mscrm',
        'partner_names': ['Madrid', 'Nacional'],
        'has_license_change_logic': True,
        'regions': {
            'Nacional': {
                'suffix': 'ESP',
                'wallet_table_name': 'nacional',
                'partner_ids': [5184, 11397],
                'provider_filter': '= 2'
            }
        }
    },
    'COL': {
        'fact_suffix': 'col',
        'crm_schema': 'codereid_cdrid_mscrm',
        'partner_names': ['Colombia'],
        'has_license_change_logic': False,
        'regions': {
            'Colombia': {
                'suffix': 'COL',
                'wallet_table_name': 'colombia',
                'partner_ids': [335110],
                'provider_filter': '= 2'
            }
        }
    },
    'PAN': {
        'fact_suffix': 'pan',
        'crm_schema': 'codereid_cdrid_mscrm',
        'partner_names': ['Panama'],
        'has_license_change_logic': False,
        'regions': {
            'Panama': {
                'suffix': 'PAN',
                'wallet_table_name': 'panama',
                'partner_ids': [404055],
                'provider_filter': '= 2'
            }
        }
    },
    'ARG': {
        'fact_suffix': 'arg',
        'crm_schema': 'caba_mscrm',
        'partner_names': ['ArgentinaCABA', 'ArgentinaMendoza'],
        'has_license_change_logic': False,
        'regions': {
            'ArgentinaCABA': {
                'suffix': 'CABA',
                'wallet_table_name': 'caba',
                'partner_ids': [1721584],
                'provider_filter': 'IN (2, 5)'
            },
            'ArgentinaMendoza': {
                'suffix': 'ARME',
                'wallet_table_name': 'arme',
                'partner_ids': [3462595],
                'provider_filter': 'IN (2, 5)'
            }
        }
    }
}

# Validar país
if COUNTRY not in COUNTRY_CONFIG:
    raise ValueError(f"COUNTRY '{COUNTRY}' not supported. Valid values: {list(COUNTRY_CONFIG.keys())}")

# Extraer configuración del país
config = COUNTRY_CONFIG[COUNTRY]
FACT_SUFFIX = config['fact_suffix']
CRM_SCHEMA = config['crm_schema']
PARTNER_NAMES = config['partner_names']
HAS_LICENSE_CHANGE_LOGIC = config['has_license_change_logic']
REGIONS = list(config['regions'].keys())

# Helper para obtener configuración de región
def get_region_config(region_name):
    return config['regions'][region_name]

# Construir partner names para SQL
PARTNER_NAMES_SQL = "'" + "','".join(PARTNER_NAMES) + "'"

# Obtener todos los partner IDs del país (para queries globales)
ALL_PARTNER_IDS = []
for region_cfg in config['regions'].values():
    ALL_PARTNER_IDS.extend(region_cfg['partner_ids'])
ALL_PARTNER_IDS_STR = ','.join([str(p) for p in ALL_PARTNER_IDS])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Global Tables / Catalogs

# COMMAND ----------

# Calendario / Timezone
TABLE_NODES_ROOT_CALENDAR = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# ContactBase (CRM) - derivado de COUNTRY_CONFIG
TABLE_CONTACT = f"{CATALOG_PREFIX}silver_dynamics.{CRM_SCHEMA}.contactbase"
TABLE_PARTNER = f"{CATALOG_PREFIX}silver_dynamics.{CRM_SCHEMA}.iav_partnerbase"
TABLE_SISTEMA = f"{CATALOG_PREFIX}silver_dynamics.{CRM_SCHEMA}.iav_sistemabase"

# Dimensiones
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"

# Fact final (ÚNICA TABLA - fuente y destino)
FACT_CATALOG = f"{CATALOG_PREFIX}gold_products"
FACT_SCHEMA = "online"
FACT_TABLE = f"fact_customer_balance_online_wallet_{FACT_SUFFIX}"
FACT_FULL_TABLE = f"{FACT_CATALOG}.{FACT_SCHEMA}.{FACT_TABLE}"

# System ID (hardcoded as per SSIS)
SISTEMA_ID = 3

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | REGIONS={REGIONS} | transaction_date_hour={transaction_date_hour}")
log.info(f"FACT_TABLE={FACT_FULL_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Calculate dates and timezone

# COMMAND ----------

# Calcular fecha anterior (para leer snapshot previo)
# Por ahora usamos día anterior, pero podría ser configurable
fecha_anterior = transaction_date_hour - timedelta(days=1)
fecha_anterior_str = fecha_anterior.strftime("%Y-%m-%d %H:%M:%S")

# Calcular transaction_datetime_key
transaction_datetime_key = int(transaction_date_hour.strftime("%Y%m%d")) * 100 + transaction_date_hour.hour

# Obtener timezone para conversión UTC
tz_row = spark.sql(f"""
    SELECT time_zone
    FROM {TABLE_NODES_ROOT_CALENDAR}
    WHERE node_root_bgt_id IN ({ALL_PARTNER_IDS_STR})
      AND src_system_id = {SISTEMA_ID}
    QUALIFY ROW_NUMBER() OVER (ORDER BY time_zone) = 1
""").first()

if tz_row is None:
    raise ValueError("No time_zone found in nodes_root_countries_calendar")

tz_country = tz_row.time_zone
transaction_date_hour_utc = spark.sql(
    f"SELECT to_utc_timestamp(timestamp('{transaction_date_hour}'), '{tz_country}') AS ts"
).first().ts
transaction_date_hour_utc_str = transaction_date_hour_utc.strftime("%Y-%m-%d %H:%M:%S")

log.info(f"Timezone: {tz_country} | UTC: {transaction_date_hour_utc_str}")
log.info(f"Fecha anterior para snapshot: {fecha_anterior_str}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 1 - Leer Snapshot Anterior
# MAGIC Lee el snapshot del día/hora anterior de la propia fact table.
# MAGIC Si es día 0 (primera ejecución) o no hay datos, retorna DataFrame vacío.

# COMMAND ----------

# Definir schema esperado para el snapshot
snapshot_schema = StructType([
    StructField("system_id", IntegerType(), True),
    StructField("node_code", IntegerType(), True),
    StructField("node_id", IntegerType(), True),
    StructField("provider_id", IntegerType(), True),
    StructField("balance", DecimalType(18, 2), True),
    StructField("sequence_number_per_player", LongType(), True)
])

# Intentar leer snapshot anterior
df_snapshot_anterior = None

if spark.catalog.tableExists(FACT_FULL_TABLE):
    df_snapshot_anterior = spark.sql(f"""
        SELECT 
            system_id,
            node_code,
            node_id,
            provider_id,
            balance,
            sequence_number_per_player
        FROM {FACT_FULL_TABLE}
        WHERE transaction_date = '{fecha_anterior_str}'
    """)
    
    count_anterior = df_snapshot_anterior.count()
    if count_anterior > 0:
        log.info(f"STEP 1: Snapshot anterior encontrado con {count_anterior} registros")
    else:
        log.warning(f"STEP 1: No hay datos para fecha {fecha_anterior_str}. Buscando último snapshot disponible...")
        # Buscar el último snapshot disponible
        df_last_date = spark.sql(f"""
            SELECT MAX(transaction_date) as last_date
            FROM {FACT_FULL_TABLE}
            WHERE transaction_date < '{transaction_date_hour}'
        """).first()
        
        if df_last_date and df_last_date.last_date:
            last_date_str = df_last_date.last_date.strftime("%Y-%m-%d %H:%M:%S")
            df_snapshot_anterior = spark.sql(f"""
                SELECT 
                    system_id,
                    node_code,
                    node_id,
                    provider_id,
                    balance,
                    sequence_number_per_player
                FROM {FACT_FULL_TABLE}
                WHERE transaction_date = '{last_date_str}'
            """)
            log.info(f"STEP 1: Usando último snapshot disponible: {last_date_str} con {df_snapshot_anterior.count()} registros")
        else:
            df_snapshot_anterior = spark.createDataFrame([], snapshot_schema)
            log.warning("STEP 1: No hay snapshots anteriores. Primera ejecución (día 0).")
else:
    df_snapshot_anterior = spark.createDataFrame([], snapshot_schema)
    log.warning(f"STEP 1: Tabla {FACT_FULL_TABLE} no existe. Primera ejecución (día 0).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 2 - Leer y Enriquecer Wallet
# MAGIC Lee las transacciones de Wallet del día actual, las enriquece con ContactBase y dim_nodes.
# MAGIC Para países multi-región (Argentina), combina todas las regiones.

# COMMAND ----------

log.info(f"STEP 2: Procesando {len(REGIONS)} región(es): {REGIONS}")

df_wallet_total = None

for region_name in REGIONS:
    region_cfg = get_region_config(region_name)
    wallet_table_name = region_cfg['wallet_table_name']
    
    SRC_TABLE = f"wallet_balances_by_region_{wallet_table_name}"
    SRC_FULL_TABLE = f"{CATALOG_PREFIX}bronze_cosmos.wallet.{SRC_TABLE}"
    
    log.info(f"STEP 2: Leyendo Wallet de {SRC_FULL_TABLE} para región {region_name}")
    
    # Leer Wallet
    df_wallet_region = spark.table(SRC_FULL_TABLE)
    
    # Filtrar por región si aplica
    if "Region" in df_wallet_region.columns:
        df_wallet_region = df_wallet_region.where(lower(col("Region")) == lit(region_name.lower()))
    
    # Determinar provider_id
    if "IdProveedor" in df_wallet_region.columns:
        df_wallet_region = df_wallet_region.withColumn("provider_id", col("IdProveedor"))
    elif "id_proveedor" in df_wallet_region.columns:
        df_wallet_region = df_wallet_region.withColumn("provider_id", col("id_proveedor"))
    else:
        df_wallet_region = df_wallet_region.withColumn("provider_id", lit(2))
    
    # Registrar como vista temporal para el JOIN
    df_wallet_region.createOrReplaceTempView("v_wallet_raw")
    
    # Enriquecer con ContactBase y dim_nodes
    df_wallet_enriched = spark.sql(f"""
        SELECT DISTINCT
            CAST({SISTEMA_ID} AS INT) AS system_id,
            c.cdr_playernodeid AS node_code,
            COALESCE(n.id_node, 0) AS node_id,
            w.provider_id,
            CAST(w.PostBalance AS DECIMAL(18,2)) AS balance,
            w.SequenceNumberPerPlayer AS sequence_number_per_player
        FROM v_wallet_raw w
        INNER JOIN {TABLE_CONTACT} c
            ON UPPER(REGEXP_REPLACE(REPLACE(c.contactid, '-', ''), ' ', '')) = UPPER(REGEXP_REPLACE(REPLACE(w.UserId, '-', ''), ' ', ''))
        INNER JOIN {TABLE_DIM_NODES} n
            ON n.nodes_id = c.cdr_playernodeid
            AND n.id_node <> 0
            AND n.cod_node_type = 10111
            AND n.node_type = 'OnlineUsers'
        WHERE c.cdr_istestaccount = false
          AND c.statuscode IS NOT NULL
          AND c.statuscode <> 754310001
          AND c.cdr_playernodeid IS NOT NULL
          AND c.cdr_playernodeid <> 0
          AND c.cdr_login IS NOT NULL
          AND c.cdr_login <> ''
          AND c.lastname NOT LIKE '%X_TEST%'
    """)
    
    # Acumular regiones
    if df_wallet_total is None:
        df_wallet_total = df_wallet_enriched
    else:
        df_wallet_total = df_wallet_total.unionByName(df_wallet_enriched)
    
    # # Limpiar vista temporal
    # spark.catalog.dropTempView("v_wallet_raw")

wallet_count = df_wallet_total.count() if df_wallet_total else 0
log.info(f"STEP 2: Total registros Wallet enriquecidos: {wallet_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 3 - Leer CDRID Snapshot (usuarios con saldo en CRM)
# MAGIC Obtiene todos los usuarios con saldo del CRM.
# MAGIC Se usa para capturar usuarios nuevos que no tienen historial ni transacciones Wallet.

# COMMAND ----------

log.info("STEP 3: Leyendo CDRID Snapshot (usuarios con saldo en CRM)")

# Query base para usuarios activos con saldo
base_cdrid_query = f"""
    SELECT DISTINCT
        CASE 
            WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3 
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0 
        END AS system_id,
        C.cdr_playernodeid AS node_code,
        0 AS node_id,
        0 AS provider_id,
        CAST(C.cdr_balance AS DECIMAL(18,2)) AS balance,
        CAST(NULL AS LONG) AS sequence_number_per_player
    FROM {TABLE_CONTACT} AS C
    JOIN {TABLE_PARTNER} AS prt 
        ON C.cdr_partnerid = prt.iav_partnerid 
    JOIN {TABLE_SISTEMA} AS sstm 
        ON sstm.iav_sistemaid = prt.iav_sistemaid
    WHERE prt.iav_name IN ({PARTNER_NAMES_SQL})
      AND C.cdr_playernodeid IS NOT NULL    
      AND C.cdr_playernodeid <> 0
      AND C.statuscode IS NOT NULL
      AND C.statuscode <> 754310001
      AND C.cdr_istestaccount = false
      AND C.lastname NOT LIKE '%X_TEST%'
      AND C.cdr_login IS NOT NULL
      AND C.cdr_login <> ''
      AND C.cdr_balance > 0
"""

# Para España, incluir lógica de cambio de licencia
if HAS_LICENSE_CHANGE_LOGIC:
    cdrid_query = f"""
        {base_cdrid_query}
        AND C.createdon <= '{transaction_date_hour_utc_str}'
        AND C.cdr_licensechangedate IS NULL
        
        UNION
        
        SELECT DISTINCT
            CASE 
                WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3 
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0 
            END AS system_id,
            C.cdr_playernodeid AS node_code,
            0 AS node_id,
            0 AS provider_id,
            CAST(C.cdr_balance AS DECIMAL(18,2)) AS balance,
            CAST(NULL AS LONG) AS sequence_number_per_player
        FROM {TABLE_CONTACT} AS C
        JOIN {TABLE_PARTNER} AS prt ON C.cdr_partnerid = prt.iav_partnerid 
        JOIN {TABLE_SISTEMA} AS sstm ON sstm.iav_sistemaid = prt.iav_sistemaid
        WHERE prt.iav_name IN ({PARTNER_NAMES_SQL})
          AND C.cdr_playernodeid IS NOT NULL AND C.cdr_playernodeid <> 0
          AND C.statuscode IS NOT NULL
          AND C.statuscode <> 754310001
          AND C.cdr_istestaccount = false
          AND C.lastname NOT LIKE '%X_TEST%'
          AND C.cdr_login IS NOT NULL
          AND C.cdr_login <> ''
          AND C.cdr_balance > 0
          AND C.cdr_licensechangedate <= '{transaction_date_hour_utc_str}'
          AND C.cdr_licensechangedate IS NOT NULL
    """
else:
    cdrid_query = f"""
        {base_cdrid_query}
        AND C.createdon <= '{transaction_date_hour_utc_str}'
    """

df_cdrid = spark.sql(cdrid_query)
cdrid_count = df_cdrid.count()
log.info(f"STEP 3: Total usuarios CDRID con saldo: {cdrid_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 4 - Combinar Fuentes (crear nuevo snapshot)
# MAGIC Prioridad: Wallet > Snapshot anterior > CDRID
# MAGIC - Si el usuario tiene Wallet → usar balance de Wallet
# MAGIC - Si no tiene Wallet pero está en snapshot anterior → mantener balance anterior
# MAGIC - Si es nuevo (solo en CDRID) → usar balance de CDRID

# COMMAND ----------

log.info("STEP 4: Combinando fuentes de datos...")

# Registrar DataFrames como vistas temporales
df_wallet_total.createOrReplaceTempView("v_wallet")
df_snapshot_anterior.createOrReplaceTempView("v_anterior")
df_cdrid.createOrReplaceTempView("v_cdrid")

# Combinar con prioridad: Wallet > Anterior > CDRID
df_nuevo_snapshot = spark.sql(f"""
    SELECT 
        COALESCE(w.system_id, a.system_id, c.system_id) AS system_id,
        COALESCE(w.node_code, a.node_code, c.node_code) AS node_code,
        CAST('{transaction_date_hour}' AS TIMESTAMP) AS transaction_date,
        {transaction_datetime_key} AS transaction_datetime_key,
        COALESCE(w.node_id, a.node_id, c.node_id) AS node_id,
        COALESCE(w.provider_id, a.provider_id, c.provider_id) AS provider_id,
        COALESCE(w.balance, a.balance, c.balance) AS balance,
        COALESCE(w.sequence_number_per_player, a.sequence_number_per_player, c.sequence_number_per_player) AS sequence_number_per_player,
        CAST('{transaction_date_hour_utc_str}' AS TIMESTAMP) AS transaction_date_utc
    FROM v_cdrid c
    FULL OUTER JOIN v_anterior a ON c.node_code = a.node_code
    FULL OUTER JOIN v_wallet w ON COALESCE(a.node_code, c.node_code) = w.node_code
    WHERE COALESCE(w.balance, a.balance, c.balance) IS NOT NULL
""")

# Agregar columnas de auditoría
df_nuevo_snapshot = functions_delta.add_audit_columns(spark, df_nuevo_snapshot)

snapshot_count = df_nuevo_snapshot.count()
log.info(f"STEP 4: Nuevo snapshot creado con {snapshot_count} registros")


# COMMAND ----------

# MAGIC %md
# MAGIC ## STEP 5 - Escribir a la Fact
# MAGIC DELETE + INSERT del nuevo snapshot en la tabla fact.

# COMMAND ----------

log.info(f"STEP 5: Escribiendo nuevo snapshot a {FACT_FULL_TABLE}")

# Crear tabla si no existe
functions_delta.create_table_uc_if_notExist_from_df(spark, FACT_CATALOG, FACT_SCHEMA, FACT_TABLE, df_nuevo_snapshot)

# DELETE de registros existentes para esta fecha (por si es re-ejecución)
spark.sql(f"DELETE FROM {FACT_FULL_TABLE} WHERE transaction_date = '{transaction_date_hour}'")
log.info(f"STEP 5: DELETE completado para transaction_date = {transaction_date_hour}")

# INSERT del nuevo snapshot
functions_delta.insert_data_uc_schema_evolution_append(spark, FACT_FULL_TABLE, df_nuevo_snapshot)
log.info(f"STEP 5: INSERT completado con {snapshot_count} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up

# COMMAND ----------

# Limpiar vista temporal
spark.catalog.dropTempView("v_wallet_raw")
spark.catalog.dropTempView("v_wallet")
spark.catalog.dropTempView("v_anterior")
spark.catalog.dropTempView("v_cdrid")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen y cierre

# COMMAND ----------

log.info("="*60)
log.info("RESUMEN DE EJECUCIÓN")
log.info("="*60)
log.info(f"País: {COUNTRY}")
log.info(f"Regiones procesadas: {REGIONS}")
log.info(f"Fecha snapshot: {transaction_date_hour}")
log.info(f"Registros snapshot anterior: {df_snapshot_anterior.count() if df_snapshot_anterior else 0}")
log.info(f"Registros Wallet: {wallet_count}")
log.info(f"Registros CDRID: {cdrid_count}")
log.info(f"Registros nuevo snapshot: {snapshot_count}")
log.info(f"Tabla destino: {FACT_FULL_TABLE}")
log.info("="*60)
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
