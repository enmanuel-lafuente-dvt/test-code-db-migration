# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Customer Balance Online Playtech - Proceso Incremental
# MAGIC
# MAGIC Gestión incremental de balances de usuarios online desde Playtech (Casino).
# MAGIC
# MAGIC **Fuente:**
# MAGIC - silver_casino.stg.casinoreportesbalancesv2
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Determinar rango de fechas según MODE
# MAGIC 2. Cargar balances del período filtrados por país (Region)
# MAGIC 3. Enriquecer con dim_customer y dim_nodes
# MAGIC 4. Identificar registros con error (usuarios sin match)
# MAGIC 5. Merge en tabla destino
# MAGIC 6. Insertar errores en tabla de errores
# MAGIC
# MAGIC **Destino:** 
# MAGIC - gold_products.online.fact_customer_balance_online_playtech_{country}
# MAGIC - gold_products.online.fact_customer_balance_online_playtech_error_{country}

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
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)

# Parámetro de segmentación por país
dbutils.widgets.dropdown("COUNTRY", "COL", ["COL", "MEX"])  # Código de país: COL, MEX

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

COUNTRY = dbutils.widgets.get("COUNTRY")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuración por País

# COMMAND ----------

# Mapeo de configuración por país
COUNTRY_CONFIG = {
    "COL": {
        "region": "Colombia",
        "partner": "Colombia Online",
        "default_start_date": "2020-01-01 00:00:00",
        "days_buffer": 2  # Buffer de días hacia atrás para incremental
    },
    "MEX": {
        "region": "Mexico",
        "partner": "Mexico Online",
        "default_start_date": "2021-09-01 00:00:00",
        "days_buffer": 1  # Buffer de días hacia atrás para incremental
    }
}

# Validar país
if COUNTRY not in COUNTRY_CONFIG:
    raise ValueError(f"País no soportado: {COUNTRY}. Use COL o MEX.")

CONFIG = COUNTRY_CONFIG[COUNTRY]
REGION = CONFIG["region"]
PARTNER = CONFIG["partner"]
DEFAULT_START_DATE = CONFIG["default_start_date"]
DAYS_BUFFER = CONFIG["days_buffer"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y Constantes

# COMMAND ----------

# === TABLA ORIGEN ===
TABLE_SOURCE = f"{CATALOG_PREFIX}silver_casino.stg.casinoreportesbalancesv2"

# === TABLAS DE DIMENSIONES ===
TABLE_DIM_CUSTOMER = f"{CATALOG_PREFIX}gold_products.online.dim_customer"
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"

# === DESTINO ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = f"fact_customer_balance_online_playtech_{COUNTRY.lower()}"
DST_TABLE_ERROR = f"fact_customer_balance_online_playtech_error_{COUNTRY.lower()}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
DST_FULL_TABLE_ERROR = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_ERROR}"

# Claves de merge
LST_KEY = ["transaction_date", "customer_node_id"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "transaction_date"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | REGION={REGION} | PARTNER={PARTNER}")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")
log.info(f"DESTINO ERRORES: {DST_FULL_TABLE_ERROR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y Rango de Fechas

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
        START_DATE = DEFAULT_START_DATE
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info(f"Modo FULL: Reprocesando desde {START_DATE}")

    else:  # Incremental
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '{DEFAULT_START_DATE}') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = '{CHECKPOINT_DATE_COLUMN}'
        """).first().last_date
        
        if cp_result:
            # Aplicar buffer de días hacia atrás según el país
            start_dt = datetime.strptime(str(cp_result)[:19], '%Y-%m-%d %H:%M:%S') - timedelta(days=DAYS_BUFFER)
            START_DATE = start_dt.strftime('%Y-%m-%d %H:%M:%S')
        else:
            START_DATE = (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        
        END_DATE = (datetime.utcnow() + timedelta(days=1)).strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Rango fechas: {START_DATE} -> {END_DATE}")

except Exception as ex:
    log.error(f"ERROR en checkpoint: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Dimensiones (Cache)

# COMMAND ----------

try:
    log.info("Cargando dimensiones en cache")
    
    # Cache de dim_customer filtrado por partner y excluyendo cuentas test
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_dim_customer AS
        SELECT 
            user,
            customer_node_id,
            id_system,
            provider_id,
            partner_id
        FROM {TABLE_DIM_CUSTOMER}
        -- WHERE partner_id = '{PARTNER}' !!!!! QUEDA REVISAR PARTNER PORQUE NO CUADRA CON DATOS DE DIM_CUSTOMER !!!!!!
         -- AND test_account = 'false'
    """)
    spark.sql("CACHE TABLE v_dim_customer")
    
    cnt_customers = spark.sql("SELECT COUNT(*) AS cnt FROM v_dim_customer").first().cnt
    log.info(f"Clientes cargados (partner={PARTNER}, no test): {cnt_customers}")
    
    # Cache de dim_customer sin filtro de test (para errores)
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_dim_customer_all AS
        SELECT 
            user,
            customer_node_id,
            id_system,
            provider_id,
            partner_id
        FROM {TABLE_DIM_CUSTOMER}
        -- WHERE partner_id = '{PARTNER}'
    """)
    spark.sql("CACHE TABLE v_dim_customer_all")
    
    # Cache de dim_nodes
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_dim_nodes AS
        SELECT nodes_id, id_node
        FROM {TABLE_DIM_NODES}
    """)
    spark.sql("CACHE TABLE v_dim_nodes")
    
    cnt_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_dim_nodes").first().cnt
    log.info(f"Nodos cargados: {cnt_nodes}")

except Exception as e:
    log.error(f"ERROR cargando dimensiones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Balances desde Origen

# COMMAND ----------

try:
    log.info(f"Cargando balances de {REGION} desde {TABLE_SOURCE}")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_balance_source AS
        SELECT 
            UserName AS user_name,
            ReportDate AS report_date,
            RealBalance AS real_balance,
            Region AS region
        FROM {TABLE_SOURCE}
        WHERE Region = '{REGION}'
          AND ReportDate >= '{START_DATE}'
          AND ReportDate <= '{END_DATE}'
    """)
    
    cnt_source = spark.sql("SELECT COUNT(*) AS cnt FROM v_balance_source").first().cnt
    log.info(f"Registros cargados del origen: {cnt_source}")
    
    if cnt_source == 0:
        log.warning(f"No se encontraron registros para {REGION} en el rango de fechas")

except Exception as e:
    log.error(f"ERROR cargando balances: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transformación y Enriquecimiento

# COMMAND ----------

try:
    log.info("Aplicando transformación y enriquecimiento")
    
    # Vista principal: balances enriquecidos con dimensiones
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_balance_enriched AS
        SELECT 
            -- IDs del sistema
            c.id_system AS src_system_id,
            c.customer_node_id,
            
            -- Fecha y hora
            b.report_date AS transaction_date,
            CONCAT(
                DATE_FORMAT(b.report_date, 'yyyyMMdd'),
                '0',
                CAST(HOUR(b.report_date) AS STRING)
            ) AS transaction_hour_key,
            
            -- Nodo
            n.id_node,
            
            -- Proveedor
            c.provider_id,
            
            -- Balance
            b.real_balance AS balance,
            
            -- Período procesado
            CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
            CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date
            
        FROM v_balance_source b
        INNER JOIN v_dim_customer c
            ON UPPER(REPLACE(REPLACE(b.user_name, '-', ''), ' ', ''))  = UPPER(REPLACE(REPLACE(c.user,  '-', ''), ' ', ''))
        INNER JOIN v_dim_nodes n
            ON c.customer_node_id = n.nodes_id
    """)
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_balance_enriched").first().cnt
    log.info(f"Registros enriquecidos (match exitoso): {cnt_enriched}")

except Exception as e:
    log.error(f"ERROR en transformación: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Identificación de Errores (Usuarios sin Match)

# COMMAND ----------

try:
    log.info("Identificando usuarios sin match (errores)")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_balance_errors AS
        SELECT 
            b.user_name,
            c.id_system AS src_system_id,
            c.customer_node_id,
            b.report_date AS transaction_date,
            CONCAT(
                DATE_FORMAT(b.report_date, 'yyyyMMdd'),
                '0',
                CAST(HOUR(b.report_date) AS STRING)
            ) AS transaction_hour_key,
            n.id_node,
            c.provider_id,
            b.real_balance AS balance
            
        FROM v_balance_source b
        LEFT JOIN v_dim_customer_all c
            ON UPPER(REPLACE(REPLACE(b.user_name, '-', ''), ' ', ''))  = UPPER(REPLACE(REPLACE(c.user,  '-', ''), ' ', ''))
        LEFT JOIN v_dim_nodes n
            ON c.customer_node_id = n.nodes_id
        WHERE c.user IS NULL
          AND LOWER(b.user_name) NOT LIKE '%test%'
    """)
    
    cnt_errors = spark.sql("SELECT COUNT(*) AS cnt FROM v_balance_errors").first().cnt
    log.info(f"Registros con error (usuarios sin match): {cnt_errors}")

except Exception as e:
    log.error(f"ERROR identificando errores: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge en Tabla de Hechos

# COMMAND ----------

try:
    if cnt_enriched > 0:
        log.info(f"Ejecutando MERGE en {DST_FULL_TABLE_NAME}")
        
        df_source = spark.sql("SELECT * FROM v_balance_enriched")
        df_source = functions_delta.add_audit_columns(spark, df_source)
        
        # Crear tabla si no existe
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
        )
        
        # Ejecutar MERGE
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
        )
        
        log.info("Merge completado exitosamente")
    else:
        log.warning("No hay registros para merge")

except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Tabla de Errores

# COMMAND ----------

try:
    if cnt_errors > 0:
        log.info(f"Cargando errores en {DST_FULL_TABLE_ERROR}")
        
        df_errors = spark.sql("SELECT * FROM v_balance_errors")
        df_errors = functions_delta.add_audit_columns(spark, df_errors)
        
        # Crear tabla si no existe
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, DST_CATALOG, DST_SCHEMA, DST_TABLE_ERROR, df_errors
        )
        
        # Truncate e insert (reemplaza los errores del período)
        # Primero eliminamos los errores del período actual
        spark.sql(f"""
            DELETE FROM {DST_FULL_TABLE_ERROR}
            WHERE transaction_date >= '{START_DATE}'
              AND transaction_date <= '{END_DATE}'
        """)
        
        # Insertamos los nuevos errores      
        functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_ERROR, df_errors)
        
        log.info(f"Errores cargados: {cnt_errors} registros")
    else:
        log.info("No hay errores para cargar")

except Exception as e:
    log.error(f"ERROR cargando errores: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y Cierre

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_enriched > 0:
        max_date = spark.sql("SELECT MAX(transaction_date) AS mx FROM v_balance_enriched").first().mx
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT, source_name="BALANCE_PLAYTECH",
                schema_name=DST_SCHEMA, table_name=DST_TABLE, last_id='',
                last_data_date=str(max_date), column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE, type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date}")
            
except Exception as e:
    log.error(f"ERROR checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza y Resumen

# COMMAND ----------

# Uncache de vistas temporales
spark.sql("UNCACHE TABLE IF EXISTS v_dim_customer")
spark.sql("UNCACHE TABLE IF EXISTS v_dim_customer_all")
spark.sql("UNCACHE TABLE IF EXISTS v_dim_nodes")

log.info("="*50)
log.info("RESUMEN DE EJECUCIÓN")
log.info("="*50)
log.info(f"País: {COUNTRY} ({REGION})")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros origen: {cnt_source}")
log.info(f"Registros procesados: {cnt_enriched}")
log.info(f"Registros con error: {cnt_errors}")
log.info("="*50)
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
