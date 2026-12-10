# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Online Casino Game Transaction - UNION y MERGE a Gold
# MAGIC
# MAGIC Consolida las tablas temporales de transacciones de casino de los diferentes
# MAGIC países/fuentes en una única tabla de hechos gold.
# MAGIC
# MAGIC **Parámetros:**
# MAGIC - `MODE`: Incremental | Full
# MAGIC - `COUNTRY`: ALL | ESP | MEX | COL | PAN | ARG
# MAGIC
# MAGIC **Fuentes (tablas temporales en stg):**
# MAGIC - temp_fact_online_casino_game_transaction_caba (Argentina Buenos Aires)
# MAGIC - temp_fact_online_casino_game_transaction_codere_id_{country} (multi-país)
# MAGIC - temp_fact_online_casino_game_transaction_playtech_mx (México Playtech)
# MAGIC - temp_fact_online_casino_game_transaction_panama
# MAGIC - temp_fact_online_casino_game_transaction_colombia
# MAGIC - temp_fact_online_casino_game_transaction_espana
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Resolver lista de tablas según parámetro COUNTRY
# MAGIC 2. Leer tablas temporales disponibles
# MAGIC 3. UNION BY NAME para consolidar
# MAGIC 4. MERGE a tabla gold (Incremental) o OVERWRITE (Full)
# MAGIC
# MAGIC **Destino:** fact_online_casino_game_transaction

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta
import builtins

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

dbutils.widgets.text("MODE", "Incremental")   # Incremental | Full
dbutils.widgets.text("COUNTRY", "ALL")        # ALL | ESP | MEX | COL | PAN | ARG

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
COUNTRY = dbutils.widgets.get("COUNTRY").upper()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas origen y destino

# COMMAND ----------

# =============================================================================
# CATÁLOGOS Y ESQUEMAS
# =============================================================================

SRC_CATALOG = f"{CATALOG_PREFIX}pre_enrch_codata"
SRC_SCHEMA = "stg"

# TODO: Ajustar catálogo y esquema gold según tu entorno
DST_CATALOG = f"{CATALOG_PREFIX}enrch_products"
DST_SCHEMA = "online"
DST_TABLE = f"fact_online_casino_game_transactions_{COUNTRY.lower()}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# =============================================================================
# MAPEO DE TABLAS POR PAÍS
# Cada país puede tener múltiples fuentes (tabla específica + Codere ID)
# =============================================================================

COUNTRY_TABLE_MAPPING = {
    "ESP": [
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_espana",
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_codere_id_esp",
    ],
    "MEX": [
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_playtech_mx",
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_codere_id_mex",
    ],
    "COL": [
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_colombia",
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_codere_id_col",
    ],
    "PAN": [
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_panama",
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_codere_id_pan",
    ],
    "ARG": [
        f"{SRC_CATALOG}.{SRC_SCHEMA}.temp_fact_online_casino_game_transaction_caba",
    ],
}

# =============================================================================
# RESOLVER LISTA DE TABLAS SEGÚN PARÁMETRO COUNTRY
# =============================================================================

if COUNTRY == "ALL":
    # Obtener todas las tablas de todos los países
    TEMP_TABLES = []
    for country_tables in COUNTRY_TABLE_MAPPING.values():
        TEMP_TABLES.extend(country_tables)
elif COUNTRY in COUNTRY_TABLE_MAPPING:
    # Obtener solo las tablas del país especificado
    TEMP_TABLES = COUNTRY_TABLE_MAPPING[COUNTRY]
else:
    raise ValueError(f"COUNTRY '{COUNTRY}' no reconocido. Opciones válidas: ALL, {', '.join(COUNTRY_TABLE_MAPPING.keys())}")

# =============================================================================
# CLAVE DE MERGE (para identificar registros únicos)
# =============================================================================

LST_KEY = ["transaction_id", "source_code"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/enrch/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE={MODE}")
log.info(f"COUNTRY={COUNTRY}")
log.info(f"Tablas a procesar: {len(TEMP_TABLES)}")
for t in TEMP_TABLES:
    log.info(f"  - {t}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lectura de tablas temporales

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("LEYENDO TABLAS TEMPORALES")
    log.info("=" * 80)
    
    dataframes = []
    tables_found = []
    tables_not_found = []
    
    for table_name in TEMP_TABLES:
        try:
            if spark.catalog.tableExists(table_name):
                df_temp = spark.table(table_name)
                cnt = df_temp.count()
                
                if cnt > 0:
                    dataframes.append(df_temp)
                    tables_found.append(table_name)
                    log.info(f"OK {table_name}: {cnt} registros")
                else:
                    log.warning(f"VACIA {table_name}: existe pero está vacía")
                    tables_not_found.append(table_name)
            else:
                tables_not_found.append(table_name)
                log.warning(f"NO EXISTE {table_name}")
                
        except Exception as e:
            tables_not_found.append(table_name)
            log.warning(f"ERROR {table_name}: {e}")
    
    log.info("-" * 40)
    log.info(f"Tablas encontradas con datos: {len(dataframes)}")
    log.info(f"Tablas no encontradas o vacías: {len(tables_not_found)}")
    
    if len(dataframes) == 0:
        log.warning("No hay datos para procesar. Finalizando.")
        log.close()
        dbutils.notebook.exit("NO_DATA")

except Exception as e:
    log.error(f"ERROR leyendo tablas temporales: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION BY NAME

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("REALIZANDO UNION BY NAME")
    log.info("=" * 80)
    
    # Iniciar con el primer DataFrame
    df_union = dataframes[0]
    
    # Unir el resto con unionByName (allowMissingColumns para manejar diferencias de esquema)
    for df in dataframes[1:]:
        df_union = df_union.unionByName(df, allowMissingColumns=True)
    
    # Contar registros totales
    cnt_union = df_union.count()
    log.info(f"Total registros después de UNION: {cnt_union}")
    
    # Registrar como vista temporal para consultas
    df_union.createOrReplaceTempView("v_union_countries")
    
    # Estadísticas por source_code
    log.info("Distribución por source_code:")
    stats = spark.sql("""
        SELECT 
            source_code, 
            COUNT(*) as registros,
            MIN(created_on_utc) as fecha_min,
            MAX(created_on_utc) as fecha_max
        FROM v_union_countries 
        GROUP BY source_code
        ORDER BY source_code
    """).collect()
    
    for row in stats:
        log.info(f"  source_code={row.source_code}: {row.registros} registros ({row.fecha_min} -> {row.fecha_max})")

except Exception as e:
    log.error(f"ERROR en UNION: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Preparar datos y crear tabla destino si no existe

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("PREPARANDO DATOS PARA MERGE")
    log.info("=" * 80)
    
    log.info(f"Preparando merge en {DST_FULL_TABLE_NAME}")
    
    df_source = spark.sql("SELECT * FROM v_union_countries")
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

# MAGIC %md
# MAGIC ### MERGE (Incremental) o OVERWRITE (Full)

# COMMAND ----------

try:
    if MODE == "Full":
        log.info("=" * 80)
        log.info("MODO FULL: SOBRESCRIBIENDO TABLA COMPLETA")
        log.info("=" * 80)
        
        df_source.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(DST_FULL_TABLE_NAME)
        
        log.info(f"Tabla {DST_FULL_TABLE_NAME} sobrescrita con {cnt_union} registros")
        
    else:
        log.info("=" * 80)
        log.info("MODO INCREMENTAL: EJECUTANDO MERGE")
        log.info("=" * 80)
        
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
        )
        
        log.info(f"MERGE completado: {cnt_union} registros procesados")

except Exception as e:
    log.error(f"ERROR en MERGE/OVERWRITE: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verificación final

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("VERIFICACIÓN FINAL")
    log.info("=" * 80)
    
    # Contar registros totales en tabla gold
    cnt_gold = spark.sql(f"SELECT COUNT(*) as cnt FROM {DST_FULL_TABLE_NAME}").first().cnt
    log.info(f"Total registros en tabla gold: {cnt_gold}")
    
    # Distribución por source_code en gold
    log.info("Distribución por source_code en tabla gold:")
    stats_gold = spark.sql(f"""
        SELECT 
            source_code, 
            COUNT(*) as registros
        FROM {DST_FULL_TABLE_NAME} 
        GROUP BY source_code
        ORDER BY source_code
    """).collect()
    
    for row in stats_gold:
        log.info(f"  source_code={row.source_code}: {row.registros} registros")

except Exception as e:
    log.warning(f"Warning en verificación: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"Modo: {MODE}")
log.info(f"País: {COUNTRY}")
log.info(f"Tablas fuente procesadas: {len(dataframes)}")
log.info(f"Registros procesados: {cnt_union}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()


# COMMAND ----------


