# Databricks notebook source
# MAGIC %md
# MAGIC ### Depósitos - Consolidación Final (UNION)
# MAGIC
# MAGIC Migración del proceso SSIS a Databricks - Script final de consolidación.
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - aux_fact_depositos_caba (CABA/Dynamics)
# MAGIC - aux_fact_deposit_codere_id (CDRID/Dynamics)
# MAGIC - aux_fact_depositos_playtech (Playtech MX)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Setup y checkpoint
# MAGIC 2. Lectura de 3 tablas auxiliares con filtro por fecha
# MAGIC 3. UNION BY NAME (permite campos diferentes)
# MAGIC 4. Merge a fact_depositos final
# MAGIC 5. Optimize y actualización checkpoint
# MAGIC
# MAGIC **Destino:** gold_products.online.fact_deposits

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

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE={MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# === TABLAS ORIGEN (Staging auxiliares) ===
TABLE_AUX_CABA = f"{CATALOG_PREFIX}silver_staging.etl.aux_fact_deposits_caba"
TABLE_AUX_CDRID = f"{CATALOG_PREFIX}silver_staging.etl.aux_fact_deposits_codere_id"
TABLE_AUX_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.etl.aux_fact_deposits_playtech"

# Destino - Tabla final de hechos en esquema de dimensiones
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = "fact_deposits_transactions"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge - Incluye source_code para evitar colisiones
LST_KEY = ["source_code", "id_deposit_dyn"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_CHECKPOINT = "load_checkpoint"

# Columna de fecha para filtrado y checkpoint
DATE_COLUMN = "modification_date_utc"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y rango de fechas

# COMMAND ----------

try:
    log.info("CREATE TABLE CHECKPOINT IF NOT EXISTS")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    if MODE == "Incremental":
        # Obtener último checkpoint de la tabla final
        last_cp = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' AND table_name = '{DST_TABLE}'
        """).first().last_data_date

        START_DATE = str(last_cp) if last_cp else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        # Calcular END_DATE como el máximo entre las 3 tablas auxiliares
        max_dates_query = f"""
            SELECT MAX(max_date) AS max_date FROM (
                SELECT MAX({DATE_COLUMN}) AS max_date FROM {TABLE_AUX_CABA} WHERE {DATE_COLUMN} >= '{START_DATE}'
                UNION ALL
                SELECT MAX({DATE_COLUMN}) AS max_date FROM {TABLE_AUX_CDRID} WHERE {DATE_COLUMN} >= '{START_DATE}'
                UNION ALL
                SELECT MAX({DATE_COLUMN}) AS max_date FROM {TABLE_AUX_PLAYTECH} WHERE {DATE_COLUMN} >= '{START_DATE}'
            )
        """
        END_DATE = spark.sql(max_dates_query).first().max_date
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
        START_DATE = '2021-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Rango de proceso: {START_DATE} -> {END_DATE}")
    log.info(f"Columna de filtrado: {DATE_COLUMN}")
    
except Exception as ex:
    log.error(f"ERROR checkpoint/rango fechas: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lectura de tablas auxiliares

# COMMAND ----------

try:
    log.info("START - Lectura de tablas auxiliares")
    
    # Lectura CABA con filtro por fecha
    log.info(f"Leyendo tabla CABA: {TABLE_AUX_CABA}")
    df_caba = spark.table(TABLE_AUX_CABA).filter(
        col(DATE_COLUMN).between(START_DATE, END_DATE)
    )
    cnt_caba = df_caba.count()
    log.info(f"CABA: {cnt_caba} registros en rango")
    
    # Lectura CDRID con filtro por fecha
    log.info(f"Leyendo tabla CDRID: {TABLE_AUX_CDRID}")
    df_cdrid = spark.table(TABLE_AUX_CDRID).filter(
        col(DATE_COLUMN).between(START_DATE, END_DATE)
    )
    cnt_cdrid = df_cdrid.count()
    log.info(f"CDRID: {cnt_cdrid} registros en rango")
    
    # Lectura Playtech con filtro por fecha
    log.info(f"Leyendo tabla Playtech: {TABLE_AUX_PLAYTECH}")
    df_playtech = spark.table(TABLE_AUX_PLAYTECH).filter(
        col(DATE_COLUMN).between(START_DATE, END_DATE)
    )
    cnt_playtech = df_playtech.count()
    log.info(f"Playtech: {cnt_playtech} registros en rango")
    
    total_origen = cnt_caba + cnt_cdrid + cnt_playtech
    log.info(f"TOTAL registros origen: {total_origen}")
    
except Exception as e:
    log.error(f"ERROR leyendo tablas auxiliares: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION BY NAME

# COMMAND ----------

try:
    log.info("START - UNION BY NAME de las 3 fuentes")
    
    # UNION BY NAME de las 3 fuentes
    df_union = df_caba.unionByName(df_cdrid, allowMissingColumns=True) \
                      .unionByName(df_playtech, allowMissingColumns=True)
    
    record_count = df_union.count()
    log.info(f"UNION completada: {record_count} registros totales")
    
    # Validación: el count debe coincidir con la suma de origen
    if record_count != total_origen:
        log.warning(f"ADVERTENCIA: count union ({record_count}) != suma origen ({total_origen})")
    else:
        log.info("Validación OK: count union = suma origen")
    
    # Obtener max fecha para checkpoint
    max_checkpoint_date = df_union.agg(max(DATE_COLUMN).alias("max_date")).collect()[0]['max_date']
    log.info(f"Max fecha encontrada: {max_checkpoint_date}")
    
except Exception as e:
    log.error(f"ERROR en UNION BY NAME: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    # Aplicamos función para crear las columnas de auditoría
    df_union = functions_delta.add_audit_columns(spark, df_union)
    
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
    
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_union)
    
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
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Claves de merge: {LST_KEY}")
        
        # Reparticionar para mejorar performance del merge
        df_union = df_union.repartition(200, *LST_KEY)
        
        # Usar MERGE para actualizar registros existentes
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_union, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
    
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
        
        # Registrar checkpoint con el máximo FechaModificacionUtc encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_CHECKPOINT,
            source_name=f"{TABLE_AUX_CABA}, {TABLE_AUX_CDRID}, {TABLE_AUX_PLAYTECH}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_checkpoint_date), 
            column_name_data_date=DATE_COLUMN, 
            load_type=MODE,
            type_key="Union of 3 auxiliary tables" 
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
# MAGIC ### Summary Statistics

# COMMAND ----------

try:
    log.info("=== RESUMEN DEL PROCESO ===")
    log.info(f"Origen CABA:     {cnt_caba:,} registros")
    log.info(f"Origen CDRID:    {cnt_cdrid:,} registros")
    log.info(f"Origen Playtech: {cnt_playtech:,} registros")
    log.info(f"TOTAL UNION:     {record_count:,} registros")
    log.info(f"Fecha inicio:    {START_DATE}")
    log.info(f"Fecha fin:       {END_DATE}")
    log.info(f"Max fecha proc:  {max_checkpoint_date}")
    log.info(f"Tabla destino:   {DST_FULL_TABLE_NAME}")
    log.info(f"Claves merge:    {LST_KEY}")
    log.info("===========================")
except Exception as e:
    log.warning(f"Error generando resumen: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
