# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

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

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Incremental")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "")  # Para modo ByDate
dbutils.widgets.text("DATE_FIN", "")  # Para modo ByDate
dbutils.widgets.text("DAYS_BACK", "2")  # Días hacia atrás para incremental
dbutils.widgets.text("BASE_DATE", "2014-06-05")  # Fecha base histórica
dbutils.widgets.text("TIMEZONE", "Europe/Madrid")  # Zona horaria de negocio
dbutils.widgets.text("BUSINESS_START_HOUR", "6")   # Inicio jornada negocio local (0-23)

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = int(dbutils.widgets.get("DAYS_BACK"))
BASE_DATE = dbutils.widgets.get("BASE_DATE")
TIMEZONE = dbutils.widgets.get("TIMEZONE")
BUSINESS_START_HOUR = int(dbutils.widgets.get("BUSINESS_START_HOUR"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/enrch/aadd/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE: {MODE}")
log.info(f"DAYS_BACK for incremental: {DAYS_BACK}")
log.info(f"BASE_DATE: {BASE_DATE}")
spark.conf.set("spark.sql.session.timeZone", "UTC")
log.info(f"TIMEZONE (local business): {TIMEZONE}")
log.info(f"BUSINESS_START_HOUR (local): {BUSINESS_START_HOUR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE - DYNAMICS
TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.contactbase" 
TABLE_ACCOUNT_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.accountbase"
TABLE_PLAYER_ACCOUNT_CHANGES = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_player_acount_changesbase"
TABLE_CUSTOMERS = f"{CATALOG_PREFIX}enrch_products.online.dim_customer"
TABLE_HALLS = f"{CATALOG_PREFIX}enrch_products.corporate.dim_hall" 

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}pre_enrch_codata.aadd"
DST_SCHEMA = "aadd"
DST_TABLE = "customer_historical_halls"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge business keys
LST_KEY = ['contact_dyn_id', 'start_utc_date', 'src_hall_id']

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
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT FOR {DST_FULL_TABLE_NAME}")
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '{BASE_DATE}') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        # Restar DAYS_BACK para safety margin
        last_checkpoint_str = str(last_checkpoint_value)
        if ' ' in last_checkpoint_str:
            checkpoint_base = datetime.strptime(last_checkpoint_str, '%Y-%m-%d %H:%M:%S')
        else:
            checkpoint_base = datetime.strptime(last_checkpoint_str, '%Y-%m-%d')
        
        START_DATE = (checkpoint_base - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        
        # END_DATE: fecha actual
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")
        
        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")
        
        # Agregar tiempo si no está presente
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"
        
        # Validaciones
        if DATE_INI_str and DATE_INI_str != '' and DATE_FIN_str and DATE_FIN_str != '':
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S").strftime('%Y-%m-%d %H:%M:%S')
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S").strftime('%Y-%m-%d %H:%M:%S')
            if datetime.strptime(START_DATE, '%Y-%m-%d %H:%M:%S') > datetime.strptime(END_DATE, '%Y-%m-%d %H:%M:%S'):
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        else:
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        
    else:  # Full mode
        log.info(f"MODE Full: Processing all data from BASE_DATE")
        START_DATE = BASE_DATE
        if len(START_DATE) == 10:
            START_DATE += " 00:00:00"
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
    
    log.info(f"START_DATE: {START_DATE}")
    log.info(f"END_DATE: {END_DATE}")
    
except Exception as e:
    log.error(f"Error determining date range: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 1: Extraer Histórico de Cambios de Sala
# MAGIC
# MAGIC Esta sección emula la lógica del procedure sp_GetHistoricoCambioUsuarioOnlineSala_ADWH
# MAGIC - Parte 1: Estado actual de usuarios (sala actual + fecha fin abierta)
# MAGIC - Parte 2: Histórico de cambios anteriores

# COMMAND ----------

try:
    log.info("START - Extracting historical room assignment data")
    
    # Calcular fecha fin para registros actuales (medianoche UTC + 7 días)
    fecha_fin_actual = datetime.combine(datetime.utcnow().date() + timedelta(days=7), datetime.min.time()).strftime('%Y-%m-%d %H:%M:%S')
    
    # PART 1: Current user state
    log.info("Extracting current state of users...")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_estado_actual AS
        SELECT DISTINCT
            c.ContactId AS contact_dyn_id,
            CAST('{START_DATE}' AS TIMESTAMP) as load_utc_date,
            COALESCE(
                (SELECT MAX(mha.cdr_changedon) 
                 FROM {TABLE_PLAYER_ACCOUNT_CHANGES} mha 
                 WHERE mha.cdr_playerid = c.ContactId),
                c.CreatedOn
            ) as start_utc_date,
            CAST('{fecha_fin_actual}' AS TIMESTAMP) as end_utc_date,
            c.parentcustomerid AS src_hall_id,
            CAST(acc.iav_CssRecordID AS STRING) AS hall_dyn_css_id,
            CURRENT_TIMESTAMP() as load_utc_date_ts,
            CAST(NULL AS TIMESTAMP) as start_local_business_date,
            CAST(NULL AS TIMESTAMP) as start_local_natural_date,
            CAST(NULL AS TIMESTAMP) as end_local_business_date,
            CAST(NULL AS TIMESTAMP) as end_local_natural_date
        FROM {TABLE_CONTACT_BASE} c
        LEFT JOIN {TABLE_ACCOUNT_BASE} acc
            ON c.parentcustomerid = acc.AccountId
    """)
    
    count_actual = spark.sql("SELECT COUNT(*) as cnt FROM tmp_estado_actual").first().cnt
    log.info(f"Current state records: {count_actual}")
    
    # PART 2: Historical changes
    log.info("Extracting historical changes")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_historico_cambios AS
        SELECT DISTINCT
            pac.cdr_playerid as contact_dyn_id,
            pac.ModifiedOn as load_utc_date,
            COALESCE(
                (SELECT MAX(mha.cdr_changedon) 
                 FROM {TABLE_PLAYER_ACCOUNT_CHANGES} mha 
                 WHERE mha.cdr_playerid = pac.cdr_playerid 
                   AND mha.cdr_changedon < pac.cdr_changedon),
                c.CreatedOn
            ) as start_utc_date,
            pac.cdr_changedon as end_utc_date,
            pac.cdr_oldaccountid AS src_hall_id,
            CAST(old_acc.iav_CssRecordID AS STRING) AS hall_dyn_css_id,
            CURRENT_TIMESTAMP() as load_utc_date_ts,
            CAST(NULL AS TIMESTAMP) as start_local_business_date,
            CAST(NULL AS TIMESTAMP) as start_local_natural_date,
            CAST(NULL AS TIMESTAMP) as end_local_business_date,
            CAST(NULL AS TIMESTAMP) as end_local_natural_date
        FROM {TABLE_PLAYER_ACCOUNT_CHANGES} pac
        LEFT JOIN {TABLE_CONTACT_BASE} c
            ON pac.cdr_playerid = c.ContactId
        LEFT JOIN {TABLE_ACCOUNT_BASE} old_acc
            ON pac.cdr_oldaccountid = old_acc.AccountId
        LEFT JOIN {TABLE_ACCOUNT_BASE} new_acc
            ON pac.cdr_newaccountid = new_acc.AccountId
        WHERE COALESCE(pac.cdr_oldaccountid, '00000000-0000-0000-0000-000000000000') != 
              COALESCE(pac.cdr_newaccountid, '00000000-0000-0000-0000-000000000000')
          AND c.CreatedOn < pac.cdr_changedon
    """)
    
    count_historico = spark.sql("SELECT COUNT(*) as cnt FROM tmp_historico_cambios").first().cnt
    log.info(f"Historical change records: {count_historico}")
    
    # Union both parts
    log.info("Combining current state and historical changes")
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW tmp_historico_completo AS
        SELECT * FROM tmp_estado_actual
        UNION ALL
        SELECT * FROM tmp_historico_cambios
    """)
    
    total_records = spark.sql("SELECT COUNT(*) as cnt FROM tmp_historico_completo").first().cnt
    log.info(f"Total combined records: {total_records}")
    
except Exception as e:
    log.error(f"Error extracting historical data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 2: Filtrar Registros Válidos y Aplicar Filtro de Fecha

# COMMAND ----------

# Crear vista filtrada
spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW tmp_historico_filtered AS
    SELECT 
        *,
        GREATEST(
            COALESCE(load_utc_date, CAST('1900-01-01' AS TIMESTAMP)),
            COALESCE(start_utc_date, CAST('1900-01-01' AS TIMESTAMP))
        ) as max_checkpoint_date
    FROM tmp_historico_completo
    WHERE start_utc_date < end_utc_date
      AND load_utc_date >= '{START_DATE}'
""")

# Métricas de filtrado
initial_count = spark.sql("SELECT COUNT(*) AS c FROM tmp_historico_filtered").first().c
log.info(f"Valid records after filtering: {initial_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 3: Detectar y Eliminar Duplicados
# MAGIC
# MAGIC Lógica de duplicados basada en el procedure sp_UsuarioOnlineSalaHistorico:
# MAGIC - Mismo ContactoDynId
# MAGIC - Solapamiento temporal
# MAGIC - Sin sala asignada (SalaDynId IS NULL)

# COMMAND ----------

# Calcular campos locales (Madrid) y jornada de negocio en vista separada (solo consulta)
spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW tmp_historico_local AS
    SELECT
        t.contact_dyn_id,
        t.load_utc_date,
        t.start_utc_date,
        t.end_utc_date,
        t.src_hall_id,
        t.hall_dyn_css_id,
        t.load_utc_date_ts,
        from_utc_timestamp(t.start_utc_date, '{TIMEZONE}') AS start_local_natural_date,
        from_utc_timestamp(t.end_utc_date, '{TIMEZONE}') AS end_local_natural_date,
        date_format(from_utc_timestamp(t.start_utc_date, '{TIMEZONE}'), 'yyyyMMdd') AS start_local_natural_key,
        date_format(from_utc_timestamp(t.end_utc_date, '{TIMEZONE}'), 'yyyyMMdd') AS end_local_natural_key,
        date_trunc('DAY', from_utc_timestamp(t.start_utc_date, '{TIMEZONE}')) + INTERVAL {BUSINESS_START_HOUR} HOURS AS start_local_business_date,
        date_trunc('DAY', from_utc_timestamp(t.end_utc_date, '{TIMEZONE}')) + INTERVAL {BUSINESS_START_HOUR} HOURS AS end_local_business_date,
        t.max_checkpoint_date
    FROM tmp_historico_filtered t
""")

# Detectar duplicados usando claves locales (solo consulta)
spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW tmp_duplicados_local AS
    SELECT t1.contact_dyn_id, t1.start_utc_date, t1.src_hall_id as duplicate_id
    FROM tmp_historico_local t1
    JOIN tmp_historico_local t2
        ON t1.contact_dyn_id = t2.contact_dyn_id
        AND t2.start_local_natural_key >= t1.start_local_natural_key
        AND NOT (t1.contact_dyn_id = t2.contact_dyn_id 
             AND t1.start_utc_date = t2.start_utc_date 
             AND COALESCE(t1.src_hall_id, '0') = COALESCE(t2.src_hall_id, '0'))
        AND t2.start_local_natural_key < t1.end_local_natural_key
        AND t1.src_hall_id IS NULL
""")

# Crear vista sin duplicados (anti-join) (solo consulta)
spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW tmp_sin_duplicados AS
    SELECT h.*
    FROM tmp_historico_local h
    LEFT ANTI JOIN tmp_duplicados_local d
        ON h.contact_dyn_id = d.contact_dyn_id
        AND h.start_utc_date = d.start_utc_date
        AND COALESCE(h.src_hall_id, '0') = COALESCE(d.duplicate_id, '0')
""")

# Métricas de duplicados
duplicates_count = spark.sql("SELECT COUNT(*) AS c FROM tmp_duplicados_local").first().c
records_after_dedup = spark.sql("SELECT COUNT(*) AS c FROM tmp_sin_duplicados").first().c
log.info(f"Duplicate records detected: {duplicates_count}")
log.info(f"Records after removing duplicates: {records_after_dedup}")
log.info(f"Duplicates removed: {initial_count - records_after_dedup}")

# DataFrame para pasos siguientes
df_sin_duplicados = spark.table("tmp_sin_duplicados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4: Enriquecer datos

# COMMAND ----------

try:
    log.info("START - Extracting historical room assignment data")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW tmp_enirch_datos AS
    SELECT h.*, 
            clnt.id_hall, 
            clnt.contact_id, 
            hall_table.id_system,
            hall_table.id_partnership, 
            hall_table.id_geography,
            hall_table.id_thirdparty_integration,
            hash(h.contact_dyn_id, h.start_utc_date, coalesce(h.id_system, '0')) as online_user_hall_history_id
    FROM tmp_sin_duplicados h
    LEFT JOIN {TABLE_CUSTOMERS} clnt
        ON h.contact_dyn_id = clnt.contact_id
    LEFT JOIN {TABLE_HALLS} hall_table
        ON clnt.id_hall = hall_table.id_hall
""")
    

except Exception as e:
    log.error(f"Error extracting historical data: {e}")
    raise e

# COMMAND ----------

# Read enriched data for next steps
df_final_enriched = spark.table("tmp_enirch_datos")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 5: Obtener Max Checkpoint Date

# COMMAND ----------

try:
    log.info("Calculating max checkpoint date")
    
    # Get max checkpoint date
    max_checkpoint_date = df_final_enriched.agg(max("max_checkpoint_date").alias("max_date")).collect()[0]['max_date']
    log.info(f"Max checkpoint date found: {max_checkpoint_date}")
    
    # Drop temp column
    df_final = df_final_enriched.drop("max_checkpoint_date")
    
    record_count = df_final.count()
    log.info(f"Final records to process: {record_count}")
    
except Exception as e:
    log.error(f"Error calculating checkpoint: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 6: Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    # Aplicamos función para crear las columnas de auditoría
    df_final = functions_delta.add_audit_columns(spark, df_final)
    
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
except Exception as e:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 7: Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
    
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 8: Write Destination Table (MERGE)

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Records to merge: {record_count}")

        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, 
            DST_FULL_TABLE_NAME, 
            df_final, 
            LST_KEY
        )
        
        log.info(f"Successfully merged {record_count} records")
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 8B: Cleanup de duplicados en tabla destino (condición equivalente LocalKey)

# COMMAND ----------

try:
    log.info("START - Destination cleanup of duplicate records using local keys")
    spark.sql(f"""
        DELETE FROM {DST_FULL_TABLE_NAME} AS t1
        WHERE t1.src_hall_id IS NULL
          AND EXISTS (
            SELECT 1
            FROM {DST_FULL_TABLE_NAME} t2
            WHERE t2.contact_dyn_id = t1.contact_dyn_id
              AND t2.online_user_hall_history_id <> t1.online_user_hall_history_id
              AND t2.start_local_natural_key >= t1.start_local_natural_key
              AND t2.start_local_natural_key < t1.end_local_natural_key
          )
    """)
    log.info("FINISH - Destination cleanup step executed")
except Exception as e:
    log.warning(f"Destination cleanup step skipped or failed: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 9: Update Checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate' and record_count > 0 and max_checkpoint_date:
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Get max ID for checkpoint
        max_id_df = spark.sql(f"""
            SELECT MAX(online_user_hall_history_id) as max_id 
            FROM {DST_FULL_TABLE_NAME}
        """)
        max_id = max_id_df.collect()[0]['max_id']
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_CONTACT_BASE},{TABLE_PLAYER_ACCOUNT_CHANGES}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id=str(max_id) if max_id else '',
            last_data_date=max_checkpoint_date,
            column_name_data_date="FechaCargaUtc",
            load_type=MODE,
            type_key=f"Historical room assignments with DAYS_BACK={DAYS_BACK}"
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
# MAGIC ### PASO 10: Statistics and Summary

# COMMAND ----------

try:
    log.info("=" * 60)
    log.info("PROCESS STATISTICS")
    log.info("=" * 60)
    
    # Estadísticas de procesamiento
    log.info(f"Current state records extracted: {count_actual}")
    log.info(f"Historical change records extracted: {count_historico}")
    log.info(f"Total records after union: {total_records}")
    log.info(f"Valid records after filtering: {initial_count}")
    log.info(f"Duplicates detected and removed: {duplicates_count}")
    log.info(f"Final records processed: {record_count}")
    
    # Verificar tabla destino
    if record_count > 0:
        final_table_stats = spark.sql(f"""
            SELECT 
                COUNT(*) as total_records,
                COUNT(DISTINCT contact_dyn_id) as unique_contacts,
                COUNT(DISTINCT src_hall_id) as unique_halls,
                MIN(start_utc_date) as min_start_date,
                MAX(end_utc_date) as max_end_date
            FROM {DST_FULL_TABLE_NAME}
        """).collect()[0]
        
        log.info(f"Destination table total records: {final_table_stats['total_records']}")
        log.info(f"Destination table unique contacts: {final_table_stats['unique_contacts']}")
        log.info(f"Destination table unique halls: {final_table_stats['unique_halls']}")
        log.info(f"Date range: {final_table_stats['min_start_date']} to {final_table_stats['max_end_date']}")
    
    log.info("=" * 60)
    
except Exception as e:
    log.warning(f"Error generating statistics: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 11: Clean Up & Close

# COMMAND ----------

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS tmp_estado_actual")
    spark.sql("DROP VIEW IF EXISTS tmp_historico_cambios")
    spark.sql("DROP VIEW IF EXISTS tmp_historico_completo")
    spark.sql("DROP VIEW IF EXISTS tmp_historico_filtered")
    spark.sql("DROP VIEW IF EXISTS tmp_historico_local")
    spark.sql("DROP VIEW IF EXISTS tmp_duplicados_local")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Resumen final
log.info("=" * 60)
log.info("PROCESS SUMMARY")
log.info("=" * 60)
log.info(f"Mode: {MODE}")
log.info(f"Date range: {START_DATE} to {END_DATE}")
log.info(f"Destination table: {DST_FULL_TABLE_NAME}")
log.info(f"Total records merged: {record_count}")
log.info(f"Process completed successfully")
log.info("=" * 60)

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


