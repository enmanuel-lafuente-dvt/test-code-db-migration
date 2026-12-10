# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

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

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_sport_bet_tickets_resolved_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['ticket_id']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
PRIMARY_KEY = "ticket_id"  # Campo para el checkpoint

# Definir valores constantes
SISTEMA_ID = 13  # Sistema ID para México
SISTEMA_ID_SPAIN = 1  # Sistema ID para España - Madrid

# COMMAND ----------

# Obtener parámetros de zona horaria con comillas incluidas
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# Para España (sistema 1)
SPAIN_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID_SPAIN}
""").collect()[0]['tz']

# Para América/México (sistema 13)  
MEXICO_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID}
""").collect()[0]['tz']

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/playtech/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE: {MODE}")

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
            SELECT IFNULL(MAX(last_data_date), CAST('1900-01-01' AS TIMESTAMP)) AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        START_DATE = str(last_checkpoint_value)
        
        # query devuelve directamente la fecha máxima
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS} 
                WHERE cr_date >= '{START_DATE}'
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
                WHERE modification_bets_date >= '{START_DATE}'
            )
        """).first().max_date
        
    elif MODE == 'ByDate':  # ← Esta línea debe estar al mismo nivel que el 'if'
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        # Inicializar fechas
        START_DATE = None
        END_DATE = None 
        if DATE_INI_str != 'null' and DATE_INI_str != '' and DATE_FIN_str != 'null' and DATE_FIN_str != '': 
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")   
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
       
    else:  # Full mode - También debe estar al mismo nivel
        log.info(f"MODE Full: Processing all data")
        START_DATE = '1900-01-01'
        
        # Para Full: sin filtro WHERE
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS}
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
            )
        """).first().max_date
    
    # Convertir a string si es necesario
    END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())
    
    log.info(f"Processing data from {START_DATE} to {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Main Query - Extract Resolved Tickets

# COMMAND ----------

try:
    log.info("START - Extracting resolved tickets data")
    
    df_source = spark.sql(f"""
        SELECT
            pb.bet_id AS ticket_id,
            pb.cust_id AS cust_bet_id,
            pb.betslip_id AS bet_slip_id,
            
            -- FECHAS DE RESOLUCION con conversiones de timezone
            MAX(sb.settled_at) AS settlement_utc_date,
            convert_timezone('UTC', {SPAIN_TIME}, MAX(sb.settled_at)) AS settlement_date,
            convert_timezone('UTC', {MEXICO_TIME}, MAX(sb.settled_at)) AS settlement_local_date,
            CAST(convert_timezone('UTC', {MEXICO_TIME}, MAX(sb.settled_at)) - INTERVAL 7 HOURS AS TIMESTAMP) AS settlement_business_day_date,
            
            -- Hora de creación local (México)
            CAST(DATE_FORMAT(convert_timezone('UTC', {MEXICO_TIME}, pb.cr_date), 'yyyyMMddHH') AS BIGINT) AS settlement_local_creation_date_hour,
            
            -- Campo para tracking de date máximo
            GREATEST(
                pb.cr_date,
                pb.modification_bets_date,
                MAX(sb.settled_at)
            ) AS max_checkpoint_date
            
        FROM {TABLE_PLACED_BETS} pb
        INNER JOIN {TABLE_SETTLED_BETS} sb
            ON pb.leg_no = sb.leg_no 
            AND pb.part_no = sb.part_no
            AND pb.bet_id = sb.bet_id
            AND pb.cust_id = sb.cust_id
            
        WHERE pb.leg_no = 0 
            AND pb.part_no = 0
            AND pb.bet_status <> 'X'
            AND (pb.stake - pb.bonus_bal_stake) <> 0.0
            AND (pb.cr_date > CAST('{START_DATE}' AS TIMESTAMP) OR pb.modification_bets_date > CAST('{START_DATE}' AS TIMESTAMP))
            AND (pb.cr_date <= CAST('{END_DATE}' AS TIMESTAMP) OR pb.modification_bets_date <= CAST('{END_DATE}' AS TIMESTAMP))
            
        GROUP BY 
            pb.cr_date, 
            pb.bet_id, 
            pb.cust_id, 
            pb.betslip_id,
            pb.modification_bets_date
            
        ORDER BY ticket_id
    """)
    
    log.info(f"Query executed successfully")
    
    # Obtener el máximo checkpoint_date ANTES de eliminar la columna
    max_checkpoint_date = df_source.agg(max("max_checkpoint_date").alias("max_date")).collect()[0]['max_date']
    
    # Eliminar la columna temporal max_checkpoint_date antes de guardar
    df_source = df_source.drop("max_checkpoint_date")
    
    # Contar registros
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    log.info(f"Max checkpoint date found: {max_checkpoint_date}")
    
except Exception as e:
    log.error(f"ERROR EXTRACTING RESOLVED TICKETS DATA: {e}")
    raise e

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
       
       # Usar MERGE para actualizar tickets existentes
       functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
       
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
       
       # Obtener también el máximo ID para el checkpoint
       max_id_df = spark.sql(f"""
           SELECT MAX(ticket_id) as max_id 
           FROM {DST_FULL_TABLE_NAME}
       """)
       max_id = max_id_df.collect()[0]['max_id']
       
       # Registrar checkpoint con el máximo checkpoint_date encontrado
       functions_delta.register_checkpoint(
           spark=spark,
           catalog=DST_CATALOG,
           schema=SCHEMA_CHECKPOINT,
           table_name_control=TABLE_NAME_CHECKPOINT,
           source_name=f"{TABLE_PLACED_BETS}, {TABLE_SETTLED_BETS}",
           schema_name=DST_SCHEMA,
           table_name=DST_TABLE,
           last_id=str(max_id) if max_id else '',
           last_data_date=max_checkpoint_date,
           column_name_data_date="cr_date OR modification_bets_date",
           load_type=MODE,
           type_key=f"Por columnas cr_date y modification_bets_date"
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
# MAGIC ### Close

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


