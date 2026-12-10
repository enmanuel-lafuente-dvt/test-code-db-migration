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

# COMMAND ----------

DATE_FIN = dbutils.widgets.get("DATE_FIN")
DATE_INI = dbutils.widgets.get("DATE_INI")
MODE = dbutils.widgets.get("MODE")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE Y DESTINO
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_PLACED_BETS_FEED = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets_feed"

# NOMBRE DEL PROCESO (solo para identificación en logs)
PROCESS_NAME = "settled_bets_fields_update_auxiliary"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver/genbet/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START AUXILIARY PROCESS - SETTLED BETS FIELDS UPDATE ##")
log.info(f"MODE: {MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Processing Filter Based on Mode

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info("MODE: Incremental - Processing latest batch from settled_bets")
        
        # Obtener la fecha máxima de audit_creation_date (última carga)
        max_audit_date = spark.sql(f"""
            SELECT MAX(audit_creation_date) as max_date 
            FROM {TABLE_SETTLED_BETS}
        """).collect()[0]['max_date']
        
        # Día 0: si la tabla está vacía, no hay nada que procesar
        if max_audit_date is None:
            log.info("No data found in settled_bets table. Nothing to process. Exiting.")
            dbutils.notebook.exit("No data to process on day 0 - table is empty")
        
        filter_condition = f"audit_creation_date = '{max_audit_date}'"
        log.info(f"Processing records with audit_creation_date = {max_audit_date}")
        
    elif MODE == 'ByDate':
        log.info(f"MODE: ByDate")
        
        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")
        
        # Check and set default time if not present
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"
            
        if DATE_INI_str and DATE_FIN_str and DATE_INI_str != 'null' and DATE_FIN_str != 'null':
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
            
            if START_DATE > END_DATE:
                raise ValueError("The start date cannot be greater than the end date.")
                
            filter_condition = f"audit_creation_date BETWEEN '{START_DATE}' AND '{END_DATE}'"
            log.info(f"Processing records between {START_DATE} and {END_DATE}")
        else:
            raise ValueError("To process data by mode 'ByDate' both DATE_INI and DATE_FIN values need to be entered")
            
    else:  # Full mode
        log.info("MODE: Full - Processing all data")
        filter_condition = "1=1"
        
except Exception as ex:
    log.error(f"ERROR GETTING PROCESSING FILTER --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pre-Step: Ensure OrderId and RefOrderId columns exist in settled_bets

# COMMAND ----------

try:
    log.info("START - Pre-Step: Checking schema for required columns in all tables")
    
    # --- settled_bets: OrderId y RefOrderId ---
    existing_cols_sb = [f.name.lower() for f in spark.table(TABLE_SETTLED_BETS).schema.fields]
    
    if 'orderid' not in existing_cols_sb:
        spark.sql(f"ALTER TABLE {TABLE_SETTLED_BETS} ADD COLUMN OrderId BIGINT")
        log.info("Column OrderId added to settled_bets")
    else:
        log.info("Column OrderId already exists in settled_bets - skipping")
    
    if 'reforderid' not in existing_cols_sb:
        spark.sql(f"ALTER TABLE {TABLE_SETTLED_BETS} ADD COLUMN RefOrderId BIGINT")
        log.info("Column RefOrderId added to settled_bets")
    else:
        log.info("Column RefOrderId already exists in settled_bets - skipping")

    # --- placed_bets: modification_bets_date ---
    existing_cols_pb = [f.name.lower() for f in spark.table(TABLE_PLACED_BETS).schema.fields]

    if 'modification_bets_date' not in existing_cols_pb:
        spark.sql(f"ALTER TABLE {TABLE_PLACED_BETS} ADD COLUMN modification_bets_date TIMESTAMP")
        log.info("Column modification_bets_date added to placed_bets")
    else:
        log.info("Column modification_bets_date already exists in placed_bets - skipping")

    # --- placed_bets_feed: modification_bets_date ---
    existing_cols_pbf = [f.name.lower() for f in spark.table(TABLE_PLACED_BETS_FEED).schema.fields]

    if 'modification_bets_date' not in existing_cols_pbf:
        spark.sql(f"ALTER TABLE {TABLE_PLACED_BETS_FEED} ADD COLUMN modification_bets_date TIMESTAMP")
        log.info("Column modification_bets_date added to placed_bets_feed")
    else:
        log.info("Column modification_bets_date already exists in placed_bets_feed - skipping")

except Exception as e:
    log.error(f"ERROR ensuring schema columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Create Staging View with Updated OrderId and RefOrderId

# COMMAND ----------

try:
    log.info("START - Step 1: Creating staging view with updated OrderId and RefOrderId")
    
    # Primero obtenemos los bet_ids afectados según el modo
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW affected_bet_ids AS
        SELECT DISTINCT bet_id 
        FROM {TABLE_SETTLED_BETS}
        WHERE {filter_condition}
    """)
    
    # Crear vista con los nuevos valores calculados
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW StagingUpdates AS
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY bet_id, leg_no, part_no ORDER BY settled_at ASC) as NewOrderId,
            (ROW_NUMBER() OVER (PARTITION BY bet_id, leg_no, part_no ORDER BY settled_at ASC)) - 1 as NewRefOrderId
        FROM {TABLE_SETTLED_BETS}
        WHERE bet_id IN (SELECT bet_id FROM affected_bet_ids)
    """)
    
    log.info("Staging view created successfully")
    
except Exception as e:
    log.error(f"ERROR creating staging view: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Update OrderId and RefOrderId in settled_bets table

# COMMAND ----------

try:
    log.info("START - Step 2: Updating OrderId and RefOrderId in settled_bets table")
    
    # Ejecutar MERGE para actualizar los campos
    spark.sql(f"""
        MERGE INTO {TABLE_SETTLED_BETS} AS target
        USING StagingUpdates AS source
        ON target.bet_id = source.bet_id 
           AND target.leg_no = source.leg_no 
           AND target.part_no = source.part_no 
           AND target.settled_at = source.settled_at
        WHEN MATCHED THEN
            UPDATE SET
                target.OrderId = source.NewOrderId,
                target.RefOrderId = source.NewRefOrderId
    """)
    
    log.info("Successfully updated OrderId and RefOrderId in settled_bets")
    
except Exception as e:
    log.error(f"ERROR updating settled_bets table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Create View with Latest Settlement Dates

# COMMAND ----------

try:
    log.info("START - Step 3: Creating view with latest settlement dates")
    
    # Crear vista con la última fecha de liquidación por bet_id
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW LatestSettlementsView AS
        SELECT
            bet_id,
            MAX(settled_at) as LastUpdate
        FROM {TABLE_SETTLED_BETS}
        WHERE bet_id IN (SELECT bet_id FROM affected_bet_ids)
        GROUP BY bet_id
    """)
    
    log.info("LatestSettlementsView created successfully")
    
except Exception as e:
    log.error(f"ERROR creating latest settlements view: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4A: Update placed_bets table

# COMMAND ----------

try:
    log.info("START - Step 4A: Updating placed_bets table")
    
    # Ejecutar MERGE para actualizar placed_bets
    spark.sql(f"""
        MERGE INTO {TABLE_PLACED_BETS} AS target
        USING LatestSettlementsView AS source
        ON target.bet_id = source.bet_id
        WHEN MATCHED AND (source.LastUpdate >= target.modification_bets_date OR target.modification_bets_date IS NULL) THEN
            UPDATE SET
                modification_bets_date = source.LastUpdate,
                audit_modification_date = current_timestamp()
    """)
    
    log.info("Successfully updated placed_bets")
    
except Exception as e:
    log.error(f"ERROR updating placed_bets table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4B: Update placed_bets_feed table

# COMMAND ----------

try:
    log.info("START - Step 4B: Updating placed_bets_feed table")
    
    # Ejecutar MERGE para actualizar placed_bets_feed
    spark.sql(f"""
        MERGE INTO {TABLE_PLACED_BETS_FEED} AS target
        USING LatestSettlementsView AS source 
        ON target.bet_id = source.bet_id
        WHEN MATCHED AND (source.LastUpdate >= target.modification_bets_date OR target.modification_bets_date IS NULL) THEN
            UPDATE SET
                modification_bets_date = source.LastUpdate,
                audit_modification_date = current_timestamp()
    """)
    
    log.info("Successfully updated placed_bets_feed")
    
except Exception as e:
    log.error(f"ERROR updating placed_bets_feed table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS affected_bet_ids")
    spark.sql("DROP VIEW IF EXISTS StagingUpdates")
    spark.sql("DROP VIEW IF EXISTS LatestSettlementsView")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## AUXILIARY PROCESS COMPLETED SUCCESSFULLY ##")
log.info(f"Processing mode: {MODE}")
log.close()
