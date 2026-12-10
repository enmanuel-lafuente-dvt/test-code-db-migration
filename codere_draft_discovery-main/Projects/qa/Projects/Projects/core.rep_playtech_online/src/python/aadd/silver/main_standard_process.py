# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Ingesta Estándar
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook implementa la lógica compartida que se utiliza en todos los procesos de ingesta estándar hacia la capa *silver* del data lake.
# MAGIC
# MAGIC No define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formato de archivos, etc.) desde un notebook principal (también llamado "padre"), que centraliza toda la configuración del proceso.
# MAGIC
# MAGIC - Esto permite reutilizar este notebook en múltiples procesos de ingesta, simplemente cambiando los parámetros definidos en el notebook padre, sin necesidad de modificar la lógica interna de este notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
from utils.functions_api import clean_column_name
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

# Recogemos los argumentos del padre, si tiene padre
#Default ""
dbutils.widgets.text("LOG_FILENAME",'')
dbutils.widgets.text("LOG_PATH",'')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

# COMMAND ----------

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/silver/aadd/playtech/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    #Toma parametro para carga incremental o full
    MODE = dbutils.widgets.get("MODE")
    log.info(f"MODE: {MODE}")
    try:
        LOAD_PROFILE = dbutils.widgets.get("LOAD_PROFILE")
    except Exception:
        LOAD_PROFILE = "incremental"
    log.info(f"LOAD_PROFILE: {LOAD_PROFILE}")
    
    #Source
    SRC_CATALOG = dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA = dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE = dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME = dbutils.widgets.get("SRC_FULL_TABLE_NAME")
    #Destino
    DST_CATALOG = dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME = dbutils.widgets.get("DST_FULL_TABLE_NAME")

    SCHEMA_CHECKPOINT = dbutils.widgets.get("SCHEMA_CHECKPOINT")
    TABLE_NAME_CHECKPOINT = dbutils.widgets.get("TABLE_NAME_CHECKPOINT")

    LST_KEY = json.loads(dbutils.widgets.get("LST_KEY"))
    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    
    # Si es solo carga de datos especifico desde la fecha Ini y fecha Fin
    DATE_INI= dbutils.widgets.get("DATE_INI")
    log.info(f"DATE_INI: {DATE_INI}")
    DATE_FIN= dbutils.widgets.get("DATE_FIN")
    log.info(f"DATE_FIN: {DATE_FIN}")

    # Parámetros opcionales para transformación de campos
    try:
        APPLY_MAPPING = dbutils.widgets.get("APPLY_MAPPING")
        if APPLY_MAPPING.lower() == "true":
            FIELD_MAPPING = json.loads(dbutils.widgets.get("FIELD_MAPPING"))
            log.info(f"Field mapping enabled with {len(FIELD_MAPPING)} mappings")
        else:
            FIELD_MAPPING = None
            log.info("No field mapping to apply")
    except:
        APPLY_MAPPING = "false"
        FIELD_MAPPING = None
        log.info("Field mapping parameters not provided - proceeding without transformation")


    log.info(f"FIN GET Widgets")   
except Exception as ex:
    log.error(f"IN GET Widgets -->{ex}")     
    raise ex

# COMMAND ----------

log.info(f"=== DEBUG VALUES RECEIVED ===")
log.info(f"INCREMENTAL_FIELD: {INCREMENTAL_FIELD}")
log.info(f"SRC_FULL_TABLE_NAME: {SRC_FULL_TABLE_NAME}")
log.info(f"MODE: {MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get last value Checkpoint

# COMMAND ----------

try:
    if MODE=='Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}")
        last_modifiedon_value = (
        spark.sql(f"SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} where table_name = '{DST_TABLE}'") 
        .first()
        .last_data_date) 
        log.info(f"LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}: {last_modifiedon_value} ")
except Exception as ex:
    log.error(f"GET LAST VALUE CHECKPOINT {DST_CATALOG}.{DST_SCHEMA}.{TABLE_NAME_CHECKPOINT} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM {SRC_FULL_TABLE_NAME}")
    
    # Verificar si la tabla existe
    try:
        table_exists = spark.catalog.tableExists(SRC_FULL_TABLE_NAME)
    except Exception as table_check_ex:
        log.warning(f"Error checking table existence: {table_check_ex}")
        table_exists = False
    
    if not table_exists:
        log.warning(f"TABLE {SRC_FULL_TABLE_NAME} DOES NOT EXIST")
        log.info(f"PROCESS FINISHED SUCCESSFULLY - NO DATA TO PROCESS")
        log.close()
        dbutils.notebook.exit(json.dumps({
            "status": "success",
            "message": f"Source table {SRC_FULL_TABLE_NAME} not found - no data to process",
            "table_name": SRC_FULL_TABLE_NAME,
            "rows_processed": 0,
            "mode": MODE
        }))

    if MODE == "Incremental":
        log.info(f"MODE: {MODE}")
        
        # Se lee de la tabla origen antes de cualquier mapeo.
        df_source = spark.sql(f"SELECT * FROM {SRC_FULL_TABLE_NAME} WHERE {INCREMENTAL_FIELD} >= '{last_modifiedon_value}'")
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE INCREMENTAL - Getting data since checkpoint: {last_modifiedon_value}")

        # Esto se hace ANTES de la lógica de duplicados para que los nombres de las PKs sean correctos.
        if APPLY_MAPPING.lower() == "true" and FIELD_MAPPING:
            log.info("Applying field mapping transformation before deduplication")
            select_cols = []
            for raw_field, silver_field, silver_type in FIELD_MAPPING:
                if raw_field in df_source.columns:
                    if silver_type.startswith("decimal"):
                        select_cols.append(regexp_replace(col(raw_field), ",", "").cast(silver_type).alias(silver_field))
                    else:
                        select_cols.append(col(raw_field).cast(silver_type).alias(silver_field))
                else:
                    log.warning(f"Field {raw_field} not found in source data - skipping")
            # Conservar columnas técnicas de bronze para deduplicación y merge
            mapped_silver_names = {silver_field for _, silver_field, _ in FIELD_MAPPING}
            for tech_col in ["process_date", "row_hash", "audit_creation_date", "audit_modification_date"]:
                if tech_col in df_source.columns and tech_col not in mapped_silver_names:
                    select_cols.append(col(tech_col))
            df_source = df_source.select(*select_cols)
            log.info("Transformation applied successfully.")
        
    elif MODE == 'ByDate':
        log.info(f"MODE: {MODE}")
        if not DATE_INI or not DATE_FIN or DATE_INI == 'null' or DATE_FIN == 'null':
            raise ValueError("DATE_INI AND DATE_FIN MUST BE PROVIDED FOR MODE 'ByDate'")
        DATE_INI_NORM = DATE_INI if ' ' in DATE_INI.strip() else f"{DATE_INI.strip()} 00:00:00"
        DATE_FIN_NORM = DATE_FIN if ' ' in DATE_FIN.strip() else f"{DATE_FIN.strip()} 23:59:59"
        df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME} where {INCREMENTAL_FIELD} BETWEEN '{DATE_INI_NORM}' and '{DATE_FIN_NORM}'")
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} DATE_INI: {DATE_INI_NORM} DATE_FIN: {DATE_FIN_NORM}")

    elif MODE == "Full":
        log.info(f"MODE: {MODE}")
        df_source = spark.sql(f"select * from {SRC_FULL_TABLE_NAME}") 
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE FULL")

    # Aplicar mapeo para los modos 'ByDate' y 'Full'
    if MODE != "Incremental" and APPLY_MAPPING.lower() == "true" and FIELD_MAPPING:
        log.info("Applying field mapping transformation")
        select_cols = []
        for raw_field, silver_field, silver_type in FIELD_MAPPING:
            if raw_field in df_source.columns:
                if silver_type.startswith("decimal"):
                    select_cols.append(regexp_replace(col(raw_field), ",", "").cast(silver_type).alias(silver_field))
                else:
                    select_cols.append(col(raw_field).cast(silver_type).alias(silver_field))
            else:
                log.warning(f"Field {raw_field} not found in source data - skipping")
        # Conservar columnas técnicas de bronze para deduplicación y merge
        mapped_silver_names = {silver_field for _, silver_field, _ in FIELD_MAPPING}
        for tech_col in ["process_date", "row_hash", "audit_creation_date", "audit_modification_date"]:
            if tech_col in df_source.columns and tech_col not in mapped_silver_names:
                select_cols.append(col(tech_col))
        df_source = df_source.select(*select_cols)
        log.info("Transformation applied successfully.")

    # Deduplicación por MAX(process_date) por PK - se aplica en todos los modos
    if LST_KEY and LST_KEY != [""]:
        if "process_date" in df_source.columns:
            from pyspark.sql.window import Window
            log.info(f"Applying deduplication by MAX(process_date) per PK {LST_KEY} - MODE: {MODE}")
            window_cols = [col("process_date").desc()]
            if INCREMENTAL_FIELD in df_source.columns and INCREMENTAL_FIELD != "process_date":
                window_cols.append(col(INCREMENTAL_FIELD).desc())
            window_spec = Window.partitionBy(*LST_KEY).orderBy(*window_cols)
            df_source = df_source.withColumn("rn", row_number().over(window_spec))
            df_source = df_source.filter("rn = 1").drop("rn")
            log.info("Deduplication by MAX(process_date) complete.")
        else:
            log.warning("Column 'process_date' not found in source data - skipping deduplication by process_date")

    log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR IN READ FILES {SRC_FULL_TABLE_NAME} --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data 

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    if LOAD_PROFILE == "historical":
        df_schema = playtech_prepare_historical_df(df_source.limit(1))
    else:
        df_schema = playtech_prepare_incremental_df(df_source.limit(1))
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_schema, CDF=True)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write Destination Table

# COMMAND ----------

if df_source.limit(1).count() == 0:
    log.info(f"NO DATA FOUND FOR {DST_FULL_TABLE_NAME} - Skipping write and checkpoint")
else:
    try:
        df_raw_nr = df_source.count()
        log.info(f"NUMBER OF RAWS IN DATAFRAME: {df_raw_nr}")
        if df_raw_nr == 0:
            log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
        elif  df_raw_nr > 0:
            log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")  
            #Insert data
            if LST_KEY not in [[], ['']]:
                
                cleaned_keys = []
                for key in LST_KEY:
                    clean_key = clean_column_name(key)
                    cleaned_keys.append(clean_key)
                
                log.info(f"Insert con keys: {LST_KEY}")
                if LOAD_PROFILE == "historical":
                    playtech_merge_data_uc_historical(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
                else:
                    playtech_merge_data_uc_incremental(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
            log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")      
            #Actualización Tabla Checkpint 
            if MODE != 'ByDate':
                log.info(f"SELECT LAST VALUES: {DST_FULL_TABLE_NAME}")
                # Leer la tabla directamente desde Unity Catalog
                df_table = spark.table(DST_FULL_TABLE_NAME)
                
                # Si se aplicó mapeo, buscar el nombre del campo incremental transformado
                incremental_field_dest = INCREMENTAL_FIELD
                if APPLY_MAPPING.lower() == "true" and FIELD_MAPPING:
                    for raw_field, silver_field, _ in FIELD_MAPPING:
                        if raw_field == INCREMENTAL_FIELD:
                            incremental_field_dest = silver_field
                            log.info(f"Using mapped incremental field for checkpoint: {INCREMENTAL_FIELD} -> {incremental_field_dest}")
                            break
                
                # Obtener valores máximos
                agg_df = df_table.agg(
                    max(incremental_field_dest).alias("max_modifiedon"),
                    max(PRIMARY_KEY).alias("max_id")
                )
                row = agg_df.first()
                last_modifiedon = row["max_modifiedon"]
                last_id = row["max_id"]
                
                log.info(f"MAX MODIFIEDON: {last_modifiedon} | MAX ID: {last_id}")
                log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
                functions_delta.register_checkpoint(spark=spark,catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT, table_name_control= TABLE_NAME_CHECKPOINT,
                                                    source_name= SRC_FULL_TABLE_NAME,
                                                    schema_name= DST_SCHEMA,
                                                    table_name= DST_TABLE,
                                                    last_id= last_id,
                                                    last_data_date= last_modifiedon,
                                                    column_name_data_date= incremental_field_dest,  
                                                    load_type= MODE,
                                                    type_key =f"Por columna {incremental_field_dest}")  
                log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")     
    except Exception as ex:
        log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
        raise ex

# COMMAND ----------

log.close()
