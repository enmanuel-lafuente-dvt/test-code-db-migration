# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp, lit, col
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/trader/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration
# MAGIC

# COMMAND ----------

# Catalogos utilizados 
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"
DYNAMIC_CSS_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "trader" # Esquema de destino
DST_TABLE = "annotations_genbet"  # Nombre de tabla destino   
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["genbet_id","cust_casino_id"]

# Parámetros de tablas temporales (prefijo aux_)
TMP = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Crear schema si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tabla temporal de ejecuciones anteriores
spark.sql(f"DROP TABLE IF EXISTS {TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##File Reading

# COMMAND ----------

try:
    log.info("READING CSV: Anotaciones_GenBet")
    df_csv = (
        spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", "false")
        .option("sep", ",")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_records")
        .load(f"/Volumes/{CATALOG_PREFIX}landing_area/traders/analisis_clientes/anotaciones_genbet/Anotaciones_GenBet.csv")
    )

    log.info("CHECKING THAT ARE NO CORRUPT DATA IN THE CSV")
    if "_corrupt_records" in df_csv.columns:
        log.warning("THERE ARE VALUES CONSIDERED CORRUPT IN THE CSV READING")
        df_csv.select('_corrupt_records').show(truncate=False)

    display(df_csv)
    log.info("FINISHED READING DATA FROM CSV")
except Exception as ex:
    log.error(f"ERROR READING THE FILE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Column Handling

# COMMAND ----------

try:
    log.info("COLUMNS CONVERTED TO LOWERCASE")
    for col in df_csv.columns:
        df_csv = df_csv.withColumnRenamed(col, col.lower())

    # new definitions for column names:
    rename_map = {
       "genbetid":"genbet_id",
       "fechacreacionanotacion":"creation_annotations_date",
       "fechaactualizacionanotacion":"update_annotations_date",
       "codanotacion":"cod_annotations",
       "descripcionanotacion":"annotations_description"
    }

    log.info("APPLY MANUAL RENAMES TO NEW DEFINITIONS")
    for old_name, new_name in rename_map.items():
        if old_name in df_csv.columns:
            df_csv = df_csv.withColumnRenamed(old_name, new_name)

    # Materializar DataFrame en tabla temporal
    df_csv.createOrReplaceTempView("_tmp_anotaciones_genbet")
    spark.sql(f"CREATE OR REPLACE TABLE {TMP} AS SELECT * FROM _tmp_anotaciones_genbet")
    spark.catalog.dropTempView("_tmp_anotaciones_genbet")
    log.info("FINISHED APPLYING MANUAL RENAMES")
except Exception as ex:
    log.error(f"ERROR RENAMING COLUMNS --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Add Active Nodes Data

# COMMAND ----------

try:
    log.info("ADDING DATA FROM actives_nodes_mx")
    query = spark.sql(f"""  
      SELECT 
        df.*
        ,active.cust_casino_id
        ,active.username 
        ,active.casino_code 
        ,active.casino_name 
        ,active.customer_system_id
        ,active.customer_node_id
      FROM {TMP} as df
      LEFT JOIN {SILVER_STAGING_CATALOG}.playtech.playtech_actives_nodes_mx as active
      ON (df.genbet_id = active.cust_bet_id)
    """)    
    query.createOrReplaceTempView("_tmp_anotaciones_genbet")
    spark.sql(f"CREATE OR REPLACE TABLE {TMP} AS SELECT * FROM _tmp_anotaciones_genbet")
    spark.catalog.dropTempView("_tmp_anotaciones_genbet")
    
    log.info("DATA FROM actives_nodes_mx ADDED")
except Exception as e:
    log.error(f"ERROR ADDING actives_nodes_mx DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Add Audit Column

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    data_view = spark.table(f"{TMP}") 
    #Agregacion de las columnas de Auditoria 
    df_final = functions_delta.add_audit_columns(spark, data_view)
    log.info(f"FINISH - Audit columns added successfully")
except Exception as ex:
    log.error(f"ERROR JOIN WITH THE UNKNOWN PARTNER ROW AND ADD AUDIT COLUMNS --> {ex}")
    raise ex     

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Destination Table

# COMMAND ----------

try:
    log.info(f"START - Create table if not exists {DST_FULL_TABLE_NAME}")
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    log.info(f"FINISH - Table {DST_FULL_TABLE_NAME} created or already exists")
except Exception as e:
    log.error(f"ERROR creating table {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    # Usar MERGE para actualizar registros existentes
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# Limpiar tabla temporal
spark.sql(f"DROP TABLE IF EXISTS {TMP}")
# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()