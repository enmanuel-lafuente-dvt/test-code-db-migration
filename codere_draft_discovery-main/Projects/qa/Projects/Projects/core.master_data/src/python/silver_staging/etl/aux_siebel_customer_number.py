# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, BooleanType, DateType, LongType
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
# MAGIC

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/etl/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Catalogos utilizados 
DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "etl" # Esquema de destino
DST_TABLE = "aux_siebel_customer_number"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["customercard_node_id","system_id"]

# Crear schema auxiliar si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Prefijo para todas las tablas temporales
AUX = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Borrar tablas temporales de runs anteriores
for step in ["madrid_sc", "valencia_sc", "victoria_sc", "result"]:
    spark.sql(f"DROP TABLE IF EXISTS {AUX}_{step}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Returning the set of available SIEBEL

# COMMAND ----------

# MAGIC %md
# MAGIC ###madrid

# COMMAND ----------

try:
    log.info("START PROCESS") 

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_madrid_sc AS
            SELECT 
                pv_CreationTimestamp as registration_siebel_customer_number_date
                ,CAST(t.di_DefaultTranslation AS STRING) as siebel_customer_number
                ,pv_NodesNr as customercard_node_id
                ,3 as system_id
            FROM
            (
                select 
                    pv.pv_CreationTimestamp
                    ,CAST(di.di_DefaultTranslation AS STRING) as di_DefaultTranslation
                    ,pv.pv_NodesNr
                FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues AS pv
                JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions AS p
                    ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId 
                    AND p.p_Key = 'ThirdPartyCustomerCardId' 
                    AND p.p_ParameterGroupDefinitionsNr = 20
                JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.dictionaryentries AS di
                    ON di.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
            ) t
            WHERE TRY_CAST(pv_NodesNr AS BIGINT) IS NOT NULL
            AND LEN(di_DefaultTranslation) > 0
    """)

    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###valencia

# COMMAND ----------

try:
    log.info("START PROCESS") 

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_valencia_sc AS
            SELECT 
                from_utc_timestamp(pv_CreationTimestamp, 'Europe/Madrid') as registration_siebel_customer_number_date
                ,di_DefaultTranslation as siebel_customer_number
                ,pv_NodesNr as customercard_node_id
                ,1 as system_id
            FROM
            (
                select 
                    pv.pv_CreationTimestamp
                    ,CAST(di.di_DefaultTranslation AS STRING) as di_DefaultTranslation
                    ,pv.pv_NodesNr
                FROM {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparametervalues AS pv
                JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparameterdefinitions AS p
                    ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId 
                    AND p.p_Key = 'ThirdPartyCustomerCardId' 
                    AND p.p_ParameterGroupDefinitionsNr = 20
                JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.dictionaryentries AS di
                    ON di.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
            ) t
            WHERE TRY_CAST(pv_NodesNr AS BIGINT) IS NOT NULL
            AND LEN(di_DefaultTranslation) > 0
    """)

    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###victoria

# COMMAND ----------

try:
    log.info("START PROCESS") 

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_victoria_sc AS
            SELECT 
                pv_CreationTimestamp as registration_siebel_customer_number_date
                ,di_DefaultTranslation as siebel_customer_number
                ,pv_NodesNr as customercard_node_id
                ,2 as system_id 
            FROM
            (
                select 
                    pv.pv_CreationTimestamp
                    ,CAST(di.di_DefaultTranslation AS STRING) as di_DefaultTranslation
                    ,pv.pv_NodesNr
                FROM {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparametervalues AS pv
                JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparameterdefinitions AS p
                    ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId 
                    AND p.p_Key = 'ThirdPartyCustomerCardId' 
                    AND p.p_ParameterGroupDefinitionsNr = 20
                JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.dictionaryentries AS di
                    ON di.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
            ) t
            WHERE TRY_CAST(pv_NodesNr AS BIGINT) IS NOT NULL
            AND LEN(di_DefaultTranslation) > 0
    """)

    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Union

# COMMAND ----------

try:
    log.info("GENERATING UNION OF DATA")
        
    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_result AS
        SELECT * FROM {AUX}_madrid_sc
        UNION ALL
        SELECT * FROM {AUX}_valencia_sc
        UNION ALL
        SELECT * FROM {AUX}_victoria_sc
    """)

    log.info("DATA UNION PROCESS COMPLETED")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    df_final = spark.table(AUX + "_result") 
    # Aplicamos función para crear las columnas de auditoría
    df_result = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH - Audit columns added successfully")
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Destination Table

# COMMAND ----------

try:
    log.info(f"START - Create table if not exists {DST_FULL_TABLE_NAME}")

    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_result)
    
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
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_result, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
