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
DST_TABLE = "aux_bgt_customer_num_document"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["num_document","customercard_node_id","system_id"]

# Crear schema auxiliar si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tablas temporales de runs anteriores
for step in ["madrid", "valencia", "victoria", "union"]:
    spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Returning the set of available NIFs

# COMMAND ----------

# MAGIC %md
# MAGIC ###madrid

# COMMAND ----------

try:
    log.info("START PROCESS") 

    AUX_MADRID = f"{DST_CATALOG}.etl.aux_{DST_TABLE}_madrid"

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX_MADRID} AS
            select 
                pv_CreationTimestamp as registration_num_document_date, --fecharegistronif,
                di_DefaultTranslation as num_document, --nif, 
                pv_NodesNr as customercard_node_id, --codnodo,
                3 as system_id --sistema 
            from
            (
                select 
                    pv.pv_CreationTimestamp as pv_CreationTimestamp
                    ,CAST(di.di_DefaultTranslation AS STRING) as di_DefaultTranslation
                    ,pv.pv_NodesNr
                from {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues AS pv 
                join {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions AS p
                    on( pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId 
                    and p.p_Key = 'Account_NIFNIE'
                    and p.p_ParameterGroupDefinitionsNr = 1500
                    )
                join {SILVER_MADRID_CATALOG}.madrid_userservice.dictionaryentries AS di
                    on( di.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr)
            )t
            where TRY_CAST(pv_NodesNr AS BIGINT) IS NOT NULL
            and LEN(di_DefaultTranslation) > 0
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

    AUX_VALENCIA = f"{DST_CATALOG}.etl.aux_{DST_TABLE}_valencia"

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX_VALENCIA} AS
            select 
                from_utc_timestamp(pv_CreationTimestamp, 'Europe/Madrid') as registration_num_document_date, --fecharegistronif,
                di_DefaultTranslation as num_document, --nif, 
                pv_NodesNr as customercard_node_id, --codnodo,
                1 as system_id --sistema 
            from
            (
                select 
                    pv.pv_CreationTimestamp as pv_CreationTimestamp
                    ,CAST(di.di_DefaultTranslation AS STRING) as di_DefaultTranslation
                    ,pv.pv_NodesNr
                from {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparametervalues AS pv
                join {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparameterdefinitions AS p
                    on( pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId 
                    and p.p_Key = 'Account_NIFNIE'
                    and p.p_ParameterGroupDefinitionsNr = 1500
                    )
                join {SILVER_VALENCIA_CATALOG}.valencia_userservice.dictionaryentries AS di
                    on( di.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr)
            ) t
            where TRY_CAST(pv_NodesNr AS BIGINT) IS NOT NULL
            and LEN(di_DefaultTranslation) > 0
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

    AUX_VICTORIA = f"{DST_CATALOG}.etl.aux_{DST_TABLE}_victoria"

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX_VICTORIA} AS
            select 
                pv_CreationTimestamp as registration_num_document_date, --fecharegistronif,
                di_DefaultTranslation as num_document, --nif,  
                pv_NodesNr as customercard_node_id, --codnodo,
                2 as system_id 
            from
            (
                select 
                    pv.pv_CreationTimestamp as pv_CreationTimestamp
                    ,CAST(di.di_DefaultTranslation AS STRING) as di_DefaultTranslation
                    ,pv.pv_NodesNr
                from {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparametervalues as pv
                join {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparameterdefinitions as p
                    on( pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId 
                    and p.p_Key = 'Account_NIFNIE'
                    and p.p_ParameterGroupDefinitionsNr = 1500
                    )
                join {SILVER_VICTORIA_CATALOG}.victoria_userservice.dictionaryentries as di
                    on( di.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr)
            )t
            where TRY_CAST(pv_NodesNr AS BIGINT) IS NOT NULL
            and LEN(di_DefaultTranslation) > 0
    """)

    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Union

# COMMAND ----------

try:
    log.info("GENERATING UNION OF DATA")

    AUX_UNION = f"{DST_CATALOG}.etl.aux_{DST_TABLE}_union"
        
    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX_UNION} AS
        SELECT * FROM {AUX_MADRID}
        UNION ALL
        SELECT * FROM {AUX_VICTORIA}
        UNION ALL
        SELECT * FROM {AUX_VALENCIA}
    """)

    log.info("DATA UNION PROCESS COMPLETED")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Keeping new values

# COMMAND ----------

try:
    log.info("KEEPING ONLY NEW DATA")

    # Check if the table exists
    if spark.catalog.tableExists(f"{DST_FULL_TABLE_NAME}"):
        log.info(f"CONTRASTING WITH THE FINAL TABLE {DST_FULL_TABLE_NAME}")
        query = f"""
            select  u.registration_num_document_date,
                    u.num_document,
                    u.customercard_node_id,
                    u.system_id
            from {AUX_UNION} as u
            left join {DST_FULL_TABLE_NAME} as dest
            on (u.registration_num_document_date = dest.registration_num_document_date
                and u.num_document = dest.num_document
                and u.customercard_node_id = dest.customercard_node_id
                and u.system_id = dest.system_id)
            where dest.num_document is null
                and dest.customercard_node_id is null
                and dest.system_id is null
        """

        spark.sql(f"CREATE OR REPLACE TABLE {AUX_UNION} AS {query}")
        log.info(f"NEW ROWS COUNT: {spark.table(AUX_UNION).count()}")
        log.info("COMPARISON FINISHED")

    else : 
        log.info(f"CURRENTLY THE TABLE {DST_FULL_TABLE_NAME} DOES NOT EXIST")
except Exception as e:
    log.error(f"ERROR : {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    df_final = spark.table(AUX_UNION) 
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