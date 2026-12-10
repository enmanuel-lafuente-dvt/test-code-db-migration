# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta
from delta.tables import DeltaTable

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
ROOT_PATH= f"{ROOT_PATH_LOGS}/enrch/aadd/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration
# MAGIC

# COMMAND ----------

# Catalogos utilizados 
ENRICH_CATALOG= f"{CATALOG_PREFIX}enrch_products"
PRE_ENRICH_CATALOG= f"{CATALOG_PREFIX}pre_enrch_codata"
DYNAMIC_CSS_CATALOG= f"{CATALOG_PREFIX}stnd_dynamics"

STND_MADRID_CATALOG= f"{CATALOG_PREFIX}stnd_bgt_madrid"
STND_VALENCIA_CATALOG= f"{CATALOG_PREFIX}stnd_bgt_valencia"
STND_VICTORIA_CATALOG= f"{CATALOG_PREFIX}stnd_bgt_victoria"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}enrch_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_promotion"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["id_system","src_promotion_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table
# MAGIC

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_promotion BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        id_system INTEGER,
        src_promotion_id INTEGER,
        promotion_name STRING,
        cod_currency STRING,
        amount DECIMAL(19,2),
        date_start TIMESTAMP,
        date_end TIMESTAMP,
        bonus_type_id INTEGER,
        cod_bonus_type STRING,
        hashcode STRING,
        insert_date TIMESTAMP,
        update_date TIMESTAMP
    )
    USING DELTA
    CLUSTER BY AUTO
    TBLPROPERTIES (
        delta.enableChangeDataFeed = false,
        delta.autoOptimize.optimizeWrite = true,
        delta.autoOptimize.autoCompact = true
    )
    """) 

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Creation of Unknown Promo and Reto Codere
# MAGIC

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("promotion_name", StringType(), True),
        StructField("cod_currency", StringType(), True),
        StructField("amount", IntegerType(), True),  
        StructField("date_start", TimestampType(), True),
        StructField("date_end", TimestampType(), True)
    ])

    
    row = [
        # Creación de Nodo desconocido : 
        ('Sin Promoción','N/A',0,datetime(1900, 1, 1, 0, 0, 0),datetime(1900, 1, 1, 0, 0, 0)),
        # Dato de Reto Codere : 
        ('RETO CODERE','EUR',0,datetime(1900, 1, 1, 0, 0, 0),datetime(1900, 1, 1, 0, 0, 0))
    ]
    
    df_fixed = spark.createDataFrame(row, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Traduccion

# COMMAND ----------

# DBTITLE 1,Madrid
try:
    log.info("PROMOCION Madrid")
    query = spark.sql(f"""
        select 
              3 as id_system
            , bo.bo_BonusOfferId as src_promotion_id
            , UPPER(bo.bo_Name) as promotion_name
            , bo.bo_CurrencyISOCode as cod_currency
            , cast(bo.bo_SingleAmount/100.0  AS DECIMAL(19,2)) as amount
            , bo.bo_ValidFrom as date_start
            , bo.bo_ValidTo as date_end
            , bo.bo_BonusTypeNr as bonus_type_id
            , bt.bt_EKey as cod_bonus_type
        from {STND_MADRID_CATALOG}.madrid_bonusservice.bonusoffers AS bo
        left join {STND_MADRID_CATALOG}.madrid_bonusservice._bonustypes as bt  
           on bt.bt_BonusTypeId = bo.bo_BonusTypeNr
        order by bo.bo_BonusOfferId

    """)
    query.createOrReplaceTempView("cache_madrid")
    log.info("FINISH GENERATE CACHE TABLE FOR MADRID")
except Exception as ex:
    log.error(f"ERROR CREATING CACHE FOR LICENCE: MADRID --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Valencia
try:
    log.info("PROMOCION Valencia")
    query = spark.sql(f"""
        select 
            1 as id_system
            , bo.bo_BonusOfferId as src_promotion_id	
            , UPPER(bo.bo_Name) as promotion_name
            , bo.bo_CurrencyISOCode as cod_currency
            , cast(bo.bo_SingleAmount/100.0  AS DECIMAL(19,2)) as amount
            , bo.bo_ValidFrom as date_start
            , bo.bo_ValidTo as date_end
            , bo.bo_BonusTypeNr as bonus_type_id
            , bt.bt_EKey as cod_bonus_type
        from {STND_VALENCIA_CATALOG}.valencia_bonusservice.bonusoffers as bo 
        left join {STND_VALENCIA_CATALOG}.valencia_bonusservice._bonustypes as bt 
            on bt.bt_BonusTypeId = bo.bo_BonusTypeNr
        order by bo.bo_BonusOfferId
    
        """)
    query.createOrReplaceTempView("cache_valencia")
    log.info("FINISH GENERATE CACHE TABLE FOR valencia")
except Exception as ex:
    log.error(f"ERROR CREATING CACHE FOR LICENCE: valencia --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Victoria
try:
    log.info("PROMOCION Victoria")
    query = spark.sql(f"""
        select 
            2 as id_system
            , bo.bo_BonusOfferId as src_promotion_id	
            , UPPER(bo.bo_Name) as promotion_name
            , bo.bo_CurrencyISOCode as cod_currency
            , cast(bo.bo_SingleAmount/100.0  AS DECIMAL(19,2)) as amount
            , bo.bo_ValidFrom as date_start
            , bo.bo_ValidTo as date_end
            , bo.bo_BonusTypeNr as bonus_type_id
            , bt.bt_EKey as cod_bonus_type
        from {STND_VICTORIA_CATALOG}.victoria_bonusservice.bonusoffers as bo 
        left join {STND_VICTORIA_CATALOG}.victoria_bonusservice._bonustypes as bt 
            on bt.bt_BonusTypeId = bo.bo_BonusTypeNr
        order by bo.bo_BonusOfferId
            """)
    query.createOrReplaceTempView("cache_victoria")
    log.info("FINISH GENERATE CACHE TABLE FOR victoria")
except Exception as ex:
    log.error(f"ERROR CREATING CACHE FOR LICENCE: victoria --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Union

# COMMAND ----------

try:
    log.info(f"START CREATING TEMPVIEW")
        
    query = spark.sql(f"""
        SELECT * FROM cache_valencia
        UNION ALL
        SELECT * FROM cache_madrid
        UNION ALL
        SELECT * FROM cache_victoria
    """)
    query.createOrReplaceTempView("vtraduccionpromocion")
    log.info(f"FINISH TEMPVIEW CREATED ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC # Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    df_result = spark.table("vtraduccionpromocion") 
    # Aplicamos función para crear las columnas de auditoría
    df_audit = functions_delta.add_audit_columns(spark, df_result)
    log.info(f"FINISH - Audit columns added successfully")
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Destination Table

# COMMAND ----------

try:
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_audit, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR MERGING DATAFRAMES AND ADDING AUDIT COLUMNS --> {e}")
    raise

# COMMAND ----------

# Eliminar vistas temporales
spark.catalog.dropTempView("cache_valencia")
spark.catalog.dropTempView("cache_madrid")
spark.catalog.dropTempView("cache_victoria")
spark.catalog.dropTempView("vtraduccionpromocion")
# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
