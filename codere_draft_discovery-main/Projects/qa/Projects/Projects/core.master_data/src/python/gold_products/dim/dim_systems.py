# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, BooleanType, DateType, LongType
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta
from pyspark.sql import functions as F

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
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration
# MAGIC

# COMMAND ----------

# Catalogos utilizados 
SILVER_DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging" 

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA="sportbook" # Esquema de destino
DST_TABLE = "dim_systems"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ["id_system","system","src_system_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table 

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        id_system BIGINT, 
        system STRING,
        src_system_id STRING,
        cod_system STRING,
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
# MAGIC ## Agregacion de datos estaticos 

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
    schema = StructType([
        StructField("id_system", LongType(), True),
        StructField("system", StringType(), True),
        StructField("src_system_id", StringType(), True),
        StructField("cod_system", StringType(), True)
    ])

    data_fixed = [
         (0,"Desconocido","00000000-0000-0000-0000-000000000000","ALL") \
        ,(1,"Valencia","62E670FA-0366-E411-9401-0050569B444D","VAL_BGT") \
        ,(2,"PaisVasco","3D6108E9-0F66-E411-9401-0050569B444D","VIC_BGT") \
        ,(3,"Madrid","639DB932-12B2-E411-9405-0050568965B0","MAD_BGT") \
        ,(9,"Promo Colombia","F24D612F-D146-E711-9431-005056B435B1","PROCOL_BGT") \
        ,(10,"Slot Mexico","6791D20A-9599-E911-A970-000D3A389769","WIGOS_MEX") \
        ,(4,"CDR",None,"ONLINE_BGT") \
        ,(5,"Sistema Global de Apuestas",None,None) \
        ,(6,"Italia",None,None) \
        ,(7,"Space Argentina",None,None) \
        ,(8,"Maquina Recreativa",None,None) \
        ,(12,"Aspire",None,"GREENPLAY") \
        ,(13,"Mexico Online Playtech",None,"MX_PLAYTECH")
    ]

    df_fixed = spark.createDataFrame(data_fixed, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying Data

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME")
    first_data = spark.sql(f"""
        SELECT 
            s.iav_name as system      
            ,UPPER(s.iav_sistemaid) as src_system_id
            ,r.src_system_cd as cod_system
        FROM {SILVER_DYNAMIC_CATALOG}.css.iav_sistema as s 
        LEFT JOIN {SILVER_STAGING_CATALOG}.config.system_root as r
            on (r.src_system_dyn_css_id = s.iav_sistemaid)
        ORDER BY s.Createdon	
    """) 
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Audit Column and Insert fixed Data

# COMMAND ----------

try:
    # Unimos con los datos fijos
    df_union = first_data.alias("data").join(
        df_fixed.alias("fixed"),
        on="system",
        how="left"
    ).select(
        F.col("fixed.id_system"),
        F.col("data.system"),
        F.col("data.src_system_id"),
        F.coalesce(F.col("fixed.cod_system"), F.col("data.cod_system")).alias("cod_system")
    )

    # Agregacion de las columnas de Auditoria 
    df_final = functions_delta.add_audit_columns(spark, df_union)
except Exception as ex:
    log.error(f"ERROR IN THE AGGREGATION OF AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex      

# COMMAND ----------

# MAGIC %md
# MAGIC ##Write table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex       

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
