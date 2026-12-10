# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp, lit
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
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Catalogos utilizados 
SILVER_DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics" #.css

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA="sportbook" # Esquema de destino
DST_TABLE = "dim_license"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ["src_license_id","license"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_license BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        id_system INT,
        system STRING,
        src_license_id STRING,
        license STRING,
        cod_status INT,
        status STRING,
        license_node_id INT,
        partnership_sap_code STRING,
        partnership_sap STRING,
        is_online INT,
        country STRING,
        cod_country STRING,
        cod_country_iso_2 STRING,
        num_country_iso BIGINT,
        cod_currency_iso STRING,
        num_currency_iso INT,
        time_zone INT,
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
# MAGIC ## Create Schema

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("id_system",IntegerType(), True),
        StructField("system",StringType(), True),
        StructField("src_license_id",StringType(),  True),
        StructField("license",StringType(), True),
        StructField("cod_status",IntegerType(), True),
        StructField("status",StringType(), True),
        StructField("license_node_id",IntegerType(), True),
        StructField("partnership_sap_code",StringType(), True),
        StructField("partnership_sap",StringType(), True),
        StructField("is_online",IntegerType(), True),
        StructField("country",StringType(), True),
        StructField("cod_country",StringType(), True),
        StructField("cod_country_iso_2",StringType(), True),
        StructField("num_country_iso",LongType(), True),
        StructField("cod_currency_iso",StringType(), True),
        StructField("num_currency_iso",IntegerType(), True),
        StructField("time_zone",IntegerType(), True)
    ])
        
        
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ## Agregacion de datos estaticos 

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FIXED  ")

    data_fixed = [
        (
            0,                
            "Desconocido",    
            "00000000-0000-0000-0000-000000000000", 
            "Desconocido",    
            -1,               
            "Desconocido",    
            -1,               
            "N/A",            
            "Desconocido",    
            None,             
            "Desconocido",             
            None,             
            None,             
            None,             
            None,             
            None,             
            None              
        )
    ]

    df_fixed = spark.createDataFrame(data_fixed, schema=schema)

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED  --> {ex}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying Data

# COMMAND ----------

try:
    log.info(f"START QUERYING DATA")
    
    first_data = spark.sql(f"""
            SELECT
                case when UPPER(prtnr.iav_sistemaId) = '639DB932-12B2-E411-9405-0050568965B0'  then 3
                    when UPPER(prtnr.iav_sistemaId) = '62E670FA-0366-E411-9401-0050569B444D'  then 1
                    when UPPER(prtnr.iav_sistemaId) = '3D6108E9-0F66-E411-9401-0050569B444D'  then 2
                else 0 end AS id_system
                ,s.iav_name AS system
                ,UPPER(prtnr.iav_partnerid) AS src_license_id
                ,prtnr.iav_name AS license
                ,CAST(prtnr.StatusCode AS INT) AS cod_status
                ,CAST(sts.StatusCode_name AS STRING) AS status 
                ,CAST(prtnr.iav_nodobgtid AS INT) AS license_node_id
                ,prtnr.iav_coderesocietycode AS partnership_sap_code
                ,prtnr.iav_coderesocietyname AS partnership_sap
                ,case when prtnr.iav_partnertype = 2 then 1 else 0 end AS is_online
                ,CAST(pa.iav_name AS STRING) AS country
                ,pa.iav_iso2 AS cod_country_iso_2
                ,pa.iav_iso3 AS cod_country
                ,pa.iav_ison AS num_country_iso
            FROM {SILVER_DYNAMIC_CATALOG}.css.iav_partner as prtnr 
            LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_sistema as s 
                on (prtnr.iav_sistemaId = s.iav_sistemaId)
            LEFT OUTER JOIN 
                (SELECT AttributeValue as StatusCode, 
                        Value as StatusCode_name 
                        FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap
                        WHERE ObjectTypeCode = 'account' 
                        and AttributeName= 'statuscode') 
                as sts   
                on (prtnr.StatusCode = sts.StatusCode)
            LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_pais as pa  
                on( pa.iav_paisid = prtnr.iav_paisid )
            WHERE prtnr.iav_name <> 'Promo Colombia'
            order by src_license_id 
        """) 

    log.info(f"FINISH DATA FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR QUERYING DATA FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Dataframe and Add Audit Column

# COMMAND ----------

try:
    log.info("MERGE WITH UNKNOWN PARTNER ROW")
    df_union = df_fixed.unionByName(first_data, allowMissingColumns=True)

    log.info("ADDING AUDIT COLUMNS TO MAIN")
    df_final = functions_delta.add_audit_columns(spark, df_union)
    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR MERGING DATAFRAMES AND ADDING AUDIT COLUMNS --> {ex}")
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
    log.error(f"ERROR IN WRITE DATA IN TABLE --> {ex}")
    raise ex       

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
