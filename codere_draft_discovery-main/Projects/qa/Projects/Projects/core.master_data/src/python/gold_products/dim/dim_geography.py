# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp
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
SILVER_DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_geography"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["src_city_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_geography BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        country STRING,
        cod_country STRING,
        region STRING,
        province STRING,
        city STRING,
        src_city_id STRING,
        src_province_id STRING,
        src_region_id STRING,
        src_country_id STRING,
        is_deleted INT,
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
# MAGIC ## Static data aggregation

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("country", StringType(), True),
        StructField("region", StringType(), True),
        StructField("province", StringType(), True),
        StructField("city", StringType(), True),
        StructField("src_city_id", StringType(), True),					
        StructField("src_province_id", StringType(), True),
        StructField("src_region_id", StringType(), True),
        StructField("src_country_id", StringType(), True),
        StructField("is_deleted", IntegerType(), False)
    ])

    #el primer dato es la agregacion de geografia desconocida 
    row_desconocido = [
         ('DESCONOCIDO','DESCONOCIDO','DESCONOCIDO','DESCONOCIDA','00000000-0000-0000-0000-000000000000', None,None,None,0)
    ]

    df_fixed = spark.createDataFrame(row_desconocido, schema=schema)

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
        select distinct
            CAST(pais.iav_name AS STRING) as country,
            pais.iav_iso3 AS cod_country, 
            CAST(regn.iav_name AS STRING) as region, 
            CAST(prov.iav_name AS STRING) as province, 
            CAST(city.iav_name AS STRING) as city,                               
            UPPER(city.iav_ciudadId) as src_city_id,
            UPPER(prov.iav_provinciaId) as src_province_id,
            UPPER(regn.iav_regionId) as src_region_id,
            UPPER(pais.iav_paisId) as src_country_id,
            0 as is_deleted
        from {SILVER_DYNAMIC_CATALOG}.css.iav_ciudad as city
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_provincia as prov 
            on (city.iav_provinciaid = prov.iav_provinciaid)
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_region as regn 
            on (regn.iav_regionid = city.iav_regionid)
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_pais as pais 
            on (pais.iav_paisId = city.iav_paisId)
    """)
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Final Table and Add Audit Column

# COMMAND ----------

try:
    log.info(f"JOIN WITH THE UNKNOWN PARTNER ROW")
    df_union = df_fixed.unionByName(first_data, allowMissingColumns=True)
    #Agregacion de las columnas de Auditoria 
    df_final = functions_delta.add_audit_columns(spark, df_union)
except Exception as ex:
    log.error(f"ERROR JOIN WITH THE UNKNOWN PARTNER ROW AND ADD AUDIT COLUMNS --> {ex}")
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
