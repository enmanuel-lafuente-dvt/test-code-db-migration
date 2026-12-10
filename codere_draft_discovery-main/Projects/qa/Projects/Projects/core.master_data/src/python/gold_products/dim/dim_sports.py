# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from utils.logs import Log
from utils import functions_util, functions_delta
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType,StructField,LongType,StringType,BooleanType,IntegerType)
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
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos 
SPORTS_BGT_MAPPING = f"{CATALOG_PREFIX}silver_staging.bgt.sports_bgt_mapping"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_sports"  # Nombre de tabla destino 
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ###Create table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    tabla = spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
                id_sport INT,               --ID_DEPORTE 
                txt_sports STRING,          --TXT_DEPORTE 
                sport_cdon_type_code STRING,--COD_TIPO_JUEGO_CDON 
                txt_family STRING,          --TXT_FAMILIA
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
# MAGIC ## Creating Fixed Data 

# COMMAND ----------

try:
    log.info(f"START CREATE STATIC DATAFRAME")

    schema = StructType([
        StructField("id_sport",IntegerType(), True),
        StructField("txt_sports",StringType(), True),
        StructField("sport_cdon_type_code",StringType(), True),
        StructField("txt_family",StringType(), True)
    ])
        
    data_fixed = [
        (
            -2,
            'Multideporte',
            None,
            'Deporte'
        ),
        (
            -3,
            'PlayerProps',
            'ADC',
            'Deporte'
        )
    ]

    df_fixed = spark.createDataFrame(data_fixed, schema=schema)
    #display(df_fixed)
    log.info(f"FINISH CREATE STATIC DATAFRAME")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Adding fixed data to Table

# COMMAND ----------

try:
    log.info(f"ADDING STATIC DATA IF NOT EXISTS")
    
    delta_table = DeltaTable.forName(spark, DST_FULL_TABLE_NAME)
    
    df_fixed = functions_delta.add_audit_columns(spark, df_fixed)
    
    delta_table.alias("target").merge(
        df_fixed.alias("src"),
        "target.id_sport = src.id_sport"
    ).whenNotMatchedInsertAll().execute()

    log.info(f"FINISH ADDING STATIC DATA TO {DST_FULL_TABLE_NAME}")
    
except Exception as ex:
    log.error(f"ERROR ADDING STATIC DATA FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying data

# COMMAND ----------

try:
    log.info("GENERATING DATA QUERY")
    df_source  = spark.sql(f"""
        SELECT 
            dim_sport_id as id_sport, 
            dim_sport_name as txt_sports, 
            MAX(sport_cdon_type_code) as sport_cdon_type_code,
            familia as txt_family
        FROM {SPORTS_BGT_MAPPING}
        WHERE dim_sport_name IS NOT NULL
        GROUP BY dim_sport_id, dim_sport_name,txt_family
    """)
    log.info(f"FINISHED GENERATING QUERY")
    df_source.createOrReplaceTempView("vw_source")
except Exception as ex:
    log.error(f"ERROR GENERATING QUERY --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update of existing records by id

# COMMAND ----------

try:
    log.info("STEP 2: UPDATING EXISTING RECORDS BY ID")
    spark.catalog.refreshTable(DST_FULL_TABLE_NAME)
    
    df_update_por_id = spark.sql(f"""
        SELECT 
            src.id_sport,
            src.txt_sports,
            src.sport_cdon_type_code,
            src.txt_family
        FROM vw_source as src
        INNER JOIN {DST_FULL_TABLE_NAME} as dim 
            ON src.id_sport = dim.id_sport
        WHERE NOT (
            src.txt_sports <=> dim.txt_sports
            AND src.sport_cdon_type_code <=> dim.sport_cdon_type_code
            AND src.txt_family <=> dim.txt_family
        )
    """)

    count_update_id = df_update_por_id.count()
    log.info(f"STEP 2: RECORDS TO UPDATE: {count_update_id}")
    
    if count_update_id > 0:
        df_update_por_id = functions_delta.add_audit_columns(spark, df_update_por_id)
        
        delta_table = DeltaTable.forName(spark, DST_FULL_TABLE_NAME)
        
        delta_table.alias("target").merge(
            df_update_por_id.alias("src"),
            "target.id_sport = src.id_sport"
        ).whenMatchedUpdate(
            set={
                "txt_sports": "src.txt_sports",
                "sport_cdon_type_code": "src.sport_cdon_type_code",
                "txt_family": "src.txt_family"
            }
        ).execute()
        
        log.info(f"STEP 2: UPDATED {count_update_id} RECORDS")
    else:
        log.info("STEP 2: NO RECORDS TO UPDATE")

except Exception as ex:
    log.error(f"ERROR IN STEP 2 --> {ex}")
    raise ex


# COMMAND ----------

# MAGIC %md
# MAGIC ##Update of records that exist by name
# MAGIC

# COMMAND ----------

try:
    log.info("STEP 3: UPDATING RECORDS THAT EXIST BY NAME")
    spark.catalog.refreshTable(DST_FULL_TABLE_NAME)
    
    df_update_por_nombre = spark.sql(f"""
        SELECT 
            dim_nombre.id_sport,
            src.txt_sports,
            src.sport_cdon_type_code,
            src.txt_family
        FROM vw_source as src
        LEFT JOIN {DST_FULL_TABLE_NAME} as dim_id 
            ON src.id_sport = dim_id.id_sport
        INNER JOIN {DST_FULL_TABLE_NAME} as dim_nombre 
            ON src.txt_sports = dim_nombre.txt_sports
        WHERE dim_id.id_sport IS NULL
    """)
    
    count_update_nombre = df_update_por_nombre.count()
    log.info(f"STEP 3: RECORDS TO UPDATE (REUSE ID): {count_update_nombre}")
    
    if count_update_nombre > 0:
        df_update_por_nombre = functions_delta.add_audit_columns(spark, df_update_por_nombre)
        
        delta_table = DeltaTable.forName(spark, DST_FULL_TABLE_NAME)
        
        delta_table.alias("target").merge(
            df_update_por_nombre.alias("src"),
            "target.id_sport = src.id_sport"
        ).whenMatchedUpdate(
            set={
                "txt_sports": "src.txt_sports",
                "sport_cdon_type_code": "src.sport_cdon_type_code",
                "txt_family": "src.txt_family"
            }
        ).execute()
        
        log.info(f"STEP 3: UPDATED {count_update_nombre} RECORDS")
    else:
        log.info("STEP 3: NO RECORDS TO UPDATE")

except Exception as ex:
    log.error(f"ERROR IN STEP 3 --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Insert of new records

# COMMAND ----------

try:
    log.info("STEP 4: INSERTING NEW RECORDS")
    spark.catalog.refreshTable(DST_FULL_TABLE_NAME)
    
    df_insert = spark.sql(f"""
        SELECT 
            src.id_sport,
            src.txt_sports,
            src.sport_cdon_type_code,
            src.txt_family
        FROM vw_source as src
        LEFT JOIN {DST_FULL_TABLE_NAME} as dim_id 
            ON src.id_sport = dim_id.id_sport
        LEFT JOIN {DST_FULL_TABLE_NAME} as dim_nombre 
            ON src.txt_sports = dim_nombre.txt_sports
        WHERE dim_id.id_sport IS NULL
          AND dim_nombre.id_sport IS NULL
    """)

    count_insert = df_insert.count()
    log.info(f"STEP 4: RECORDS TO INSERT: {count_insert}")

    if count_insert > 0:
        df_insert = functions_delta.add_audit_columns(spark, df_insert)
        
        df_insert.write.format("delta").mode("append").saveAsTable(DST_FULL_TABLE_NAME)
        
        log.info(f"STEP 4: INSERTED {count_insert} RECORDS")
    else:
        log.info("STEP 4: NO RECORDS TO INSERT")

except Exception as ex:
    log.error(f"ERROR IN STEP 4 --> {ex}")
    raise ex

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.info(f"UPDATED (by ID): {count_update_id}")
log.info(f"UPDATED (by name, reused ID): {count_update_nombre}")
log.info(f"INSERTED (new): {count_insert}")
log.close()
