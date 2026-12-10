# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp, sha2, concat_ws, col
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
DST_TABLE = "dim_partnership"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ["src_partnership_id","partnership"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    first_data = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_partnership BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        id_system INT,
        system STRING,
        src_partnership_id STRING,
        partnership STRING,
        cod_status INT,
        status STRING,
        src_license_id STRING,
        id_license BIGINT,
        id_thirdparties BIGINT,
        src_thirdparties_id STRING,
        delete_date TIMESTAMP,
        account_number STRING,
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
            StructField("id_system", IntegerType(), False),
            StructField("system", StringType(), False),
            StructField("src_partnership_id", StringType(), False),
            StructField("partnership", StringType(), True),
            StructField("cod_status", IntegerType(), True),
            StructField("status", StringType(), True),
            StructField("src_license_id", StringType(), True),
            StructField("id_license", LongType(), True),           
            StructField("src_thirdparties_id", StringType(), True),
            StructField("id_thirdparties", LongType(), True),    
            StructField("delete_date", TimestampType(), True),
            StructField("account_number", StringType(), True) 
    ])

    row_desconocido = [
        (0,
        'Desconocido',
        '00000000-0000-0000-0000-000000000000',
        'Desconocido',
        -1,
        'Desconocido',
        '00000000-0000-0000-0000-000000000000',
        0,                                            
        '00000000-0000-0000-0000-000000000000',
        0,                                           
        None,
        None)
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
        
    query = spark.sql(f"""
        SELECT
            case when UPPER(prtnr.iav_sistemaId) = '639DB932-12B2-E411-9405-0050568965B0' then 3
                 when UPPER(prtnr.iav_sistemaId) = '62E670FA-0366-E411-9401-0050569B444D' then 1
                 when UPPER(prtnr.iav_sistemaId) = '3D6108E9-0F66-E411-9401-0050569B444D' then 2
            else 0 end as id_system --IdSistema
            ,s.iav_name AS system --Sistema
            ,UPPER(a.AccountId) AS src_partnership_id --SociedadDynId
            ,a.Name as partnership --SociedadNombre
            ,cast(a.StatusCode as INT) AS cod_status --CodEstado
            ,cast(sts.StatusCode_name as string) AS status --Estado
            ,UPPER(a.iav_partnerid) as src_license_id --PartnerDynId
            ,UPPER(a.iav_socioid) as src_thirdparties_id --SocioDynId
            ,null as delete_date
            ,a.AccountNumber as account_number --NumeroCuenta
        FROM {SILVER_DYNAMIC_CATALOG}.css.account as a 
        LEFT OUTER JOIN (
                            SELECT 
                            AttributeValue as StatusCode, 
                            Value as StatusCode_name 
                            FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap
                            WHERE ObjectTypeCode = 'account' 
                            and AttributeName='statuscode'
            ) as sts 
            on (a.StatusCode = sts.StatusCode) 
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_partner as prtnr  
            on (prtnr.iav_partnerid = a.iav_partnerid)
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_sistema as s  
            on (prtnr.iav_sistemaId = s.iav_sistemaId)
        WHERE a.CustomerTypeCode = 2
        order by src_partnership_id
        """)
    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ##Add license data

# COMMAND ----------

try:
    log.info("ADD id_license TO THE MAIN")
    query = spark.sql(f"""
            SELECT 
                fd.* 
                ,COALESCE(lic.id_license, 0) AS id_license 
            FROM first_data_view AS fd
            LEFT JOIN {DST_CATALOG}.{DST_SCHEMA}.dim_license AS lic
            ON lic.src_license_id = fd.src_license_id
    """)
    query.createOrReplaceTempView("first_data_view")
    log.info("FINISH ADD id_license TO THE MAIN")
except Exception as e:
    log.error(f"ERROR ADDING id_license TO THE MAIN : {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Add thirdparties data

# COMMAND ----------

try:
    log.info("ADD id_thirdparties TO THE MAIN")
    query = spark.sql(f"""
            SELECT 
                fd.* 
                ,COALESCE(socio.id_thirdparties, 0) AS id_thirdparties 
            FROM first_data_view AS fd
            LEFT JOIN {DST_CATALOG}.{DST_SCHEMA}.dim_thirdparties AS socio
            ON socio.src_thirdparties_id = fd.src_thirdparties_id
    """)
    query.createOrReplaceTempView("first_data_view")
    log.info("FINISH ADD id_thirdparties TO THE MAIN")
except Exception as e:
    log.error(f"ERROR ADDING id_thirdparties TO THE MAIN : {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Final Table and Add Audit Column

# COMMAND ----------

try:
    first_data = spark.table("first_data_view") 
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
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex       

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detect deleted members and mark FechaEliminado

# COMMAND ----------

try:
    log.info("START CALCULATION OF FIELD delete_date")

    # Cargar tabla Delta destino
    delta_table = DeltaTable.forName(spark, DST_FULL_TABLE_NAME)

    # Determinar qué socios existen en destino pero ya no en origen
    df_eliminados = spark.sql(f"""
        SELECT 
            dim.src_partnership_id, 
            dim.partnership,
            current_timestamp() AS delete_date
        FROM {DST_FULL_TABLE_NAME} as dim
        WHERE dim.system <> 'Desconocido'
          AND dim.src_partnership_id <> '00000000-0000-0000-0000-000000000000'
          AND dim.delete_date IS NULL -- evita sobreescribir
          AND NOT EXISTS (
                SELECT 1
                FROM {SILVER_DYNAMIC_CATALOG}.css.account css
                WHERE UPPER(css.AccountId) = UPPER(dim.src_partnership_id)
                AND UPPER(css.Name) = UPPER(dim.partnership)
                AND css.CustomerTypeCode = 2 
          )
    """)

    count_eliminados = df_eliminados.count()
    log.info(f"TOTAL CANDIDATOS A ACTUALIZAR delete_date: {count_eliminados}")

    if count_eliminados > 0:
        log.info("START MERGE OF FIELD delete_date FOR CANDIDATE RECORDS")

        # Merge para actualizar delete_date en la tabla Delta
        (
            delta_table.alias("target")
            .merge(
                df_eliminados.alias("src"),
                 """
                    target.src_partnership_id = src.src_partnership_id
                    AND target.partnership = src.partnership
                """
            )
            .whenMatchedUpdate(
                condition="target.delete_date IS NULL",   # evita sobreescribir
                set={"delete_date": "src.delete_date"}
            )
            .execute()
        )

        log.info(f"FINISH MERGE delete_date FOR TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info("NO RECORDS FOUND TO UPDATE delete_date")

except Exception as ex:
    log.error(f"ERROR IN MERGE TABLE {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex


# COMMAND ----------

log.close()
