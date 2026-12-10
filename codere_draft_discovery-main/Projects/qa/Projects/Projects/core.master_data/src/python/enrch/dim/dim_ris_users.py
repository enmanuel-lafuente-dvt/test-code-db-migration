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
DST_TABLE = "dim_ris_users"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["src_security_ris_id","src_user_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table
# MAGIC

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_ris_users BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        src_security_ris_id STRING,
        creation_date TIMESTAMP,
        src_user_id STRING,
        id_system INTEGER,
        system STRING,
        license_dynid STRING,
        src_hall_id STRING,
        src_partnership_id STRING,
        email STRING,
        src_thirdparties_id STRING,
        id_license STRING,
        license STRING,
        license_node_id INTEGER,
        id_hall STRING,
        id_partnership INTEGER,
        id_thirdparties STRING,
        status STRING,
        cod_status INTEGER,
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
# MAGIC ## Creation of UsuarioRis Desconocido

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("src_security_ris_id", StringType(), True),
        StructField("creation_date", TimestampType(), True),
        StructField("src_user_id", StringType(), True),
        StructField("id_system", IntegerType(), True),
        StructField("system", StringType(), True),
        StructField("license_dynid", StringType(), True),
        StructField("src_hall_id", StringType(), True),
        StructField("src_partnership_id", StringType(), True),
        StructField("src_thirdparties_id", StringType(), True),
        StructField("id_license", IntegerType(), True),
        StructField("license", StringType(), True),
        StructField("license_node_id", IntegerType(), True),
        StructField("id_hall", IntegerType(), True),
        StructField("id_partnership", IntegerType(), True),
        StructField("id_thirdparties", IntegerType(), True),
        StructField("email", StringType(), True),
        StructField("cod_status", IntegerType(), True),
        StructField("status", StringType(), True)
    ])

    
    row = [(
            '00000000-0000-0000-0000-000000000000',
            datetime.utcnow(),
            '00000000-0000-0000-0000-000000000000',
            0,
            'Desconocido',
            '00000000-0000-0000-0000-000000000000',
            '00000000-0000-0000-0000-000000000000',
            '00000000-0000-0000-0000-000000000000',
            '00000000-0000-0000-0000-000000000000',
            0,
            'Desconocido',
            0,
            0,
            0,
            0,
            'Desconocido',
            -1,
            'Desconocido'
            )]
    
    df_fixed = spark.createDataFrame(row, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Query

# COMMAND ----------

# DBTITLE 1,UsuarioRis
try:
    log.info("STARTING CREATE TABLE UsuarioRis")
    query = spark.sql(f"""
        SELECT 
             UPPER(ris.iav_spireportrelationId) as src_security_ris_id
            ,ris.CreatedOn as creation_date
            ,ris.stateCode as cod_status --CodEstado
            ,CAST(sts.StatusCode_name AS STRING) as status --Estado
            ,UPPER(ris.iav_contactid) as src_user_id
            ,UPPER(sl.iav_partnerid) as license_dynid --PartnerDynId 
            ,UPPER( case when sl.CustomerTypeCode = 3 
                        then ris.iav_accountid 
                    else null 
             end) as src_hall_id --SalaDynId
            ,UPPER(sl.ParentAccountId) AS src_partnership_id --SociedadDynId
            ,c.EMailAddress1 as email
            
        FROM {DYNAMIC_CSS_CATALOG}.css.contact as c 
            LEFT JOIN {DYNAMIC_CSS_CATALOG}.css.iav_spireportrelation as ris 
                ON ( c.customertypecode = 6 and c.ContactId = ris.iav_contactid ) 
            LEFT JOIN {DYNAMIC_CSS_CATALOG}.css.account as sl
                ON ( ris.iav_accountid = sl.AccountId and sl.CustomerTypeCode in (2,3))
            LEFT OUTER JOIN (SELECT AttributeValue AS StatusCode, 
                                    Value AS StatusCode_name 
                            FROM {DYNAMIC_CSS_CATALOG}.css.stringmap  
                            WHERE objecttypecode = 'account' and AttributeName='statuscode') AS sts 
                                on (ris.StatusCode = sts.StatusCode) 
        WHERE sl.CustomerTypeCode = 3
            AND ris.stateCode = 0 -- Activos
            AND c.EMailAddress1 is not null  --PK de los informes de RIS, No puede existir nulos
    """)
    query.createOrReplaceTempView("GetDimensionUsuarioRis")
    log.info("TEMPORARY TABLE CREATED")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPORARY TABLE GetDimensionUsuarioRis > {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###add Sala

# COMMAND ----------

try:
    log.info(f"START ADDED SALA DATA")
    query = spark.sql(f"""              
        WITH Sala AS (
                    SELECT  sl.id_hall, --IdSala
                            sl.id_partnership, --IdSociedad
                            sl.src_hall_id, --SalaDynId
                            sc.id_thirdparties, --IdSocio
                            sc.src_thirdparties_id --SocioDynId
                    FROM {ENRICH_CATALOG}.corporate.dim_hall as sl
                    JOIN {ENRICH_CATALOG}.sportbook.dim_partnership as sc 
                        ON ( sl.id_partnership = sc.id_partnership )
                    WHERE sl.id_hall > 0
                        AND sl.src_hall_id != '00000000-0000-0000-0000-000000000000'
                    ORDER BY sl.src_hall_id
            )
        SELECT
            ur.*,
            sala.id_hall,
            sala.id_partnership,
            sala.id_thirdparties,
            sala.src_thirdparties_id 
        FROM GetDimensionUsuarioRis as ur
        LEFT JOIN sala 
            ON (ur.src_hall_id = sala.src_hall_id)
        """) 
    query.createOrReplaceTempView("UsuarioRis")
    log.info(f"FINISH ADDED SALA DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###add Partner

# COMMAND ----------

try:
    log.info(f"START ADDED PARTNER DATA")
    query = spark.sql(f"""
        SELECT 
             ur.* 
            ,coalesce(partner.id_license, 0) as id_license --IdPartner
            ,coalesce(partner.id_system, 0) as id_system --IdSistema
            ,partner.system --Sistema
            ,partner.license -- Partner   
            ,partner.license_node_id --PartnerNodoId
        FROM UsuarioRis as ur
        LEFT JOIN dv_enrch_products.sportbook.dim_license as partner 
        ON ur.license_dynid = partner.src_license_id
    """)
    query.createOrReplaceTempView("UsuarioRis")
    log.info(f"FINISH ADDED PARTNER DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Audit Columns

# COMMAND ----------

try: 
    log.info("MERGE WITH UNKNOWN PARTNER ROW")
    df_result = spark.table("UsuarioRis") 
    df_union = df_fixed.unionByName(df_result, allowMissingColumns=True)
    log.info("UNION ALL DATAFRAMES COMPLETED")

    log.info(f"START - Adding audit columns")
    # Aplicamos función para crear las columnas de auditoría
    df_audit = functions_delta.add_audit_columns(spark, df_union)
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

# MAGIC %md
# MAGIC ###Estado Eliminado

# COMMAND ----------

try:
    log.info("UPDATE RECORDS NOT FOUND IN SOURCE")
    #  Se marcará con valor -9999 el campo cod_status en aquellos registros que existiendo en destino, no existen en origen.
    spark.sql(f"""
        UPDATE {DST_FULL_TABLE_NAME} as d
        SET cod_status = -9999
        WHERE d.src_security_ris_id <> '00000000-0000-0000-0000-000000000000'
        AND d.src_user_id <> '00000000-0000-0000-0000-000000000000'
        AND d.system <> 'Desconocido'
        AND NOT EXISTS (
            SELECT 1
            FROM GetDimensionUsuarioRis as o
            WHERE d.src_security_ris_id = o.src_security_ris_id
            AND d.src_user_id = o.src_user_id)
        """)
    log.info("RECORDS MARKED")
    
    log.info("START TO DELETE RECORDS MARKED AS NON-EXISTENT")
    spark.sql(f"""
        DELETE FROM {DST_FULL_TABLE_NAME} as d
        WHERE d.cod_status = -9999
        AND d.src_security_ris_id <> '00000000-0000-0000-0000-000000000000'
        AND d.src_user_id <> '00000000-0000-0000-0000-000000000000'
        AND d.system <> 'Desconocido'
    """)
    log.info("RECORDS DELETED")

except Exception as ex:
    log.error(f"ERROR --> {ex}")
    raise ex

# COMMAND ----------

# Eliminar vistas temporales
spark.catalog.dropTempView("GetDimensionUsuarioRis")
spark.catalog.dropTempView("UsuarioRis")
# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
