# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, BooleanType, DateType, LongType
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta
from pyspark.sql.functions import monotonically_increasing_id, col, sha2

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

# COMMAND ----------

# Catalogos utilizados 
ENRICH_CATALOG= f"{CATALOG_PREFIX}enrch_products"
DYNAMIC_CATALOG= f"{CATALOG_PREFIX}stnd_dynamics"
PRE_ENRICH_CATALOG= f"{CATALOG_PREFIX}pre_enrch_codata"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}enrch_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_customercard"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["customercard_node_id", "customercard_number"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table 

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_customercard BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1),
        id_system INT,
        system_name STRING,
        license_node_id INT,
        customercard_node_id INT,
        customercard_number STRING,
        node_type STRING,
        cod_node_type INT,
        customercard_type STRING,
        country_number STRING,
        region_number STRING,
        link_local_date TIMESTAMP,
        registration_num_document_date TIMESTAMP,
        num_document STRING,
        creation_node_date TIMESTAMP,
        siebel_customer_number BIGINT,
        is_cdronline BOOLEAN,
        source_bgt_customercard STRING,
        hall_terminal_node_id INT,
        hall_system_id INT,
        id_license BIGINT,
        src_license_id STRING,
        id_hall BIGINT,
        id_hall_terminal INT,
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
    log.info(f"START CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
	        StructField("id_system", IntegerType(), True),
            StructField("system_name", StringType(), True),
            StructField("license_node_id", IntegerType(), True),
            StructField("node_type", StringType(), True),
            StructField("cod_node_type", IntegerType(), True),
            StructField("customercard_node_id", IntegerType(), True),
            StructField("customercard_number", StringType(), True),
            StructField("customercard_type", StringType(), True),
            StructField("id_license", IntegerType(), True),
            StructField("id_hall", IntegerType(), True)
    ])

    data_fixed = [
            (0
            ,'Desconocido'
            ,0
            ,'Desconocido'
            ,0
            ,0
            ,'Desconocido'
            ,'Desconocido'
            ,0
            ,0)
    ]

    df_fixed = spark.createDataFrame(data_fixed, schema=schema)
    log.info(f"FINISH CREATE FIXED DATAFRAME FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING FIXED DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying Data

# COMMAND ----------

try:
        log.info(f"START CREATE DATAFRAME")

        first_data = spark.sql(f"""
                SELECT DISTINCT 
                 n.src_system_id as id_system
                ,cast(sys.src_system_name as string) as system_name 
                ,n.node_root_bgt_id as license_node_id
                ,n.bgt_nodes_id as customercard_node_id
                ,cast(n.bgt_node_name as string) as customercard_number
                ,COALESCE(n.bgt_node_type_name, 'N/A') as node_type 
                ,COALESCE(n.bgt_node_types_cd, -1) as cod_node_type
                ,CASE
                        WHEN cache.num_document IS NULL      THEN 'Anónima'
                        WHEN length(cache.num_document) > 5  THEN 'Identificada'
                        ELSE root.type_customer_card_name
                END AS customercard_type 
                ,SUBSTRING(n.bgt_node_name, 1, coalesce(tct.CountryLen,1)) AS country_number
                ,SUBSTRING(n.bgt_node_name, (1 + coalesce(tct.CountryLen,2)), coalesce(tct.RegionLen,2)) AS region_number
                -- Información de Fecha de Vinculación
                ,cache.link_local_date
                -- Datos del NIF
                ,cache.registration_num_document_date
                ,cache.num_document
                ,n.bgt_creation_date AS creation_node_date
                -- Información de NumeroSpace
                ,cache.siebel_customer_number
                -- Información ONLINE
                ,COALESCE(ContactBase.TarjetaCdrOnline, false) AS is_cdronline
                ,CASE   WHEN n.bgt_node_types_cd = 10112 THEN cast('SST' as STRING)
                        WHEN n.bgt_node_types_cd = 10115 THEN cast('TILL' as STRING)
                        WHEN n.bgt_node_types_cd = 10114 THEN cast('TAC' as STRING)
                        WHEN n.bgt_node_types_cd = 10118 THEN cast('TPP' as STRING)
                        WHEN n.bgt_node_types_cd = 10111 AND root.is_node_online = 0 THEN cast('CustomerCards'  as STRING)
                        WHEN n.bgt_node_types_cd = 10111 AND root.is_node_online = 1 THEN cast('OnlineUsers' as STRING) else cast('Desconocido'  as STRING)
                        END source_bgt_customercard

                --Datos Sala-Terminal
                ,cache.hall_terminal_node_id
                ,cache.hall_system_id


                FROM {PRE_ENRICH_CATALOG}.aadd.active_nodes_bgt as n --stg.vNodosActivos

                LEFT JOIN {PRE_ENRICH_CATALOG}.config.system_root as sys --se suma la tabla system_root para obtener el nombre del sistema
                        on (n.src_system_id = sys.src_system_id)

                LEFT JOIN {PRE_ENRICH_CATALOG}.aadd.root_active_nodes_bgt as root 
                        on (n.src_system_id = root.src_system_id 
                        and n.node_root_bgt_id = root.node_root_bgt_id)

                LEFT OUTER JOIN {PRE_ENRICH_CATALOG}.aadd.clients_cards_country_code_numbers as tct --TraduccionCodigoTarjetas
                        ON (n.node_root_bgt_id = tct.node_root_bgt_id)

                LEFT JOIN {PRE_ENRICH_CATALOG}.stg.aux_node_customercard as cache  
                        on (cache.id_system = n.src_system_id
                        and cache.cod_node_root = n.node_root_bgt_id
                        and cache.customercard_node_id = n.bgt_nodes_id
                        and cache.customercard_number = n.bgt_node_name)

                LEFT JOIN (SELECT cdr_clientcard ,cast(1 as Boolean) as TarjetaCdrOnline
                           FROM {DYNAMIC_CATALOG}.codereid_cdrid_mscrm.contactbase as c1 
                           WHERE cdr_clientcard IS NOT NULL

                           UNION ALL

                           SELECT  CardNumber ,cast(1 as Boolean) as TarjetaCdrOnline
                           FROM {DYNAMIC_CATALOG}.codereid_playtechmx.contactsplaytechsiebel as c2
                           WHERE c2.CardNumber <> ''
                        ) ContactBase
                        ON (ContactBase.cdr_clientcard = n.bgt_node_name)

                WHERE n.bgt_node_type_name = 'CustomerCards' --> 'Tarjetas'
                ORDER BY id_system, customercard_node_id
        """) 

        log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
        first_data.createOrReplaceTempView("first_data_view")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Partner
try:
    log.info(f"START ADDED PARTNER DATA")
        
    query = spark.sql(f"""
      SELECT  
        fd.*,
        COALESCE(lic.id_license, 0) AS id_license, 
        lic.src_license_id
      FROM first_data_view AS fd
      LEFT JOIN {DST_CATALOG}.sportbook.dim_license as lic --dimensiones.partner
      ON ( fd.id_system = lic.id_system 
      AND fd.license_node_id = lic.license_node_id )
    """) 
    
    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH ADDED PARTNER DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Sala Licencia
try:
    log.info(f"START ADDED SALA LICENCIA")
    #vCacheDimTarjetas_SalaLicencia
    query = spark.sql(f"""
      with vCacheDimTarjetas_SalaLicencia as (
          SELECT 
            id_hall, 
            id_license
          from {ENRICH_CATALOG}.corporate.dim_hall
          where src_hall_id = '00000000-0000-0000-0000-000000000000'
            and hall_type in ('Sala-Licencia',  'Online', 'Presencial')
            and id_hall > 0
      )
      SELECT  
        fd.*,
        COALESCE(sala.id_hall, 0)AS id_hall
      FROM first_data_view AS fd
      LEFT JOIN vCacheDimTarjetas_SalaLicencia as sala 
      ON (sala.id_license = fd.id_license)
    """)
   
    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH ADDED SALA LICENCIA")
except Exception as ex:
    log.error(f"ERROR ADDED SALA LICENCIA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Sala Terminal
try:
    log.info(f"STARTING ADDED DATA OF TERMINAL ")
    query = spark.sql(f"""
        SELECT 
            fd.*
            ,term.id_hall as id_hall_terminal
        FROM first_data_view as fd
        LEFT JOIN {DST_CATALOG}.sportbook.dim_terminals AS term -- vCacheDimTarjetas_SalaTerminal
            ON (term.id_system = fd.hall_system_id
            AND term.id_hall = fd.hall_terminal_node_id)
    """)
    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH ADDED SALA TERMINAL")
except Exception as ex:
    log.error(f"ERROR IN SALA TERMINAL ADDED --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Union of Dataframe and Add Audit Column

# COMMAND ----------

try:
    log.info(f"JOIN WITH THE UNKNOWN ROW")
    first_data_view = spark.table("first_data_view") 
    df_union = df_fixed.unionByName(first_data_view, allowMissingColumns=True)
    log.info(f"START - Adding audit columns")
    #Agregacion de las columnas de Auditoria 
    df_final = functions_delta.add_audit_columns(spark, df_union)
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

# Dropeamos TempView
spark.catalog.dropTempView("first_data_view")
# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
