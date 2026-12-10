# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp, lit
import pyspark.sql.functions as F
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
GOLD_PRODUCTS_CATALOG= f"{CATALOG_PREFIX}gold_products"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"
DYNAMIC_CSS_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_terminals"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["terminal_dynid", "terminal_node_id", "id_system"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_terminal BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        id_system INT,
        system_name STRING,
        terminal_dynid STRING,
        license_dynid STRING,
        hall_dynid STRING,
        license_node_id INT,
        terminal_node_id INT,
        terminal_name STRING,
        node_type STRING,
        cod_node_type INT,
        terminal_type STRING,
        id_license INT,
        id_hall INT,
        cod_status STRING,
        status_name STRING,
        cod_terminal_model STRING,
        terminal_model_name STRING,
        serial_number STRING,
        cod_machine_model STRING,
        delete_date TIMESTAMP,
        creation_date TIMESTAMP,
        online_date TIMESTAMP,
        deactivation_date TIMESTAMP,
        kaseya_id STRING,
        kaseya_group STRING,
        kaseya_name STRING,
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
# MAGIC ## Creation of Unknown Terminal

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("id_system", IntegerType(), True),
        StructField("system_name", StringType(), True),
        StructField("terminal_dynid", StringType(), True),
        StructField("license_dynid", StringType(), True),
        StructField("hall_dynid", StringType(), True),
        StructField("license_node_id", IntegerType(), True),
        StructField("terminal_node_id", IntegerType(), True),
        StructField("terminal_name", StringType(), True),
        StructField("node_type", StringType(), True),
        StructField("cod_node_type", IntegerType(), True),
        StructField("terminal_type", StringType(), True),
        StructField("id_license", IntegerType(), True),
        StructField("id_hall", IntegerType(), True),
        StructField("terminal_model_name", StringType(), True),
        StructField("cod_status", IntegerType(), True),
        StructField("status_name", StringType(), True),
        StructField("cod_terminal_model", StringType(), True),
        StructField("serial_number", StringType(), True),
        StructField("cod_machine_model", StringType(), True),
        StructField("delete_date", TimestampType(), True),
        StructField("creation_date", TimestampType(), True),
        StructField("online_date", TimestampType(), True),
        StructField("deactivation_date", TimestampType(), True),
        StructField("kaseya_id", StringType(), True),
        StructField("kaseya_group", StringType(), True),
        StructField("kaseya_name", StringType(), True)
    ])

    # Creación de socio desconocido : 
    row = [
            (0,
            'Desconocido',
            '00000000-0000-0000-0000-000000000000' ,
            '00000000-0000-0000-0000-000000000000' ,
            '00000000-0000-0000-0000-000000000000' ,
            0,
            -1,
            'Desconocido',
            'Desconocido',
            0,
            'Desconocido',
            0,
            0,
            'Desconocido',
            0,
            'Desconocido',
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None)
    ]
 
    df_fixed = spark.createDataFrame(row, schema=schema)
    #display(df_fixed)
    log.info(f"FINISH CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Terminales
# MAGIC Consulta de terminales desde la vista de nodos activos

# COMMAND ----------

# DBTITLE 1,Querying Data
try:
    log.info(f"STARTING TO GENERATE TABLE {DST_FULL_TABLE_NAME}")
        
    query = spark.sql(f"""
        SELECT DISTINCT 
            anb.src_system_id                                           AS id_system  
            ,sys.src_system_name                                        AS system_name
            ,anb.node_root_bgt_id                                       AS license_node_id   
            ,anb.bgt_nodes_id                                           AS terminal_node_id 
            ,cast(anb.bgt_node_name as string)   AS terminal_name
            ,anb.bgt_node_type_name as node_type
            ,anb.bgt_node_types_cd as cod_node_type 
            ,CASE WHEN anb.bgt_node_types_cd = 10112 THEN cast('SST' as string)
                        WHEN anb.bgt_node_types_cd = 10115 THEN cast('TILL' as string)
                        WHEN anb.bgt_node_types_cd = 10114 THEN cast('TAC' as string)
                        WHEN anb.bgt_node_types_cd = 10118 THEN cast('TPP' as string)
                    else cast('N/A' as string)
            END terminal_type
            ,null as delete_date
        FROM {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as anb 
        LEFT JOIN {SILVER_STAGING_CATALOG}.config.system_root as sys --se suma la tabla system_root para obtener el nombre del sistema
            on (anb.src_system_id = sys.src_system_id)
        where anb.bgt_node_type_name = 'Terminals'
        and anb.is_test = false
        order by id_system, terminal_node_id

    """)

    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH QUERYING DATA FROM {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,creation of v_LkpInfoTerminales
try:
    log.info(f"START CREATING TEMPVIEW v_LkpInfoTerminales")
        
    query = spark.sql(f"""
        SELECT 
            UPPER(TRIM(t.msdyn_customerassetid))  AS terminal_dynid   -- ← UPPER/TRIM
            ,UPPER(TRIM(t.iav_partner))             AS license_dynid    -- ← UPPER/TRIM (consistencia con migración)
            ,UPPER(TRIM(t.msdyn_account))           AS hall_dynid       -- ← UPPER/TRIM (necesario para join de Sala)
            ,s.iav_name AS SistemaDyn
            ,case   when prtnr.iav_sistemaId = '639db932-12b2-e411-9405-0050568965b0' then 3
                    when prtnr.iav_sistemaId = '62e670fa-0366-e411-9401-0050569b444d' then 1
                    when prtnr.iav_sistemaId = '3d6108e9-0f66-e411-9401-0050569b444d' then 2
                else 0 end as IdSistemaDyn
            ,cast(t.iav_nodo as int) as TerminalNodoIdDyn
            ,prtnr.iav_name AS PartnerDyn
            ,t.StatusCode as cod_status
            ,cast(sts.StatusCode_name as STRING) AS status_name
            ,ctg.iav_name as terminal_model_name
            ,ctg.iav_id as cod_terminal_model
            ,cast(t.iav_numerodeserie as STRING) AS serial_number
            ,cast(iav_machinemodel as STRING) AS cod_machine_model
            ,null as kaseya_group
            ,null as kaseya_name
            ,null as kaseya_id
            ,from_utc_timestamp(t.CreatedOn, 'Europe/Madrid') AS creation_date
            ,from_utc_timestamp(t.iav_firstonlinedate, 'Europe/Madrid') AS online_date
            ,case when t.StatusCode = 2 
                then from_utc_timestamp(t.iav_statuschangedon, 'Europe/Madrid') 
                else null 
            end as deactivation_date
        FROM {DYNAMIC_CSS_CATALOG}.css.msdyn_customerasset as t

        LEFT OUTER JOIN (SELECT AttributeValue as StatusCode, Value as StatusCode_name 
                        FROM {DYNAMIC_CSS_CATALOG}.css.stringmap WHERE ObjectTypeCode = 'msdyn_customerasset' 
                        and AttributeName='statuscode') as sts 
            on (t.StatusCode = sts.StatusCode) 

        LEFT OUTER JOIN {DYNAMIC_CSS_CATALOG}.css.iav_partner as prtnr 
            on (prtnr.iav_partnerid = t.iav_partner) 
        INNER JOIN {DYNAMIC_CSS_CATALOG}.css.iav_tipo as tb 
            on (t.iav_tipoId = tb.iav_tipoId) and tb.iav_bgtNodeTypeID in (10112,10114,10115,10118) 
        LEFT OUTER JOIN {DYNAMIC_CSS_CATALOG}.css.iav_sistema as s 
            on (prtnr.iav_sistemaId = s.iav_sistemaId)
        LEFT OUTER JOIN {DYNAMIC_CSS_CATALOG}.css.iav_categoria as ctg 
            on (ctg.iav_categoriaId = t.iav_categoriaid)
    """)

    query.createOrReplaceTempView("v_LkpInfoTerminales")
    log.info(f"FINISH CREATING TEMPVIEW")

except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add v_LkpInfoTerminales
try:
    log.info(f"ADDING DATA FOR TABLE {DST_FULL_TABLE_NAME}")
        
    query = spark.sql("""
        SELECT 
            fd.*
            ,info.terminal_dynid
            ,info.license_dynid
            ,info.hall_dynid
            ,COALESCE(info.cod_status, -1) AS cod_status
            ,COALESCE(info.status_name, 'Cerrado') AS status_name
            ,COALESCE(info.terminal_model_name, 'Desconocido') AS terminal_model_name
            ,info.cod_terminal_model
            ,info.serial_number
            ,info.cod_machine_model      
            ,info.kaseya_group
            ,info.kaseya_name
            ,info.kaseya_id
            ,info.creation_date
            ,info.online_date
            ,info.deactivation_date
        FROM first_data_view as fd
        LEFT JOIN v_LkpInfoTerminales as info
            ON info.IdSistemaDyn = fd.id_system
            AND info.TerminalNodoIdDyn = fd.terminal_node_id
    """)

    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISHED ADDING DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Partner
try:
    log.info(f"START ADDED PARTNER DATA")
        
    query = spark.sql(f"""
        SELECT  
             fd.id_system
            ,fd.system_name
            ,fd.license_node_id
            ,fd.terminal_node_id
            ,fd.terminal_name
            ,fd.node_type
            ,fd.cod_node_type
            ,fd.terminal_type
            ,fd.terminal_dynid
            ,COALESCE(fd.license_dynid,lic.src_license_id) AS license_dynid
            ,fd.hall_dynid
            ,fd.cod_status
            ,fd.status_name
            ,fd.terminal_model_name
            ,fd.cod_terminal_model
            ,fd.serial_number
            ,fd.cod_machine_model 
            ,fd.kaseya_group
            ,fd.kaseya_name
            ,fd.kaseya_id
            ,fd.creation_date
            ,fd.online_date
            ,fd.deactivation_date
            ,COALESCE(lic.id_license , 0) AS id_license
        FROM first_data_view as fd
        LEFT JOIN {DST_CATALOG}.sportbook.dim_license as lic
            ON lic.id_system = fd.id_system
            AND lic.license_node_id = fd.license_node_id
    """)

    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH ADDED PARTNER DATA")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Sala
# DBTITLE 1,add Sala
try:
    log.info(f"START ADDED SALA DATA")

    query = spark.sql(f"""
        SELECT 
            fd.*
            ,COALESCE(hall.id_hall, 0) AS id_hall
        FROM first_data_view as fd
        LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as hall
            ON UPPER(TRIM(hall.src_hall_id)) = UPPER(TRIM(fd.hall_dynid))
    """) 
    query.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH ADDED SALA DATA")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest Table

# COMMAND ----------

try:
    df_from_view = spark.table("first_data_view") 

    log.info("Unimos con la fila de termianal desconocido")
    df_union = df_from_view.unionByName(df_fixed, allowMissingColumns=True)

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_union)   

    df_audit = df_audit.withColumn("cod_status", F.col("cod_status").cast("string"))

    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_audit, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Terminales-Sala

# COMMAND ----------

# DBTITLE 1,Terminales vSalas-Salon
try:
    log.info(f"START CREATING TEMPVIEW vSalas-Salon")
        
    query = spark.sql(f"""
                SELECT   s.id_system
                    ,s.system                                   AS system_name
                    ,'00000000-0000-0000-0000-000000000000'     AS terminal_dynid
                    ,s.src_license_id                           AS license_dynid
                    ,s.src_hall_id                              AS hall_dynid
                    ,s.hall_node_id  as terminal_node_id
                    ,cast(s.hall as STRING)              AS terminal_name
                    ,cast('Sala-Terminal' as STRING) as node_type
                    ,102 as cod_node_type
                    ,cast('Sala-Terminal' as STRING) as terminal_type
                    ,s.id_license
                    ,s.id_hall
                    ,case when s.cod_status = 1 then sts.cod_status else null end as cod_status
                    ,case when s.cod_status = 1 then sts.status_name else null end as status_name
                    ,null as cod_terminal_model
                    ,cast('Desconocido' as STRING) as terminal_model_name

            FROM {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s 
            left outer join 
                            (select distinct cod_status,status_name 
                            from {DST_FULL_TABLE_NAME}
                            where status_name != 'Activo') sts
            on (s.cod_status = sts.cod_status)
            inner join  
                            (SELECT id_system, hall_node_id, min(id_hall) as id_hall
                            FROM {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall
                            where hall_type = 'Salón'
                            AND id_hall > 0
                            and delete_date is null
                            and hall_node_id is not null
                            AND hall_node_id > 0
                            group by id_system, hall_node_id) aux     
            on (aux.id_hall = s.id_hall)
            where hall_type = 'Salón'
            AND s.id_hall > 0
            and s.hall_node_id is not null
    """)
    #display(query)
    query.createOrReplaceTempView("vSalasSalon")
    log.info(f"FINISH  vSalasSalon CREATED")

except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW vSalasSalon --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Terminales vSala-Licencia
try:
    log.info(f"START CREATING TEMPVIEW vSala-Licencia")
        
    query = spark.sql(f"""
            SELECT  s.id_system
                    ,s.system                                   AS system_name
                    ,'00000000-0000-0000-0000-000000000000'     AS terminal_dynid
                    ,s.src_license_id                           AS license_dynid
                    ,s.src_hall_id                              AS hall_dynid
                    ,s.hall_node_id as terminal_node_id
                    ,cast(s.hall as STRING)              AS terminal_name
                    ,cast('Sala-Terminal' as STRING) as node_type
                    ,102 as cod_node_type
                    ,cast('Sala-Terminal' as STRING) as terminal_type
                    ,s.id_license
                    ,s.id_hall
                    ,case when s.cod_status = 1 then sts.cod_status else null end as cod_status
                    ,case when s.cod_status = 1 then sts.status_name else null end as status_name
                    ,null as cod_terminal_model
                    ,cast('Desconocido' as STRING) as terminal_model_name
            FROM {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s
            LEFT OUTER JOIN (SELECT DISTINCT cod_status, status_name
                                    FROM {DST_FULL_TABLE_NAME}
                                    WHERE status_name != 'Activo') sts
                            ON ( s.cod_status = sts.cod_status)
            WHERE hall_type in ('Sala-Licencia', 'Presencial','Online')
            AND s.hall_node_id IS NOT NULL   
            AND s.hall_node_id > 0  
        """)
    
    query.createOrReplaceTempView("vSalaLicencia")
    log.info(f"FINISH vSalaLicencia CREATED")

except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Terminales vSalas-LBOs
try:
    log.info(f"START CREATING TEMPVIEW vSalas-Salon")
        
    query = spark.sql(f"""
            SELECT   s.id_system
                    ,s.system                                   AS system_name
                    ,'00000000-0000-0000-0000-000000000000'     AS terminal_dynid
                    ,s.src_license_id                           AS license_dynid
                    ,s.src_hall_id                              AS hall_dynid
                    ,s.hall_node_id as terminal_node_id
                    ,cast(s.hall as STRING)              AS terminal_name
                    ,cast('Sala-Terminal' as STRING) as node_type
                    ,102 as cod_node_type
                    ,cast('Sala-Terminal' as STRING) as terminal_type
                    ,s.id_license
                    ,s.id_hall
                    ,case when s.cod_status = 1 then sts.cod_status else null end as cod_status
                    ,case when s.cod_status = 1 then sts.status_name else null end as status_name
                    ,null as cod_terminal_model
                    ,cast('Desconocido' as STRING) as terminal_model_name

            FROM {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s 
            LEFT OUTER JOIN (SELECT DISTINCT cod_status, status_name
                                FROM {DST_FULL_TABLE_NAME}
                                WHERE status_name != 'Activo') sts
                ON ( s.cod_status = sts.cod_status)
            INNER JOIN  (SELECT id_system, hall_node_id, min(id_hall) AS id_hall
                         FROM {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall 
                         WHERE hall_type = 'LBO'
                            AND id_hall > 0
                            AND hall_node_id is not null
                         GROUP BY id_system, hall_node_id) aux
                ON (aux.id_hall = s.id_hall)
            WHERE hall_type = 'LBO'
            AND s.id_hall > 0
            AND s.hall_node_id is not null
            AND s.hall_node_id > 0
    """)
    

    query.createOrReplaceTempView("vSalasLBOs")
    log.info(f"FINISH vSalasLBOs CREATED ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Union of vSalas 

# COMMAND ----------

try:
    log.info(f"START CREATING TEMPVIEW vSalas-Salon")
        
    query = spark.sql(f"""
        SELECT * FROM vSalasSalon
        UNION ALL
        SELECT * FROM vSalaLicencia
        UNION ALL
        SELECT * FROM vSalasLBOs
    """)

    query.createOrReplaceTempView("UnionAll_Result")
    log.info(f"FINISH vSalasLBOs CREATED ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Partner
try:
    log.info("START ADDING PARTNER DATA")

    query = spark.sql(f"""
        SELECT  
            fd.id_system,
            fd.system_name,
            fd.terminal_dynid,
            COALESCE(fd.license_dynid, lic.src_license_id)     AS license_dynid,
            fd.hall_dynid,
            fd.terminal_node_id,
            CASE 
                WHEN fd.terminal_name IS NULL 
                THEN CONCAT('NODO_', fd.terminal_type, '_', CAST(fd.terminal_node_id AS STRING)) 
                ELSE fd.terminal_name 
            END                                                 AS terminal_name,
            COALESCE(fd.node_type,'N/A')                        AS node_type,
            COALESCE(fd.cod_node_type, -1)                      AS cod_node_type,
            COALESCE(fd.terminal_type, 'Desconocido')           AS terminal_type,
            COALESCE(fd.id_license, 0)                          AS id_license,
            COALESCE(fd.id_hall, 0)                             AS id_hall,
            COALESCE(fd.cod_status, -1)                         AS cod_status,
            COALESCE(fd.status_name, 'Cerrado')                 AS status_name,
            COALESCE(fd.cod_terminal_model, 'Desconocido')      AS cod_terminal_model,
            fd.terminal_model_name,            
            lic.license_node_id 
        FROM UnionAll_Result AS fd
        LEFT JOIN {DST_CATALOG}.sportbook.dim_license AS lic
            ON lic.id_license = fd.id_license
    """)

    query.createOrReplaceTempView("UnionAll_Result")
    
    log.info(f"FINISH ADDING PARTNER DATA ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update Table

# COMMAND ----------

try:
    df_from_view = spark.table("UnionAll_Result") 

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_from_view)

    df_audit = df_audit.withColumn("cod_status", F.col("cod_status").cast("string"))

    log.info("Seleccion de Columnas")
    tabla = spark.table(f"{DST_FULL_TABLE_NAME}")
    columnas_destino = tabla.columns
    df_final = df_audit.select([c if c in df_audit.columns else lit(None).alias(c) for c in columnas_destino if c != "id_terminal"])
   
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
    spark.catalog.dropTempView("first_data_view")
except Exception as e:
    log.error(f"ERROR UPDATING TABLE DATA:: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Terminales pago de premios

# COMMAND ----------

# DBTITLE 1,Querying Data
try:
    log.info("START Terminales pago de premios")

    query = spark.sql(f"""
        SELECT DISTINCT 
            n.src_system_id                                            AS id_system 
            ,sys.src_system_name                                        AS system_name
            ,n.node_root_bgt_id                                         AS license_node_id 
            ,n.bgt_nodes_id                                             AS terminal_node_id 
            ,cast(n.bgt_node_name as STRING)     AS terminal_name 
            ,n.bgt_node_type_name as node_type 
            ,n.bgt_node_types_cd as cod_node_type 
            ,CASE WHEN n.bgt_node_types_cd = 10112 THEN cast('SST' as STRING)
                  WHEN n.bgt_node_types_cd = 10115 THEN cast('TILL' as STRING)
                  WHEN n.bgt_node_types_cd = 10114 THEN cast('TAC' as STRING)
                  WHEN n.bgt_node_types_cd = 10118 THEN cast('TPP' as STRING)
                ELSE cast('N/A' as STRING)
            END terminal_type

        FROM {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as n
        JOIN {SILVER_STAGING_CATALOG}.dynamics_css.fictitious_halls as sl 
            on ( n.bgt_nodes_id = sl.node_cd and n.src_system_id = sl.id_system and sl.cod_node_type = 3 )
        LEFT JOIN {SILVER_STAGING_CATALOG}.config.system_root as sys  --se suma la tabla system_root para obtener el nombre del sistema
            on (n.src_system_id = sys.src_system_id)    
        WHERE  n.bgt_node_type_name = 'Terminals'
        AND n.is_test = false
        ORDER BY id_system, terminal_node_id
     """)

    query.createOrReplaceTempView("first_data_view")
    
    log.info(f"FINISH ADDING PARTNER DATA ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise 

# COMMAND ----------

# DBTITLE 1,add v_LkpInfoTerminales
try:
    log.info("ADDING TERMINAL INFORMATION")

    query = spark.sql(f"""
        SELECT  
                fd.*
                ,info.terminal_dynid
                ,info.license_dynid
                ,info.cod_status
                ,info.status_name
                ,info.terminal_model_name
                ,info.cod_terminal_model
                ,info.serial_number
                ,info.cod_machine_model
                ,info.kaseya_group
                ,info.kaseya_name
                ,info.kaseya_id
                ,info.creation_date
                ,info.online_date
                ,info.deactivation_date
        FROM first_data_view as fd
        LEFT JOIN v_LkpInfoTerminales as info
            ON info.IdSistemaDyn = fd.id_system
            AND info.TerminalNodoIdDyn = fd.terminal_node_id
    """)

    query.createOrReplaceTempView("first_data_view")
    
    log.info(f"FINISH ADDING PARTNER DATA ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise 

# COMMAND ----------

# DBTITLE 1,Partner
try:
    log.info("START ADDING PARTNER DATA")

    query = spark.sql(f"""
        SELECT  
            fd.id_system
            ,fd.system_name
            ,fd.license_node_id
            ,fd.terminal_node_id
            ,fd.terminal_name
            ,fd.node_type
            ,fd.cod_node_type
            ,fd.terminal_type
            ,fd.terminal_dynid
            ,COALESCE(fd.license_dynid,lic.src_license_id) AS license_dynid
            ,fd.cod_status
            ,fd.status_name
            ,fd.terminal_model_name
            ,fd.cod_terminal_model
            ,fd.serial_number
            ,fd.cod_machine_model 
            ,fd.kaseya_group
            ,fd.kaseya_name
            ,fd.kaseya_id
            ,fd.creation_date
            ,fd.online_date
            ,fd.deactivation_date
            ,COALESCE(lic.id_license , 0) AS id_license
        FROM first_data_view AS fd
        LEFT JOIN {DST_CATALOG}.sportbook.dim_license as lic
            ON lic.id_system = fd.id_system
            AND lic.license_node_id = fd.license_node_id
    """)

    query.createOrReplaceTempView("first_data_view")
    
    log.info(f"FINISH ADDING PARTNER DATA ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Sala
try:
  log.info(f"START ADDED SALA DATA")
      
  query = spark.sql(f"""
    SELECT 
        fd.*
        ,COALESCE(hall.id_hall, 0) AS id_hall
    FROM first_data_view as fd
    LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as hall
        ON hall.id_system = fd.id_system
        and hall.hall_node_id = fd.terminal_node_id
        and hall.hall_type = 'Pago Premios'
""")
  
  query.createOrReplaceTempView("first_data_view")
  log.info(f"FINISH ADDED SALA DATA")

except Exception as ex:
  log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
  raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update Table

# COMMAND ----------

try:
    df_from_view = spark.table("first_data_view") 

    log.info("Unimos con la fila de termianal desconocido")
    df_union = df_from_view.unionByName(df_fixed, allowMissingColumns=True)

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_union)   

    df_audit = df_audit.withColumn("cod_status", F.col("cod_status").cast("string"))

    # Alinear columnas al orden real de la tabla destino antes del MERGE — mismo patrón que
    # ya usan los flujos "Sala-Terminal" y "Pago Premios" más abajo en este notebook. Este
    # era el único de los tres que pasaba df_audit tal cual, sin esta alineación.
    tabla = spark.table(f"{DST_FULL_TABLE_NAME}")
    columnas_destino = tabla.columns
    df_final = df_audit.select([c if c in df_audit.columns else lit(None).alias(c) for c in columnas_destino if c != "id_terminal"])

    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update delete_date

# COMMAND ----------

try:
    log.info("UPDATING delete_date VALUE IF APPLICABLE")

    merge_query = f"""
        MERGE INTO {DST_FULL_TABLE_NAME} AS dest
        USING {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall AS sl
        ON dest.id_hall = sl.id_hall
            AND sl.delete_date IS NOT NULL
            AND dest.delete_date IS NULL
        WHEN MATCHED THEN
            UPDATE SET dest.delete_date = sl.delete_date
    """

    spark.sql(merge_query)

    log.info("delete_date UPDATED SUCCESFULLY IN TABLE")
except Exception as e:
    log.error(f"ERROR UPDATING delete_date FIELD: {e}")
    raise

# COMMAND ----------

# Eliminar vistas temporales
spark.catalog.dropTempView("first_data_view")
# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
