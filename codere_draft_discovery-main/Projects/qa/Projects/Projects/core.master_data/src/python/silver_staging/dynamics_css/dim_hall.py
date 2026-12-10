# Databricks notebook source
# DBTITLE 1,Includes
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType, BooleanType, FloatType
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,Constant
# MAGIC %run ../../constants

# COMMAND ----------

# DBTITLE 1,Logs configuration
notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/dynamics_css/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# DBTITLE 1,Parameters configuration
# Catalogos utilizados 
SILVER_DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"
GOLD_CATALOG= f"{CATALOG_PREFIX}gold_products"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "dynamics_css" # Esquema de destino 
DST_TABLE= "dim_hall"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["hall_node_id","src_hall_id","hall"]

# Crear schema auxiliar si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tablas temporales de runs anteriores
for step in ["first_data"]:
    spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")

# COMMAND ----------

# DBTITLE 1,Create Table
try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
            id_system INT, --IdSistema
            system STRING, --Sistema
            src_hall_id STRING, --SalaDynId
            src_partnership_id STRING, --SociedadDynId
            src_license_id STRING, --PartnerDynId
            src_city_id STRING, --CiudadDynId
            hall STRING, --SalaNombre
            hall_node_id INT, --SalaNodoId
            cod_status INT, --CodEstado
            status STRING, --Estado
            src_primary_contact_id STRING, --ContactoPrincipalId
            primary_contact STRING, --ContactoPrincipal
            email STRING,
            phone_number STRING, --TelefonoPrincipal
            notes STRING, --Observacion
            opening_date TIMESTAMP, --FechaApertura
            closing_date TIMESTAMP, --FechaCierre
            tax_id STRING, --CIF
            phone_mobile STRING, --TelefonoMovil
            adsl_number STRING, --NumeroADSL
            partnership_sap STRING, --SociedadSAP
            phone_work STRING, --TelefonoTrabajo
            phone_additional_1 STRING, --TelefonoAdicional1
            phone_additional_2 STRING, --TelefonoAdicional2
            hall_type STRING, --TipoSala
            street_type STRING, --TipoVia
            verified_code BOOLEAN, --CodVerificada
            verified_name STRING, --Verificada
            id_partnership INT, --IdSociedad
            id_geography INT, --IdGeografia
            id_license INT, --IdPartner
            latitude FLOAT, --Latitud
            longitude FLOAT, --Longitud
            address STRING, --Direccion
            postal_code STRING, --CodigoPostal
            local_authorization_number STRING, --NumAutorizacionLocal
            account_number STRING, --NumeroCuenta
            delete_date TIMESTAMP, --FechaEliminado
            id_thirdparty_integration STRING, --IdIntegracionTerceros
            segment STRING, --Segmento
            mojo_server_id INT, --MojoServerId
            mojo_location_id INT, --MojoLocationId
            hall_subtype STRING, --SubTipoSala
            sap_code STRING, --CodigoSap
            sap_cost_center STRING, --CentroCosteSap
            id_thirdparty_integration_online STRING, --IdIntegracionTercerosOnline
            sap_online_code STRING, --CodigoSapOnline
            is_omnichannel BOOLEAN, --OmnichannelFlag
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

    log.info(f"TABLE CREATED {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Static Data Aggregation
try:
    log.info(f"START CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("id_system", IntegerType(), True),
        StructField("system", StringType(), True),
        StructField("src_hall_id", StringType(), False),
        StructField("src_partnership_id", StringType(), True),
        StructField("src_license_id", StringType(), True),
        StructField("src_city_id", StringType(), True),
        StructField("hall", StringType(), True),
        StructField("hall_node_id", IntegerType(), True),
        StructField("cod_status", IntegerType(), True),
        StructField("status", StringType(), True),
        StructField("src_primary_contact_id", StringType(), True),
        StructField("primary_contact", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone_number", StringType(), True),
        StructField("notes", StringType(), True),
        StructField("opening_date", TimestampType(), True),
        StructField("closing_date", TimestampType(), True),
        StructField("tax_id", StringType(), True),
        StructField("phone_mobile", StringType(), True),
        StructField("adsl_number", StringType(), True),
        StructField("partnership_sap", StringType(), True),
        StructField("phone_work", StringType(), True),
        StructField("phone_additional_1", StringType(), True),
        StructField("phone_additional_2", StringType(), True),
        StructField("hall_type", StringType(), True),
        StructField("street_type", StringType(), True),
        StructField("verified_code", BooleanType(), True),
        StructField("verified_name", StringType(), True),
        StructField("id_partnership", IntegerType(), True),
        StructField("id_geography", IntegerType(), True),
        StructField("id_license", IntegerType(), False)
    ])

    # Creación de socio desconocido : 
    row_desconocido = [
         (  0
            ,'Desconocido'
            ,"00000000-0000-0000-0000-000000000000" 
            ,"00000000-0000-0000-0000-000000000000" 
            ,"00000000-0000-0000-0000-000000000000"
            ,"00000000-0000-0000-0000-000000000000"
            ,'Desconocido'
            ,-1
            ,-1
            ,'Desconocido'
            ,"00000000-0000-0000-0000-000000000000"
            ,'Desconocido'
            ,'Desconocido'
            ,'Desconocido' 
            ,None
            ,None
            ,None 
            ,'Desconocido' 
            ,'Desconocido' 
            ,'Desconocido' 
            ,'N/A'
            ,'Desconocido'
            ,'Desconocido'
            ,'Desconocido'
            ,'Desconocido'
            ,'Desconocido'
            ,None
            ,'Desconocido'
            ,0
            ,0
            ,0)
    ]
           
    df_fixed = spark.createDataFrame(row_desconocido, schema=schema)

    log.info(f"FINISH CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ## Start Data Process

# COMMAND ----------

# DBTITLE 1,Querying data
try:
    log.info(f"START QUERY DATAFRAME FOR {DST_FULL_TABLE_NAME}")
        
    first_data_sql = f"""
       
        SELECT DISTINCT
            cast(s.iav_name AS string) AS system --Sistema
            ,UPPER(a.ParentAccountId) AS src_partnership_id --SociedadDynId
            ,UPPER(a.iav_partnerid) AS src_license_id --PartnerDynId
            ,UPPER(a.AccountId) AS src_hall_id --SalaDynId
            ,UPPER(a.iav_address1_cityid) AS src_city_id --CiudadDynId
            ,COALESCE(a.Name, 'Desconocido') AS hall --SalaNombre
            ,CASE 
                WHEN TRY_CAST(a.iav_nodo AS INT) NOT IN (NULL, 0) 
                THEN TRY_CAST(a.iav_nodo AS INT) 
                ELSE NULL 
            END AS hall_node_id --SalaNodoId
            ,COALESCE(CAST(sap.iav_sociedadSAP_name AS STRING), 'N/A') AS partnership_sap --SociedadSAP
            ,a.StatusCode AS cod_status --CodEstado
            ,CAST(sts.StatusCode_name AS STRING) AS status ---Estado
            ,a.PrimaryContactId AS src_primary_contact_id --ContactoPrincipalId
            ,COALESCE(cnt.FullName, 'Desconocido') AS primary_contact --ContactoPrincipal
            ,COALESCE(a.iav_CIF, 'Desconocido') AS tax_id --CIF
            ,COALESCE(a.EMailAddress1, 'Desconocido') AS email
            ,COALESCE(
                (case when a.Telephone1 != '0' then a.Telephone1 
                    else null 
                    end ) , 'Desconocido') AS phone_number --TelefonoPrincipal
            ,COALESCE(
                (case when a.iav_movil != '0' then a.iav_movil 
                    else null 
                    end), 'Desconocido') AS phone_mobile --TelefonoMovil
            ,COALESCE(
                (case when a.iav_telefonotrabajo != '0' then a.iav_telefonotrabajo 
                    else null 
                    end), 'Desconocido') AS phone_work --TelefonoTrabajo
            ,COALESCE(
                (case when a.iav_telefonoadicional1 != '0' then a.iav_telefonoadicional1 
                    else null 
                    end), 'Desconocido') AS phone_additional_1 --TelefonoAdicional1
            ,COALESCE(
                (case when a.iav_telefonoadicional2 != '0' then a.iav_telefonoadicional2 
                    else null 
                    end), 'Desconocido') AS phone_additional_2 --TelefonoAdicional2
            ,COALESCE(
                (case when a.iav_numeroadsl != '0' then a.iav_numeroadsl 
                    else null 
                    end), 'Desconocido') AS adsl_number --NumeroADSL
            ,a.iav_address_observacion AS notes --Observacion
            ,COALESCE(from_utc_timestamp(a.iav_apertura, 'Europe/Madrid'), NULL) AS opening_date --FechaApertura
            ,COALESCE(from_utc_timestamp(a.iav_cierre, 'Europe/Madrid'), NULL) AS closing_date --FechaCierre
            ,COALESCE(CAST(ts.iav_tiposala_name AS STRING), 'Desconocido') AS hall_type --TipoSala
            ,CAST(tsb.iav_subtiposala_name AS STRING) AS hall_subtype --SubTipoSala
            ,COALESCE(CAST(tv.iav_tiposvia_name AS STRING), 'Desconocido') AS street_type --TipoVia
            ,CAST(sg.iav_segment_name AS STRING) AS segment --Segmento
            ,a.iav_verificado AS verified_code --CodVerificada
            ,CAST(vrf.iav_verificado_name AS STRING) AS verified_name --Verificada
            ,a.address1_latitude AS latitude --Latitud
            ,a.address1_longitude AS longitude --Longitud
            ,a.address1_line1 AS address --Direccion
            ,CAST(a.address1_postalcode AS STRING) AS postal_code --CodigoPostal
            ,CAST(a.iav_authorizationnumber AS STRING) AS local_authorization_number --NumAutorizacionLocal
            ,CAST(a.iav_idmaquinasespana AS STRING) AS id_thirdparty_integration --IdIntegracionTerceros
            ,a.AccountNumber AS account_number --NumeroCuenta
            ,a.iav_mojo_serverid AS mojo_server_id --MojoServerId
            ,a.iav_mojo_locationid AS mojo_location_id --MojoLocationId
            ,CAST(a.iav_sapcode AS STRING) AS sap_code --CodigoSap
            ,CAST(a.iav_costcenter AS STRING) AS sap_cost_center --CentroCosteSap

            ,COALESCE(sys.id_system, 0) AS id_system --IdSistema 
            ,COALESCE(lic.id_license, 0) AS id_license --IdPartner
            ,COALESCE(part.id_partnership, 0) AS id_partnership --IdSociedad
            ,COALESCE(geo.id_geography, 0) AS id_geography --IdGeografia
            ,COALESCE(account.DoNotSendMM, FALSE) AS is_omnichannel --OmnichannelFlag

        FROM {SILVER_DYNAMIC_CATALOG}.css.account AS a 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS iav_tipovia, Value AS iav_tiposvia_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='iav_tipovia') AS tv 
            on (a.iav_tipovia = tv.iav_tipovia) 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS iav_subtiposala, Value AS iav_subtiposala_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='iav_subtiposala') AS tsb 
            on (a.iav_subtiposala = tsb.iav_subtiposala) 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS iav_tiposala, Value AS iav_tiposala_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='iav_tiposala') AS ts 
            on (a.iav_tiposala = ts.iav_tiposala) 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS iav_sociedadSAP, Value AS iav_sociedadSAP_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='iav_sociedadsap') AS sap 
            on (a.iav_sociedadSAP = sap.iav_sociedadSAP) 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS StatusCode, Value AS StatusCode_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='statuscode') AS sts 
            on (a.StatusCode = sts.StatusCode) 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS iav_verificado, 
                Value AS iav_verificado_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='iav_verificado') AS vrf  
            on (a.iav_verificado = cast(vrf.iav_verificado as boolean)) 
        LEFT OUTER JOIN 
                (SELECT AttributeValue AS iav_segment, Value AS iav_segment_name 
                FROM {SILVER_DYNAMIC_CATALOG}.css.stringmap  
                WHERE objecttypecode = 'account' and AttributeName='iav_segment') AS sg 
            on (a.iav_segment = sg.iav_segment) 

        --Consultas a las tablas de dynamics 
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_partner  AS prtnr  
            on (prtnr.iav_partnerid = a.iav_partnerid)
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.iav_sistema AS s  
            on (prtnr.iav_sistemaId = s.iav_sistemaId)
        LEFT OUTER JOIN {SILVER_DYNAMIC_CATALOG}.css.contact AS cnt  
            on (cnt.ContactId = a.PrimaryContactId)

        --Consultas para traer la informacion de la dimension sistema/systems
        LEFT JOIN {GOLD_CATALOG}.sportbook.dim_systems AS sys  
            on (UPPER(s.iav_sistemaId) = sys.src_system_id)                                    

        --Consultas para traer la informacion de la dimension partner/license
        LEFT JOIN {GOLD_CATALOG}.sportbook.dim_license AS lic  
            on (a.iav_partnerid = lic.src_license_id)

        --Consultas para traer la informacion de la dimension sociedad/partnership
        LEFT JOIN {GOLD_CATALOG}.sportbook.dim_partnership AS part  
            on (a.ParentAccountId = part.src_partnership_id)

        --Consultas para traer la informacion de la dimension geografia
        LEFT JOIN {GOLD_CATALOG}.sportbook.dim_geography AS geo
            on (a.iav_address1_cityid = geo.src_city_id)

        --Consulta para traer la informacion de OmnichannelFlag
        LEFT JOIN {SILVER_DYNAMIC_CATALOG}.codereid_cdrid_mscrm.accountbase AS account
            on (CAST(account.iav_CssRecordID AS STRING) = a.AccountId
            and CAST(account.iav_CssRecordID AS STRING) IS NOT NULL)

        where a.CustomerTypeCode = 3 
        and (a.iav_tiposala != 808340003 OR (a.iav_tiposala = 808340003 and UPPER(a.Name) LIKE 'DELEGA%'))
        and s.iav_name <> 'Promo Colombia'
        order by src_hall_id

    """)

    AUX_FIRST_DATA = f"{DST_CATALOG}.etl.aux_{DST_TABLE}_first_data"
    spark.sql(f"CREATE OR REPLACE TABLE {AUX_FIRST_DATA} AS {first_data_sql}")

    log.info(f"FINISH QUERYING DATA")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Final Table and Add Audit Column

# COMMAND ----------

try:
    first_data = spark.table(AUX_FIRST_DATA)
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
# MAGIC ## Create Destination Table

# COMMAND ----------

try:
    # Crear tabla si no existe
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write destination table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark,DST_FULL_TABLE_NAME,df_final,LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ##Ending Process

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
