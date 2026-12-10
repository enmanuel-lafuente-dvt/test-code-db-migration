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
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# DBTITLE 1,Parameters configuration
# Catalogos utilizados 
SILVER_DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"
GOLD_PRODUCTS_CATALOG= f"{CATALOG_PREFIX}gold_products"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino  
DST_SCHEMA= "corporate" # Esquema de destino
DST_TABLE= "dim_hall"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["hall_node_id","src_hall_id","hall"]

# COMMAND ----------

# DBTITLE 1,Create Table
try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
            id_hall BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0), --IdSala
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
            venue_code INT, --VenueCode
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
        
    first_data = spark.sql(f"""
    select 
        system,
        src_partnership_id,
        src_license_id,
        src_hall_id,
        src_city_id,
        hall,
        hall_node_id,
        partnership_sap,
        cod_status,
        status,
        src_primary_contact_id,
        primary_contact,
        tax_id,
        email,
        phone_number,
        phone_mobile,
        phone_work,
        phone_additional_1,
        phone_additional_2,
        adsl_number,
        notes,
        opening_date,
        closing_date,
        hall_type,
        hall_subtype,
        street_type,
        segment,
        verified_code,
        verified_name,
        latitude,
        longitude,
        address,
        postal_code,
        local_authorization_number,
        id_thirdparty_integration,
        account_number,
        mojo_server_id,
        mojo_location_id,
        sap_code,
        sap_cost_center,
        id_system,
        id_license,
        id_partnership,
        id_geography,
        is_omnichannel
    FROM {SILVER_STAGING_CATALOG}.dynamics_css.dim_hall
    """)

    first_data.createOrReplaceTempView("first_data_view")
    log.info(f"FINISH QUERYING DATA")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###VenueCode

# COMMAND ----------

# DBTITLE 1,f_GetNodeParameterValues_pgdKeyV3_Madrid
def f_GetNodeParameterValues_pgdKeyV3_Madrid(IDNODO: int,CLAVE_PARAM: str ,GRUPO_PARAM: int):
    try:
        query_ResultSet = f"""
            SELECT di_DefaultTranslation as VALOR_PARAMETRO
            FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues 
            JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions
                ON (
                    pv_ParameterDefinitionsNr = p_ParameterDefinitionsId AND  
                    pv_NodesNr = {IDNODO} AND 
                    p_Key = '{CLAVE_PARAM}' AND 
                    p_ParameterGroupDefinitionsNr = {GRUPO_PARAM}
                ) 
            JOIN {SILVER_MADRID_CATALOG}.madrid_generalservice.dictionaryentries
                ON di_DictionaryEntriesId = pv_ValueDictionaryEntriesNr
        """

        ResultSet = spark.sql(query_ResultSet)

        if ResultSet is not None and ResultSet.count() > 0:
            # Si devuelve un valor tengo que devolverlo y cerrar la funcion 
            return ResultSet.first()["VALOR_PARAMETRO"]   
            print("encontro calculo en ResultSet")

        else:
            # Si devuelve 0 filas
            try:        

                TerminalNodesHierarchyPath = spark.sql(f"""
                            WITH RECURSIVE TerminalNodesHierarchyPath AS (
                                SELECT 
                                    r.n_NodesId,
                                    r.n_ParentNodesNr,
                                    r.n_NodeTypesNr,
                                    r.n_Name,
                                    r.n_Status,
                                    0 AS Level
                                FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes AS r
                                WHERE r.n_ParentNodesNr IN (4120)

                                UNION ALL

                                SELECT 
                                    r.n_NodesId,
                                    r.n_ParentNodesNr,
                                    r.n_NodeTypesNr,
                                    r.n_Name,
                                    r.n_Status,
                                    d.Level + 1
                                FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes AS r
                                INNER JOIN TerminalNodesHierarchyPath AS d 
                                    ON r.n_ParentNodesNr = d.n_NodesId
                            )
                            SELECT * FROM TerminalNodesHierarchyPath limit 5000000
                """)

                TerminalNodesHierarchyPath.createOrReplaceTempView("TerminalNodesHierarchyPath")

                query_ResultSet2 = spark.sql(f"""
                            select  todo.VALOR_PARAMETRO,
                                    todo.Level
                            from 
                            (
                                select 
                                    t.level,
                                    de.di_DefaultTranslation as VALOR_PARAMETRO
                                from TerminalNodesHierarchyPath as t
                                JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues as pv
                                    ON pv.pv_NodesNr = t.n_NodesId   
                                JOIN {SILVER_MADRID_CATALOG}.madrid_generalservice.dictionaryentries AS de
                                    ON de.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
                                and  pv.pv_ParameterDefinitionsNr in 
                                    (
                                    SELECT p.p_ParameterDefinitionsId 
                                    FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions as p
                                    where p.p_Key = '{CLAVE_PARAM}'
                                    and p.p_ParameterGroupDefinitionsNr = {GRUPO_PARAM}
                                    )
                                JOIN (
                                    SELECT n_NodeTypesNr
                                    FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes
                                    WHERE n_NodesId = {IDNODO}
                                ) AS nt
                                    ON (pv.pv_NodeTypesNr = nt.n_NodeTypesNr OR pv.pv_NodeTypesNr = -1)
                                WHERE pv.pv_Inherits = true
                                    AND t.Level > 0

                                UNION ALL 

                                select 
                                    999999 as level,
                                    de.di_DefaultTranslation as VALOR_PARAMETRO
                                FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions as p
                                JOIN {SILVER_MADRID_CATALOG}.madrid_generalservice.dictionaryentries AS de
                                    ON de.di_DictionaryEntriesId = p.p_DefaultDictionaryEntriesNr
                                where p.p_Key = '{CLAVE_PARAM}'
                                and p.p_ParameterGroupDefinitionsNr = {GRUPO_PARAM}
                                and not exists(
                                    select pv.pv_ValueDictionaryEntriesNr
                                    from TerminalNodesHierarchyPath as t
                                    join {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues as pv
                                    where pv.pv_NodesNr = t.n_NodesId 
                                    and pv_ParameterDefinitionsNr in
                                        (
                                        SELECT p.p_ParameterDefinitionsId 
                                        FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions as p
                                        where p.p_Key = '{CLAVE_PARAM}'
                                        and p.p_ParameterGroupDefinitionsNr = {GRUPO_PARAM}
                                        )
                                    and (
                                            (
                                            pv.pv_Inherits = true
                                            and Level > 0
                                            and (
                                                    pv.pv_NodeTypesNr = (
                                                    SELECT n_NodeTypesNr FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes
                                                    WHERE n_NodesId = {IDNODO}
                                                    )
                                                    or pv.pv_NodeTypesNr = -1
                                                )
                                            )
                                            or (
                                            Level = 0
                                            and (
                                                    pv.pv_NodeTypesNr = (
                                                    SELECT n_NodeTypesNr FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes
                                                    WHERE n_NodesId = {IDNODO}
                                                    )
                                                    or pv.pv_NodeTypesNr = -1
                                                )
                                            )
                                        )
                                    )
                            ) as todo               
                        """)
                
                
                query_ResultSet2.createOrReplaceTempView("ResultSet2")
                ResultSet2 = spark.sql("SELECT VALOR_PARAMETRO FROM ResultSet2 ORDER BY Level ASC LIMIT 1")
                return ResultSet2.first()["VALOR_PARAMETRO"]
            
            except Exception as ex:
                log.error(f"ERROR IN SEARCHING VALOR PARAMETER --> {ex}")
                raise

    except Exception as ex:
        log.error(f"ERROR IN f_GetNodeParameterValues_pgdKeyV3_Madrid --> {ex}")
        raise

# COMMAND ----------

# DBTITLE 1,Calculate VenueCode
try:
    log.info("STARTING VenueCode CALCULATION PROCESS")

    query = f"""
        WITH RECURSIVE TerminalsUnderNode AS (
            SELECT 
                r.n_NodesId,
                r.n_ParentNodesNr,
                r.n_NodeTypesNr,
                r.n_Name,
                r.n_Status,
                0 AS Level
            FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes AS r
            WHERE r.n_ParentNodesNr IN (4120)

            UNION ALL

            SELECT 
                r.n_NodesId,
                r.n_ParentNodesNr,
                r.n_NodeTypesNr,
                r.n_Name,
                r.n_Status,
                d.Level + 1
            FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes AS r
            INNER JOIN TerminalsUnderNode AS d
                ON r.n_ParentNodesNr = d.n_NodesId
        )
        SELECT * FROM TerminalsUnderNode LIMIT 5000000
        """


    TerminalsUnderNode_df = spark.sql(query)
    TerminalsUnderNode_df.createOrReplaceTempView("TerminalsUnderNode")

    #me guardo todos los nNodesId en este df 
    nodes_df = spark.sql("""SELECT n_NodesId FROM TerminalsUnderNode WHERE n_NodeTypesNr = 102""")

    #lista vacía llamada results donde se van a ir guardando los resultados de cada nodo.
    #cada elemento de results será una tupla (nodo_id, venue_code).
    results = []

    # solo los IDs y procesar en lotes pequeños 
    node_ids = [row["n_NodesId"] for row in nodes_df.collect()] 
    log.info("FULL SET OF IDS TO PROCESS:")
    print(node_ids)
    batch_size = 37  # cuantas lote de nodos se va a procesar a la vez 

    for i in range(0, len(node_ids), batch_size): #creamos lotes
        batch = node_ids[i:i+batch_size] #tomo un subconjunto de IDs correspondiente al lote actual.
        log.info("SUBSET OF IDS:")
        print(batch)
        batch_results = [(node_id, f_GetNodeParameterValues_pgdKeyV3_Madrid(node_id, "TillCode", 3611)) for node_id in batch]
        log.info("THEIR RESULTS:")
        print(batch_results)
        results.extend(batch_results) #agrega todos los resultados del lote a la lista final results.

    #DataFrame a partir de los resultados
    results_df = spark.createDataFrame(results, ["n_NodesId", "VenueCode"])

    #Join con el DF original
    nodes_df = nodes_df.join(results_df, on="n_NodesId", how="left")

    log.info("DATA IS SAVED IN THE DF: nodes_df")
    nodes_df.createOrReplaceTempView("nodes_df")

    log.info("FINISHED CALCULATING THE DATA")

    spark.catalog.dropTempView("results_df")
    spark.catalog.dropTempView("TerminalsUnderNode")

except Exception as ex:
    log.error(f"ERROR IN THE VENUECODE CALCULATION PROCESS --> {ex}")
    raise 

# COMMAND ----------

# DBTITLE 1,Querying Column VenueCode
try:
    log.info("ADDING VenueCode DATA TO THE MAIN DATAFRAME")

    query = spark.sql("""
        SELECT
            fd.*,
            CASE 
                WHEN fd.id_system = 3 AND try_cast(n.VenueCode as int) <> 0 THEN try_cast(n.VenueCode as int)
                ELSE NULL
            END as venue_code
        FROM first_data_view AS fd
        LEFT JOIN nodes_df AS n
            ON n.n_NodesId = fd.hall_node_id

    """)

    query.createOrReplaceTempView("first_data_view")
    log.info("FINISHED ADDING VenueCode DATA")

except Exception as ex:
    log.error(f"ERROR ADDING VenueCode DATA TO THE MAIN DATAFRAME --> {ex}")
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

    log.info(f"START - Create table if not exists {DST_FULL_TABLE_NAME}")
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    log.info(f"FINISH - Table {DST_FULL_TABLE_NAME} created or already exists")
except Exception as ex:
    log.error(f"ERROR MERGING DATAFRAMES AND ADDING AUDIT COLUMNS --> {ex}")
    raise ex 

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest Table

# COMMAND ----------

try:
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
    spark.catalog.dropTempView("nodes_df")
except Exception as e:
    log.error(f"ERROR INGESTING THE TABLE: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update information about Salas 

# COMMAND ----------

# MAGIC %md
# MAGIC ### Salas ficticias

# COMMAND ----------

# DBTITLE 1,vLoad_SalasLicencia
try:
    log.info("START QUERYING THE INFORMATION FROM THE TEMPVIEW: vLoad_SalasLicencia")
    
    query = spark.sql(f""" --vLoad_SalasLicencia
            SELECT id_system
                ,cast(system as STRING) as system 
                ,"00000000-0000-0000-0000-000000000000" as src_hall_id
                ,"00000000-0000-0000-0000-000000000000" as src_partnership_id
                ,src_license_id AS src_license_id
                ,"00000000-0000-0000-0000-000000000000" as src_city_id
                ,cast(concat('Sala ', license) as STRING) as hall
                ,license_node_id as hall_node_id
                ,cod_status
                ,cast(cod_status as STRING) as status
                ,"00000000-0000-0000-0000-000000000000" as src_primary_contact_id
                ,cast('Desconocido' as STRING) as primary_contact
                ,cast('Desconocido' as STRING) as email
                ,cast('Desconocido' as STRING) as phone_number
                ,null as notes
                ,null as opening_date
                ,null as closing_date
                ,cast('Desconocido' as STRING) as tax_id
                ,cast('Desconocido' as STRING) as phone_mobile
                ,cast('Desconocido' as STRING) as adsl_number
                ,partnership_sap_code as partnership_sap
                ,cast('Desconocido' as STRING) as phone_work
                ,cast('Desconocido' as STRING) as phone_additional_1
                ,cast('Desconocido' as STRING) as phone_additional_2
                ,case when is_online = 1 then cast('Online' as STRING) else cast('Presencial' as STRING) end as hall_type
                ,case when is_online = 1 then cast('Online' as STRING) else cast('Presencial' as STRING) end as hall_subtype
                ,cast('Desconocido' as STRING) as street_type
                ,cast('Desconocido' as STRING) as segment
                ,cast(1 as BOOLEAN) as verified_code
                ,cast('Desconocido' as STRING) as verified_name
                ,0 as id_partnership
                ,0 as id_geography
                ,id_license
                ,cast(0 as boolean) as is_omnichannel
            FROM {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license
            where id_license > 0
    """)

    query.createOrReplaceTempView("vLoad_SalasLicencia")
    log.info("vLoad_SalasLicencia CREATED")
except Exception as e:
    log.error(f"ERROR OCCURRED FROM THE TEMPVIEW: vLoad_SalasLicencia {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Centro Coste Online - Salas Ficticias
try:
    log.info("ADD HALLS INFO TO TEMPVIEW: vLoad_SalasLicencia ")
    
    query = spark.sql(f"""
        SELECT sl.*
            --
            ,fh.id_thirdparty_integration_online
            ,fh.sap_code as sap_online_code
        FROM vLoad_SalasLicencia sl
        LEFT JOIN {SILVER_STAGING_CATALOG}.dynamics_css.fictitious_halls fh
            ON fh.partnership_sap_code = sl.partnership_sap
        WHERE fh.cod_node_type = 1
    """)

    query.createOrReplaceTempView("vLoad_SalasLicencia")
    log.info("vLoad_SalasLicencia UPDATED")
except Exception as e:
    log.error(f"ERROR OCCURRED IN CENTRO COSTE ONLINE - SALAS FICTICIAS ONLINE: {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Centro Coste - Salas Ficticias
try:
    log.info("ADD HALLS INFO TO TEMPVIEW: vLoad_SalasLicencia ")

    query = spark.sql(f"""
            SELECT 
                sl.*
                ,fh.id_thirdparty_integration_online as id_thirdparty_integration
                ,fh.sap_code 
            FROM vLoad_SalasLicencia as sl
            LEFT JOIN {SILVER_STAGING_CATALOG}.dynamics_css.fictitious_halls as fh
                ON fh.partnership_sap_code = sl.partnership_sap
            WHERE fh.cod_node_type = 2
    """)
    query.createOrReplaceTempView("Salas_Ficticias")
    log.info("vLoad_SalasLicencia UPDATED")
except Exception as e:
    log.error(f"ERROR OCCURRED IN CENTRO COSTE - SALAS FICTICIAS : {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC #### Update Table

# COMMAND ----------

try:
    df_from_view = spark.table("Salas_Ficticias") 

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_from_view)
   
    log.info("Seleccion Columnas")
    tabla = spark.table(f"{DST_FULL_TABLE_NAME}")
    columnas_destino = tabla.columns
    df_final = df_audit.select([c if c in df_audit.columns else lit(None).alias(c) for c in columnas_destino if c != "id_hall"])
    
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    
    log.info(f"VALUES WRITTEN")

    spark.catalog.dropTempView("Salas_Ficticias")
except Exception as e:
    log.error(f"ERROR UPDATING TABLE DATA:: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Salas de tipo Bar y Especial

# COMMAND ----------

# DBTITLE 1,vLoad_SalasBarEspecial
try:
    log.info(f"START QUERYING vLoad_SalasBarEspecial")
        
    query = spark.sql(f"""
            SELECT 
                id_hall,
                id_system,
                system,
                src_hall_id,
                src_partnership_id,
                src_license_id,
                src_city_id,
                hall,
                hall_node_id,
                cod_status,
                status,
                src_primary_contact_id,
                primary_contact,
                email,
                phone_number,
                notes,
                opening_date,
                closing_date,
                tax_id,
                phone_mobile,
                adsl_number,
                partnership_sap,
                phone_work,
                phone_additional_1,
                phone_additional_2,
                hall_type,
                street_type,
                verified_code,
                verified_name,
                id_partnership,
                id_geography,
                id_license,
                latitude,
                longitude,
                address,
                postal_code,
                local_authorization_number,
                account_number,
                id_thirdparty_integration,
                segment,
                mojo_server_id,
                mojo_location_id,
                hall_subtype,
                sap_code,
                sap_cost_center,
                id_thirdparty_integration_online,
                sap_online_code,
                is_omnichannel,
                venue_code
            from {DST_FULL_TABLE_NAME} 
            where hall_type in ('Bar','Especial')
    """)
    query.createOrReplaceTempView("vLoad_SalasBarEspecial") 
    log.info("CREATED vLoad_SalasBarEspecial")
except Exception as e:
    log.error(f"CREATING TEMPVIEW --> {e}")
    raise

# COMMAND ----------

try:
    log.info("SEARCHING FOR MAXIMUM SalaTerminalNodoId IN vLoad_SalasBarEspecial")
        
    query = spark.sql(f"""  
        WITH Max_TerminalNodoId AS (
            SELECT t.id_hall
                ,max(t.terminal_node_id) as SalaTerminalNodoId 
                ,count(1) as NumeroTerminales
          FROM {GOLD_PRODUCTS_CATALOG}.sportbook.dim_terminals as t
          INNER JOIN {DST_FULL_TABLE_NAME} as s 
            ON t.id_hall = s.id_hall
          WHERE s.hall_type in ('Bar','Especial')
          GROUP BY t.id_hall
          ORDER BY t.id_hall
        )
        SELECT 
            s.id_hall,
            s.id_system,
            s.system,
            s.src_hall_id,
            s.src_partnership_id,
            s.src_license_id,
            s.src_city_id,
            s.hall,
            s.cod_status,
            s.status,
            s.src_primary_contact_id,
            s.primary_contact,
            s.email,
            s.phone_number,
            s.notes,
            s.opening_date,
            s.closing_date,
            s.tax_id,
            s.phone_mobile,
            s.adsl_number,
            s.partnership_sap,
            s.phone_work,
            s.phone_additional_1,
            s.phone_additional_2,
            s.hall_type,
            s.street_type,
            s.verified_code,
            s.verified_name,
            s.id_partnership,
            s.id_geography,
            s.id_license,
            s.latitude,
            s.longitude,
            s.address,
            s.postal_code,
            s.local_authorization_number,
            s.account_number,
            s.id_thirdparty_integration,
            s.segment,
            s.mojo_server_id,
            s.mojo_location_id,
            s.hall_subtype,
            s.sap_code,
            s.sap_cost_center,
            s.id_thirdparty_integration_online,
            s.sap_online_code,
            s.is_omnichannel,
            s.venue_code,
            COALESCE(s.hall_node_id, t.SalaTerminalNodoId) AS hall_node_id 
        FROM vLoad_SalasBarEspecial s
        INNER JOIN Max_TerminalNodoId t 
            ON s.id_hall = t.id_hall
        WHERE 
            t.SalaTerminalNodoId IS NOT NULL  -- Terminal encontrado
            AND (
                s.hall_node_id IS NULL  -- Sala sin nodo
                OR s.hall_node_id != t.SalaTerminalNodoId  -- Nodo diferente
            )
    """)
    
    query.createOrReplaceTempView("vLoad_SalasBarEspecial")
    log.info("CREATED vLoad_SalasBarEspecial")
except Exception as e:
    log.error(f"CREATING TEMPVIEW --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC #### Update Table

# COMMAND ----------

try:
    df_from_view = spark.table("vLoad_SalasBarEspecial") 

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_from_view)

    log.info("Seleccion Columnas")
    tabla = spark.table(f"{DST_FULL_TABLE_NAME}")
    columnas_destino = tabla.columns
    df_final = df_audit.select([c if c in df_audit.columns else lit(None).alias(c) for c in columnas_destino if c != "id_hall"])
    
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR UPDATING TABLE DATA: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Salas de rejuego

# COMMAND ----------

# DBTITLE 1,vLoad_SalasRejuego
try:
    log.info(f"START QUERYING THE INFORMATION FROM THE TEMPVIEW: vLoad_SalasRejuego")
        
    query = spark.sql(f"""  
        WITH vActiveNodes AS (
                SELECT  src_system_id as id_system
                        ,cast(src_system_cd as STRING) as system 
                        ,"00000000-0000-0000-0000-000000000000" as src_hall_id
                        ,"00000000-0000-0000-0000-000000000000" as src_partnership_id
                        ,"00000000-0000-0000-0000-000000000000" as src_city_id
                        ,cast(concat('Sala Rejuego ', node_root_bgt_name) as STRING) as hall
                        ,rebook_node_bgt_id as hall_node_id
                        ,"00000000-0000-0000-0000-000000000000" as src_primary_contact_id
                        ,cast('Desconocido' as STRING) as primary_contact
                        ,cast('Desconocido' as STRING) as email
                        ,cast('Desconocido' as STRING) as phone_number
                        ,null as notes
                        ,null as opening_date
                        ,null as closing_date
                        ,cast('Desconocido' as STRING) as tax_id
                        ,cast('Desconocido' as STRING) as phone_mobile
                        ,cast('Desconocido' as STRING) as adsl_number
                        ,cast('Desconocido' as STRING) as phone_work
                        ,cast('Desconocido' as STRING) as phone_additional_1
                        ,cast('Desconocido' as STRING) as phone_additional_2
                        ,cast('Sala-Rejuego' as STRING) as hall_type
                        ,cast('Sala-Rejuego' as STRING) as hall_subtype
                        ,cast('Desconocido' as STRING) as street_type
                        ,cast('Desconocido' as STRING) as segment
                        ,cast(1 as BOOLEAN) verified_code
                        ,cast('Desconocido' as STRING) as verified_name
                        ,0 as id_partnership
                        ,0 as id_geography
                        ,cast(0 as boolean) as is_omnichannel
                        ,node_root_bgt_id as PartnerNodoId

                FROM {SILVER_STAGING_CATALOG}.bgt.root_active_nodes_bgt 
                where rebook_node_bgt_id > 0
        )
        SELECT
            v.*
            ,lic.id_license
            ,lic.src_license_id
            ,lic.cod_status 
            ,cast(lic.status as STRING) as status
            ,lic.partnership_sap_code 
        From vActiveNodes as v
        left join {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as lic 
        ON v.id_system = lic.id_system
            AND v.PartnerNodoId = lic.license_node_id 
    """)

    query.createOrReplaceTempView("vLoad_SalasRejuego")
    log.info(f"CREATED vLoad_SalasRejuego")

except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Centro Coste Online - Salas Ficticias
try:
    log.info("ADD HALLS INFO TO TEMPVIEW: vLoad_SalasRejuego ")

    query = spark.sql(f"""
            SELECT sl.*
                --
                ,fh.id_thirdparty_integration_online
                ,fh.sap_code as sap_online_code
            FROM vLoad_SalasRejuego AS sl
            LEFT JOIN {SILVER_STAGING_CATALOG}.dynamics_css.fictitious_halls AS fh
            ON fh.partnership_sap_code = sl.partnership_sap_code
            WHERE fh.cod_node_type = 1
    """)

    query.createOrReplaceTempView("vLoad_SalasRejuego")

    log.info("UPDATED vLoad_SalasRejuego")
except Exception as e:
    log.error(f"ERROR  : {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Centro Coste - Salas Pago Tickets Rejuego
try:
    log.info("ADD HALLS INFO TO TEMPVIEW: vLoad_SalasRejuego ")

    query = spark.sql(f"""
            SELECT 
                 sl.*
                ,fh.id_thirdparty_integration_online as id_thirdparty_integration
                ,fh.sap_code 
            FROM vLoad_SalasRejuego sl
            LEFT JOIN {SILVER_STAGING_CATALOG}.dynamics_css.fictitious_halls fh
            ON fh.partnership_sap_code = sl.partnership_sap_code
            WHERE fh.cod_node_type = 4
    """)

    query.createOrReplaceTempView("vLoad_SalasRejuego")
    log.info("UPDATED vLoad_SalasRejuego ")
except Exception as e:
    log.error(f"ERROR OCCURRED IN Salas Pago Tickets Rejuego : {e}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC #### Update Table

# COMMAND ----------

try:
    df_from_view = spark.table("vLoad_SalasRejuego") 

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_from_view)

    log.info("Seleccion Columnas")
    tabla = spark.table(f"{DST_FULL_TABLE_NAME}")
    columnas_destino = tabla.columns
    df_final = df_audit.select([c if c in df_audit.columns else lit(None).alias(c) for c in columnas_destino if c != "id_hall"])
    
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR UPDATING TABLE DATA: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Salas de pago premios

# COMMAND ----------

# DBTITLE 1,vLoad_SalasPagoPremios
try:
    log.info("START QUERYING THE INFORMATION FROM THE TEMPVIEW: vLoad_SalasPagoPremios")
    
    query = spark.sql(f"""

            SELECT fh.id_system
                  ,"00000000-0000-0000-0000-000000000000" as src_hall_id
                  ,"00000000-0000-0000-0000-000000000000" as src_partnership_id
                  ,"00000000-0000-0000-0000-000000000000" as src_city_id
                  ,cast(fh.hall_name as STRING) as hall
                  ,fh.node_cd as hall_node_id
                  ,"00000000-0000-0000-0000-000000000000" as src_primary_contact_id
                  ,cast('Desconocido' as STRING) as primary_contact
                  ,cast('Desconocido' as STRING) as email
                  ,cast('Desconocido' as STRING) as phone_number
                  ,null as notes
                  ,null as opening_date
                  ,null as closing_date
                  ,cast('Desconocido' as STRING) as tax_id
                  ,cast('Desconocido' as STRING) as phone_mobile
                  ,cast('Desconocido' as STRING) as adsl_number
                  ,cast('Desconocido' as STRING) as phone_work
                  ,cast('Desconocido' as STRING) as phone_additional_1
                  ,cast('Desconocido' as STRING) as phone_additional_2
                  ,cast('Pago Premios' as STRING) as hall_type
                  ,cast('Pago Premios' as STRING) as hall_subtype
                  ,cast('Desconocido' as STRING) as street_type
                  ,cast('Desconocido' as STRING) as segment
                  ,cast(1 as BOOLEAN) as verified_code
                  ,cast('Desconocido' as STRING) as verified_name
                  ,0 as id_partnership
                  ,0 as id_geography
                  ,fh.sap_code 
                  ,fh.partnership_sap_code
                  ,fh.id_thirdparty_integration_online
                  ,fh.sap_cost_center
                  ,cast(0 as boolean) as is_omnichannel
            FROM {SILVER_STAGING_CATALOG}.dynamics_css.fictitious_halls AS fh 
            where cod_node_type = 3
            """)

    query.createOrReplaceTempView("vLoad_SalasPagoPremios") 

    log.info("CREATED vLoad_SalasPagoPremios")
except Exception as e:
    log.error(f"ERROR OCCURRED IN ADDED : {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Adding dim_license
try:
    log.info("STARTING ADDING INFO FOR dim_license to vLoad_SalasPagoPremios ")
    
    query = spark.sql(f"""
            SELECT
                 v.*
                ,lic.id_license
                ,cast(lic.system as STRING) as system
                ,lic.src_license_id
                ,lic.cod_status
                ,cast(lic.status as string) as status
            From vLoad_SalasPagoPremios as v
            left join {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license  as lic 
            ON v.partnership_sap_code = lic.partnership_sap_code
    """)
    query.createOrReplaceTempView("vLoad_SalasPagoPremios") 
    log.info("FINISHED ADDING DATA")

except Exception as e:
    log.error(f"ERROR OCCURRED IN ADDED : {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC #### Update Table

# COMMAND ----------

try:
    df_from_view = spark.table("vLoad_SalasPagoPremios") 

    log.info("Agregacion de las columnas de Auditoria")
    df_audit = functions_delta.add_audit_columns(spark, df_from_view)
   
    log.info("Seleccion Columnas")
    tabla = spark.table(f"{DST_FULL_TABLE_NAME}")
    columnas_destino = tabla.columns
    df_final = df_audit.select([c if c in df_audit.columns else lit(None).alias(c) for c in columnas_destino if c != "id_hall"])
    
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR UPDATING TABLE DATA: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Eliminados

# COMMAND ----------

# DBTITLE 1,Dimension y Sala-Licencia
try:
    log.info("STARTING SEARCH FOR VALUES IN THE DIMENSION AND THEIR ORIGIN")
    query = spark.sql(f"""
        with DynamicsSalas as (
            SELECT distinct
                AccountId As SalaDynId_LKP
                ,current_timestamp() as FechaEliminado_LKP
            FROM {SILVER_DYNAMIC_CATALOG}.css.account 
            where CustomerTypeCode = 3
        )
        SELECT 
            fd.* ,
            ds.FechaEliminado_LKP
        FROM {DST_FULL_TABLE_NAME} as fd
        LEFT JOIN DynamicsSalas as ds
            ON (fd.src_hall_id = ds.salaDynId_LKP)
        where ds.SalaDynId_LKP IS NULL -- ← no hay match
        and fd.id_hall <> 0
        and fd.src_hall_id <> '00000000-0000-0000-0000-000000000000'
        and fd.hall_type not in ('Desconocido','Sala-Licencia','Sala-Rejuego')

    """)

    #display(query)
    query.createOrReplaceTempView("vDimension") 
    log.info("CREATED vDimension")

    log.info("SEARCHING FOR HALL INFORMATION USING THE LICENSE DIMENSION")
    query = spark.sql(f"""
        with dimlicense as (
                select 
                     lic.id_system --IdSistema
                    ,lic.license_node_id --SalaNodoId
                    ,lic.partnership_sap_code --SociedadSAP
                    ,current_timestamp() as FechaEliminado_LKP
                FROM {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as lic
                where lic.id_license > 0
        )
        SELECT 
            fd.* ,
            dl.FechaEliminado_LKP
        FROM {DST_FULL_TABLE_NAME} as fd 
        LEFT JOIN dimlicense as dl
        ON fd.id_system = dl.id_system
            and fd.hall_node_id = dl.license_node_id
            and fd.partnership_sap = dl.partnership_sap_code
        where dl.license_node_id IS NULL   -- ← no hay match 
        and fd.hall_type = 'Sala-Licencia'
    """)

    query.createOrReplaceTempView("vDimSala_Licencia") 
    log.info("CREATED vDimSala_Licencia")
except Exception as e:
    log.error(f"ERROR QUERYING THE DIMENSION: {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Update Column FechaEliminado
try:
    log.info("UPDATING FechaEliminado VALUE IF APPLICABLE")

    merge_query = f"""
        MERGE INTO {DST_FULL_TABLE_NAME} AS dst
        USING (
            SELECT id_hall, hall_node_id, src_hall_id FROM vDimension
            UNION ALL
            SELECT id_hall, hall_node_id, src_hall_id FROM vDimSala_Licencia
        ) src
        ON dst.id_hall = src.id_hall
        AND dst.hall_node_id = src.hall_node_id
        AND dst.src_hall_id = src.src_hall_id
        WHEN MATCHED AND dst.delete_date IS NULL THEN
        UPDATE SET dst.delete_date = current_timestamp()
    """
    
    spark.sql(merge_query)
    log.info("FechaEliminado UPDATED SUCCESFULLY IN TABLE")
except Exception as e:
    log.error(f"ERROR UPDATING FECHAELIMINADO FIELD: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Actualizar IdIntegracionTercerosOnline - CodigoSapOnline

# COMMAND ----------

# DBTITLE 1,Usuarios Online España
try: 
    log.info("HALLS ASSIGNED 'ONLINE USER' FROM SPAIN AND THAT ARE NOT : 'CAES'")
    log.info("creating a dataframe with the data from the subquery and then updating the table")

    subconsulta_df = spark.sql(f"""
        SELECT DISTINCT
            sl.id_hall,
            sl.id_geography,
            g.region,
            COALESCE(
                sl.id_thirdparty_integration, 
                CASE 
                    WHEN p.partnership_sap_code = 'CDON' THEN 
                        CASE 
                            WHEN g.region = 'Galicia' THEN '1-31QEBB'
                            WHEN g.region = 'Castilla la Mancha' THEN '1-303APH'
                            ELSE '1-279RL5' 
                        END
                    WHEN p.partnership_sap_code = 'CASA' THEN '1-1QJ2NZ'
                END
            ) AS id_thirdparty_integration_online,
            COALESCE(
                COALESCE(sl.sap_code, SUBSTRING(sl.sap_cost_center, 0, 7)),
                CASE 
                    WHEN p.partnership_sap_code = 'CDON' THEN 
                        CASE 
                            WHEN g.region = 'Galicia' THEN 'AGALOL1'
                            WHEN g.region = 'Castilla la Mancha' THEN 'ACMAOL1'
                            ELSE 'CDONOL' 
                        END
                    WHEN p.partnership_sap_code = 'CASA' THEN 'CASAOL'
                END
            ) AS sap_online_code
        FROM {GOLD_PRODUCTS_CATALOG}.sportbook.dim_nodes as n
        JOIN {DST_FULL_TABLE_NAME} as sl
            ON (n.id_hall  = sl.id_hall AND n.type = 'Online')
        JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as p 
            ON (n.id_license  = p.id_license AND sl.id_hall > 0 AND p.country = 'España')
        JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_geography as g
            ON (sl.id_geography = g.id_geography AND g.country = 'España')
    """)

    subconsulta_df.createOrReplaceTempView("subconsulta")

    spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} AS t1
        USING subconsulta
        ON t1.id_hall = subconsulta.id_hall
            AND t1.hall_type NOT IN ('Online', 'Sala-Rejuego', 'Pago Premios', 'Presencial', 'Afiliada')
            AND t1.id_thirdparty_integration NOT LIKE '%CAES%'
        WHEN MATCHED THEN UPDATE SET
            t1.id_thirdparty_integration_online = subconsulta.id_thirdparty_integration_online,
            t1.sap_online_code = subconsulta.sap_online_code
    """)

    log.info("FINISHED UPDATE id_thirdparty_integration_online - sap_online_code FIELD")
    spark.catalog.dropTempView("subconsulta")
    
except Exception as ex:
    log.error(f"ERROR UPDATING id_thirdparty_integration_online - sap_online_code FIELD --> {ex}")
    raise ex

# COMMAND ----------

# DBTITLE 1,sin IdIntegracionTercerosOnline o CodigoSapOnline
try:
    log.info("HALLS WITHOUT id_thirdparty_integration or sap_online_code AND THAT ARE NOT: 'CAES'")
    log.info("creating a dataframe with the data from the subquery and then updating the table")

    subconsulta_df = spark.sql(f"""
        SELECT DISTINCT
            sl.id_hall,
            sl.id_geography,
            g.region,
            COALESCE(
                sl.id_thirdparty_integration,
                CASE 
                    WHEN p.partnership_sap_code = 'CDON' THEN 
                        CASE 
                            WHEN g.region = 'Galicia' THEN '1-31QEBB'
                            WHEN g.region = 'Castilla la Mancha' THEN '1-303APH'
                            ELSE '1-279RL5'
                        END
                    WHEN p.partnership_sap_code = 'CASA' THEN '1-1QJ2NZ'
                END
            ) AS id_thirdparty_integration_online,
            COALESCE(
                COALESCE(sl.sap_code, SUBSTRING(sl.sap_cost_center, 0, 7)),
                CASE 
                    WHEN p.partnership_sap_code = 'CDON' THEN 
                        CASE 
                            WHEN g.region = 'Galicia' THEN 'AGALOL1'
                            WHEN g.region = 'Castilla la Mancha' THEN 'ACMAOL1'
                            ELSE 'CDONOL'
                        END
                    WHEN p.partnership_sap_code = 'CASA' THEN 'CASAOL'
                END
            ) AS sap_online_code
        FROM {DST_FULL_TABLE_NAME} as sl
        JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as p 
            ON (sl.id_license = p.id_license AND sl.id_hall > 0 AND p.country = 'España')
        JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_geography as g
            ON (sl.id_geography = g.id_geography AND g.country = 'España')
    """)
    subconsulta_df.createOrReplaceTempView("subconsulta")

    # Step 2: Use MERGE INTO to update the target table
    spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} AS t1
        USING subconsulta
        ON t1.id_hall = subconsulta.id_hall
            AND t1.hall_type NOT IN ('Online', 'Sala-Rejuego', 'Pago Premios', 'Presencial', 'Afiliada')
            AND t1.id_thirdparty_integration NOT LIKE 'CAES%'
        WHEN MATCHED THEN UPDATE SET
            t1.id_thirdparty_integration_online = 
                CASE WHEN t1.id_thirdparty_integration_online IS NULL
                        OR t1.id_thirdparty_integration_online <> subconsulta.id_thirdparty_integration_online 
                    THEN subconsulta.id_thirdparty_integration_online
                    ELSE t1.id_thirdparty_integration_online
                END,
            t1.sap_online_code = 
                CASE WHEN t1.sap_online_code IS NULL
                        OR t1.sap_online_code <> subconsulta.sap_online_code 
                    THEN subconsulta.sap_online_code
                    ELSE t1.sap_online_code
                END
    """)
    log.info("FINISHED UPDATE id_thirdparty_integration_online - sap_online_code FIELD")
    spark.catalog.dropTempView("subconsulta")
except Exception as ex:
    log.error(f"ERROR UPDATING id_thirdparty_integration_online - sap_online_code FIELD --> {ex}")
    raise ex

# COMMAND ----------

# DBTITLE 1,Resto de Paises
try:
    log.info("REST OF COUNTRIES THAT ARE NOT SPAIN")
    spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} AS target
        USING (
            SELECT 
                sl.id_hall,
                sl.id_thirdparty_integration,
                sl.id_thirdparty_integration_online,
                sl.sap_code,
                sl.sap_online_code,
                sl.hall_type,
                p.country
            FROM {DST_FULL_TABLE_NAME} as sl
            JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as p
                ON sl.id_license = p.id_license
            WHERE sl.id_hall > 0
              AND p.country = 'España'
              AND sl.hall_type <> 'Afiliada'
        ) AS source
        ON target.id_hall = source.id_hall
        WHEN MATCHED THEN UPDATE SET
            target.id_thirdparty_integration_online = COALESCE(target.id_thirdparty_integration_online, source.id_thirdparty_integration),
            target.sap_online_code = COALESCE(target.sap_online_code, source.sap_code)
    """)

except Exception as ex:
    log.error(f"ERROR UPDATING id_thirdparty_integration_online - sap_online_code FIELD --> {ex}")
    raise ex

# COMMAND ----------

# DBTITLE 1,restantes salas afiliadas
try:
    log.info("REMAINING AFFILIATED HALLS. ASSIGN CODES FROM THE LICENSE'S FICTITIOUS HALL")
    spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} as sl
            USING (
                        SELECT
                            sl.id_license,
                            slp.id_thirdparty_integration_online,
                            slp.sap_online_code
                        FROM {DST_FULL_TABLE_NAME} as sl
                        JOIN {DST_FULL_TABLE_NAME} as slp
                            ON sl.id_license = slp.id_license
                        AND slp.hall_type IN ('Presencial', 'Online')
                        JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as p 
                            ON slp.id_license = p.id_license
                        AND slp.hall_node_id = p.license_node_id
                        WHERE sl.hall_type = 'Afiliada'
                    ) src
        ON sl.id_license = src.id_license
        AND sl.hall_type = 'Afiliada'
        WHEN MATCHED THEN UPDATE SET
            sl.id_thirdparty_integration =
                COALESCE(src.id_thirdparty_integration_online, sl.id_thirdparty_integration),
            sl.sap_code =
                COALESCE(src.sap_online_code, sl.sap_code),
            sl.id_thirdparty_integration_online =
                COALESCE(src.id_thirdparty_integration_online, sl.id_thirdparty_integration),
            sl.sap_online_code =
                COALESCE(src.sap_online_code, sl.sap_code)
    """)
except Exception as ex:
    log.error(f"ERROR UPDATING id_thirdparty_integration_online - sap_online_code FIELD --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #Ending Process

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
