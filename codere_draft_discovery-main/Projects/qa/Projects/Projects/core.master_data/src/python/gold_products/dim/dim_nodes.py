# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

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

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_nodes"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["nodes_id","node","node_type", "system_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    tabla = spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
        id_node BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
        system_id INT, --IdSistema
        system STRING, --sistema
        license_id INT, --partner_id
        license STRING, --PartnerName
        nodes_id INT, --NodoId 
        node STRING, --NodoNombre 
        type STRING, --Tipo 
        cod_node_type INT, --CodTipo
        node_type STRING, --NodoTipo 
        creation_date TIMESTAMP,--FechaCreacion 

        id_license INT, --IdPartner 
        id_customer INT, -- IdCliente 
        genbet_id INT, --GenBetId 
        id_customercard INT,--IdTarjeta 
        id_hall INT, --IdSala 
        id_terminal INT,--IdTerminal
        id_partnership INT, --IdSociedad 
        id_geography INT,--IdGeografia
        id_thirdparties INT, --IdSocio
        creation_annotations_date TIMESTAMP, --FechaCreacionAnotacion 
        update_annotations_date TIMESTAMP,--FechaActualizacionAnotacion 
        cod_annotations STRING, --CodAnotacion
        annotations_description STRING, --DescripcionAnotacion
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
# MAGIC ## Creation of Unknown Node

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("system_id", IntegerType(), True),
        StructField("system", StringType(), True),
        StructField("license_id", IntegerType(), True),
        StructField("license", StringType(), True),  
        StructField("nodes_id", IntegerType(), True),
        StructField("node", StringType(), True),
        StructField("type", StringType(), True),
        StructField("cod_node_type", IntegerType(), True),
        StructField("node_type", StringType(), True),
        
        StructField("id_terminal", IntegerType(), True),
        StructField("id_customercard", IntegerType(), True),
        StructField("id_customer", IntegerType(), True),
        StructField("id_license", IntegerType(), True),
        StructField("id_hall", IntegerType(), True),
        StructField("id_partnership", IntegerType(), True),
        StructField("id_geography", IntegerType(), True)
    ])

    # Creación de socio desconocido : 
    row = [
            (0
            ,'Desconocido'
            ,0
            ,'Desconocido'
            ,0
            ,'Desconocido'
            ,'Desconocido'
            ,0
            ,'Desconocido'
            ,0
            ,0
            ,0
            ,0   
            ,0
            ,0
            ,0)
        ]
 
    df_fixed = spark.createDataFrame(row, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FIXED FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##CacheTicketNodeAnotation

# COMMAND ----------

# DBTITLE 1,Valencia
try:
    log.info("STARTING TO GENERATE CACHE TABLE FOR VALENCIA")
    query = spark.sql(f"""
        SELECT 
            1 AS IdSistema,
            pv.pv_NodesNr AS CodNodo,
            pv.pv_CreationTimestamp AS creation_annotations_date,
            pv.pv_LastChangedTimestamp AS update_annotations_date,
            CASE WHEN locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > 0 
                THEN substring(replace(di_val.di_DefaultTranslation, 'CAT{{', ''), 1, locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - 1)
                ELSE NULL END AS cod_annotations,
            CASE WHEN locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > 0 
                        AND locate('}}', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', ''))
                THEN substring(
                        replace(di_val.di_DefaultTranslation, 'CAT{{', ''),
                        locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) + 1,
                        locate('}}', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - 1)
                ELSE NULL END AS annotations_description
        FROM {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparameterdefinitions as p
        JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.umparametervalues as pv
        ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId
        LEFT JOIN {SILVER_VALENCIA_CATALOG}.valencia_userservice.dictionaryentries as di_val
        ON di_val.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
        WHERE p.p_Key = 'ticketview.ticket.NodeAnnotation'
        AND di_val.di_DefaultTranslation LIKE 'CAT{{%'
    """)
    query.createOrReplaceTempView("cache_valencia")
    log.info(f"FINISH GENERATE CACHE TABLE FOR VALENCIA")
except Exception as ex:
    log.error(f"ERROR CREATING CACHE FOR LICENCE: VALENCIA --> {ex}")
    raise


# COMMAND ----------

# DBTITLE 1,Madrid
try:
    log.info("STARTING TO GENERATE CACHE TABLE FOR MADRID")
    query = spark.sql(f"""
        SELECT 
            3 AS IdSistema,
            pv.pv_NodesNr AS CodNodo,
            pv.pv_CreationTimestamp AS creation_annotations_date,
            pv.pv_LastChangedTimestamp AS update_annotations_date,
            CASE WHEN locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > 0 
                THEN substring(replace(di_val.di_DefaultTranslation, 'CAT{{', ''),1,locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - 1)
                ELSE NULL 
            END AS cod_annotations,
            CASE WHEN locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > 0 
                AND locate('}}', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) 
                THEN substring( replace(di_val.di_DefaultTranslation, 'CAT{{', ''), locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) + 1, locate('}}', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - 1)
                ELSE NULL 
            END AS annotations_description
        FROM {SILVER_MADRID_CATALOG}.madrid_userservice.umparameterdefinitions AS p
        JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.umparametervalues AS pv
            ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId
        LEFT JOIN {SILVER_MADRID_CATALOG}.madrid_userservice.dictionaryentries AS di_val
            ON di_val.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
        WHERE p.p_Key = 'ticketview.ticket.NodeAnnotation'
          AND di_val.di_DefaultTranslation LIKE 'CAT{{%'
    """)
    query.createOrReplaceTempView("cache_madrid")
    log.info("FINISH GENERATE CACHE TABLE FOR MADRID")

except Exception as ex:
    log.error(f"ERROR CREATING CACHE FOR LICENCE: MADRID --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Victoria
try:
    log.info("STARTING TO GENERATE CACHE TABLE FOR VICTORIA")
    query = spark.sql(f"""
        SELECT 
            2 AS IdSistema,
            pv.pv_NodesNr AS CodNodo,
            pv.pv_CreationTimestamp AS creation_annotations_date,
            pv.pv_LastChangedTimestamp AS update_annotations_date,
            CASE WHEN locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > 0 
                THEN substring(replace(di_val.di_DefaultTranslation, 'CAT{{', ''), 1, locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - 1)
                ELSE NULL 
            END AS cod_annotations,
            CASE WHEN locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > 0 
                     AND locate('}}', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) > locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) 
                THEN substring(
                        replace(di_val.di_DefaultTranslation, 'CAT{{', ''), 
                        locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) + 1, 
                        locate('}}', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - locate('|', replace(di_val.di_DefaultTranslation, 'CAT{{', '')) - 1
                    )
                ELSE NULL 
            END AS annotations_description
        FROM {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparameterdefinitions AS p
        JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.umparametervalues AS pv
            ON pv.pv_ParameterDefinitionsNr = p.p_ParameterDefinitionsId
        LEFT JOIN {SILVER_VICTORIA_CATALOG}.victoria_userservice.dictionaryentries AS di_val
            ON di_val.di_DictionaryEntriesId = pv.pv_ValueDictionaryEntriesNr
        WHERE p.p_Key = 'ticketview.ticket.NodeAnnotation'
          AND di_val.di_DefaultTranslation LIKE 'CAT{{%'
    """)
    query.createOrReplaceTempView("cache_victoria")
    log.info("FINISH GENERATE CACHE TABLE FOR VICTORIA")

except Exception as ex:
    log.error(f"ERROR CREATING CACHE FOR LICENCE: VICTORIA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,Union
try:
    log.info(f"START CREATING TEMPVIEW")
        
    query = spark.sql(f"""
        SELECT * FROM cache_valencia
        UNION ALL
        SELECT * FROM cache_madrid
        UNION ALL
        SELECT * FROM cache_victoria
    """)

    query.createOrReplaceTempView("CacheTicketNodeAnotation")
    log.info(f"FINISH TEMPVIEW CREATED ")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##BGT

# COMMAND ----------

# DBTITLE 1,GetNodos
try:
    log.info("GETTING NODES DATA FROM BGT")
    query = spark.sql(f"""
            SELECT  
                anb.src_system_id --IdSistema
                ,sys.src_system_name --Sistema
                ,anb.node_root_bgt_id --PartnerId
                ,root.node_root_bgt_name --PartnerName 
                ,anb.bgt_nodes_id --NodoId 
                ,anb.bgt_node_name --NodoNombre
                ,anb.bgt_node_type_name --Tipo
                ,anb.bgt_node_types_cd --CodTipo
                ,cast(CASE  WHEN anb.bgt_node_types_cd = 10112 THEN cast('SST' as string)
                            WHEN anb.bgt_node_types_cd = 10115 THEN cast('TILL' as string)
                            WHEN anb.bgt_node_types_cd = 10114 THEN cast('TAC' as string)
                            WHEN anb.bgt_node_types_cd = 10118 THEN cast('TPP' as string)
                            WHEN anb.bgt_node_types_cd = 10111 AND root.is_node_online = 0 
                            THEN 
                                (CASE   WHEN anb.bgt_node_type_name in ('CustomerCards') 
                                        THEN cast('CustomerCards' as string) 
                                        ELSE anb.bgt_node_type_name END)
                                        WHEN anb.bgt_node_types_cd = 10111 AND root.is_node_online = 1 
                                        THEN cast('OnlineUsers' as string) 
                    END as string) as node_type --NodoTipo
                ,anb.bgt_creation_date --FechaCreacion
            FROM {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt AS anb
            LEFT JOIN {SILVER_STAGING_CATALOG}.config.system_root AS sys --se suma la tabla system_root para obtener el nombre del sistema
                on (anb.src_system_id = sys.src_system_id)
            LEFT JOIN {SILVER_STAGING_CATALOG}.bgt.root_active_nodes_bgt AS root
                on (anb.node_root_bgt_id = root.node_root_bgt_id
                and anb.src_system_id = root.src_system_id)
            where anb.bgt_node_types_cd <> 102
            and anb.is_test = false
            order by anb.src_system_id, anb.bgt_nodes_id
    """)
    query.createOrReplaceTempView("data_view_bgt")
    log.info("FINISH GENERATE CACHE TABLE FOR DATA VIEW BGT")
except Exception as ex:
    log.error(f"ERROR GENERATING NODES DATA FROM BGT --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Partner
try:
    log.info(f"START ADDED PARTNER DATA")
    query = spark.sql(f"""
      SELECT  
        fd.*,
        COALESCE(lic.id_license, 0) AS id_license
      FROM data_view_bgt AS fd
      LEFT JOIN {DST_CATALOG}.sportbook.dim_license as lic
      ON ( fd.src_system_id = lic.id_system 
      AND fd.node_root_bgt_id = lic.license_node_id )
    """)
    query.createOrReplaceTempView("data_view_bgt")
    log.info(f"FINISH ADDED PARTNER DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Conditional Split

# COMMAND ----------

try:
    log.info("SPLITTING THE DATAFRAME TO WORK BY NODE TYPE")
    df = spark.table("data_view_bgt")

    online_df = df.filter(df.bgt_node_type_name == "Online")
    print("online:\n", online_df.count())
    online_df.createOrReplaceTempView("online_df")

    tarjetas_df = df.filter(df.bgt_node_type_name == "CustomerCards")  #Tarjetas
    print("tarjetas:\n", tarjetas_df.count())
    tarjetas_df.createOrReplaceTempView("tarjetas_df")

    balance_df = df.filter((df.bgt_node_type_name == "BalanceContainer") | (df.bgt_node_type_name == "CCBalanceContainer"))
    print("balance:\n", balance_df.count())
    balance_df.createOrReplaceTempView("balance_df")

    rejuego_df = df.filter(df.bgt_node_type_name == "Rebook") #Rejuego
    print("rejuego:\n", rejuego_df.count())
    rejuego_df.createOrReplaceTempView("rejuego_df")

    resto_df = df.filter(~(df.bgt_node_type_name.isin("Online", "CustomerCards", "BalanceContainer", "CCBalanceContainer", "Rebook")))  #Resto
    print("resto:\n", resto_df.count())
    resto_df.createOrReplaceTempView("resto_df")
    
    log.info("FINISH SPLITTING THE DATAFRAME")
except Exception as ex:
    log.error(f"ERROR CREATING CONDITIONA SPLIT--> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Online

# COMMAND ----------

# DBTITLE 1,add customer
try:
    log.info("ADDING CONTACT DIMENSION DATA TO ONLINE NODE TYPES")
        
    query = spark.sql(f"""  
      SELECT 
        df.*
        ,c.id_customer
        ,c.id_hall    
        ,c.card_number as customercard_number --NumeroTarjeta
        ,c.genbet_id 
    FROM online_df as df
    LEFT JOIN {DST_CATALOG}.online.dim_customer as c
      ON df.src_system_id = c.id_system 
      and df.bgt_nodes_id = c.customer_node_id 
    """)
    query.createOrReplaceTempView("online_df")
    log.info("CONTACT DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO ONLINE_DF --> {e}")
    raise

# COMMAND ----------

# DBTITLE 1,add customercard
try:
    log.info("ADDING CARD DIMENSION DATA TO ONLINE NODE TYPES")
        
    query = spark.sql(f"""  
      SELECT 
          df.*,
          t.id_customercard --IdTarjeta 
      FROM online_df as df
      LEFT JOIN {DST_CATALOG}.sportbook.dim_customercard as t 
      ON df.src_system_id = t.id_system 
      and df.bgt_nodes_id = t.customercard_node_id 
      --ON df.customercard_number = t.customercard_number 
    """)
    query.createOrReplaceTempView("online_df")
    log.info("CARD DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO ONLINE_DF  --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Tarjeta

# COMMAND ----------

# DBTITLE 1,add customercard
try:
    log.info("ADDING CARD DIMENSION DATA TO CARD NODE TYPES")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          t.id_customercard,
          t.id_hall,
          t.customercard_number
      FROM tarjetas_df as df
      LEFT JOIN {DST_CATALOG}.sportbook.dim_customercard as t 
      ON df.src_system_id = t.id_system 
      and df.bgt_nodes_id = t.customercard_node_id 
    """)
    query.createOrReplaceTempView("tarjetas_df")
    log.info("CARD DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO TARJETAS_DF --> {e}")
    raise

# COMMAND ----------

# DBTITLE 1,add customer
try:
    log.info("ADDING CONTACT DATA TO CARD NODE TYPES")
    query = spark.sql(f"""  
      SELECT
            df.*,
            c.id_customer
        FROM tarjetas_df as df
        LEFT JOIN (
            SELECT
            card_number,
            id_customer
                FROM (
                    SELECT
                        card_number,
                        id_customer,
                        registration_date,
                        ROW_NUMBER() OVER (
                            PARTITION BY card_number
                            ORDER BY registration_date ASC
                        ) AS rn
                    FROM {DST_CATALOG}.online.dim_customer
                ) t
                WHERE rn = 1
            )  c
        ON df.customercard_number = c.card_number
    """)
    query.createOrReplaceTempView("tarjetas_df")
    log.info("CONTACT DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO TARJETAS_DF--> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###ReJuego

# COMMAND ----------

try:
    log.info("ADDING HALL DATA TO REJUEGO NODE TYPES")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          s.id_hall
      FROM rejuego_df as df
      LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s
      ON df.src_system_id = s.id_system
      and df.bgt_nodes_id = s.hall_node_id
      where s.hall_type = 'Sala-Rejuego'
    """)    
    query.createOrReplaceTempView("rejuego_df")
    log.info("HALL DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO REJUEGO_DF --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Balance

# COMMAND ----------

try:
    log.info("ADDING HALL DATA TO BALANCE NODE TYPES")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          s.id_hall
      FROM balance_df as df
      LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s
      ON df.src_system_id = s.id_system
      and df.node_root_bgt_id = s.hall_node_id
    """)    
    query.createOrReplaceTempView("balance_df")
    log.info("HALL DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO BALANCE_DF --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Resto

# COMMAND ----------

try:
    log.info("ADDING TERMINAL DATA TO REST NODE TYPES")
    query = spark.sql(f"""  
        SELECT
            df.*,
            t.id_terminal
        FROM resto_df df
        LEFT JOIN (
            SELECT
                id_system,
                terminal_node_id,
                min_by(id_terminal, creation_date) AS id_terminal
            FROM {DST_CATALOG}.sportbook.dim_terminals
            GROUP BY id_system, terminal_node_id
        ) t
        ON df.src_system_id = t.id_system
        AND df.bgt_nodes_id = t.terminal_node_id
    """)    
    query.createOrReplaceTempView("resto_df")
    log.info("TERMINAL DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO RESTO_DF --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Union

# COMMAND ----------

try: 
    log.info("LOAD THE FIVE TEMPORARY VIEWS")
    online_df = spark.table("online_df")
    tarjetas_df = spark.table("tarjetas_df")
    rejuego_df = spark.table("rejuego_df")
    balance_df = spark.table("balance_df")
    resto_df = spark.table("resto_df")

    log.info("UNION ALL DATAFRAMES, ALLOWING MISSING COLUMNS")
    df_union = (
        online_df
        .unionByName(tarjetas_df, allowMissingColumns=True)
        .unionByName(rejuego_df, allowMissingColumns=True)
        .unionByName(balance_df, allowMissingColumns=True)
        .unionByName(resto_df, allowMissingColumns=True)
    )
    df_union.printSchema()
    df_union.createOrReplaceTempView("data_view_bgt")
    log.info("UNION ALL DATAFRAMES COMPLETED")
except Exception as e:
    log.error(f"ERROR GENERATING UNION OF DATAFRAMES --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###add Sala

# COMMAND ----------

try:
    log.info("ADDING DATA FROM DIM_HALL TO MAIN PROCESS")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          s.id_partnership,
          s.id_geography
      FROM data_view_bgt as df
      LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s
      ON df.id_hall = s.id_hall
      where s.delete_date is null
    """)    
    query.createOrReplaceTempView("data_view_bgt")
    log.info("DATA FROM DIM_HALL ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DIM_HALL DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###add Socio

# COMMAND ----------

try:
    log.info("ADDING DATA FROM PARTNERSHIP TO MAIN PROCESS")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          p.id_thirdparties
      FROM data_view_bgt as df
      LEFT JOIN {DST_CATALOG}.sportbook.dim_partnership as p
      ON df.id_partnership = p.id_partnership
    """)    
    query.createOrReplaceTempView("data_view_bgt")
    log.info("DATA FROM PARTNERSHIP ADDED")
except Exception as e:
    log.error(f"ERROR ADDING PARTNERSHIP DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###CacheTicketNodeAnotation

# COMMAND ----------

try:
    log.info("ADDING DATA FROM NODE ANOTATION TO MAIN PROCESS")
    query = spark.sql(f"""  
      SELECT 
        df.*,
        cache.creation_annotations_date,
        cache.update_annotations_date,
        cache.cod_annotations,
        cache.annotations_description
      FROM data_view_bgt as df
      LEFT JOIN CacheTicketNodeAnotation as cache
      ON (df.src_system_id = cache.IdSistema
	  and df.bgt_nodes_id = cache.CodNodo)
    """)    
    query.createOrReplaceTempView("data_view_bgt")
    log.info("DATA FROM NODE ANOTATION ADDED")
except Exception as e:
    log.error(f"ERROR ADDING NODE ANOTATION DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Anotaciones GenBet

# COMMAND ----------

try:
    log.info("ADDING DATA FROM anotaciones_genbet TO MAIN PROCESS")
    query = spark.sql(f"""  
        SELECT 
             df.src_system_id as system_id
            ,df.src_system_name as system
            ,df.node_root_bgt_id as license_id 
            ,df.node_root_bgt_name as license
            ,df.bgt_nodes_id as nodes_id
            ,df.bgt_node_name as node
            ,df.bgt_node_type_name as type
            ,df.bgt_node_types_cd as cod_node_type
            ,df.node_type as node_type
            ,df.bgt_creation_date as creation_date

            ,df.id_license
            ,COALESCE(df.id_customer, 0) AS id_customer
            ,df.genbet_id
            ,COALESCE(df.id_customercard, 0) AS id_customercard
            ,COALESCE(df.id_hall, 0) AS id_hall
            ,COALESCE(df.id_terminal, 0) AS id_terminal
            ,COALESCE(df.id_partnership, 0) AS id_partnership
            ,COALESCE(df.id_geography, 0) AS id_geography
            ,COALESCE(df.id_thirdparties, 0) AS id_thirdparties
            ,CASE 
                WHEN genbet.genbet_id IS NULL THEN df.creation_annotations_date
                ELSE genbet.creation_annotations_date
            END AS creation_annotations_date
            ,CASE 
                WHEN genbet.genbet_id IS NULL THEN df.update_annotations_date
                ELSE genbet.update_annotations_date
            END AS update_annotations_date
            ,CASE 
                WHEN genbet.genbet_id IS NULL THEN df.cod_annotations
                ELSE genbet.cod_annotations
            END AS cod_annotations
            ,CASE 
                WHEN genbet.genbet_id IS NULL THEN df.annotations_description
                ELSE genbet.annotations_description
            END AS annotations_description
        FROM data_view_bgt as df
        LEFT JOIN {SILVER_STAGING_CATALOG}.trader.annotations_genbet as genbet 
        ON df.genbet_id = genbet.genbet_id
    """)    
    query.createOrReplaceTempView("data_view_bgt")
    log.info("DATA FROM NODE ANOTATION ADDED")
except Exception as e:
    log.error(f"ERROR ADDING NODE ANOTATION DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##PLAYTECH

# COMMAND ----------

# DBTITLE 1,GetNodos
try:
    log.info("GETTING NODES DATA FROM PLAYTECH")
    query = spark.sql(f"""
            SELECT  
                 customer_system_id --IdSistema
                ,src_system_cd      --Sistema
                ,license_node_id --PartnerId
                ,root_node_desc   --PartnerName    
                ,license_system_id --PartnerSistemaId
                ,customer_node_id --NodoId
                ,node_name        --NodoNombre
                ,cast('Online' as string) as type
                ,10111 as cod_node_type
                ,cast('OnlineUsers' as string) as node_type
                ,case when customer_cdrid is null then casino_creation_utc_date 
                    else creation_date
                end as creation_date
                ,customer_cards_node_id -- TarjetaNodoId
            FROM {SILVER_STAGING_CATALOG}.playtech.playtech_actives_nodes_mx --stg.vNodosActivosPlaytechMexico 
            WHERE customer_cdrid is null -- Nuevos usuarios
                and is_test = 0
            ORDER BY customer_system_id, customer_node_id
    """)
    query.createOrReplaceTempView("data_view_playtech") 
    log.info("FINISH GENERATE CACHE TABLE FOR DATA VIEW PLAYTECH")
except Exception as ex:
    log.error(f"ERROR GENERATING NODES DATA FROM PLAYTECH --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Partner
try:
    log.info(f"START ADDED PARTNER DATA")
    query = spark.sql(f"""
      SELECT  
        fd.*,
        COALESCE(lic.id_license, 0) AS id_license
      FROM data_view_playtech AS fd
      LEFT JOIN {DST_CATALOG}.sportbook.dim_license as lic
      ON ( fd.license_node_id = lic.license_node_id   
      AND fd.license_system_id = lic.id_system )
    """)
    query.createOrReplaceTempView("data_view_playtech") 
    log.info(f"FINISH ADDED PARTNER DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add Customer
try:
    log.info("ADDING CONTACT DIMENSION DATA TO ONLINE NODE TYPES")
        
    query = spark.sql(f"""  
      SELECT 
        df.*
        ,c.id_customer 
        ,c.id_hall  
        ,c.card_number as customercard_number --NumeroTarjeta
        ,c.genbet_id 
      FROM data_view_playtech as df
      LEFT JOIN {DST_CATALOG}.online.dim_customer as c 
      ON df.customer_system_id = c.id_system 
      and df.customer_node_id = c.customer_node_id 
    """)
    
    query.createOrReplaceTempView("data_view_playtech")
    log.info("CONTACT DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO ONLINE_DF --> {e}")
    raise

# COMMAND ----------

# DBTITLE 1,add Customercard
try:
    log.info("ADDING CARD DIMENSION DATA TO ONLINE NODE TYPES")
        
    query = spark.sql(f"""  
      SELECT 
          df.*,
          t.id_customercard
      FROM data_view_playtech as df
      LEFT JOIN {DST_CATALOG}.sportbook.dim_customercard as t 
      ON df.customercard_number = t.customercard_number 
    """)
    
    query.createOrReplaceTempView("data_view_playtech")
    log.info("CARD DATA ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DATA TO ONLINE_DF  --> {e}")
    raise

# COMMAND ----------

# DBTITLE 1,add Sala
try:
    log.info("ADDING DATA FROM DIM_HALL TO MAIN PROCESS")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          s.id_partnership,
          s.id_geography
      FROM data_view_playtech as df
      LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s
      ON df.id_hall = s.id_hall
      where s.delete_date is null
    """)    
    query.createOrReplaceTempView("data_view_playtech")
    log.info("DATA FROM DIM_HALL ADDED")
except Exception as e:
    log.error(f"ERROR ADDING DIM_HALL DATA --> {e}")
    raise

# COMMAND ----------

# DBTITLE 1,add Socio
try:
    log.info("ADDING DATA FROM PARTNERSHIP TO MAIN PROCESS")
    query = spark.sql(f"""  
      SELECT 
          df.*,
          p.id_thirdparties
      FROM data_view_playtech as df
      LEFT JOIN {DST_CATALOG}.sportbook.dim_partnership as p
      ON df.id_partnership = p.id_partnership
    """)    
    query.createOrReplaceTempView("data_view_playtech")
    log.info("DATA FROM PARTNERSHIP ADDED")
except Exception as e:
    log.error(f"ERROR ADDING PARTNERSHIP DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Anotaciones Genbet

# COMMAND ----------

try:
    log.info("ADDING DATA FROM anotaciones_genbet TO MAIN PROCESS")
    query = spark.sql(f"""  
        SELECT 
             df.customer_system_id as system_id 
            ,df.src_system_cd as system
            ,df.license_node_id as license_id 
            ,df.root_node_desc as license
            ,df.customer_node_id as nodes_id
            ,df.node_name as node
            ,df.type 
            ,df.cod_node_type 
            ,df.node_type 
            ,df.creation_date 
            
            ,df.id_license
            ,COALESCE(df.id_customer, 0) AS id_customer
            ,df.genbet_id
            ,COALESCE(df.id_customercard, 0) AS id_customercard
            ,COALESCE(df.id_hall, 0) AS id_hall
            ,0 AS id_terminal
            ,COALESCE(df.id_partnership, 0) AS id_partnership
            ,COALESCE(df.id_geography, 0) AS id_geography
            ,COALESCE(df.id_thirdparties, 0) AS id_thirdparties
            ,genbet.creation_annotations_date
            ,genbet.update_annotations_date
            ,genbet.cod_annotations
            ,genbet.annotations_description
        FROM data_view_playtech as df
        LEFT JOIN {SILVER_STAGING_CATALOG}.trader.annotations_genbet as genbet
        ON df.genbet_id = genbet.genbet_id
    """)    
    query.createOrReplaceTempView("data_view_playtech")
    log.info("DATA FROM NODE ANOTATION ADDED")
except Exception as e:
    log.error(f"ERROR ADDING NODE ANOTATION DATA --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Dataframe and Add Audit Column
# MAGIC

# COMMAND ----------

try: 
    data_view_bgt = spark.table("data_view_bgt")
    data_view_playtech = spark.table("data_view_playtech")
    log.info("UNION OF DATAFRAMES BGT WITH PLAYTECH")
    df_from_views = data_view_bgt.unionByName(data_view_playtech)
    log.info("UNION OF DATAFRAMES COMPLETED  ")

    log.info("MERGE WITH UNKNOWN PARTNER ROW")
    df_union = df_from_views.unionByName(df_fixed, allowMissingColumns=True)
    log.info("UNION ALL DATAFRAMES COMPLETED")

    log.info("ADDING AUDIT COLUMNS TO MAIN")
    df_final = functions_delta.add_audit_columns(spark, df_union)
    log.info("AUDIT COLUMNS ADDED")
except Exception as e:
    log.error(f"ERROR GENERATING UNION OF DATAFRAMES --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Destination Table

# COMMAND ----------

try:
    log.info(f"WRITE VALUES {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"VALUES WRITTEN")
except Exception as e:
    log.error(f"ERROR MERGING DATAFRAMES AND ADDING AUDIT COLUMNS --> {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Terminal ficticio-sala 

# COMMAND ----------

try:
    log.info("UPDATING TERMINAL FICTITIOUS HALL IF EXISTS")
    merge_query = f"""
        MERGE INTO {DST_FULL_TABLE_NAME} AS t
        USING (
            SELECT
                t.id_system as system_id,
                t.system_name as system,
                t.license_node_id as license_id,
                p.license as license,
                t.terminal_node_id as nodes_id,
                t.terminal_name as node,
                t.terminal_type as type,
                t.cod_node_type as cod_node_type,
                t.node_type as node_type,
                t.id_license,
                CAST(0 AS INT) AS id_customer,
                CAST(0 AS INT) AS id_customercard,
                t.id_hall,
                t.id_terminal,
                s.id_partnership,
                s.id_geography,
                sc.id_thirdparties
            FROM {GOLD_PRODUCTS_CATALOG}.sportbook.dim_terminals as t
            LEFT JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_license as p 
                ON t.id_license = p.id_license
            LEFT JOIN {GOLD_PRODUCTS_CATALOG}.corporate.dim_hall as s 
                ON t.id_hall = s.id_hall
            LEFT JOIN {GOLD_PRODUCTS_CATALOG}.sportbook.dim_partnership as sc 
                ON s.id_partnership = sc.id_partnership
            WHERE t.cod_node_type = 102
                AND s.id_system <> 0
        ) AS s
        ON t.nodes_id = s.nodes_id
            AND t.system_id = s.system_id
            AND t.node_type = 'Sala-Terminal'
        WHEN MATCHED THEN
        UPDATE SET
            t.system_id         = s.system_id,
            t.system            = s.system,
            t.license_id        = s.license_id,
            t.license           = s.license,
            t.nodes_id          = s.nodes_id,
            t.node              = s.node,
            t.type              = s.type,
            t.cod_node_type     = s.cod_node_type,
            t.node_type         = s.node_type,
            t.id_hall           = s.id_hall,
            t.id_customercard   = s.id_customercard,
            t.id_customer       = s.id_customer,
            t.id_terminal       = s.id_terminal,
            t.id_license        = s.id_license,
            t.id_partnership    = s.id_partnership,
            t.id_thirdparties   = coalesce(s.id_thirdparties, 0),
            t.id_geography      = s.id_geography
        WHEN NOT MATCHED THEN
            INSERT (
                system_id,
                system,
                license_id,
                license,
                nodes_id,
                node,
                type,
                cod_node_type,
                node_type,
                id_hall,
                id_customercard,
                id_customer,
                id_terminal,
                id_license,
                id_partnership,
                id_thirdparties,
                id_geography
            )
            VALUES (
                s.system_id,
                s.system,
                s.license_id,
                s.license,
                s.nodes_id,
                s.node,
                s.type,
                s.cod_node_type,
                s.node_type,
                s.id_hall,
                s.id_customercard,
                s.id_customer,
                s.id_terminal,
                s.id_license,
                s.id_partnership,
                coalesce(s.id_thirdparties, 0),
                s.id_geography
            )
    """
    spark.sql(merge_query)

    log.info("FINISH MERGE TERMINAL FICTITIOUS HALL")
except Exception as e:
    log.error(f"ERROR MERGE TERMINAL FICTITIOUS HALL {e}")
    raise

# COMMAND ----------

# Eliminar vistas temporales
spark.catalog.dropTempView("online_df")
spark.catalog.dropTempView("tarjetas_df")
spark.catalog.dropTempView("rejuego_df")
spark.catalog.dropTempView("balance_df")
spark.catalog.dropTempView("resto_df")
spark.catalog.dropTempView("first_data_view")
spark.catalog.dropTempView("data_view_bgt")
spark.catalog.dropTempView("data_view_playtech")
spark.catalog.dropTempView("CacheTicketNodeAnotation")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
