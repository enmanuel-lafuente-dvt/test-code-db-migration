# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Generación de Rangos de fechas
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook genera bloques de fechas en formato JSON para la carga de la tabla.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
import math
import builtins
from datetime import datetime, timedelta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/fact/sportbook/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "COL", "PAN","MEX"])
#dbutils.widgets.removeAll()

# COMMAND ----------

try:
    log.info(f"GET Widgets")
    MODE = dbutils.widgets.get("MODE")
    COUNTRY = dbutils.widgets.get("COUNTRY")
    country = COUNTRY.lower()


    # Origen de los datos (fuente)

    SRC_CATALOG_VICTORIA= f"{CATALOG_PREFIX}silver_bgt_victoria"  # Catálogo de origen 
    SRC_SCHEMA_VICTORIA= f"victoria_paymentservice" # Esquema de origen
    SRC_TABLE_VICTORIA= "accounts"
    SRC_FULL_TABLE_NAME_VICTORIA= f"{SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.{SRC_TABLE_VICTORIA}"

    SRC_CATALOG_VALENCIA= f"{CATALOG_PREFIX}silver_bgt_valencia"  # Catálogo de origen 
    SRC_SCHEMA_VALENCIA= f"valencia_paymentservice" # Esquema de origen
    SRC_TABLE_VALENCIA= "accounts"
    SRC_FULL_TABLE_NAME_VALENCIA= f"{SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.{SRC_TABLE_VALENCIA}"

    SRC_CATALOG_MADRID= f"{CATALOG_PREFIX}silver_bgt_madrid"  # Catálogo de origen 
    SRC_SCHEMA_MADRID= f"madrid_paymentservice" # Esquema de origen
    SRC_TABLE_MADRID= "accounts"
    SRC_FULL_TABLE_NAME_MADRID= f"{SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.{SRC_TABLE_MADRID}"


    SRC_CATALOG_NODES= f"{CATALOG_PREFIX}silver_staging"   
    SRC_SCHEMA_NODES= f"bgt"
    SRC_TABLE_NODES= "active_nodes_bgt"
    SRC_FULL_TABLE_NAME_NODES= f"{SRC_CATALOG_NODES}.{SRC_SCHEMA_NODES}.{SRC_TABLE_NODES}"

    # Destino de los datos 
    DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
    DST_SCHEMA= "sportbook" # Esquema de destino
    DST_TABLE = f"fact_customercard_balances_{country}"  # Nombre de tabla destino
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    DST_CATALOG_AUX_NODES= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
    DST_SCHEMA_AUX_NODES= "etl" # Esquema de destino
    DST_TABLE_AUX_NODES = f"aux_nodes_{DST_TABLE}"  # Nombre de tabla destino
    DST_FULL_TABLE_NAME_AUX_NODES= f"{DST_CATALOG_AUX_NODES}.{DST_SCHEMA_AUX_NODES}.{DST_TABLE_AUX_NODES}"

    DST_CATALOG_AUX_ACCOUNT= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
    DST_SCHEMA_AUX_ACCOUNT= "etl" # Esquema de destino
    DST_TABLE_AUX_ACCOUNT = f"aux_account_{DST_TABLE}"  # Nombre de tabla destino
    DST_FULL_TABLE_NAME_AUX_ACCOUNT= f"{DST_CATALOG_AUX_ACCOUNT}.{DST_SCHEMA_AUX_ACCOUNT}.{DST_TABLE_AUX_ACCOUNT}"



    #Config Checkpoint
    SCHEMA_CHECKPOINT= "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"


except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"MODE = {MODE}")
        log.info(f"GET LAST VALUE FOR {DST_FULL_TABLE_NAME} IN CHEKPOINT AS START DATE")
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2025-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        START_DATE = (last_checkpoint_value - timedelta(hours=2) - timedelta(days=1)).date()
        
        log.info(f"GET END DATE")
        END_DATE = datetime.now().date()        
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 00:00:00"

        # Inicializar fechas
        START_DATE = None
        END_DATE = None 
        if DATE_INI_str != 'null' and DATE_INI_str != '' and DATE_FIN_str != 'null' and DATE_FIN_str != '': 
            START_DATE = (datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S") - timedelta(hours=2) - timedelta(days=1)).date()
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S").date()   
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full Mode
        log.info(f"MODE = {MODE}")
        START_DATE = (datetime.strptime('2025-01-01', "%Y-%m-%d") - timedelta(hours=2) - timedelta(days=1)).date()

        END_DATE = datetime.now().date()
    log.info(f"START_DATE: {START_DATE} END_DATE: {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###aux_nodes

# COMMAND ----------

try: 
    log.info(f"START CREATING {DST_FULL_TABLE_NAME_AUX_NODES}")

    if COUNTRY == 'ESP':
        query = f""" 
  		--Madrid      
		SELECT n.bgt_nodes_id, n.bgt_node_types_cd, 'Madrid' license
		FROM {SRC_FULL_TABLE_NAME_NODES} n
		where n.src_system_id = 3 and n.bgt_node_types_cd in(10111)
		and n.node_root_bgt_id not in (4120,23749,335093,2206)
		and n.bgt_node_type_name <> 'Online'
		and n.is_test = false       
		Union All
		-- Victoria
		SELECT n.bgt_nodes_id, n.bgt_node_types_cd, 'Victoria' license
		FROM  {SRC_FULL_TABLE_NAME_NODES} n
		where n.src_system_id = 2 and n.bgt_node_types_cd in(10111)
		and n.bgt_node_type_name <> 'Online'
		and n.is_test = false
		Union All
		-- Valencia
		SELECT n.bgt_nodes_id, n.bgt_node_types_cd, 'Valencia' license
		FROM  {SRC_FULL_TABLE_NAME_NODES} n
		where n.src_system_id = 1 and n.bgt_node_types_cd in(10111)
		and n.bgt_node_type_name <> 'Online'
		and n.is_test = false

        """
    elif COUNTRY == 'COL':
        query = f""" 
		-- Colombia
		SELECT n.bgt_nodes_id, n.bgt_node_types_cd, 'Colombia' license
		FROM  {SRC_FULL_TABLE_NAME_NODES} n
		where n.src_system_id = 3 and n.bgt_node_types_cd in (10111)
		and n.node_root_bgt_id in (335093) --Colombia Online
		and n.bgt_node_type_name <> 'Online'
		and n.is_test = false

        """
    elif COUNTRY == 'PAN':
        query = f""" 
		-- Panama
		SELECT n.bgt_nodes_id, n.bgt_node_types_cd, 'Panama' license
		FROM  {SRC_FULL_TABLE_NAME_NODES} n
		where n.src_system_id = 3 and n.bgt_node_types_cd in (10111)
		and n.node_root_bgt_id in (2206) -- Panama
		and n.bgt_node_type_name <> 'Online'
		and n.is_test = false

        """

    elif COUNTRY == 'MEX':
        query = f""" 
		-- Mexico
		SELECT n.bgt_nodes_id, n.bgt_node_types_cd, 'Mexico' license
		FROM  {SRC_FULL_TABLE_NAME_NODES} n
		where n.src_system_id = 3 and n.bgt_node_types_cd in (10111)
		and n.node_root_bgt_id in (4120) --Mexico
		and n.bgt_node_type_name <> 'Online'
		and n.is_test = false

        """


    df = spark.sql(query)
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG_AUX_NODES, DST_SCHEMA_AUX_NODES, DST_TABLE_AUX_NODES, df)
    log.info(f"FINISH CREATING TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_AUX_NODES}")

    spark.sql(f"DELETE FROM {DST_CATALOG_AUX_NODES}.{DST_SCHEMA_AUX_NODES}.{DST_TABLE_AUX_NODES}")
    log.info(f"FINISH DELETING {DST_FULL_TABLE_NAME_AUX_NODES}")   
    functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME_AUX_NODES, df)
    log.info(f"FINISH WRITING IN {DST_FULL_TABLE_NAME_AUX_NODES}") 
    log.info(f"{DST_FULL_TABLE_NAME_AUX_NODES} created successfully")
    

except Exception as ex:
    log.error(f"ERROR CREATING {DST_FULL_TABLE_NAME_AUX_NODES}  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###aux_account

# COMMAND ----------

try: 
    log.info(f"START CREATING {DST_FULL_TABLE_NAME_AUX_ACCOUNT}")

    if COUNTRY == 'ESP':
        query = f""" 
        --Madrid    
        select n.bgt_nodes_id, n.license, a.a_AccountsId, a.a_AccountNamesNr
	    from {SRC_FULL_TABLE_NAME_MADRID} a   
	    inner join {DST_FULL_TABLE_NAME_AUX_NODES} n
		on n.bgt_nodes_id = a.a_NodesNr and n.license = 'Madrid' 
	    where 
        a.a_AccountNamesNr = 1

	    Union All
	    -- Victoria
        select n.bgt_nodes_id, n.license, a.a_AccountsId, a.a_AccountNamesNr
	    from {SRC_FULL_TABLE_NAME_VICTORIA} a   
	    inner join {DST_FULL_TABLE_NAME_AUX_NODES} n
		on n.bgt_nodes_id = a.a_NodesNr and n.license = 'Victoria' 
	    where 
        a.a_AccountNamesNr = 1

    	Union All
	    -- Valencia
        select n.bgt_nodes_id, n.license, a.a_AccountsId, a.a_AccountNamesNr
	    from {SRC_FULL_TABLE_NAME_VALENCIA} a   
	    inner join {DST_FULL_TABLE_NAME_AUX_NODES} n
		on n.bgt_nodes_id = a.a_NodesNr and n.license = 'Valencia' 
	    where 
        a.a_AccountNamesNr = 1
        """
    elif COUNTRY == 'COL':
        query = f""" 
	    -- Colombia
        select n.bgt_nodes_id, n.license, a.a_AccountsId, a.a_AccountNamesNr
	    from {SRC_FULL_TABLE_NAME_MADRID} a   
	    inner join {DST_FULL_TABLE_NAME_AUX_NODES} n
		on n.bgt_nodes_id = a.a_NodesNr and n.license = 'Colombia'
	    where a.a_AccountNamesNr = 1

        """
    elif COUNTRY == 'PAN':
        query = f""" 
	    -- Panama
        select n.bgt_nodes_id, n.license, a.a_AccountsId, a.a_AccountNamesNr
	    from {SRC_FULL_TABLE_NAME_MADRID} a   
	    inner join {DST_FULL_TABLE_NAME_AUX_NODES} n
		on n.bgt_nodes_id = a.a_NodesNr and n.license = 'Panama'
	    where a.a_AccountNamesNr = 1

        """

    elif COUNTRY == 'MEX':
        query = f""" 
		-- Mexico
    	select n.bgt_nodes_id, n.license, a.a_AccountsId, a.a_AccountNamesNr
		from {SRC_FULL_TABLE_NAME_MADRID} a   
		inner join {DST_FULL_TABLE_NAME_AUX_NODES} n
		on n.bgt_nodes_id = a.a_NodesNr and n.license = 'Mexico'
		where a.a_AccountNamesNr = 1

        """

    df = spark.sql(query)

    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG_AUX_ACCOUNT, DST_SCHEMA_AUX_ACCOUNT, DST_TABLE_AUX_ACCOUNT, df)
    log.info(f"FINISH CREATING TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_AUX_ACCOUNT}")
    
    spark.sql(f"DELETE FROM {DST_CATALOG_AUX_ACCOUNT}.{DST_SCHEMA_AUX_ACCOUNT}.{DST_TABLE_AUX_ACCOUNT}")
    log.info(f"FINISH DELETING {DST_FULL_TABLE_NAME_AUX_ACCOUNT}")   
    
    functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME_AUX_ACCOUNT, df)
    log.info(f"FINISH WRITING IN {DST_FULL_TABLE_NAME_AUX_ACCOUNT}") 


    log.info(f"{DST_FULL_TABLE_NAME_AUX_ACCOUNT} created successfully")
    

except Exception as ex:
    log.error(f"ERROR CREATING {DST_FULL_TABLE_NAME_AUX_ACCOUNT}  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###country_calendar_view

# COMMAND ----------

try:
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
    log.info(f"START CREATING country_calendar_view")
    schema = StructType([
        StructField("cod_country", StringType(), True),
        StructField("transaction_hour_offset", IntegerType(), True),
        StructField("offset_business_time", IntegerType(), True)
    ])

    data = [
        ('ESP', 0, 7),
        ('COL', 6, 7),
        ('PAN', 6, 7),
        ('MEX', 7, 7)
    ]

    df = spark.createDataFrame(data, schema=schema)
    df.createOrReplaceTempView("country_calendar_view")
    log.info(f"FINISH CREATING country_calendar_view")
except Exception as ex:
    log.error(f"ERROR CREATING country_calendar_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Ranges

# COMMAND ----------

try:
    log.info(f"START CREATING DATE RANGE")
    query=f"""
    WITH RECURSIVE fechasJornadaNegocio(diaHoraInicio, diaHoraFin, offSet)
    as
    (
    select dateadd(HOUR, cp.transaction_hour_offset + cp.offset_business_time, timestamp('{START_DATE}')) as diaHoraInicio, dateadd(DAY, 1, dateadd(HOUR, cp.transaction_hour_offset + cp.offset_business_time, timestamp('{START_DATE}'))) as diaHoraFin, cp.transaction_hour_offset + cp.offset_business_time as offSet
    from country_calendar_view cp
    where  cod_country = '{COUNTRY}'
    union all
    select diaHoraFin as diaHoraInicio, dateadd(DAY,1,diaHoraFin) diaHoraFin, offSet
    from fechasJornadaNegocio
    where diaHoraFin <= dateadd(HOUR,ABS(offSet),'{END_DATE}')
    and diaHoraFin <= getdate()
    ),
    fechas(diaHoraInicio, diaHoraFin, offSet)
    as
    (
    select dateadd(HOUR,cp.transaction_hour_offset,timestamp('{START_DATE}')) as diaHoraInicio, dateadd(DAY,1,dateadd(HOUR,cp.transaction_hour_offset,timestamp('{START_DATE}'))) diaHoraFin, cp.transaction_hour_offset offSet
    from country_calendar_view cp
    where  cod_country = '{COUNTRY}'
    union all
    select diaHoraFin as diaHoraInicio, dateadd(DAY,1,diaHoraFin) diaHoraFin, offSet
    from fechas
    where diaHoraFin <= dateadd(HOUR,ABS(offSet),timestamp('{END_DATE}'))
    and diaHoraFin <= getdate()
    )

    select diaHoraInicio as transaction_date_hour
    --, diaHoraFin, offSet
    from fechas

    union all

    select diaHoraInicio as transaction_date_hour
    --, diaHoraFin, offSet 
    from fechasJornadaNegocio
    order by transaction_date_hour asc

            """
    df=spark.sql(query)

    ranges = []
    rows = df.collect()

    for row in rows:
        current = row['transaction_date_hour'].strftime("%Y-%m-%d %H:%M:%S")
        ranges.append({
            "transaction_date_hour": current
        })

    dbutils.jobs.taskValues.set(key="ranges", value=json.dumps(ranges, indent=2)) 
except Exception as ex:
    log.error(f"ERROR CREATING RANGES --> {ex}")
    raise ex

# COMMAND ----------

 # Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.catalog.dropTempView("country_calendar_view")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
