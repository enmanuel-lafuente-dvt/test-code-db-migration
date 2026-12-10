# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
# dbutils.widgets.text("DATE_INI",'',"DATE_INI")
# dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
# dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
# dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.removeAll()

# COMMAND ----------

LICENSE = dbutils.widgets.get("LICENSE") 
MODE = dbutils.widgets.get("MODE")

SYSTEM = None
if LICENSE == "victoria":
    SYSTEM = 2 
elif LICENSE == "madrid":
    SYSTEM = 3
elif LICENSE == "valencia":
    SYSTEM = 1

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"  # Catálogo de origen 
SRC_SCHEMA= f"{LICENSE}_paymentservice" # Esquema de origen
SRC_TABLE= "transactions"
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "bgt" # Esquema de destino
DST_TABLE = f"bgt_sport_bet_tickets_resolved_{LICENSE}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY =["bet_ticket_id","src_system_id"]


#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup Temp Tables from previous run

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_final")
log.info("Temp tables cleanup completed")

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
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        

        START_DATE = str(last_checkpoint_value)
        
        log.info(f"GET LAST VALUE PRESENT IN {SRC_FULL_TABLE_NAME} AS END DATE")

        # query devuelve directamente la fecha máxima
        END_DATE = spark.sql(f"""

                SELECT MAX(t_CreationDate) as max_date FROM {SRC_FULL_TABLE_NAME} 
                WHERE t_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)

        """).first().max_date
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        # Inicializar fechas
        START_DATE = None
        END_DATE = None 
        if DATE_INI_str != 'null' and DATE_INI_str != '' and DATE_FIN_str != 'null' and DATE_FIN_str != '': 
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")   
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full Mode
        log.info(f"MODE = {MODE}")
        START_DATE = '1900-01-01'
        
        # Para Full: sin filtro WHERE
        END_DATE = spark.sql(f"""

                SELECT MAX(t_CreationDate) as max_date FROM {SRC_FULL_TABLE_NAME}

        """).first().max_date

        # Convertir a string si es necesario
        END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())
    
    log.info(f"START_DATE: {START_DATE} END_DATE: {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Read Data

# COMMAND ----------

try:
    log.info(f"START READ DATA")

    final_query = f"""

        select {SYSTEM} as src_system_id 
        , bet_ticket_id  
        , node_cd 
        , CAST(n.bgt_node_type_name AS STRING) AS bgt_node_type_name 
        , n.country as country
        , n.time_zone as time_zone
        , n.offset_business_time as offset_business_time
        , bet_ticket_resolved_date  
        , CAST(from_utc_timestamp(btRes.bet_ticket_resolved_date, n.time_zone) AS TIMESTAMP) as bet_ticket_local_resolved_date 
        , CAST(TIMESTAMPADD(HOUR,-n.offset_business_time,from_utc_timestamp(btRes.bet_ticket_resolved_date, n.time_zone)) AS TIMESTAMP) as bet_ticket_local_business_resolved_date 
        
        from
            (
            select bt.bt_BetTicketsId as bet_ticket_id
                ,bt.bt_NodesNr as node_cd
                ,MAX(t.t_CreationDate) as bet_ticket_resolved_date
            
            from {SRC_CATALOG}.{LICENSE}_paymentservice.transactions t
            join {SRC_CATALOG}.{LICENSE}_bettingservice.bettickets bt
            on( t.t_BetTicketsNr = bt.bt_BetTicketsId and bt.bt_Status <> 3000 and t.t_TransactionTypesNr in (110,120,121,130,131) )
            where t.t_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
            and t.t_CreationDate <= CAST('{END_DATE}' AS TIMESTAMP)
            group by bt.bt_BetTicketsId,bt.bt_NodesNr
        
            ) btRes
        join {DST_CATALOG}.bgt.active_nodes_bgt n ON (btRes.node_cd = n.bgt_nodes_id and n.src_system_id = {SYSTEM} and n.is_test = false )

    """
    spark.sql(f"CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_final AS {final_query}")
    df_final = spark.table(f"{DST_CATALOG}.etl.aux_{DST_TABLE}_final")

    
    log.info(f"Final table created successfully")
    

except Exception as ex:
    log.error(f"ERROR CREATING FINAL TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Count

# COMMAND ----------

try:
    log.info(f"START COUNT FINAL DATA ")
    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")

except Exception as ex:
    log.error(f"ERROR COUNT FINAL DATA --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Audit columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    # Aplicamos función para crear las columnas de auditoria
    df_final = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if (MODE == 'Incremental' or MODE == 'Full') and record_count > 0 :  
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Obtener también el máximo ID para el checkpoint
        max_date_df = spark.sql(f"""
                                
                SELECT MAX(bet_ticket_resolved_date) as max_date FROM {DST_FULL_TABLE_NAME} 

        """).first().max_date
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{SRC_FULL_TABLE_NAME}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_date_df), 
            column_name_data_date="bet_ticket_resolved_date", 
            load_type=MODE,
            type_key=f"Por columnas bet_ticket_id y src_system_id"
        )
        
        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_date_df}") 
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed or no max_checkpoint_date - Checkpoint not updated") 
        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
