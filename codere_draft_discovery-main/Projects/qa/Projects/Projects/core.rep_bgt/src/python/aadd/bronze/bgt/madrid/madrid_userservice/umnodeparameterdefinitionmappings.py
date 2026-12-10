# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta, functions_sql
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

CONNECTION_STRING_KEY = "sql-connectionString-bgt-madrid-UserService"
CONNECTION_STRING= dbutils.secrets.get(scope="dbx-core-sc", key=CONNECTION_STRING_KEY)

# Fuente de los datos 
SRC_SCHEMA="dbo" # Esquema de origen
SRC_TABLE= "umnodeparameterdefinitionmappings"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_SCHEMA}.{SRC_TABLE}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}bronze_bgt_madrid"  # Catálogo de destino
DST_SCHEMA="madrid_userservice" # Esquema de destino
DST_TABLE = "umnodeparameterdefinitionmappings"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["npdm_NodeParameterDefinitionMappingsId","LastLoadedIncrementId"]

# table primary key
PRIMARY_KEY="npdm_NodeParameterDefinitionMappingsId"



# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/bronze/aadd/codere/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"ERROR IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Check Number of raw in Checkpoint

# COMMAND ----------

#We check if the table contains a saved checkpoint value 
try:
    log.info(f"GET CHECKPOINT {DST_FULL_TABLE_NAME}")
    checkpoint_raws_number_df = (
        spark.sql(f"SELECT count(*) as checkpoint_raws_number  FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'")
        .first()
    )
    checkpoint_raws_number = checkpoint_raws_number_df["checkpoint_raws_number"]
    log.info(f"GET CHECKPOINT NUMBER OF RAWS: {checkpoint_raws_number}")
except Exception as ex:
    log.error(f"ERROR CHECKING NUMBER OF RAWS IN CHECKPOINT -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.removeAll()

# COMMAND ----------

try:    
    MODE = dbutils.widgets.get("MODE")
    log.info(f"MODE: {MODE}") 

    if  MODE == "ByDate":
        date_ini_str = dbutils.widgets.get("DATE_INI")
        date_fin_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if date_ini_str and len(date_ini_str) == 10:
            date_ini_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if date_fin_str and len(date_fin_str) == 10:
            date_fin_str += " 23:59:59"

        # Inicializar fechas
        date_ini = None
        date_fin = None 
        if date_ini_str != 'null' and date_ini_str != '' and date_fin_str != 'null' and date_fin_str != '': 
            date_ini = datetime.strptime(date_ini_str, "%Y-%m-%d %H:%M:%S")
            date_fin = datetime.strptime(date_fin_str, "%Y-%m-%d %H:%M:%S")   
            if date_ini > date_fin:
                raise ValueError("La fecha inicial no puede ser mayor que la fecha final.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {date_ini} TO {date_fin}")
        elif (date_ini_str == 'null' or date_ini_str == '') and (date_fin_str == 'null' or date_fin_str == ''):
            log.info(f"PROCESS DATA {DST_TABLE} WITHOUT SPECIFIC DATES") 
        else:
            raise ValueError("ERROR IN DATE VALUES")
except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")  
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###DEFINITION OF QUERY

# COMMAND ----------

try:  
    query = f"select uln_id from dbo.Update_Log_Notifications where uln_Description='{SRC_TABLE}'"
    uln_df = functions_sql.readSQLQuery(spark, CONNECTION_STRING, query).first()
    uln_id = uln_df["uln_id"]

    if  MODE == "ByDate" and checkpoint_raws_number > 0: 
        PREPARE_QUERY_BY_DATE=f"""
        WITH with_ul_ini AS (
        SELECT *, row_number() OVER (partition by ul_id ORDER BY ul_increment_id DESC) rownum
        FROM [dbo].[Update_Log] with_ul_ini
        WHERE ul_notification_type_id = {uln_id}
        ), with_ul AS (
        SELECT *
        FROM with_ul_ini
        WHERE rownum = 1 
        )
        """
        QUERY_BY_DATE = f"""
        select distinct t.*,
        ISNULL(with_ul.ul_Increment_Id,0) AS LastLoadedIncrementId,
        ISNULL(with_ul.ul_Action_occurred,0) AS sq_operation_id,
        ISNULL(with_ul.ul_date,'1900-01-01') AS ActionDate
        FROM {SRC_FULL_TABLE_NAME} t with(nolock)
        left join with_ul on(t.{PRIMARY_KEY} = with_ul.ul_id)
        join dbo.umNodes n with(nolock) on(t.npdm_SourceNodesNr = n.n_NodesId)	
        where n.n_CreationTimestamp >= '{date_ini}'
        and n.n_CreationTimestamp <= '{date_fin}'
        """
        log.info(f"PREPARE_QUERY_BY_DATE: {PREPARE_QUERY_BY_DATE}")
        log.info(f"QUERY_BY_DATE: {QUERY_BY_DATE}")

    elif MODE == "Full" or checkpoint_raws_number == 0:
        PREPARE_QUERY_FULL=f"""
        WITH with_ul_ini AS (
        SELECT *, row_number() OVER (partition by ul_id ORDER BY ul_increment_id DESC) rownum
        FROM [dbo].[Update_Log] with_ul_ini
        WHERE ul_notification_type_id = {uln_id}
        ), with_ul AS (
        SELECT *
        FROM with_ul_ini
        WHERE rownum = 1 
        )
        """
        QUERY_FULL = f"""
        select t.*,
        ISNULL(with_ul.ul_Increment_Id,0) AS LastLoadedIncrementId,
        ISNULL(with_ul.ul_Action_occurred,0) AS sq_operation_id,
        ISNULL(with_ul.ul_date,'1900-01-01') AS ActionDate
        FROM {SRC_FULL_TABLE_NAME} t with(nolock)
        left join with_ul on(t.{PRIMARY_KEY} = with_ul.ul_id)
        """
        log.info(f"PREPARE_QUERY_FULL: {PREPARE_QUERY_FULL}")
        log.info(f"QUERY_FULL: {QUERY_FULL}")

    elif MODE == "Incremental"  and checkpoint_raws_number > 0:
        
        log.info(f"GET LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}")
        last_id_df = (
        spark.sql(f"SELECT last_id as last_id  FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'")
        .first()
        )
        last_id = last_id_df["last_id"]
        log.info(f"LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}: {last_id}")

        PREPARE_QUERY_INCREMENTAL=f"""
        WITH with_ul_ini AS (
        SELECT *, row_number() OVER (partition by ul_id ORDER BY ul_increment_id DESC) rownum
        FROM [dbo].[Update_Log] with_ul_ini
        WHERE ul_notification_type_id = {uln_id} and  ul_Increment_Id > {last_id}
        ), with_ul AS (
        SELECT *
        FROM with_ul_ini
        WHERE rownum = 1 
        )
        """
        QUERY_INCREMENTAL = f"""
        select 
        ISNULL(with_ul.ul_Increment_Id,0) AS LastLoadedIncrementId,
        ISNULL(with_ul.ul_Action_occurred,0) AS sq_operation_id,
        ISNULL(with_ul.ul_date,'1900-01-01') AS ActionDate,
        t.*
        FROM with_ul
        JOIN {SRC_FULL_TABLE_NAME} t  with(nolock) on(with_ul.ul_id = t.{PRIMARY_KEY})
        """
        log.info(f"PREPARE_QUERY_INCREMENTAL: {PREPARE_QUERY_INCREMENTAL}")
        log.info(f"QUERY_INCREMENTAL: {QUERY_INCREMENTAL}")

except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")  
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM {SRC_FULL_TABLE_NAME}")
    if  MODE == "ByDate" and checkpoint_raws_number > 0:
        df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, QUERY_BY_DATE, PREPARE_QUERY_BY_DATE)
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE BY DATE")  

    elif MODE == "Full" or checkpoint_raws_number == 0:

        df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, QUERY_FULL, PREPARE_QUERY_FULL)
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE FULL")


    elif MODE == "Incremental"  and checkpoint_raws_number > 0:
        df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, QUERY_INCREMENTAL, PREPARE_QUERY_INCREMENTAL)
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE INCREMENTAL LAST VALUE CHECKPOINT:{last_id} REG.TABLE: {TABLE_NAME_CHECKPOINT}")    
        
    df_source = df_source.withColumn('process_date', current_timestamp())
    log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ FILES {SRC_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #### Write Destination Table
# MAGIC

# COMMAND ----------

try:
    df_raw_nr = df_source.count()
    log.info(f"NUMBER OF RAWS IN DATAFRAME: {df_raw_nr}")
    if df_raw_nr == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    elif  df_raw_nr > 0:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")  
        #Insert data
        functions_delta.insert_data_uc_schema_evolution_by_key(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")  

except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Physical Delete Records (Incremental Mode Only)

# COMMAND ----------

delete_df = None
delete_count = 0

if MODE == "Incremental" and checkpoint_raws_number > 0:
    try:
        log.info(f"START PHYSICAL DELETE PROCESS FOR {DST_FULL_TABLE_NAME}")
        
        # Get uln_id if not already available
        if 'uln_id' not in locals():
            query_uln = f"SELECT uln_id FROM dbo.Update_Log_Notifications WHERE uln_Description = '{SRC_TABLE}'"
            uln_df = functions_sql.readSQLQuery(spark, CONNECTION_STRING, query_uln).first()
            uln_id = uln_df["uln_id"]
        
        # Solo deletes nuevos desde el ultimo checkpoint (ul_Increment_Id > last_id)
        # rownum=1 garantiza que solo se borra si la ultima accion registrada es un delete
        delete_query = f"""
        SELECT ul_id, ul_Increment_Id
        FROM (
            SELECT ul_id, ul_Increment_Id, ul_Action_occurred,
                   row_number() OVER (PARTITION BY ul_id ORDER BY ul_Increment_Id DESC) AS rownum
            FROM [dbo].[Update_Log]
            WHERE ul_notification_type_id = {uln_id} AND ul_Increment_Id > {last_id}
        ) sub
        WHERE rownum = 1 AND ul_Action_occurred = 3
        """
        
        delete_df = functions_sql.readSQLQuery(spark, CONNECTION_STRING, delete_query)
        delete_count = delete_df.count()
        
        if delete_count == 0:
            log.info(f"NO RECORDS TO DELETE FROM {DST_FULL_TABLE_NAME}")
        else:
            delete_df.createOrReplaceTempView("tmp_deletes")
            log.info(f"DELETING {delete_count} RECORDS FROM {DST_FULL_TABLE_NAME}")
            spark.sql(f"DELETE FROM {DST_FULL_TABLE_NAME} WHERE {PRIMARY_KEY} IN (SELECT ul_id FROM tmp_deletes)")
            log.info(f"PHYSICAL DELETE COMPLETED FOR {delete_count} RECORDS IN {DST_FULL_TABLE_NAME}")
            
    except Exception as ex:
        log.error(f"ERROR IN PHYSICAL DELETE PROCESS FOR {DST_FULL_TABLE_NAME} --> {ex}")
        # Don't raise exception for delete process to avoid stopping the main ETL

# COMMAND ----------

# MAGIC %md
# MAGIC #### Update Checkpoint

# COMMAND ----------

try:
    if MODE == "Incremental" and checkpoint_raws_number > 0:
        log.info(f"START UPDATE CHECKPOINT FOR: {DST_FULL_TABLE_NAME}")
        log.info(f"SELECT LAST VALUES LastLoadedIncrementId AND ActionDate")
        dst_df_table = spark.table(DST_FULL_TABLE_NAME)
        dst_agg_df = dst_df_table.agg(
            max("LastLoadedIncrementId").alias("max_id"),
            max("ActionDate").alias("max_date")
        )
        dst_row = dst_agg_df.first()
        dst_last_id = dst_row["max_id"] or 0
        dst_last_date = dst_row["max_date"]

        if delete_count > 0:
            max_delete_row = delete_df.agg(max("ul_Increment_Id").alias("max_del_id")).first()
            max_delete_id = max_delete_row["max_del_id"] or 0
        else:
            max_delete_id = 0

        final_last_id = dst_last_id if dst_last_id >= max_delete_id else max_delete_id
        log.info(f"MAX LastLoadedIncrementId (tabla): {dst_last_id} | MAX delete ul_Increment_Id: {max_delete_id} | CHECKPOINT FINAL: {final_last_id}")
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
        functions_delta.register_checkpoint(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT, table_name_control=TABLE_NAME_CHECKPOINT,
                                            source_name=SRC_FULL_TABLE_NAME,
                                            schema_name=DST_SCHEMA,
                                            table_name=DST_TABLE,
                                            last_id=final_last_id,
                                            last_data_date=dst_last_date,
                                            column_name_data_date="LastLoadedIncrementId",
                                            load_type=MODE,
                                            type_key="Por columna LastLoadedIncrementId")
        log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")

    elif df_raw_nr > 0:
        log.info(f"START UPDATE CHECKPOINT FOR: {DST_FULL_TABLE_NAME}")
        log.info(f"SELECT LAST VALUES LastLoadedIncrementId AND ActionDate")
        dst_df_table = spark.table(DST_FULL_TABLE_NAME)
        dst_agg_df = dst_df_table.agg(
            max("LastLoadedIncrementId").alias("max_id"),
            max("ActionDate").alias("max_date")
        )
        dst_row = dst_agg_df.first()
        dst_last_id = dst_row["max_id"]
        dst_last_date = dst_row["max_date"]
        log.info(f"MAX LastLoadedIncrementId: {dst_last_id} | MAX ActionDate: {dst_last_date}")
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")
        functions_delta.register_checkpoint(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT, table_name_control=TABLE_NAME_CHECKPOINT,
                                            source_name=SRC_FULL_TABLE_NAME,
                                            schema_name=DST_SCHEMA,
                                            table_name=DST_TABLE,
                                            last_id=dst_last_id,
                                            last_data_date=dst_last_date,
                                            column_name_data_date="LastLoadedIncrementId",
                                            load_type=MODE,
                                            type_key="Por columna LastLoadedIncrementId")
        log.info(f"FINISH REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME} ")

except Exception as ex:
    log.error(f"UPDATE CHECKPOINT {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

log.close()
