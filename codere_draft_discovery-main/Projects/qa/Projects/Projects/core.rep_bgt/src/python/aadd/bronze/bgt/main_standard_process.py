# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Ingesta Estándar - Capa bronze
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook implementa la lógica compartida que se utiliza en todos los procesos de ingesta estándar hacia la capa *bronze* del data lake.
# MAGIC
# MAGIC No define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formato de archivos, etc.) desde un notebook principal (también llamado "padre"), que centraliza toda la configuración del proceso.
# MAGIC
# MAGIC - Esto permite reutilizar este notebook en múltiples procesos de ingesta, simplemente cambiando los parámetros definidos en el notebook padre, sin necesidad de modificar la lógica interna de este notebook.

# COMMAND ----------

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

# MAGIC %run  ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

# Recogemos los argumentos del padre, si tiene padre
dbutils.widgets.text("LOG_FILENAME",'')
dbutils.widgets.text("LOG_PATH",'')
LOG_FILENAME = dbutils.widgets.get("LOG_FILENAME")
LOG_PATH = dbutils.widgets.get("LOG_PATH")

# COMMAND ----------

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
notebook_name = functions_util.get_notebook_name(dbutils)
if not LOG_FILENAME or not LOG_PATH:
    LOG_FILENAME = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    LOG_PATH = f"{ROOT_PATH_LOGS}/bronze/aadd/bgt/{notebook_name}"
log = Log(ENV, dbutils, LOG_PATH, TIME_PATH_LOG, LOG_FILENAME, stdout=True, save=True)
log.info(f"## START PROCESS IN {notebook_name}##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

try:
    log.info(f"GET Widgets")
    #Toma parametro para carga incremental o full
    MODE = dbutils.widgets.get("MODE")
    
    #Source
    CONNECTION_STRING = dbutils.widgets.get("CONNECTION_STRING")

    SRC_SCHEMA = dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE = dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME = dbutils.widgets.get("SRC_FULL_TABLE_NAME")
    #Destino
    DST_CATALOG = dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA = dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE = dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME = dbutils.widgets.get("DST_FULL_TABLE_NAME")

    SCHEMA_CHECKPOINT = dbutils.widgets.get("SCHEMA_CHECKPOINT")
    TABLE_NAME_CHECKPOINT = dbutils.widgets.get("TABLE_NAME_CHECKPOINT")

    LST_KEY = json.loads(dbutils.widgets.get("LST_KEY"))
    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")

    #PARA CARGA BY DATE
    DATE_INI = dbutils.widgets.get("DATE_INI")
    DATE_FIN = dbutils.widgets.get("DATE_FIN")
    QUERY_BY_DATE = dbutils.widgets.get("QUERY_BY_DATE")
    PREPARE_QUERY_BY_DATE = dbutils.widgets.get("PREPARE_QUERY_BY_DATE")

    log.info(f"FIN GET Widgets")   
except Exception as ex:
    log.error(f"IN GET Widgets -->{ex}")     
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
# MAGIC ### Get last value Checkpoint

# COMMAND ----------

try:
    if MODE=='Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}")
        last_id_df = (
        spark.sql(f"SELECT last_id as last_id  FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'")
        .first()
        )
        last_id = last_id_df["last_id"]
        log.info(f"LAST VALUE CHECKPOINT {DST_FULL_TABLE_NAME}: {last_id}")

except Exception as ex:
    log.error(f"GET LAST VALUE CHECKPOINT {DST_CATALOG}.{DST_SCHEMA}.{TABLE_NAME_CHECKPOINT} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM {SRC_FULL_TABLE_NAME}")
    if MODE == "Incremental":
        query = f"select uln_id from dbo.Update_Log_Notifications where uln_Description='{SRC_TABLE}'"
        uln_df = functions_sql.readSQLQuery(spark, CONNECTION_STRING, query).first()
        uln_id = uln_df["uln_id"]
        prepareQuery=f"""
        WITH with_ul AS (
            SELECT *, row_number() OVER (partition by ul_id ORDER BY ul_increment_id DESC) rownum
            FROM [dbo].[Update_Log] with_ul
            WHERE ul_Increment_Id > {last_id}
            AND ul_notification_type_id = {uln_id}
        )
        """
        query=f"""
        SELECT
        ISNULL(with_ul.ul_Increment_Id,0) AS LastLoadedIncrementId,
        ISNULL(with_ul.ul_Action_occurred,0) AS sq_operation_id,
        ISNULL(with_ul.ul_date,'1900-01-01') AS ActionDate,
        br.*
        FROM with_ul
        LEFT JOIN {SRC_FULL_TABLE_NAME} br WITH (nolock)
        ON with_ul.ul_id = br.{PRIMARY_KEY}
        WHERE with_ul.rownum = 1 
        --order by with_ul.ul_Increment_Id
        """
        df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, query, prepareQuery)
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE INCREMENTAL LAST VALUE CHECKPOINT:{last_id} REG.TABLE: {TABLE_NAME_CHECKPOINT}")


    elif MODE == "ByDate":
        df_source= functions_sql.readSQLQuery(spark,CONNECTION_STRING, QUERY_BY_DATE, PREPARE_QUERY_BY_DATE)
        log.info(f"READ DATA FROM {SRC_FULL_TABLE_NAME} MODE BY DATE")       
        
    df_source = df_source.withColumn('process_date', current_timestamp())
    log.info(f"FINISH READ DATA FROM {SRC_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ FILES {SRC_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data 

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Destination Table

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
# MAGIC #### Delete Records from Destination Table

# COMMAND ----------

df_deletes = None
delete_count = 0

try:
    if MODE == "Incremental":
        log.info(f"START DELETE PROCESS FOR TABLE {DST_FULL_TABLE_NAME}")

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
        df_deletes = functions_sql.readSQLQuery(spark, CONNECTION_STRING, delete_query)
        delete_count = df_deletes.count()
        log.info(f"NUMBER OF RECORDS TO DELETE IN {DST_FULL_TABLE_NAME}: {delete_count}")

        if delete_count == 0:
            log.info(f"NO RECORDS TO DELETE IN TABLE {DST_FULL_TABLE_NAME}")
        else:
            df_deletes.createOrReplaceTempView("tmp_deletes")
            spark.sql(f"DELETE FROM {DST_FULL_TABLE_NAME} WHERE {PRIMARY_KEY} IN (SELECT ul_id FROM tmp_deletes)")
            log.info(f"FINISH DELETE PROCESS FOR TABLE {DST_FULL_TABLE_NAME}. DELETED RECORDS: {delete_count}")

except Exception as ex:
    log.error(f"DELETE RECORDS FROM TABLE {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #### Update Checkpoint

# COMMAND ----------

try:
    if MODE == "Incremental":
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
            max_delete_row = df_deletes.agg(max("ul_Increment_Id").alias("max_del_id")).first()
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

    elif MODE == "ByDate" and df_raw_nr > 0:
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
