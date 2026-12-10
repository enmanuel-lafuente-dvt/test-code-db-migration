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

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA="online" # Esquema de destino
DST_TABLE = "dim_interface"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/static/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query

# COMMAND ----------

query = f"""

SELECT * FROM VALUES
    (1, 'Brand Codere', 'B9D98E20E65591073F46D353057F5D188E312592', TIMESTAMP '2017-08-10 13:41:18.047'),
    (2, 'Racing Post',  '88B5127719F643538EE57385BEBA8A3982B31966', TIMESTAMP '2017-08-10 13:41:18.047'),
    (3, 'Race Layout',  'C1FD7A4D36DF52B112865401FCC185137BC832F5', TIMESTAMP '2019-08-06 07:30:58.883'),
    (0, 'Unknown',      '00000000-0000-0000-0000-000000000000',      TIMESTAMP '2017-08-10 13:41:12.110')
  AS t(interface_id, interface_name, hash_code_type1, load_date_utc)


"""

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FOR {DST_FULL_TABLE_NAME}")
    df_source = spark.sql(query)

    log.info(f"FINISH READ DATA FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ DATA FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create destination table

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
# MAGIC ### Write destination table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

    df_source.write \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(DST_FULL_TABLE_NAME)

    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex       

# COMMAND ----------

log.close()
