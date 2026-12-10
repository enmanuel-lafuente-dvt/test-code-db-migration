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
DST_TABLE = "dim_type_leg"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/static/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query

# COMMAND ----------

query = f"""

SELECT * FROM VALUES
    (10,  13001,  0, 'Ganador'),
    (1,   -2,     0, 'Sin Pata'),
    (15,  12997,  0, 'Crea Tu Apuesta'),
    (17,  13256,  0, 'Pick'),
    (5,   13008,  0, 'Trío'),
    (2,   -3,     0, 'N/A'),
    (14,  13128,  0, 'Show'),
    (13,  13064,  0, 'Place'),
    (7,   13032,  0, 'Superfecta'),
    (9,   13000,  0, 'Estándar'),
    (8,   13032,  1, 'SuperfectaCombinada'),
    (3,   13004,  0, 'Gemela'),
    (12,  13016,  0, 'Colocado'),
    (0,   -1,     0, 'Desconocida'),
    (6,   13008,  1, 'Trío Combinado'),
    (11,  13002,  0, 'Colocado'),
    (4,   13004,  1, 'Gemela Combinada'),
    (16,  12998,  0, 'Loterias')
  AS t(leg_type_id, leg_type_code, is_combined, leg_type_name)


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
