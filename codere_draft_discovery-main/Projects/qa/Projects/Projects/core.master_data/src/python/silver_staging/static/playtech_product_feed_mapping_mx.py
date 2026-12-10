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

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="playtech" # Esquema de destino
DST_TABLE = "playtech_product_feed_mapping_mx"  # Nombre de tabla destino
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
    (1, 20, 'BG', 'DST', 'N', NULL, NULL),
    (1, 20, 'DBST', 'DST', 'N', NULL, NULL),
    (1, 20, 'DST', 'DST', 'N', NULL, NULL),
    (1, 26, NULL, NULL, NULL, NULL, 25981),
    (1, 26, NULL, NULL, NULL, NULL, 25982),
    (1, 26, NULL, NULL, NULL, NULL, 25983),
    (1, 26, NULL, NULL, NULL, NULL, 25984),
    (1, 26, NULL, NULL, NULL, NULL, 25985),
    (1, 26, NULL, NULL, NULL, NULL, 25986),
    (1, 26, NULL, NULL, NULL, NULL, 25987),
    (1, 26, NULL, NULL, NULL, NULL, 25988),
    (1, 26, NULL, NULL, NULL, NULL, 25989),
    (1, 26, NULL, NULL, NULL, NULL, 25990),
    (1, 1, 'BG', 'BRUO', 'Y', NULL, NULL),
    (1, 1, 'BRUO', NULL, 'Y', NULL, NULL),
    (1, 1, 'BRUO', 'BRUO', 'Y', NULL, NULL),
    (1, 1, 'BRUO', 'BRUO|BRUO|BRUO', 'Y', NULL, NULL),
    (1, 4, NULL, 'BRUO', 'N', NULL, NULL),
    (1, 4, 'BG', 'BRUO', 'N', NULL, NULL),
    (1, 4, 'BRUO', NULL, 'N', NULL, NULL),
    (1, 4, 'BRUO', 'BRUO', 'N', NULL, NULL),
    (1, 4, 'DBST', 'BRUO', 'N', NULL, NULL),
    (1, 7, NULL, 'BG', 'N', NULL, NULL),
    (1, 4, NULL, 'BG|BRUO', 'N', NULL, NULL),                    -- FIX: era (1, 7, ...)
    (1, 7, 'BG', NULL, 'N', NULL, NULL),
    (1, 7, 'BG', 'BG', 'N', NULL, NULL),
    (1, 4, 'BG', 'BG|BRUO', 'N', NULL, NULL),                    -- FIX: era (1, 7, ...)
    (1, 4, 'BG', 'BG|BRUO|BRUO', 'N', NULL, NULL),               -- FIX: era (1, 7, ...)
    (1, 7, 'BRUO', 'BG', 'N', NULL, NULL),
    (1, 4, 'BRUO', 'BG|BRUO', 'N', NULL, NULL),                  -- FIX: era (1, 7, ...)
    (1, 7, 'DBST', 'BG', 'N', NULL, NULL),
    (1, 9, NULL, 'BG', 'Y', NULL, NULL),
    (1, 9, 'BG', NULL, 'Y', NULL, NULL),
    (1, 9, 'BG', 'BG', 'Y', NULL, NULL),
    (1, 9, 'BG', 'BG|BG|BRUO', 'Y', NULL, NULL),
    (1, 9, 'BG', 'BG|BG|BRUO|BRUO', 'Y', NULL, NULL),
    (1, 9, 'BG', 'BG|BRUO', 'Y', NULL, NULL),
    (1, 9, 'BG', 'BG|BRUO|BRUO', 'Y', NULL, NULL),
    (1, 9, 'BRUO', 'BG', 'Y', NULL, NULL),
    (1, 4, 'BRUO', 'BG|BRUO', 'Y', NULL, NULL),                  -- FIX: era (1, 9, ...)
    (1, 9, 'DBST', 'BG', 'Y', NULL, NULL),
    (1, 17, NULL, NULL, 'N', NULL, NULL),
    (1, 1904, NULL, NULL, 'Y', NULL, NULL),
    (1, 201, NULL, 'PA', 'N', 'HORS', NULL),
    (1, 201, NULL, 'PA2_PAH', 'N', 'HORS', NULL),
    (1, 201, NULL, 'PAH', 'N', 'HORS', NULL),
    (1, 201, 'PA', NULL, 'N', 'HORS', NULL),
    (1, 201, 'PA2_PAH', NULL, 'N', 'HORS', NULL),
    (1, 201, 'PAH', NULL, 'N', 'HORS', NULL),
    (1, 202, NULL, 'PA', 'N', 'GREY', NULL),
    (1, 202, NULL, 'PA2_PAD', 'N', 'GREY', NULL),
    (1, 202, NULL, 'PAD', 'N', 'GREY', NULL),
    (1, 202, 'PA', NULL, 'N', 'GREY', NULL),
    (1, 202, 'PA2_PAD', NULL, 'N', 'GREY', NULL),
    (1, 202, 'PAD', NULL, 'N', 'GREY', NULL),
    (1, 1301, NULL, NULL, 'N', 'HORS', NULL),
    (1, 1301, NULL, 'SIS', 'N', 'HORS', NULL),
    (1, 1301, 'SIS', NULL, 'N', 'HORS', NULL),
    (1, 1302, NULL, NULL, 'N', 'GREY', NULL),
    (1, 1302, NULL, 'SIS', 'N', 'GREY', NULL),
    (1, 1302, 'SIS', NULL, 'N', 'GREY', NULL),
    (1, 1501, NULL, 'XBNet', 'N', 'HORS', NULL),
    (1, 1501, 'XBNET', NULL, 'N', 'HORS', NULL),
    (1, 1502, NULL, 'XBNet', 'N', 'GREY', NULL),
    (1, 1502, 'XBNET', NULL, 'N', 'GREY', NULL),
    (1, 2600, NULL, 'DBST', 'N', NULL, NULL),
    (1, 2600, 'BG', 'DBST', 'N', NULL, NULL),
    (1, 2600, 'BRUO', 'DBST', 'N', NULL, NULL),
    (1, 2600, 'DBST', NULL, 'N', NULL, NULL),
    (1, 2600, 'DBST', 'DBST', 'N', NULL, NULL),
    (1, 2600, 'DST', 'DBST', 'N', NULL, NULL),
    (1, 2601, 'BG', 'DBST', 'Y', NULL, NULL),
    (1, 2601, 'DBST', NULL, 'Y', NULL, NULL),
    (1, 2601, 'DBST', 'DBST', 'Y', NULL, NULL),
    (1, 2601, 'DST', 'DBST', 'Y', NULL, NULL),
    (1, 1, NULL, 'BRUO', 'Y', NULL, NULL),
    (1, 2601, NULL, 'DBST', 'Y', NULL, NULL),
    (1, 20, NULL, 'DST', 'N', NULL, NULL),
    (1, 1905, 'SIS', NULL, 'N', NULL, NULL),
    (1, 1905, NULL, 'SIS', 'N', NULL, NULL),
    (1, 1905, 'SIS', 'SIS', 'N', NULL, NULL),
    (1, 1906, 'SIS', NULL, 'Y', NULL, NULL),
    (1, 1906, NULL, 'SIS', 'Y', NULL, NULL),
    (1, 1906, 'SIS', 'SIS', 'Y', NULL, NULL),
    (1, 1908, 'BG', 'SWIS', 'Y', NULL, NULL),
    (1, 1908, 'BRUO', 'SWIS', 'Y', NULL, NULL),
    (1, 1908, NULL, 'SWIS', 'Y', NULL, NULL),
    (1, 1907, 'BG', 'SWIS', 'N', NULL, NULL),
    (1, 1907, 'BRUO', 'SWIS', 'N', NULL, NULL),
    (1, 1907, NULL, 'SWIS', 'N', NULL, NULL),
    (1, 3000, 'BETER', 'BETER', 'N', NULL, NULL),
    (1, 3001, 'BETER', 'BETER', 'Y', NULL, NULL),
    (1, 3000, NULL, 'BETER', 'N', NULL, NULL),
    (1, 3001, NULL, 'BETER', 'Y', NULL, NULL),
    (1, 1909, 'LSPO', 'LSPO', 'N', NULL, NULL),
    (1, 1909, NULL, 'LSPO', 'N', NULL, NULL),
    (1, 1910, 'LSPO', 'LSPO', 'Y', NULL, NULL),
    (1, 1910, NULL, 'LSPO', 'Y', NULL, NULL),
    (1, 4, 'LSPO', 'BRUO', 'N', NULL, NULL),                     -- ADDED
    (1, 7, 'LSPO', 'BG', 'N', NULL, NULL),                       -- ADDED
    (1, 20, 'BRUO', 'DST', 'N', NULL, NULL),                     -- ADDED
    (1, 20, 'LSPO', 'DST', 'N', NULL, NULL),                     -- ADDED
    (1, 201, 'PA', 'PA', 'N', 'HORS', NULL),                     -- ADDED
    (1, 201, 'PA2_PAH', 'PA2_PAH', 'N', 'HORS', NULL),           -- ADDED
    (1, 202, 'PA2_PAD', 'PA2_PAD', 'N', 'GREY', NULL),           -- ADDED
    (1, 202, 'PAD', 'PAD', 'N', 'GREY', NULL),                   -- ADDED
    (1, 1907, 'LSPO', 'SWIS', 'N', NULL, NULL),                  -- ADDED
    (1, 1908, 'LSPO', 'SWIS', 'Y', NULL, NULL),                  -- ADDED
    (1, 1909, 'BG', 'LSPO', 'N', NULL, NULL),                    -- ADDED
    (1, 1909, 'BRUO', 'LSPO', 'N', NULL, NULL),                  -- ADDED
    (1, 1909, 'LSPO', NULL, 'N', NULL, NULL),                    -- ADDED
    (1, 1910, 'BG', 'LSPO', 'Y', NULL, NULL),                    -- ADDED
    (1, 1910, 'BRUO', 'LSPO', 'Y', NULL, NULL),                  -- ADDED
    (1, 1910, 'LSPO', NULL, 'Y', NULL, NULL),                    -- ADDED
    (1, 2500, NULL, 'ABEL', 'N', NULL, NULL),                    -- ADDED
    (1, 2501, NULL, 'ABEL', 'Y', NULL, NULL)                     -- ADDED
AS t(
    product_code,
    subproduct_code,
    mng_feed,
    prc_feeds,
    is_inplay,
    sport_code,
    class_id
)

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

# COMMAND ----------


