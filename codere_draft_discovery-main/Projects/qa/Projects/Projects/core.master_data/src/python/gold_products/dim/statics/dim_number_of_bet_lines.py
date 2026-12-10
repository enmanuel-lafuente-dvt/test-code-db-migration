# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from datetime import datetime
from utils.logs import Log
from utils import functions_util

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/statics/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_number_of_bet_lines"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("id_number_bet_lines", IntegerType(), False),
        StructField("init_range_lines", IntegerType(), False),
        StructField("end_range_lines", IntegerType(), False),
        StructField("number_bet_lines_desc", StringType(), True)
    ])

    data = [
        (-1, 21, 2000, "Más de 20 líneas"),
        (0, -500, 0, "Desconocido"),
        (1, 1, 1, "1 línea"),
        (2, 2, 2, "2 líneas"),
        (3, 3, 3, "3 líneas"),
        (4, 4, 4, "4 líneas"),
        (5, 5, 5, "5 líneas"),
        (6, 6, 6, "6 líneas"),
        (7, 7, 7, "7 líneas"),
        (8, 8, 8, "8 líneas"),
        (9, 9, 9, "9 líneas"),
        (10, 10, 10, "10 líneas"),
        (11, 11, 11, "11 líneas"),
        (12, 12, 12, "12 líneas"),
        (13, 13, 13, "13 líneas"),
        (14, 14, 14, "14 líneas"),
        (15, 15, 15, "15 líneas"),
        (16, 16, 16, "16 líneas"),
        (17, 17, 17, "17 líneas"),
        (18, 18, 18, "18 líneas"),
        (19, 19, 19, "19 líneas"),
        (20, 20, 20, "20 líneas")
    ]

    df = spark.createDataFrame(data, schema=schema)
    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    df.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(DST_FULL_TABLE_NAME)

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
