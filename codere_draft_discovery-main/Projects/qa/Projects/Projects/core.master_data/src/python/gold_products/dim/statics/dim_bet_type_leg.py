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
DST_TABLE = "dim_bet_type_leg"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("id_bet_type_leg", IntegerType(), False),
        StructField("bet_type_leg_bgt_id", IntegerType(), True),
        StructField("is_bet_type_leg_combination", IntegerType(), False),
        StructField("bet_type_leg_name", StringType(), True)
    ])

    data = [
        (0, -1, 0, "Desconocida"),
        (1, -2, 0, "Sin Pata"),
        (2, -3, 0, "N/A"),
        (3, 13004, 0, "Gemela"),
        (4, 13004, 1, "Gemela Combinada"),
        (5, 13008, 0, "Trío"),
        (6, 13008, 1, "Trío Combinado"),
        (7, 13032, 0, "Superfecta"),
        (8, 13032, 1, "SuperfectaCombinada"),
        (9, 13000, 0, "Estándar"),
        (10, 13001, 0, "Ganador"),
        (11, 13002, 0, "Colocado"),
        (12, 13016, 0, "Colocado"),
        (13, 13064, 0, "Place"),
        (14, 13128, 0, "Show"),
        (15, 12997, 0, "Crea Tu Apuesta"),
        (16, 12998, 0, "Loterias"),
        (17, 13256, 0, "Pick")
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
