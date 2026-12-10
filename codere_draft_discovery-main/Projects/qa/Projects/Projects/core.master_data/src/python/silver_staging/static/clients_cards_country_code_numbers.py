# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from datetime import datetime
from utils.logs import Log
from utils import functions_util
from pyspark.sql.functions import length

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
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"    # Catálogo de destino
DST_SCHEMA="bgt"                                   # Esquema de destino
DST_TABLE = "clients_cards_country_code_numbers"    # Nombre de tabla destino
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
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("system_id", IntegerType(), False),         #SistemaId
        StructField("countrycode", StringType(), True),
        StructField("countryname", StringType(), False),
        StructField("regioncode", StringType(), False),
        StructField("regionname", StringType(), False),
        StructField("node_root_bgt_id", IntegerType(), True)    #NodoRootId
    ])

    data = [
        (3, '34', 'España', '01', 'Andalucía', 151634),
        (2, '34', 'España', '02', 'Aragon', 2344),
        (3, '34', 'España', '03', 'Asturias', 111047),
        (3, '34', 'España', '04', 'Baleares', 350795),
        (3, '34', 'España', '05', 'Canarias', 328862),
        (3, '34', 'España', '06', 'Cantabria', 42834),
        (3, '34', 'España', '07', 'Castilla Leon', 18550),
        (3, '34', 'España', '08', 'Castilla la Mancha', 8471),
        (3, '34', 'España', '09', 'Cataluña', 10479),
        (1, '34', 'España', '10', 'Valencia', 1229),
        (3, '34', 'España', '11', 'Extremadura', 13920),
        (1, '34', 'España', '12', 'Galicia', 3600),
        (3, '34', 'España', '13', 'Madrid', 1229),
        (1, '34', 'España', '14', 'Murcia', 3620),
        (2, '34', 'España', '15', 'Navarra', 1229),
        (2, '34', 'España', '16', 'Pais Vasco', 66),
        (1, '34', 'España', '17', 'La Rioja', 10355),
        (3, '34', 'España', '18', 'Ceuta', 11341),
        (3, '34', 'España', '19', 'Melilla', 20055),
        (3, '52', 'Mexico', '00', 'Mexico', 4120),
        (3, '507', 'Panama', '00', 'Panama', 2206)
    ]
    
    df = spark.createDataFrame(data, schema=schema)
    df_fixed = df.withColumn("countrylen", length("countrycode")) \
                       .withColumn("regionlen", length("regioncode"))


    log.info(f"FINISH CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    
    df_fixed.write \
    .mode("overwrite") \
    .saveAsTable(f"{DST_FULL_TABLE_NAME}")

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
