# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType
from utils.logs import Log
from utils import functions_util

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
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA = "online"  # Esquema de destino
DST_TABLE = "bet_feed_subproduct_group_mapping"  # Nombre de tabla destino
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/static/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("subproduct", StringType(), True),
        StructField("subproduct_group", StringType(), True)
    ])

    data = [
        ("SPIN Inplay", "En vivo"),
        ("BR.Live", "En vivo"),
        ("DonBest.Prematch", "Prepartido"),
        ("XBnet.Horse", "Carreras"),
        ("Other", "Prepartido"),
        ("Betgenius", "Prepartido"),
        ("PA", "Otros"),
        ("DonBest.Inplay", "En vivo"),
        ("SIS.Dogs", "Carreras"),
        ("KironVirtuals", "Otros"),
        ("Codere.Horses", "Carreras"),
        ("Numbers Betting", "Prepartido"),
        ("SIS.Horse", "Carreras"),
        ("MB.Horse", "Otros"),
        ("Paddy", "Otros"),
        ("SportingIndex", "Prepartido"),
        ("SIS", "Otros"),
        ("Regular", "Prepartido"),
        ("DESCONOCIDO", "Otros"),
        ("BetgeniusLive", "En vivo"),
        ("XBnet", "Carreras"),
        ("BR.Live45", "Otros"),
        ("Codere", "Prepartido"),
        ("XBnet.Dog", "Carreras"),
        ("PA.Dogs", "Carreras"),
        ("PA.Horse", "Carreras"),
        (" unused", "Otros"),
        ("PBSVirtuals", "Otros"),
        ("BETER.Pre", "Prepartido"),
        ("BETER.live", "En vivo"),
        ("CMOP.Dogs", "Carreras"),
        ("Swish.Pre", "Prepartido"),
        ("CMOP.Horses", "Carreras"),
        ("ABELSON.Pre", "Prepartido"),
        ("LSPO.PRE", "Prepartido"),
        ("Swish.Live", "En vivo"),
        ("SIS.CG.Live", "En vivo"),
        ("PBS Virtuales", "Otros"),
        ("DST Prematch", "Prepartido"),
        ("KironVirtuals.Horses", "Otros"),
        ("Codere.Inplay", "En vivo"),
        ("PlayerProps", "Otros"),
        ("DST Live", "En vivo"),
        ("HLG.PRE", "Prepartido"),
        ("ABSELON.Live", "En vivo"),
        ("KironVirtuals.Football", "Otros"),
        ("KironVirtuals.Dogs", "Otros"),
        ("LSPO.LIVE", "En vivo"),
        ("SIS.CG.Pre", "Prepartido"),
        ("DST.Prematch", "Prepartido")
    ]

    df = spark.createDataFrame(data, schema=schema)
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

    df.write \
        .mode("overwrite") \
        .saveAsTable(f"{DST_FULL_TABLE_NAME}")

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
