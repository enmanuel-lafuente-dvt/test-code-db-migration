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

# MAGIC %run ../../constants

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
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="bgt" # Esquema de destino
DST_TABLE = "nodes_root_countries_calendar"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")
    schema = StructType([
        StructField("system_dyn_css_id", StringType(), True),
        StructField("src_system_id", IntegerType(), True),
        StructField("src_system_name", StringType(), True),
        StructField("node_root_bgt_id", StringType(), True),
        StructField("node_root_bgt_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("cod_country", StringType(), True),
        StructField("offset_business_time", IntegerType(), True),
        StructField("time_zone", StringType(), True)
    ])



    data = [
    ("62E670FA-0366-E411-9401-0050569B444D",1,"Valencia",3600,"Galicia","España","ESP",7,"Europe/Paris"),
    ("62E670FA-0366-E411-9401-0050569B444D",1,"Valencia",1229,"Valencia","España","ESP",7,"Europe/Paris"),
    ("62E670FA-0366-E411-9401-0050569B444D",1,"Valencia",3620,"Murcia","España","ESP",7,"Europe/Paris"),
    ("62E670FA-0366-E411-9401-0050569B444D",1,"Valencia",10355,"La Rioja","España","ESP",7,"Europe/Paris"),
    ("3D6108E9-0F66-E411-9401-0050569B444D",2,"PaisVasco",2344,"Aragon","España","ESP",7,"Europe/Paris"),
    ("3D6108E9-0F66-E411-9401-0050569B444D",2,"PaisVasco",66,"Pais Vasco","España","ESP",7,"Europe/Paris"),
    ("3D6108E9-0F66-E411-9401-0050569B444D",2,"PaisVasco",1229,"Navarra","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",13920,"Extremadura","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",18550,"Castilla Leon","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",5184,"Madrid Online","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",11397,"Nacional","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",42834,"Cantabria","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",8471,"Castilla la Mancha","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",1229,"Madrid","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",11341,"Ceuta","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",10479,"Cataluña","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",4120,"Mexico","Mexico","MEX",7,"America/Mexico_City"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",2206,"Panama","Panama","PAN",7,"America/Panama"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",111047,"Asturias","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",20055,"Melilla","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",23749,"Mexico Online","Mexico","MEX",7,"America/Mexico_City"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",151634,"Andalucia","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",328862,"Canarias","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",335093,"Colombia","Colombia","COL",7,"America/Bogota"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",350795,"Baleares","España","ESP",7,"Europe/Paris"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",335110,"Colombia Online","Colombia","COL",7,"America/Bogota"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",404055,"Panama Online","Panama","PAN",7,"America/Panama"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",1721584,"Argentina Ciudad de Buenos Aires","Argentina","ARG",7,"America/Argentina/Buenos_Aires"),
    ("639DB932-12B2-E411-9405-0050568965B0",3,"Madrid",3462595,"Argentina Mendoza","Argentina","ARG",7,"America/Argentina/Mendoza")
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
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{DST_FULL_TABLE_NAME}")

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

log.close()
