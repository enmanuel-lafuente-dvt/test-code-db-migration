# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, DecimalType, LongType, StringType
from datetime import datetime
from utils.logs import Log
from utils import functions_util
from decimal import Decimal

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
DST_TABLE = "dim_range_amount_placed_bet"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create DataFrame

# COMMAND ----------

try:
    log.info(f"START CREATE DATAFRAME FOR {DST_FULL_TABLE_NAME}")

    schema = StructType([
        StructField("id_range_amount_placed_bet", IntegerType(), False),
        StructField("init_range_amount", DecimalType(10,2), False),
        StructField("end_range_amount", DecimalType(10,2), False),
        StructField("init_range_amount_cent", DecimalType(13,3), False),
        StructField("end_range_amount_cent", DecimalType(13,3), False),
        StructField("range_amount_placed_bet_desc", StringType(), True)
    ])

    data = [
        (0, Decimal('-10000000.00'), Decimal('0.00'), Decimal('-1000000000.000'), Decimal('0.000'), 'Desconocido'),
        (1, Decimal('0.01'), Decimal('0.99'), Decimal('1.000'), Decimal('99.000'), 'MENOS DE 1'),
        (2, Decimal('1.00'), Decimal('1.99'), Decimal('100.000'), Decimal('199.000'), 'ENTRE 1 Y 2'),
        (3, Decimal('2.00'), Decimal('4.99'), Decimal('200.000'), Decimal('499.000'), 'ENTRE 2 Y 5'),
        (4, Decimal('5.00'), Decimal('9.99'), Decimal('500.000'), Decimal('999.000'), 'ENTRE 5 Y 10'),
        (5, Decimal('10.00'), Decimal('19.99'), Decimal('1000.000'), Decimal('1999.000'), 'ENTRE 10 Y 20'),
        (6, Decimal('20.00'), Decimal('49.99'), Decimal('2000.000'), Decimal('4999.000'), 'ENTRE 20 Y 50'),
        (7, Decimal('50.00'), Decimal('99.99'), Decimal('5000.000'), Decimal('9999.000'), 'ENTRE 50 Y 100'),
        (8, Decimal('100.00'), Decimal('199.99'), Decimal('10000.000'), Decimal('19999.000'), 'ENTRE 100 Y 200'),
        (9, Decimal('200.00'), Decimal('500.00'), Decimal('20000.000'), Decimal('50000.000'), 'ENTRE 200 Y 500'),
        (10, Decimal('500.01'), Decimal('10000000.00'), Decimal('50001.000'), Decimal('1000000000.000'), 'MAYOR QUE 500')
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
