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
DST_SCHEMA="online" # Esquema de destino
DST_TABLE = "deposit_payment_method_fees_mapping"  # Nombre de tabla destino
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
    (1, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Transaccion en punto de venta', 754310005, 0.15, 2.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.030'),
    (2, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Paysafecard', 754310003, 0.00, 7.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.040'),
    (3, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Ukash', 754310009, 0.15, 6.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.043'),
    (4, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310000, 'Cobro', 'Transferencia bancaria', 754310007, 1.34, 0.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.047'),
    (5, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310000, 'Cobro', 'Hal-cash', 754310001, 1.00, 0.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.050'),
    (6, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Visa', 754310010, 0.15, 2.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:00:59.623'),
    (7, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Teleingreso', 754310015, 0.00, 4.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:02:30.310'),
    (8, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Paypal', 754310002, 0.35, 3.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:03:40.043'),
    (9, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310001, 'Deposito', 'Skrill', 754310017, 0.20, 3.30, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:04:19.123'),
    (10, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310000, 'Cobro', 'Paypal', 754310002, 0.00, 2.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:05:04.620'),
    (11, '05FA5195-9219-E511-941F-005056AB1B85', 'Nacional', 754310000, 'Cobro', 'Skrill', 754310017, 0.00, 1.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:05:41.183'),
    (12, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Transaccion en punto de venta', 754310005, 0.15, 2.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.030'),
    (13, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Paysafecard', 754310003, 0.00, 7.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.040'),
    (14, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Ukash', 754310009, 0.15, 6.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.043'),
    (15, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310000, 'Cobro', 'Transferencia bancaria', 754310007, 1.34, 0.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.047'),
    (16, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310000, 'Cobro', 'Hal-cash', 754310001, 1.00, 0.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2016-05-04T20:04:48.050'),
    (17, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Visa', 754310010, 0.15, 2.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:00:59.623'),
    (18, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Teleingreso', 754310015, 0.00, 4.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:02:30.310'),
    (19, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Paypal', 754310002, 0.35, 3.50, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:03:40.043'),
    (20, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310001, 'Deposito', 'Skrill', 754310017, 0.20, 3.30, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:04:19.123'),
    (21, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310000, 'Cobro', 'Paypal', 754310002, 0.00, 2.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:05:04.620'),
    (22, '01FA5195-9219-E511-941F-005056AB1B85', 'Madrid Online', 754310000, 'Cobro', 'Skrill', 754310017, 0.00, 1.00, 20140101, 21000101, '2014-01-01T00:00:00.000', '2100-01-01T00:00:00.000', '2018-05-29T12:05:41.183')
  AS t(id_fee, partner_id, partner, type_code, type, method, method_value, 
       fixed_fee, percentage_fee, start_date_key, end_date_key, start_date, 
       end_date, utc_load_date)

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


