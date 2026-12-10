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
DST_TABLE = "playtech_payment_method_mapping_mx"  # Nombre de tabla destino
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
    (2, 754310041, 'AlmacenesExito', NULL, NULL, NULL, NULL),
    (2, 754310025, 'AmericanExpress', 56, 'AMEX', 'American Express', NULL),
    (2, 754310044, 'AMEX', NULL, NULL, NULL, NULL),
    (2, 754310039, 'ApuestasCucuta', NULL, NULL, NULL, NULL),
    (2, 754310053, 'AstropayEPG', 263, 'AstropayEPG', 'AstroPay Card', NULL),
    (2, 754310050, 'Baloto_Directa24', NULL, NULL, NULL, NULL),
    (2, 754310030, 'Banamex', 248, 'BanamexEPG', 'Banamex', NULL),
    (2, 754310026, 'BancoAzteca', 253, 'BancoAztecaEPG', 'BancoAzteca', NULL),
    (2, 754310045, 'BancoColombia', NULL, NULL, NULL, NULL),
    (2, 754310029, 'Bancomer', 247, 'BBVABancomerEPG', 'BBVABancomer', NULL),
    (2, 754310032, 'Banorte', 249, 'BanorteEPG', 'Banorte', NULL),
    (2, 754310051, 'BbvaMxSms', NULL, NULL, NULL, NULL),
    (2, 754310014, 'Bono', NULL, NULL, NULL, NULL),
    (2, 754310020, 'Bono Slots', NULL, NULL, NULL, NULL),
    (2, 754310037, 'Carulla', NULL, NULL, NULL, NULL),
    (2, 754310056, 'CoinsPaid', NULL, NULL, NULL, NULL),
    (2, 754310012, 'Compensación transacción errónea', NULL, NULL, NULL, NULL),
    (2, 754310035, 'Daviplata', NULL, NULL, NULL, NULL),
    (2, 754310016, 'Deposito Oxxo', 246, 'OxxoEPG', 'Oxxo', NULL),
    (2, 754310013, 'Deposito ticket premiado', NULL, NULL, NULL, NULL),
    (2, 754310000, 'Efectivo', NULL, NULL, NULL, NULL),
    (2, 754310033, 'FREEbonus', NULL, NULL, NULL, NULL),
    (2, 754310040, 'GanaCercadeTi', NULL, NULL, NULL, NULL),
    (2, 754310036, 'GanaGana', NULL, NULL, NULL, NULL),
    (2, 754310001, 'Hal-cash', NULL, NULL, NULL, NULL),
    (2, 754310042, 'JER', NULL, NULL, NULL, NULL),
    (2, 754310052, 'MasterCard', 272, 'CreditCardEPG', 'VISA & MASTERCARD', NULL),
    (2, 754310022, 'MuchBetter', NULL, NULL, NULL, NULL),
    (2, 754310054, 'MuchBetterEPG', NULL, NULL, NULL, NULL),
    (2, 754310034, 'Nequi', NULL, NULL, NULL, NULL),
    (2, 754310021, 'Neteller', 78, 'NETeller', 'NETeller', NULL),
    (2, 754310021, 'Neteller', 82, 'NETellerAsia', 'NETellerAsia', NULL),
    (2, 754310021, 'Neteller', 154, 'NetellerviaSC', 'Neteller Transfer', NULL),
    (2, 754310046, 'OpenPayPaynet', NULL, NULL, NULL, NULL),
    (2, 754310038, 'PagaTodo', NULL, NULL, NULL, NULL),
    (2, 754310023, 'PagueloFacil', NULL, NULL, NULL, NULL),
    (2, 754310024, 'Paynet', 254, 'PayNetEPG', 'PayNet', NULL),
    (2, 754310002, 'Paypal', 17, 'PayPal', 'PayPal', NULL),
    (2, 754310002, 'Paypal', 165, 'PayPalViaSC', 'PayPalViaSC', NULL),
    (2, 754310003, 'Paysafecard', 18, 'PaySafeCard', 'PaySafeCard', NULL),
    (2, 754310003, 'Paysafecard', 213, 'PaysafecardDEviaSC', 'PaysafecardDEviaSC', NULL),
    (2, 754310003, 'Paysafecard', 234, 'PaySafeCardDT', 'PaySafeCardDT', NULL),
    (2, 754310011, 'Premio apuesta ganadora', NULL, NULL, NULL, NULL),
    (2, 754310019, 'Promo MX Codere', NULL, NULL, NULL, NULL),
    (2, 754310049, 'PSE_Directa24', NULL, NULL, NULL, NULL),
    (2, 100000000, 'Puntos', NULL, NULL, NULL, NULL),
    (2, 754310048, 'Rappi', NULL, NULL, NULL, NULL),
    (2, 754310031, 'Santander', 250, 'SantanderEPG', 'Santander', NULL),
    (2, 754310017, 'Skrill', 238, 'DotpaySkrill', 'DotPay Skrill', NULL),
    (2, 754310017, 'Skrill', 242, 'SkrillDT', 'SkrillDT', NULL),
    (2, 754310018, 'Sorteo Codere', NULL, NULL, NULL, NULL),
    (2, 754310028, 'SPEI', 251, 'SpeiEPG', 'Spei', NULL),
    (2, 754310043, 'Surtimax', NULL, NULL, NULL, NULL),
    (2, 754310004, 'Tarjeta nominativa', 271, 'TarjetaNominitivaWD', 'Tarjeta nominitiva', NULL),
    (2, 754310004, 'Tarjeta nominativa', 274, 'TarjetaNominitiva', 'Tarjeta Nominitiva deposit', NULL),
    (2, 754310004, 'Tarjeta nominativa', 270, 'TarjetaNominitivaD', 'TarjetaNominitiva depositX', NULL),
    (2, 754310015, 'Teleingreso', 194, 'TELEINGRESOviaSC', 'TELEINGRESOviaSC', NULL),
    (2, 754310027, 'ToditoCash', 101, 'ToditoCash', 'ToditoCash', NULL),
    (2, 754310027, 'ToditoCash', 151, 'ToditoCashEnvoyViaSC', 'ToditoCashEnvoyViaSC', NULL),
    (2, 754310027, 'ToditoCash', 171, 'ToditocashviaSC', 'ToditocashviaSC', NULL),
    (2, 754310047, 'Tpaga', NULL, NULL, NULL, NULL),
    (2, 754310005, 'Transaccion en punto de venta', 275, 'PuntodeVenta', 'PuntodeVenta deposit', NULL),
    (2, 754310005, 'Transaccion en punto de venta', 268, 'PuntodeVentaDeposit', 'PuntodeVenta depositX', NULL),
    (2, 754310005, 'Transaccion en punto de venta', 269, 'PuntodeVentaWD', 'Transaccion en punto de venta', NULL),
    (2, 754310006, 'Transaccion en web', NULL, NULL, NULL, NULL),
    (2, 754310007, 'Transferencia bancaria', 26, 'BankTransfer', 'BankTransfer', NULL),
    (2, 754310008, 'Transferencia interna', NULL, NULL, NULL, NULL),
    (2, 754310055, 'Transferencia rapida', 273, 'BBVAWDEPG', 'Rapid Transferencia bancaria', NULL),
    (2, 754310009, 'Ukash', 77, 'Ukash', 'Ukash', NULL),
    (2, 754310009, 'Ukash', 203, 'UkashViaSC', 'UkashViaSC', NULL),
    (2, 754310010, 'Visa', 52, 'VISA', 'Visa', NULL),
    (2, 754310010, 'Visa', 61, 'DELTA', 'Visa Delta', NULL),
    (2, 754310010, 'Visa', 62, 'ELECTRON', 'Visa Electron', NULL),
    (2, 754310010, 'Visa', 241, 'SaltarPayPrx', 'VISA Secured Voucher', NULL),
    (2, 754310010, 'Visa', NULL, NULL, NULL, NULL),
    (2, 754310007, 'Transferencia bancaria', 267, 'BankTransferMX', 'BankTransferMX', NULL),
    (2, 754310027, 'ToditoCash', 252, 'ToditoEPG', 'ToditoEPG', NULL),
    (2, 754310004, 'Tarjeta nominativa', 256, 'CirculoK', 'CirculoK', NULL),
    (2, 754310024, 'Paynet', 257, '7ElevenEPG', '7Eleven', NULL),
    (2, 754310024, 'Paynet', 258, 'Farmacias del Ahorro', 'Farmacias del Ahorro', NULL),
    (2, 754310024, 'Paynet', 262, 'Walmart', 'Walmart', NULL),
    (2, 754310025, 'AmericanExpress', 276, 'Otras tarjetas', 'Otras tarjetas', NULL),
    (2, 754310008, 'Transferencia interna', 277, 'Internal Transfer', 'Internal Transfer', NULL),
    (2, 754310005, 'Transaccion en punto de venta', 134, 'RetailDeposit', 'Retail Deposit', NULL),
    (2, 754310003, 'Paysafecard', 245, 'PaySafeCardEPG', 'PaySafeCardEPG', NULL),
    (2, 754310012, 'Compensación transacción errónea', 10, 'Correction', 'Correction', NULL),
    (2, 754310016, 'Deposito Oxxo', 281, 'OXXOPayEPG', 'OXXOPay', NULL),
    (2, 754310053, 'AstropayEPG', 284, 'AstroPayEPG2', 'AstroPay', NULL)
  AS t(cdrid_payment_method_id, cdrid_payment_method_code, cdrid_payment_method, 
       playtechmx_payment_method_code, playtechmx_payment_method, playtechmx_payment_method_desc, 
       playtechmx_payment_sub_method)

"""

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FOR {DST_FULL_TABLE_NAME}")
    df_source = spark.sql(query)
    df_source = df_source.withColumn(
        "playtechmx_payment_sub_method",
        col("playtechmx_payment_sub_method").cast("string")
    )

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


