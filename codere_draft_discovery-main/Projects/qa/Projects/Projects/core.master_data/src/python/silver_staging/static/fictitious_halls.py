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
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "dynamics_css" # Esquema de destino
DST_TABLE = "fictitious_halls"  # Nombre de tabla destino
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
        StructField("partnership_sap_code", StringType(), True), #CodSociedadSAP
        StructField("id_thirdparty_integration_online", StringType(), True), #IdIntegracionTercerosOnline
        StructField("sap_code", StringType(), True), #CodigoSap
        StructField("sap_cost_center", StringType(), True), #CentroCosteSap
        StructField("hall_name", StringType(), True), #SalaNombre
        StructField("cod_node_type", IntegerType(), True), #CodTipo
        StructField("type", StringType(), True), #Tipo
        StructField("node_cd", IntegerType(), True), #CodNodo
        StructField("id_system", IntegerType(), True) #IdSistema
    ])

    data = [
        ('AAND', '1-3GX649', 'AANDOL', 'AANDOL554', 'APUESTAS ONLINE ANDALUCIA', 1, 'Online', None, 3),
        ('AAST', '1-2O8Q2S', 'AASTOL', 'AASTOL554', 'APUESTAS ONLINE ASTURIAS', 1, 'Online', None, 3),
        ('ABAL', '1-3H2OJC', 'ABALOL', 'ABALOL554', 'APUESTAS ONLINE BALEARES', 1, 'Online', None, 3),
        ('ACAN', '1-2O8PVE', 'ACANOL', 'ACANOL554', 'APUESTAS ONLINE CANTABRIA', 1, 'Online', None, 3),
        ('ACMA', '1-2O89C8', 'ACMAOL', 'ACMAOL554', 'APUESTAS ONLINE CASTILLA LA MANCHA', 1, 'Online', None, 3),
        ('ACLE', '1-2O89GP', 'ACLEOL', 'ACLEOL554', 'APUESTAS ONLINE CASTILLA LEON', 1, 'Online', None, 3),
        ('ACAT', '1-2O89MR', 'ACATOL', 'ACATOL554', 'APUESTAS ONLINE CATALUÑA', 1, 'Online', None, 3),
        ('ACEU', '1-2O89QW', 'ACEUOL', 'ACEUOL554', 'APUESTAS ONLINE CEUTA', 1, 'Online', None, 3),
        ('APEX', '1-279RCT', 'APEXOL', 'APEXOL554', 'APUESTAS ONLINE EXTREMADURA', 1, 'Online', None, 3),
        ('AGAL', '1-2O8HF0', 'AGALOL0', 'AGALOL554', 'APUESTAS ONLINE GALICIA', 1, 'Online', None, 1),
        ('APRI', '1-2O8PQC', 'APRIOL', 'APRIOL554', 'APUESTAS ONLINE LA RIOJA', 1, 'Online', None, 1),
        ('CASA', '1-1QJ2NZ', 'CASAOL', 'CASAOL554', 'APUESTAS ONLINE MADRID', 1, 'Online', None, 3),
        ('AMEL', '1-2NWC2F', 'AMELOL', 'AMELOL554', 'APUESTAS ONLINE MELILLA', 1, 'Online', None, 3),
        ('AMUR', '1-2O89WD', 'AMUROL', 'AMUROL554', 'APUESTAS ONLINE MURCIA', 1, 'Online', None, 1),
        ('CDON', '1-279RL5', 'CDONOL', 'CDONOL554', 'APUESTAS ONLINE NACIONAL', 1, 'Online', None, 3),
        ('CANA', '1-2O8U5C', 'CANAOL', 'CANAOL554', 'APUESTAS ONLINE NAVARRA', 1, 'Online', None, 2),
        ('GAVA', '1-279RH7', 'GAVAOL0', 'GAVAOL554', 'APUESTAS ONLINE PAIS VASCO', 1, 'Online', None, 2),
        ('CAVA', '1-2O8PKI', 'CAVAOL0', 'CAVAOL554', 'APUESTAS ONLINE VALENCIA', 1, 'Online', None, 1),
        ('CAAR', '1-2O8U1S', 'CAAROL', 'CAAROL554', 'APUESTAS ONLINE ZARAGOZA', 1, 'Online', None, 2),
        ('AAND', 'CAES_AAND', 'CAES_AAND', None, 'LOCAL FICTICIO CAES ANDALUCIA', 2, 'CAES', None, 3),
        ('AAST', 'CAES_AAST', 'CAES_AAST', None, 'LOCAL FICTICIO CAES ASTURIAS', 2, 'CAES', None, 3),
        ('ABAL', 'CAES_ABAL', 'CAES_ABAL', None, 'LOCAL FICTICIO CAES BALEARES', 2, 'CAES', None, 3),
        ('ACAN', 'CAES_ACAN', 'CAES_ACAN', None, 'LOCAL FICTICIO CAES CANTABRIA', 2, 'CAES', None, 3),
        ('ACMA', 'CAES_ACMA', 'CAES_ACMA', None, 'LOCAL FICTICIO CAES CASTILLA LA MANCHA', 2, 'CAES', None, 3),
        ('ACLE', 'CAES_ACLE', 'CAES_ACLE', None, 'LOCAL FICTICIO CAES CASTILLA LEON', 2, 'CAES', None, 3),
        ('ACAT', 'CAES_ACAT', 'CAES_ACAT', None, 'LOCAL FICTICIO CAES CATALUÑA', 2, 'CAES', None, 3),
        ('ACEU', 'CAES_ACEU', 'CAES_ACEU', None, 'LOCAL FICTICIO CAES CEUTA', 2, 'CAES', None, 3),
        ('APEX', 'CAES_APEX', 'CAES_APEX', None, 'LOCAL FICTICIO CAES EXTREMADURA', 2, 'CAES', None, 3),
        ('AGAL', 'CAES_AGAL', 'CAES_AGAL', None, 'LOCAL FICTICIO CAES GALICIA', 2, 'CAES', None, 1),
        ('APRI', 'CAES_APRI', 'CAES_APRI', None, 'LOCAL FICTICIO CAES LA RIOJA', 2, 'CAES', None, 1),
        ('CASA', 'CAES_CASA', 'CAES_CASA', None, 'LOCAL FICTICIO CAES MADRID', 2, 'CAES', None, 3),
        ('AMEL', 'CAES_AMEL', 'CAES_AMEL', None, 'LOCAL FICTICIO CAES MELILLA', 2, 'CAES', None, 3),
        ('AMUR', 'CAES_AMUR', 'CAES_AMUR', None, 'LOCAL FICTICIO CAES MURCIA', 2, 'CAES', None, 1),
        ('CDON', 'CAES_CDON', 'CAES_CDON', None, 'LOCAL FICTICIO CAES NACIONAL', 2, 'CAES', None, 3),
        ('CANA', 'CAES_CANA', 'CAES_CANA', None, 'LOCAL FICTICIO CAES NAVARRA', 2, 'CAES', None, 2),
        ('GAVA', 'CAES_GAVA', 'CAES_GAVA', None, 'LOCAL FICTICIO CAES PAIS VASCO', 2, 'CAES', None, 2),
        ('CAVA', 'CAES_CAVA', 'CAES_CAVA', None, 'LOCAL FICTICIO CAES VALENCIA', 2, 'CAES', None, 1),
        ('CAAR', 'CAES_CAAR', 'CAES_CAAR', None, 'LOCAL FICTICIO CAES ZARAGOZA', 2, 'CAES', None, 2),
        ('AAND', '1-3H2OLK', 'AAND0C', 'AAND0C529', 'ANDALUCIA PAGO PREMIOS SSCC', 3, 'PAGO_PREMIOS', 504435, 3),
        ('AAST', '1-3H2ONS', 'AASTAE', 'AASTAE529', 'ASTURIAS PAGO PREMIOS CHEQUE  SSC', 3, 'PAGO_PREMIOS', 504437, 3),
        ('ABAL', '1-3H2OK6', 'ABALAE', 'ABALAE529', 'BALEARES PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504438, 3),
        ('ACAN', '1-3H2OVK', 'ACANA6', 'ACANA6529', 'CANTABRIA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504441, 3),
        ('ACAT', '1-3H2ZR8', 'ACATA1', 'ACATA1529', 'CATALUÑA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504445, 3),
        ('ACEU', '1-3H2ZQ4', 'ACEUAA', 'ACEUAA529', 'CEUTA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504447, 3),
        ('ACLE', '1-3H2ZTQ', 'ACLEAE', 'ACLEAE529', 'CASTILLA LEON PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504443, 3),
        ('ACMA', '1-3H2ZX2', 'ACMAA6', 'ACMAA6529', 'C LA MANCHA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504442, 3),
        ('AGAL', '1-1AKF0H', 'AGALA1', 'AGALA1529', 'GALICIA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 175174, 1),
        ('AMEL', '1-3H2OUQ', 'AMELAA', 'AMELAA529', 'MELILLA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504452, 3),
        ('APEX', '1-3H2ZSW', 'APEXA5', 'APEXA5529', 'EXTREMADURA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504449, 3),
        ('APRI', '1-3H2ZS2', 'APRIA3', 'APRIA3529', 'LA RIOJA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 175175, 1),
        ('CASA', '1-3IBMOO', 'CASAD9', 'CASAD9529', 'MADRID PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 504450, 3),
        ('AMUR', '1-3IC9O6', 'AMURA1', 'AMURA1529', 'MURCIA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 175176, 1),
        ('CAAR', '1-3ICA0E', 'CAARA2', 'CAARA2529', 'ARAGÓN PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 56684, 2),
        ('CANA', '1-3IDXSM', 'CANAA3', 'CANAA3529', 'NAVARRA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 56685, 2),
        ('CAVA', '1-3IC9XW', 'CAVAAA1', 'CAVAAA159', 'VALENCIA PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 175177, 1),
        ('GAVA', '1-3IDXX2', 'GAVAA6', 'GAVAA6529', 'PAIS VASCO PAGO PREMIOS CHEQUE SSCC', 3, 'PAGO_PREMIOS', 56686, 2),
        ('CASA', '1-1QJ2NZ', 'CASAOL', 'CASAOL554', 'Sala OnlineUser Madrid PagoTickets - REJUEGO', 4, 'PagoTickets', 11248, 3),
        ('CCOL', None,	'CCOLOL', 'CCOLOL554', 'APUESTAS ONLINE COLOMBIA', 1, 'Online', None, 3)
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
