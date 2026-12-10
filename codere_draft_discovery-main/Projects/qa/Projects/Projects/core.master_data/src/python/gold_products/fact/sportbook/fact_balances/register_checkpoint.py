# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Registro de Valores en la Tabla Checkpoint
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook registra el valor maximo process_date de la tabla fuente riferido al último valor presente en la tabla de destino, con el fin de utilizarlo como punto de referencia para implementar cargas incrementales. 
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration
# MAGIC

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/fact/sportbook/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.text("transaction_date_hour",'',"transaction_date_hour")
#dbutils.widgets.text("DST_TABLE_NAME",'fact_customercard_balances_',"DST_TABLE_NAME")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "PAN", "MEX", "COL"])
#dbutils.widgets.removeAll()

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    MODE = dbutils.widgets.get("MODE")
    COUNTRY = dbutils.widgets.get("COUNTRY")
    country = COUNTRY.lower()
    DST_TABLE_NAME = dbutils.widgets.get("DST_TABLE_NAME")

    # Origen de los datos (fuente)

    SRC_CATALOG_VICTORIA= f"{CATALOG_PREFIX}silver_bgt_victoria"  # Catálogo de origen 
    SRC_SCHEMA_VICTORIA= f"victoria_paymentservice" # Esquema de origen
    SRC_TABLE_VICTORIA= "transactions"
    SRC_FULL_TABLE_NAME_VICTORIA= f"{SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.{SRC_TABLE_VICTORIA}"

    SRC_CATALOG_VALENCIA= f"{CATALOG_PREFIX}silver_bgt_valencia"  # Catálogo de origen 
    SRC_SCHEMA_VALENCIA= f"valencia_paymentservice" # Esquema de origen
    SRC_TABLE_VALENCIA= "transactions"
    SRC_FULL_TABLE_NAME_VALENCIA= f"{SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.{SRC_TABLE_VALENCIA}"

    SRC_CATALOG_MADRID= f"{CATALOG_PREFIX}silver_bgt_madrid"  # Catálogo de origen 
    SRC_SCHEMA_MADRID= f"madrid_paymentservice" # Esquema de origen
    SRC_TABLE_MADRID= "transactions"
    SRC_FULL_TABLE_NAME_MADRID= f"{SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.{SRC_TABLE_MADRID}"

    if COUNTRY == "ESP":
        SRC_FULL_TABLE_NAME_CHECKPOINT = f"{SRC_FULL_TABLE_NAME_VICTORIA}-{SRC_FULL_TABLE_NAME_VALENCIA}-{SRC_FULL_TABLE_NAME_MADRID}"
    else:
        SRC_FULL_TABLE_NAME_CHECKPOINT = f"{SRC_FULL_TABLE_NAME_MADRID}"
    


    # Destino de los datos 

    DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
    DST_SCHEMA= "sportbook" # Esquema de destino
    DST_TABLE = f"{DST_TABLE_NAME}{country}"  # Nombre de tabla destino
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    #Config Checkpoint
    SCHEMA_CHECKPOINT= "config"
    TABLE_NAME_CHECKPOINT = "load_checkpoint"

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update last Checkpoint 

# COMMAND ----------

try:
 
    log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
    
    # Obtener también el máximo para el checkpoint
    max_date_df = spark.sql(f"""
                            
            SELECT MAX(transactions_local_creation_date) as max_date FROM {DST_FULL_TABLE_NAME} 

    """).first().max_date

    # Registrar checkpoint con el máximo checkpoint_date encontrado
    functions_delta.register_checkpoint(
        spark=spark,
        catalog=DST_CATALOG,
        schema=SCHEMA_CHECKPOINT,
        table_name_control=TABLE_NAME_CHECKPOINT,
        source_name=SRC_FULL_TABLE_NAME_CHECKPOINT,
        schema_name=DST_SCHEMA,
        table_name=DST_TABLE,
        last_id='',
        last_data_date=str(max_date_df), 
        column_name_data_date="transactions_local_creation_date", 
        load_type=MODE,
        type_key=f"Por columnas transactions_local_creation_date"
    )
    
    log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_date_df}") 
        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

log.close()
