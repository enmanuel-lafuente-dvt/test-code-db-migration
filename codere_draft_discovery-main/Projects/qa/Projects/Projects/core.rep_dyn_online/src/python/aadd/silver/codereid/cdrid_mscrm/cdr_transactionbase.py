# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}lhf_codereid_cdrid_mscrm"  # Catálogo de origen en Unity Catalog (posiblemente en entorno LHF)
SRC_SCHEMA="dbo" # Esquema de origen
SRC_TABLE= "cdr_transactionbase"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de destino
DST_SCHEMA="codereid_cdrid_mscrm" # Esquema de destino
DST_TABLE = "cdr_transactionbase"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["cdr_transactionId"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY = "cdr_transactionId"

# Columna usada para la carga incremental
INCREMENTAL_FIELD = "ModifiedOn"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/cdrid_mscrm/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("DATE_INI",'',"DATE_INI")
dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.removeAll()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Check Number of raws in Checkpoint

# COMMAND ----------

#We check if the table contains a saved checkpoint value 
try:
    log.info(f"GET CHECKPOINT {DST_FULL_TABLE_NAME}")
    checkpoint_raws_number_df = (
        spark.sql(f"SELECT count(*) as checkpoint_raws_number  FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} WHERE table_name = '{DST_TABLE}' AND schema_name = '{DST_SCHEMA}'")
        .first()
    )
    checkpoint_raws_number = checkpoint_raws_number_df["checkpoint_raws_number"]
    log.info(f"GET CHECKPOINT NUMBER OF RAWS: {checkpoint_raws_number}")
except Exception as ex:
    log.error(f"ERROR CHECKING NUMBER OF RAWS IN CHECKPOINT -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------


try:    
    MODE = dbutils.widgets.get("MODE")
    log.info(f"MODE: {MODE}") 

    # Inicializar fechas
    date_ini = None
    date_fin = None 

    if MODE == "Full" or checkpoint_raws_number == 0:
        try:
            date_ini_str = dbutils.widgets.get("date_ini")
            date_fin_str = dbutils.widgets.get("date_fin")
            date_ini = datetime.strptime(date_ini_str, "%Y-%m-%d %H:%M:%S")
            date_fin = datetime.strptime(date_fin_str, "%Y-%m-%d %H:%M:%S")
            log.info(f"FULL LOAD {DST_TABLE} FROM {date_ini} TO {date_fin}")
        except Exception:
            log.info(f"FULL LOAD {DST_TABLE} WITHOUT SPECIFIC DATES")

    elif MODE != "Full":
        date_ini_str = dbutils.widgets.get("DATE_INI")
        date_fin_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if date_ini_str and len(date_ini_str) == 10:
            date_ini_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if date_fin_str and len(date_fin_str) == 10:
            date_fin_str += " 23:59:59"


        if date_ini_str != 'null' and date_ini_str != '' and date_fin_str != 'null' and date_fin_str != '': 
            date_ini = datetime.strptime(date_ini_str, "%Y-%m-%d %H:%M:%S")
            date_fin = datetime.strptime(date_fin_str, "%Y-%m-%d %H:%M:%S")   
            if date_ini > date_fin:
                raise ValueError("La fecha inicial no puede ser mayor que la fecha final.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {date_ini} TO {date_fin}")
        elif (date_ini_str == 'null' or date_ini_str == '') and (date_fin_str == 'null' or date_fin_str == ''):
            log.info(f"PROCESS DATA {DST_TABLE} WITHOUT SPECIFIC DATES") 
        else:
            raise ValueError("ERROR IN DATE VALUES")
except Exception as ex:     
    log.error(f"GET WIDGETS {DST_TABLE} --> {ex}")  
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##**Execute Main Notebook**

# COMMAND ----------


notebook_standard_process = "main_standard_process"
notebook_by_blocks = "main_by_block_process"

try:
    if  MODE == "Full" or checkpoint_raws_number == 0:
        main_notebook = notebook_by_blocks

        log.info(f"Starting notebook: {main_notebook}")
        # Run the each notebook with the parameter
        dbutils.notebook.run(f"../../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY, "INCREMENTAL_FIELD": INCREMENTAL_FIELD, "DATE_INI": date_ini, "DATE_FIN": date_fin, "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH})
        log.info(f"Job completed for notebook {main_notebook}")    
    else:
        main_notebook = notebook_standard_process
        log.info(f"Starting notebook {main_notebook}")

        # Run the each notebook with the parameter
        dbutils.notebook.run(f"../../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY, "INCREMENTAL_FIELD": INCREMENTAL_FIELD, "DATE_INI": date_ini, "DATE_FIN": date_fin, "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH})  
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook}  -->{ex} ")
    log.merge_logs()
    raise ex 


# COMMAND ----------

log.close()
log.merge_logs()
