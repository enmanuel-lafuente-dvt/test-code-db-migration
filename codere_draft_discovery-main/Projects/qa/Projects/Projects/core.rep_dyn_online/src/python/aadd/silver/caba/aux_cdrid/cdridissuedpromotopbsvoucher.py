# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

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
SRC_CATALOG= f"{CATALOG_PREFIX}lhf_caba_aux_cdrid"  # Catálogo de origen en Unity Catalog (posiblemente en entorno LHF)
SRC_SCHEMA="dbo" # Esquema de origen
SRC_TABLE= "cdridissuedpromotopbsvoucher"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de destino
DST_SCHEMA="caba_aux_cdrid" # Esquema de destino
DST_TABLE = "cdridissuedpromotopbsvoucher"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY =["IssuedPromoId", "VoucherCode"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY = "IssuedPromoId"

# Columna usada para la carga incremental
INCREMENTAL_FIELD = "CreationDate"


# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/caba/{notebook_name}/"
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("DATE_INI",'',"DATE_INI")
dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.removeAll()

# COMMAND ----------

### Get Widgets MODE
try:    
    MODE = dbutils.widgets.get("MODE")
    log.info(f"PROCESS DATA MODE: {MODE}") 
except Exception as ex:     
    log.error(f"GET WIDGETS MODE --> {ex}")  
    raise ex

# COMMAND ----------

### Get Widgets DATE_INI and DATE_FIN
try:    
        DATE_INI_STR = dbutils.widgets.get("DATE_INI")
        DATE_FIN_STR= dbutils.widgets.get("DATE_FIN")
        # Inicializar fechas
        DATE_INI = None
        DATE_FIN = None 
        if DATE_INI_STR and DATE_FIN_STR:    
            DATE_INI = datetime.strptime(DATE_INI_STR, "%Y-%m-%d").date()
            DATE_FIN = datetime.strptime(DATE_FIN_STR, "%Y-%m-%d").date()
            if DATE_INI > DATE_FIN:
                raise ValueError("La fecha inicial no puede ser mayor que la fecha final.")
            log.info(f"PROCESS DATA {SRC_TABLE} FROM {DATE_INI} TO {DATE_FIN}")
        log.info(f"PROCESS DATA {SRC_TABLE} WITHOUT SPECIFIC DATES") 
except Exception as ex:     
    log.error(f"GET WIDGETS DATE_INI AND DATE_FIN --> {ex}")  
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC **Execute Main Notebook**

# COMMAND ----------

main_notebook = "main_standard_process"   
try:
    log.info(f"Starting notebook {main_notebook}")
    # Run the each notebook with the parameter
    dbutils.notebook.run(f"../../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY, "INCREMENTAL_FIELD": INCREMENTAL_FIELD, "DATE_INI": DATE_INI, "DATE_FIN": DATE_FIN, "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH})
    log.info(f"Job completed for notebook {main_notebook}")    
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook}  -->{ex} ")
    log.merge_logs()
    raise ex 

# COMMAND ----------

log.close()
log.merge_logs()
