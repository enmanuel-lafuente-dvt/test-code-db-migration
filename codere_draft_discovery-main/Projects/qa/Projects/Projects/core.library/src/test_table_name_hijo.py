# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_sql, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

import os
from datetime import date, datetime, timedelta
import pytz
### ENV
ENV = os.environ['ENV']
TODAY_LOG = datetime.now()
today = date.today()
TIME_PATH_LOG= "process_date={}-{:02d}-{:02d}".format(today.year,today.month,today.day)
ROOT_PATH_LOGS='/Volumes/dv_sandbox_user_anastasia_lukina/default/test_log'

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

# Recogemos los argumentos del padre
log_file = dbutils.widgets.get("log_file")
log_path = dbutils.widgets.get("log_path")

# Si no están definidos (ejecutado de forma independiente), se crea su propio log
if log_file and log_path:
    log = Log(ENV, dbutils, log_path, TIME_PATH_LOG, log_file, stdout=True, save=True)
    print("## STARTING NOTEBOOK HIJO ##")
    log.info("## STARTING NOTEBOOK HIJO ##")
else:
    notebook_name = functions_util.get_notebook_name(dbutils)
    log_file = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
    log_path = f"{ROOT_PATH_LOGS}/raw/aadd/codere/{notebook_name}"
    log = Log(ENV, dbutils, log_path, TIME_PATH_LOG, log_file, stdout=True, save=True)

log.info("## STARTING NOTEBOOK HIJO ##")
# Tu lógica...
log.info("## ENDING NOTEBOOK HIJO ##")

# COMMAND ----------

log.close()
