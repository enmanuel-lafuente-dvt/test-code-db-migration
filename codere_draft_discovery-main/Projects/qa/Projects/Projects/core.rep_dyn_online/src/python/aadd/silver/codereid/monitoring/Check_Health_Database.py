# Databricks notebook source
# DBTITLE 1,imports
from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util
import smtplib
from email.mime.text import MIMEText
import json

# COMMAND ----------

# DBTITLE 1,constants
# MAGIC %run  ../../../constants

# COMMAND ----------

# DBTITLE 1,parameters
# datos tabla Monitoring de CODEREID
MONITORING_SOURCE = f"{CATALOG_PREFIX}"+dbutils.widgets.get("MONITORING_SOURCE")
MONITORING_SCHEMA = dbutils.widgets.get("MONITORING_SCHEMA")
MONITORING_TABLE = dbutils.widgets.get("MONITORING_TABLE")
MONITORING_DATABASE = dbutils.widgets.get("MONITORING_DATABASE")

# COMMAND ----------

# DBTITLE 1,email parameters
SUBJECT = "[URGENTE] - Carga Interrumpida"
ERROR_DETAILS = "El tiempo de latencia supera el umbral establecido"

# COMMAND ----------

# DBTITLE 1,log
notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/monitoring/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# DBTITLE 1,check
estimated_data_loss = None  
try:
    check_time = datetime.now()

    bad_sync_df = spark.sql(
        f"select EstimatedDataLoss,AvailabilityDatabaseName,SynchronizationState,SynchronizationHealth from {MONITORING_SOURCE}.{MONITORING_SCHEMA}.{MONITORING_TABLE}"
    ).filter(
        (col("AvailabilityDatabaseName") == MONITORING_DATABASE) &
        (col("SynchronizationHealth") == "HEALTHY") &
        (col("SynchronizationState") == "SYNCHRONIZING") & 
        (col("EstimatedDataLoss") < 900 )
    )
    
    display(bad_sync_df)

    context = {} 

    if bad_sync_df.take(1):
        log.info(f"CORRECT SYNCHRONIZATION HEALTH IN {MONITORING_SOURCE}.{MONITORING_SCHEMA}.{MONITORING_TABLE} FOR DATABASE: {MONITORING_DATABASE} AT THE TIME: {check_time}")    
    else:
        estimated_data_loss_row = spark.sql(f"select EstimatedDataLoss from {MONITORING_SOURCE}.{MONITORING_SCHEMA}.{MONITORING_TABLE} where AvailabilityDatabaseName = '{MONITORING_DATABASE}'"
        ).first()
        
        estimated_data_loss = estimated_data_loss_row.EstimatedDataLoss if estimated_data_loss_row else None
        
        context = {
            "Umbrales": {"max_delay": 900, "actual_delay": estimated_data_loss},
            "Sistemas_Afectados": "Dynamics",
        }

        raise RuntimeError(f"BAD SYNCHRONIZATION HEALTH IN DATABASE {MONITORING_DATABASE} AT THE TIME: {check_time}")
    
except Exception as ex:
    log.error(f"ERROR --> {ex}")

    functions_util.send_database_alert(
    subject= SUBJECT,
    database= MONITORING_DATABASE,
    table=f"{MONITORING_SOURCE}.{MONITORING_SCHEMA}.{MONITORING_TABLE}",
    timestamp= check_time,
    error_details= ERROR_DETAILS,
    tenant_id=TENANT_ID,
    client_id=CLIENT_ID,
    client_secret=CLIENT_SECRET,
    sender_email=SENDER_EMAIL,
    recipients=RECIPIENTS,
    dataframe=bad_sync_df,  
    context_json= context,
    data_loss= estimated_data_loss
)
    
    raise ex
    

# COMMAND ----------

# DBTITLE 1,close
log.close()
