# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime,timedelta
import subprocess
import os
from src.utils.logs import Log
from src.utils import constants,functions_util, functions_sql, functions_delta, functions_api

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

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/raw/aadd/codere/{notebook_name}/"
log = Log(constants.ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")
log.info("## Proceso Padre ##")
print(LogFileName)
print(ROOT_PATH)

# COMMAND ----------

notebook= "test_table_name_hijo"
# Pasamos el log path y filename al notebook hijo
dbutils.notebook.run(
    f"{notebook}",
    timeout_seconds=0,
    arguments={        
        "mode": 'full',
        "log_file": LogFileName,
        "log_path": ROOT_PATH
    }
)

log.info(f"Job completed for notebook {notebook} Info Padre")


# COMMAND ----------

log.close()

# COMMAND ----------

log.merge_logs()

# COMMAND ----------


log.merge_logs()

# COMMAND ----------

 log.info(f"PROCESS DATA TEST")
 log.error(f"TEST Error ")  

# COMMAND ----------

try:
 log.info(f"PROCESS DATA TEST")
exeption ex:
    log.error(f"TEST Error ") 

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

source_catalogo = "dv_lhf_codereid_cdrid_mscrm"
source_schema = "dbo"
source_table = "accountbase"

destination_catalogo = "dv_sandbox_user_anastasia_lukina"
destination_schema = "codereid_cdrid_mscrm_raw"
destination_table = "accountbase"

config_table= "config"

# COMMAND ----------

functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog="dv_sandbox_user_anastasia_lukina", schema="config")

# COMMAND ----------

functions_delta.register_checkpoint(spark=spark,catalog="dv_sandbox_user_anastasia_lukina", schema="config", table_name_control= "load_checkpoint",
                         source_name= source_catalogo,
                         schema_name= source_schema,
                         table_name= source_table,
                         last_id= "6F53519E-8D28-EA11-9457-00155D150819",
                         last_data_date= "2025-03-30T16:38:49.000+00:00",
                         column_name_data_date= "ModifiedOn",
                         load_type= "incremental",
                         type_key ="Por Fecha modifiedon")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dv_sandbox_user_anastasia_lukina.config.load_checkpoint

# COMMAND ----------

last_modifiedon_value = (
    spark.sql(f"SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date FROM dv_sandbox_user_anastasia_lukina.config.load_checkpoint")
    .first()
    .last_data_date
)

# COMMAND ----------

last_modifiedon_value

# COMMAND ----------

SQL_CONNECT_BGT_MAD_BETTING_SERV= dbutils.secrets.get(scope="dbx-core-sc", key="sql-connectionString-bgt-madrid-BettingService")

# COMMAND ----------

query="select * from dbo.Update_Log_Notifications"
df= functions_sql.readSQLQuery(spark,SQL_CONNECT_BGT_MAD_BETTING_SERV, query )

# COMMAND ----------


display(df)


# COMMAND ----------


df2= functions_sql.readSQLTable(spark,SQL_CONNECT_BGT_MAD_BETTING_SERV, "dbo.Update_Log_Notifications" )
display(df2)

# COMMAND ----------

# Secrets
URL = dbutils.secrets.get('dbx-core-sc','genbet-url')
PSW = dbutils.secrets.get('dbx-core-sc','genbet-url-pass')
USR = dbutils.secrets.get('dbx-core-sc','genbet-url-usr')

# COMMAND ----------

# Fechas para el reporte
fecha_d1 = "2024-11-03"
fecha_d2 = "2024-11-04"

print(f"Extrayendo datos desde {fecha_d1} hasta {fecha_d2}")

# COMMAND ----------

report_name = "CustomerRpt"
params = {
  "casino_name": "",
  "cust_id": "",
  "cust_name": "",
  "is_test_cust": "",
  "format": "csv",
  "date_op": "between",
  "date_d1": fecha_d1,
  "date_d2": fecha_d2,
  "username": USR,
  "password": PSW
}

# COMMAND ----------

volume_path = "/Volumes/dv_sandbox_user_anastasia_lukina/temp/tmp_genbet_api";

# COMMAND ----------

df = functions_api.api_csv_to_df(
    spark=spark,
    api_url=f"{URL}{report_name}",
    params= params,
    volume_path= volume_path,
    filename= report_name,
    delimiter=",",
    has_header=True,
    encoding="utf-8"   
) 
df.display()
