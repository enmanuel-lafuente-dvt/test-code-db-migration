# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from utils.logs import Log
from utils import functions_util

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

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
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}common"  # Catálogo de destino
DST_SCHEMA="bgt" # Esquema de destino

# COMMAND ----------

# MAGIC %md
# MAGIC ###Function1: f_getnumberofbetlegcombinations

# COMMAND ----------

try:  
  query_f_getnumberofbetlegcombinations = f"""
      CREATE OR REPLACE FUNCTION {DST_CATALOG}.{DST_SCHEMA}.f_getnumberofbetlegcombinations(BetLegType int, NumberOfParticipants int)
      RETURNS BIGINT
      RETURN
      (
        CASE
          -- Validaciones
          WHEN BetLegType = 13004 AND NumberOfParticipants < 2 THEN -1
          WHEN BetLegType = 13008 AND NumberOfParticipants < 3 THEN -1
          WHEN BetLegType = 13032 AND NumberOfParticipants < 4 THEN -1
          WHEN BetLegType IN (12998,13000,13001,13002,13064,13128) AND NumberOfParticipants = 1 THEN 1
          WHEN BetLegType NOT IN (13004,13008,13032) THEN -1
          ELSE (
            -- Aquí hacemos un SELECT separado que devuelve el cálculo
            SELECT CAST(ROUND(EXP(SUM(LOG(val))),0) AS BIGINT)
            FROM (
              SELECT explode(
                      CASE BetLegType
                        WHEN 13004 THEN sequence(NumberOfParticipants-1, NumberOfParticipants)
                        WHEN 13008 THEN sequence(NumberOfParticipants-2, NumberOfParticipants)
                        WHEN 13032 THEN sequence(NumberOfParticipants-3, NumberOfParticipants)
                      END
                    ) AS val
            ) AS seq
          )
        END
      );
  """
  spark.sql(query_f_getnumberofbetlegcombinations)
except Exception as e:
  log.error(f"ERROR CREATING FUNCTION f_getnumberofbetlegcombinations: {e}") 

# COMMAND ----------

# MAGIC %md
# MAGIC ###Closing Log

# COMMAND ----------

log.close()
