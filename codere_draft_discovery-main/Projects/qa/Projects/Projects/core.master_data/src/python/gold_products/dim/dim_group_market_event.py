# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, LongType
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta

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
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen del dato
TRADER_GROUP_MARKET = f"{CATALOG_PREFIX}stnd_area.traders.group_market" 
DIM_GROUP_MARKET = f"{CATALOG_PREFIX}gold_products.sportbook.dim_group_market"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_group_market_event"  # Nombre de tabla destino 
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["codgametypes", "sport_code"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying Data

# COMMAND ----------

try:
    log.info(f"QUERYING DATA")
    df_grupo_mercado = spark.sql(f"""
            select 
                CodGameTypes as codgametypes,
                Codigo_Deporte as sport_code,
                Grupo_Mercado as group_market,
                Codigo_Mercado_GB as market_code_gb,
                Numero_Selecciones as number_selections,
                Prioridad as priority,
                Categoria_Principal as main_category,
                Prioridad_Categoria as category_priority,
                Categoria as category,
                Tipo_Mercado as market_type,
                Mercados_Solidos as solid_markets,
                Mercados_Rapidos as fast_markets,
                Mercado_Alto_Margen as high_margin_market,
                Mercados_PlayerProps as playerprops_markets,
                Cashout as cashout,
                BetBuilder as betbuilder,
                Informacion as information
            from {TRADER_GROUP_MARKET} AS gm
            order by codgametypes, sport_code
        """) 
    log.info(f"FINISH DATA FOR {DST_FULL_TABLE_NAME}")
    df_grupo_mercado.createOrReplaceTempView("group_market_event")

except Exception as ex:
    log.error(f"ERROR QUERYING DATA  --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Lookup from Group Market

# COMMAND ----------

try:
    log.info(f"ADDED DATA FROM GROUP MARKET")
        
    df_final = spark.sql(f"""
      SELECT  
        COALESCE(gm.id_group_market, 0) AS id_group_market_event,
        gme.*,
        gm.short_name
      FROM group_market_event AS gme
      INNER JOIN {DIM_GROUP_MARKET} as gm
      ON ( gme.group_market = gm.group_market )
    """) 
    
    log.info(f"FINISH ADDED DATA")
except Exception as ex:
    log.error(f"ERROR CREATING DATAFRAME FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Audit Column

# COMMAND ----------

try:
    log.info("ADDING AUDIT COLUMNS TO MAIN")
    df_audit = functions_delta.add_audit_columns(spark, df_final)
    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR MERGING DATAFRAMES AND ADDING AUDIT COLUMNS --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_audit)
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ##Write table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_audit, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR IN WRITE DATA IN TABLE --> {ex}")
    raise ex

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
