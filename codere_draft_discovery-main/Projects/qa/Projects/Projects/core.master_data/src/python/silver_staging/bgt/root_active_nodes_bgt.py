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

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de origen en Unity Catalog (posiblemente en entorno LHF)


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="bgt" # Esquema de destino
DST_TABLE = "root_active_nodes_bgt"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY =["system_dyn_css_id","node_root_bgt_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ###DEFINITION OF QUERY

# COMMAND ----------

query = f"""
SELECT 
sr.src_system_id as src_system_id
,sr.src_system_cd as src_system_cd
,sr.src_system_name as src_system_name
,upper(s.iav_sistemaId) as system_dyn_css_id		  
,TRY_CAST(a.iav_nodobgtid as int) as node_root_bgt_id
,a.iav_name as node_root_bgt_name
,a.iav_customercardnodeid as customer_cards_node_bgt_id
,case when a.iav_customercardnodeid is not null then 'CustomerCards_' || a.iav_name else null end as customer_cards_node_bgt_name
,case when a.iav_partnertype = 2 then 1 else 0 end is_node_online
,a.iav_nodorejuego as rebook_node_bgt_id
,a.iav_balancecontaineruser as balance_container_user_node_bgt_id
,a.iav_ccBalancecontainer  as cc_balance_container_node_bgt_id
,a.iav_nodoqa as qa_node_root_bgt_id														
,CAST(stm.LocalizedLabel AS STRING) as type_customer_card_name
,a.iav_nodopartnerbgt as node_folder_bgt_id
,a.iav_nodopagopremio as node_till_payout_bgt_id
,a.iav_cecosapantiblanqueo as ceco_sap_antimoney_laundering_cd
,a.createdon as creation_date
,a.modifiedon as modification_date					 
FROM {SRC_CATALOG}.css.iav_partner a
LEFT OUTER JOIN {SRC_CATALOG}.css.iav_sistema as s on (a.iav_sistemaId = s.iav_sistemaId and upper(s.iav_sistemaId) <> 'F24D612F-D146-E711-9431-005056B435B1')
LEFT OUTER JOIN (SELECT AttributeValue as iav_cardtype, Value as LocalizedLabel FROM {SRC_CATALOG}.css.StringMap WHERE ObjectTypeCode = 'iav_partner' and AttributeName='iav_cardtype') as stm on (a.iav_cardtype = stm.iav_cardtype)
INNER JOIN {DST_CATALOG}.config.system_root sr on (upper(a.iav_sistemaId) = sr.src_system_dyn_css_id)																							
where a.iav_nodobgtid IS NOT NULL
and TRY_CAST(a.iav_nodobgtid as int) IS NOT NULL
"""

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FOR {DST_FULL_TABLE_NAME}")
    df_source = spark.sql(query)

    log.info(f"FINISH READ DATA FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ DATA FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###AUDIT COLUMNS

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    df_source = functions_delta.add_audit_columns(spark, df_source)

    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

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
# MAGIC #### Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)

    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex       

# COMMAND ----------

log.close()

# COMMAND ----------


