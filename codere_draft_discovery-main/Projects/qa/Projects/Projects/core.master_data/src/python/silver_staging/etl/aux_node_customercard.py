# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, BooleanType, DateType, LongType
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
# MAGIC

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/etl/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Catalogos utilizados 
DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "etl" # Esquema de destino
DST_TABLE = "aux_node_customercard"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["id_system","customercard_node_id"]

# Crear schema auxiliar si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Prefijo para todas las tablas temporales
AUX = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Borrar tablas temporales de runs anteriores
for step in ["nodos_tarjetas", "fecha_vinculacion", "nodo_tarjeta"]:
    spark.sql(f"DROP TABLE IF EXISTS {AUX}_{step}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Start getting data from Card Nodes

# COMMAND ----------

try:
    log.info(f"GETTING THE LINKING DATE")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_nodos_tarjetas AS
		SELECT 
			 active.src_system_id as id_system
			,active.node_root_bgt_id as cod_node_root
			,active.bgt_parent_nodes_id as cod_node_parent
			,active.bgt_nodes_id as customercard_node_id
			,root.src_system_name as system_name
			,root.node_root_bgt_name as node_root_id
			,active.bgt_node_type_name as node_type
			,active.bgt_node_name as customercard_number
		  	,active.bgt_creation_date as creation_node_date 
		from {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as active --vNodosActivos 
		join {SILVER_STAGING_CATALOG}.bgt.root_active_nodes_bgt as root
			on(root.node_root_bgt_id = active.node_root_bgt_id
			and root.src_system_id = active.src_system_id)
		where active.bgt_node_type_name = 'CustomerCards'
		and active.is_test = false
	""")
    log.info("LINKING DATE COMPLETED")
except Exception as e:
    log.error(f"ERROR GETTING THE LINKING DATE: {e}")

# COMMAND ----------

try:
    log.info("GETTING VINCULATION DATE AND STORING IT")

    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_fecha_vinculacion AS
        SELECT 
            min(cca.CreatedOn) as link_local_date
            ,cca.cdr_clientcard as customercard_number
        FROM {DYNAMIC_CATALOG}.codereid_cdrid_mscrm.cdr_coderecardassociationbase AS cca
        join {DYNAMIC_CATALOG}.codereid_cdrid_mscrm.contactbase AS c 
            on( cca.cdr_playerid = c.ContactId )
        WHERE c.cdr_coderecardnodeid is not null
        group by cca.cdr_clientcard
    """)
    log.info(f"FINISHED GETTING VINCULATION DATE")
except Exception as ex:
    log.error(f"ERROR GETTING VINCULATION DATE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table Generation

# COMMAND ----------

try:
    log.info("STARTING FINAL STRUCTURE TABLE ")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_nodo_tarjeta AS
		SELECT
			n.id_system
			,n.cod_node_root
			,n.cod_node_parent
			,n.customercard_node_id
			,n.system_name
			,n.node_root_id
			,n.node_type
			,n.customercard_number
			,a.num_document
			,d.siebel_customer_number
			,a.registration_num_document_date
			,p1.link_local_date
			,n.creation_node_date
			,spi.terminal_node_id as hall_terminal_node_id
			,spi.system_id        as hall_system_id
			,spi.transaction_type as hall_transactiontype

		FROM {AUX}_nodos_tarjetas as n 

		LEFT JOIN {SILVER_STAGING_CATALOG}.etl.aux_bgt_customer_num_document as a
			ON  n.id_system            = a.system_id
			AND n.customercard_node_id = a.customercard_node_id

		-- Nos quedamos con el siebel_customer_number más reciente por nodo
		LEFT JOIN (
			SELECT
				system_id
				,customercard_node_id
				,siebel_customer_number
				,ROW_NUMBER() OVER (
					PARTITION BY system_id, customercard_node_id
					ORDER BY registration_siebel_customer_number_date DESC
				) AS rn
			FROM {SILVER_STAGING_CATALOG}.etl.aux_siebel_customer_number
		) AS d
			ON  n.id_system            = d.system_id
			AND n.customercard_node_id = d.customercard_node_id
			AND d.rn = 1

		LEFT JOIN {SILVER_STAGING_CATALOG}.etl.aux_bgt_hall_first_bet_deposit as spi
			ON  n.id_system            = spi.system_id
			AND n.customercard_node_id = spi.customercard_node_id

		LEFT JOIN {AUX}_fecha_vinculacion as p1 
			ON  n.customercard_number  = p1.customercard_number
	""")
    log.info("TABLE GENERATION COMPLETED")
    
except Exception as e:
    log.error(f"ERROR IN TABLE GENERATION: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    df_final = spark.table(AUX + "_nodo_tarjeta") 
    # Aplicamos función para crear las columnas de auditoría
    df_result = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH - Audit columns added successfully")
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Destination Table

# COMMAND ----------

try:
    log.info(f"START - Create table if not exists {DST_FULL_TABLE_NAME}")
    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_result)
    log.info(f"FINISH - Table {DST_FULL_TABLE_NAME} created or already exists")
except Exception as e:
    log.error(f"ERROR creating table {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    # Usar MERGE para actualizar registros existentes
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_result, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
