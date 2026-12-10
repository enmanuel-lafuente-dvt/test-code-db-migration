# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# Catalogos utilizados 
#PRE_DYNAMIC_CATALOG= f"{CATALOG_PREFIX}silver_staging"
SILVER_STAGING_CATALOG= f"{CATALOG_PREFIX}silver_staging"
#ENRICH_CATALOG= f"{CATALOG_PREFIX}enrch_codata.aadd"

SILVER_MADRID_CATALOG= f"{CATALOG_PREFIX}silver_bgt_madrid"
SILVER_VALENCIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_valencia"
SILVER_VICTORIA_CATALOG= f"{CATALOG_PREFIX}silver_bgt_victoria"


# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_bgt_hall_first_bet_deposit" 
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["transaction_id","customercard_node_id","system_id"]

# Crear schema auxiliar si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Prefijo para todas las tablas temporales
AUX = f"{DST_CATALOG}.etl.aux_{DST_TABLE}"

# Borrar tablas temporales de runs anteriores
for step in ["madrid_ap", "madrid_ic", "madrid_rc", "madrid_ai", "valencia_ap", "valencia_ic", "valencia_ai", "victoria_ap", "victoria_ic", "victoria_ai", "result"]:
    spark.sql(f"DROP TABLE IF EXISTS {AUX}_{step}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/etl/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"Processing table: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Madrid

# COMMAND ----------

# MAGIC %md
# MAGIC ###Madrid Apuesta Realizada

# COMMAND ----------

try:
    log.info("START SEARCH FOR FIRST BET PLACED IN MADRID")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_madrid_ap AS
		SELECT 
			a.a_NodesNr as CodNodo
			,3 as SistemaId
			,min(t.t_TransactionsId) as  t_TransactionsId_ApuestaRealizada
		FROM {SILVER_MADRID_CATALOG}.madrid_paymentservice.transactions as t 				
		join {SILVER_MADRID_CATALOG}.madrid_paymentservice.journalentries as j 			 
			on ( j.j_TransactionsNr = t.t_TransactionsId) 
		join {SILVER_MADRID_CATALOG}.madrid_paymentservice.accounts as a
			on ( a.a_AccountsId = j.j_DebitAccountNr )
		join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c 
			on ( a.a_NodesNr = c.bgt_nodes_id 
				and c.bgt_node_type_name = 'CustomerCards'
				and c.src_system_id = 3
				and c.is_test = false)
		where a.a_AccountNamesNr = 1
		and t.t_TransactionTypesNr in (100 , 101) --100: Place Bet from Balance / 101: Place Bet pay cash
		and j.j_StatusNr = 100001 
		group by a.a_NodesNr
  	""")
    log.info("FINISH SEARCH FOR FIRST BET PLACED IN MADRID")
except Exception as ex:
    log.error(f"ERROR GENERATING MadridApuestaRealizada TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Madrid Ingreso Caja

# COMMAND ----------

try:
    log.info("START SEARCH FOR CASH DEPOSIT IN MADRID")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_madrid_ic AS
		SELECT
			a.a_NodesNr as CodNodo
			,3 as SistemaId
			,min(t.t_TransactionsId) as t_TransactionsId_IngresoCaja
		FROM {SILVER_MADRID_CATALOG}.madrid_paymentservice.transactions as t
		join {SILVER_MADRID_CATALOG}.madrid_paymentservice.journalentries as j
			on (j.j_TransactionsNr = t.t_TransactionsId) 
		join {SILVER_MADRID_CATALOG}.madrid_paymentservice.accounts as a	
			on( a.a_AccountsId = j.j_CreditAccountNr )
		join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c	 
			on(	a.a_NodesNr = c.bgt_nodes_id
				and c.bgt_node_type_name = 'CustomerCards' 
				and c.src_system_id = 3
				and c.is_test = false)
		where a.a_AccountNamesNr = 1
		and t.t_TransactionTypesNr in (61, 14) --Cash2Balance/Ingreso, Cash Notes Payin/Entrada en efectivo
		and j.j_StatusNr = 100001 
		group by a.a_NodesNr
  	""")
    log.info("FINISH SEARCH FOR CASH DEPOSIT IN MADRID")
except Exception as ex:
    log.error(f"ERROR GENERATING MadridIngresoCaja TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Madrid Retirada Caja

# COMMAND ----------


try:
    log.info("START SEARCH FOR CASH WITHDRAWAL IN MADRID")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_madrid_rc AS
		SELECT
			a.a_NodesNr as CodNodo
			,3 as SistemaId
			,min(t.t_TransactionsId) as t_TransactionsId_RetiradaCaja
		FROM {SILVER_MADRID_CATALOG}.madrid_paymentservice.transactions as t
		join {SILVER_MADRID_CATALOG}.madrid_paymentservice.journalentries as j
			on (j.j_TransactionsNr = t.t_TransactionsId) 
		join {SILVER_MADRID_CATALOG}.madrid_paymentservice.accounts as a	
			on( a.a_AccountsId = j.j_DebitAccountNr )
		join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c	 
			on(	a.a_NodesNr = c.bgt_nodes_id
				and c.bgt_node_type_name = 'CustomerCards' 
				and c.src_system_id = 3
				and c.is_test = false)
		where a.a_AccountNamesNr = 1
		and t.t_TransactionTypesNr in (62) --Balance2Cash/Retirada
		and j.j_StatusNr = 100001 
		group by a.a_NodesNr
  	""")
    log.info("FINISH SEARCH FOR CASH WITHDRAWAL IN MADRID")
except Exception as ex:
    log.error(f"ERROR GENERATING MadridRetiradaCaja TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Madrid Apuestas Ingreso

# COMMAND ----------

try:
    log.info("START GENERATING MADRID APUESTAS INGRESO TEMP TABLE")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_madrid_ai AS
		select 
					transaction_id
					,creation_date
					,customercard_node_id
					,system_id
					,terminal_node_id
					,terminal_name
					,transaction_type
					,ticket_id
					,ROW_NUMBER() OVER (PARTITION BY customercard_node_id,system_id ORDER BY customercard_node_id,creation_date) as row_num
		from
			(
				select t_TransactionsId as transaction_id
							, t_CreationDate as creation_date
							, p1.CodNodo as customercard_node_id
							, p1.SistemaId as system_id
							, t_NodesNr1 as terminal_node_id
							, n1.n_Name as terminal_name
							, t.t_TransactionTypesNr as transaction_type
							, t.t_BetTicketsNr as ticket_id

				FROM {SILVER_MADRID_CATALOG}.madrid_paymentservice.transactions as t 
		
				join {AUX}_madrid_ic p1
					on( t.t_TransactionsId = p1.t_TransactionsId_IngresoCaja)
				left join {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes n1  
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes n2  
					on( t.t_NodesNr2 = n2.n_NodesId )

				union all

				select 
							t_TransactionsId as transaction_id
						, t_CreationDate as creation_date
						, p1.CodNodo as customercard_node_id
						, p1.SistemaId as system_id
						, t.t_NodesNr2 as terminal_node_id
						, n2.n_Name as terminal_name
						, t.t_TransactionTypesNr as transaction_type
						, t.t_BetTicketsNr as ticket_id
			
				FROM {SILVER_MADRID_CATALOG}.madrid_paymentservice.transactions as t 
		
				join {AUX}_madrid_ap as p1
					on( t.t_TransactionsId= p1.t_TransactionsId_ApuestaRealizada)
				left join {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes as n1 
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes as n2 
					on( t.t_NodesNr2 = n2.n_NodesId )
			
				--se agrega el nuevo union con MadridRetiradaCaja
			
				union all

				select 
							t_TransactionsId as transaction_id
						, t_CreationDate as creation_date
						, p1.CodNodo as customercard_node_id
						, p1.SistemaId as system_id
						, t.t_NodesNr1 as terminal_node_id
						, n2.n_Name as terminal_name
						, t.t_TransactionTypesNr as transaction_type
						, t.t_BetTicketsNr as ticket_id
		
				FROM {SILVER_MADRID_CATALOG}.madrid_paymentservice.transactions as t 

				join {AUX}_madrid_rc as p1
					on( t.t_TransactionsId= p1.t_TransactionsId_RetiradaCaja)
				left join {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes as n1  
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_MADRID_CATALOG}.madrid_userservice.umnodes as n2  
					on( t.t_NodesNr1 = n2.n_NodesId )
			) t0
  	""")
    log.info("FINISH GENERATING MADRID APUESTAS INGRESO TEMP TABLE")
except Exception as ex:
    log.error(f"ERROR GENERATING MadridApuestasIngreso TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Valencia

# COMMAND ----------

# MAGIC %md
# MAGIC ###Valencia Apuesta Realizada

# COMMAND ----------

try:
    log.info("START SEARCH FOR FIRST BET PLACED IN VALENCIA")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_valencia_ap AS
        SELECT 
                a.a_NodesNr as CodNodo
                ,1 as SistemaId
                ,min(t.t_TransactionsId) as  t_TransactionsId_ApuestaRealizada
        FROM {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.transactions as t 
        join {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.journalentries as j    
            on (j.j_TransactionsNr = t.t_TransactionsId) 
        join {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.accounts as a 
            on( a.a_AccountsId = j.j_DebitAccountNr )
        join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c  
            on( a.a_NodesNr = c.bgt_nodes_id 
            and c.bgt_node_type_name = 'CustomerCards' 
            and c.src_system_id = 1 
            and c.is_test = false )
            --and c.IsTest = 0 
        where a.a_AccountNamesNr = 1
        and t.t_TransactionTypesNr in (100 , 101) --100: Place Bet from Balance / 101: Place Bet pay cash
        and j.j_StatusNr = 100001 
        group by a.a_NodesNr
    """)
    log.info("FINISH SEARCH FOR FIRST BET PLACED IN VALENCIA")
except Exception as ex:
    log.error(f"ERROR GENERATING ValenciaApuestaRealizada TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Valencia Ingreso Caja

# COMMAND ----------

try:
    log.info("START SEARCH FOR CASH DEPOSIT IN VALENCIA")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_valencia_ic AS
		SELECT
			a.a_NodesNr as CodNodo
			,1 as SistemaId
			,min(t.t_TransactionsId) as t_TransactionsId_IngresoCaja
		FROM {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.transactions as t 
		join {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.journalentries as j    
			on (j.j_TransactionsNr = t.t_TransactionsId) 
		join {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.accounts as a 
			on( a.a_AccountsId = j.j_CreditAccountNr )
		join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c  
			on(	a.a_NodesNr = c.bgt_nodes_id
				and c.bgt_node_type_name = 'CustomerCards' 
				and c.src_system_id = 1
				and c.is_test = false)
				--and c.IsTest = 0
		where a.a_AccountNamesNr = 1
		and t.t_TransactionTypesNr in (61, 14, 161) --Cash2Balance/Ingreso, Cash Notes Payin/Entrada en efectivo, Pago de premios en saldo
		and j.j_StatusNr = 100001 
		group by a.a_NodesNr
	""")
    log.info("FINISH SEARCH FOR CASH DEPOSIT IN VALENCIA") 
except Exception as ex:
    log.error(f"ERROR GENERATING ValenciaIngresoCaja TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Valencia Apuestas Ingreso

# COMMAND ----------

try:
    log.info("START GENERATING VALENCIA APUESTAS INGRESO TEMP TABLE")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_valencia_ai AS
		select 
				transaction_id
				,creation_date
				,customercard_node_id
				,system_id
				,terminal_node_id
				,terminal_name
				,transaction_type
				,ticket_id
				,ROW_NUMBER() OVER (PARTITION BY customercard_node_id,system_id ORDER BY customercard_node_id,creation_date) as row_num
			from
			(
				select t.t_TransactionsId as transaction_id
				, t.t_CreationDate as creation_date
				, p1.CodNodo as customercard_node_id
				, p1.SistemaId as system_id
				, t_NodesNr1 as terminal_node_id
				, n1.n_Name as terminal_name
				, t.t_TransactionTypesNr as transaction_type
				, t.t_BetTicketsNr as ticket_id
		
				FROM {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.transactions as t 
				join {AUX}_valencia_ic as p1
					on( t.t_TransactionsId= p1.t_TransactionsId_IngresoCaja)
				left join {SILVER_VALENCIA_CATALOG}.valencia_userservice.umnodes n1  
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_VALENCIA_CATALOG}.valencia_userservice.umnodes n2  
					on( t.t_NodesNr2 = n2.n_NodesId )
			
			
				union all
			
			
				select t.t_TransactionsId as transaction_id
					, t.t_CreationDate as creation_date
					, p1.CodNodo as customercard_node_id
					, p1.SistemaId as system_id
					, t.t_NodesNr2 as terminal_node_id
					, n2.n_Name as terminal_name
					, t.t_TransactionTypesNr as transaction_type
					, t.t_BetTicketsNr as ticket_id
				FROM {SILVER_VALENCIA_CATALOG}.valencia_paymentservice.transactions as t
				join {AUX}_valencia_ap as p1 
					on( t.t_TransactionsId= p1.t_TransactionsId_ApuestaRealizada)
				left join {SILVER_VALENCIA_CATALOG}.valencia_userservice.umnodes n1  
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_VALENCIA_CATALOG}.valencia_userservice.umnodes n2  
					on( t.t_NodesNr2 = n2.n_NodesId )
			) t0
	""")
    log.info("FINISH GENERATING VALENCIA APUESTAS INGRESO TEMP TABLE")
except Exception as ex:
    log.error(f"ERROR GENERATING ValenciaApuestasIngreso TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Victoria

# COMMAND ----------

# MAGIC %md
# MAGIC ###Victoria Apuesta Realizada

# COMMAND ----------

try:
    log.info("START SEARCH FOR FIRST BET PLACED IN VICTORIA")
    spark.sql(f"""
        CREATE OR REPLACE TABLE {AUX}_victoria_ap AS
        SELECT 
            a.a_NodesNr as CodNodo
            ,2 as SistemaId
            ,min(t.t_TransactionsId) as  t_TransactionsId_ApuestaRealizada
        FROM {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.transactions as t 
        join {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.journalentries as j  
            on (j.j_TransactionsNr = t.t_TransactionsId) 
        join {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.accounts as a 
            on (a.a_AccountsId = j.j_DebitAccountNr )
        join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c  
            on (a.a_NodesNr = c.bgt_nodes_id
            and c.bgt_node_type_name = 'CustomerCards' 
            and c.src_system_id = 2
            and c.is_test = false)
            --and c.IsTest = 0)
        where a.a_AccountNamesNr = 1
        and t.t_TransactionTypesNr in(100 , 101) --100: Place Bet from Balance / 101: Place Bet pay cash
        and j.j_StatusNr = 100001 
        group by a.a_NodesNr
    """)
    log.info("FINISH SEARCH FOR FIRST BET PLACED IN VICTORIA")
except Exception as ex:
    log.error(f"ERROR --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Victoria Ingreso Caja

# COMMAND ----------

try:
    log.info("START SEARCH FOR CASH DEPOSIT IN VICTORIA")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_victoria_ic AS
		SELECT
			a.a_NodesNr as CodNodo
			,2 as SistemaId
			,min(t.t_TransactionsId) as t_TransactionsId_IngresoCaja
		FROM {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.transactions as t 
		join {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.journalentries as j    
			on (j.j_TransactionsNr = t.t_TransactionsId) 
		join {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.accounts as a
			on( a.a_AccountsId = j.j_CreditAccountNr )
		join {SILVER_STAGING_CATALOG}.bgt.active_nodes_bgt as c 
			on (a.a_NodesNr = c.bgt_nodes_id
			and c.bgt_node_type_name = 'CustomerCards'  
			and c.src_system_id = 2 
			and c.is_test = false )
		where a.a_AccountNamesNr = 1
		and t.t_TransactionTypesNr in (61, 14, 161, 2007) 
			--Cash2Balance/Ingreso, Cash Notes Payin/Entrada en efectivo, Pago premios en saldo, Balance 2 Balance
		and j.j_StatusNr = 100001 
		group by a.a_NodesNr
	""")
    log.info("FINISH SEARCH FOR CASH DEPOSIT IN VICTORIA") 
except Exception as ex:
    log.error(f"ERROR GENERATING VictoriaIngresoCaja TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Victoria Apuestas Ingreso

# COMMAND ----------

try:
    log.info("START GENERATING VICTORIA APUESTAS INGRESO TEMP TABLE")
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_victoria_ai AS
		select 
				 transaction_id
				,creation_date
				,customercard_node_id
				,system_id
				,terminal_node_id
				,terminal_name
				,transaction_type
				,ticket_id
				,ROW_NUMBER() OVER (PARTITION BY customercard_node_id,system_id ORDER BY customercard_node_id,creation_date) as row_num
			from
			(	
				select 
					t.t_TransactionsId as transaction_id
					, t.t_CreationDate as creation_date
					, p1.CodNodo as customercard_node_id
					, p1.SistemaId as system_id
					, t.t_NodesNr1 as terminal_node_id
					, n1.n_Name as terminal_name
					, t.t_TransactionTypesNr as transaction_type
					, t.t_BetTicketsNr as ticket_id
		
				FROM {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.transactions as t 
				join {AUX}_victoria_ic as p1
					on( t.t_TransactionsId= p1.t_TransactionsId_IngresoCaja)
				left join {SILVER_VICTORIA_CATALOG}.victoria_userservice.umnodes as n1
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_VICTORIA_CATALOG}.victoria_userservice.umnodes as n2  
					on( t.t_NodesNr2 = n2.n_NodesId )
			
			
				union all
			
			
				select 
					t.t_TransactionsId as transaction_id
					, t.t_CreationDate as creation_date
					, p1.CodNodo as customercard_node_id
					, p1.SistemaId as system_id
					, t.t_NodesNr2 as terminal_node_id
					, n2.n_Name as terminal_name
					, t.t_TransactionTypesNr as transaction_type
					, t.t_BetTicketsNr as ticket_id
		
				FROM {SILVER_VICTORIA_CATALOG}.victoria_paymentservice.transactions as t 
				join {AUX}_victoria_ap as p1 
					on( t.t_TransactionsId = p1.t_TransactionsId_ApuestaRealizada )
				left join {SILVER_VICTORIA_CATALOG}.victoria_userservice.umnodes as n1  
					on( t.t_NodesNr1 = n1.n_NodesId )
				left join {SILVER_VICTORIA_CATALOG}.victoria_userservice.umnodes as n2  
					on( t.t_NodesNr2 = n2.n_NodesId )
			) t0
 	""")
    log.info("FINISH GENERATING VICTORIA APUESTAS INGRESO TEMP TABLE")
except Exception as ex:
    log.error(f"ERROR GENERATING VictoriaApuestasIngreso TEMP TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC #Apuestas Ingreso Final

# COMMAND ----------

# DBTITLE 1,union all
try:
    log.info("START UNION OF TEMP TABLES")
    
    spark.sql(f"""
		CREATE OR REPLACE TABLE {AUX}_result AS
		select 
			transaction_id,
			creation_date,
			customercard_node_id,
			system_id,
			terminal_node_id,
			terminal_name,
			transaction_type,
			ticket_id
		from 
		(
			select * from {AUX}_madrid_ai WHERE row_num = 1
			union all
			select * from {AUX}_valencia_ai WHERE row_num = 1
			union all
			select * from {AUX}_victoria_ai WHERE row_num = 1
   		) t0
	""")
    log.info("FINISH UNION OF TEMP TABLES")
except Exception as ex:
    log.error(f"ERROR MAKING THE UNION OF TEMP TABLES --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC # Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    df_result = spark.table(AUX + "_result") 
    # Aplicamos función para crear las columnas de auditoría
    df_result = functions_delta.add_audit_columns(spark, df_result)
    log.info(f"FINISH - Audit columns added successfully")
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Create Destination Table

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
# MAGIC # Write Destination Table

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