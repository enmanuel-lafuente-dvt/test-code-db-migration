# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Modo de ejecución
#dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
#dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
#dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
#dbutils.widgets.text("DAYS_BACK", "")                # Fallback si no hay checkpoint
#dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "COL", "PAN","MEX"])

# COMMAND ----------

# Variables
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = dbutils.widgets.get("DAYS_BACK")
COUNTRY = dbutils.widgets.get("COUNTRY")
country = COUNTRY.lower()

# COMMAND ----------

# === TABLAS DE LOOKUP PAÍS ===
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === TABLAS DYNAMICS ===
TABLE_AUX_CDRID_DEPOSITDRAW = f"{CATALOG_PREFIX}silver_dynamics.codereid_aux_cdrid.depositdraw"
TABLE_CDRID_TRANSACTIONBASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"

# === TABLAS MADRID ===
TABLE_MADRID_JOURNALENTRIES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.journalentries"
TABLE_MADRID_TRANSACTIONS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.transactions"
TABLE_MADRID_ACCOUNTS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.accounts"

# === TABLAS DIMENSIONES ===
DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
DIM_CUSTOMER = f"{CATALOG_PREFIX}gold_products.online.dim_customer"
DIM_HALL = f"{CATALOG_PREFIX}gold_products.corporate.dim_hall"
DIM_CUSTOMERCARD = f"{CATALOG_PREFIX}gold_products.sportbook.dim_customercard"
DIM_TERMINALS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_terminals"
DIM_DEPOSIT_METHOD = f"{CATALOG_PREFIX}gold_products.online.dim_deposit_method"
DIM_PARTNERSHIP = f"{CATALOG_PREFIX}gold_products.sportbook.dim_partnership"

# === TABLAS COUNTRIES CALENDAR ===
ROOT_COUNTRIES_CALENDAR = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = f"fact_deposit_draws_{country}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["ticket_id","bgt_nodes_id","id_system"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/fact/sportbook/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY}")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN} | DAYS_BACK={DAYS_BACK}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG} ")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog= DST_CATALOG, schema=SCHEMA_CHECKPOINT)   
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")   
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y rangos de fechas

# COMMAND ----------

try:
    if MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE = ini
        END_DATE = fin
        
        start_dt = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        end_dt = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        
        if start_dt > end_dt:
            raise ValueError("START_DATE > END_DATE")
        
        log.info(f"Modo ByDate: Reprocesando rango {START_DATE} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE = '2023-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando toda la tabla")

    else:  
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
        """).first().last_date
                
        if DAYS_BACK and DAYS_BACK.isdigit() and int(DAYS_BACK) > 0:
            days = int(DAYS_BACK)
            START_DATE = (datetime.utcnow() - timedelta(days=days)).strftime('%Y-%m-%d %H:%M:%S')
            log.info(f"DAYS_BACK={days} activado - Reprocesando últimos {days} días")
        else:
            START_DATE = str(cp_result)
            log.info(f"Checkpoint: {START_DATE}")
        
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Modo: {MODE}")
    log.info(f"Rango fechas: {START_DATE} -> {END_DATE}")

except Exception as ex:
    log.error(f"ERROR en checkpoint: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ##Lookups de País y Esquema

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO LOOKUPS DE PAÍS Y ESQUEMA")
    log.info("=" * 80)

    log.info("Cargando mapeo maestro de node_root -> país")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_root_to_country_master AS
        SELECT DISTINCT
            src_system_id,
            node_root_bgt_id,
            cod_country,
            country
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    spark.sql("CACHE TABLE v_root_to_country_master")
    
    cnt_master = spark.sql("SELECT COUNT(DISTINCT src_system_id, node_root_bgt_id) AS cnt FROM v_root_to_country_master").first().cnt
    log.info(f"Raíces maestras filtradas por país {COUNTRY}: {cnt_master}")

    if cnt_master == 0:
        log.warning(f"No se encontró ningún node_root para {COUNTRY}")

    log.info("Filtrando nodos raíz activos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_root_active_nodes AS
        SELECT 
            r.src_system_id,
            r.node_root_bgt_id,
            m.cod_country,
            m.country,
            r.is_node_online
        FROM {TABLE_ROOT_ACTIVE_NODES_BGT} r
        INNER JOIN v_root_to_country_master m
          ON CAST(r.src_system_id AS INT) = CAST(m.src_system_id AS INT)
          AND CAST(r.node_root_bgt_id AS INT) = CAST(m.node_root_bgt_id AS INT)
        WHERE r.is_node_online = 0
        """)
    
    
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    cnt_root_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_root_active_nodes").first().cnt
    log.info(f"Nodos raíz activos para {COUNTRY}: {cnt_root_nodes}")

    log.info("Cargando jerarquía de nodos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT 
            bgt_nodes_id,
            src_system_id,
            node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES_BGT}
        WHERE is_test = false
    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes")

    log.info("Creando lookup final: bgt_nodes_id -> país/canal")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT 
            an.bgt_nodes_id,
            an.src_system_id,
            rn.country,
            rn.cod_country,
            rn.is_node_online
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """)
    
    cnt_lookup = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_node_to_country").first().cnt
    log.info(f"Nodos BGT mapeados para {COUNTRY}: {cnt_lookup}")

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #Start data process

# COMMAND ----------

# MAGIC %md
# MAGIC ##Caches

# COMMAND ----------

# DBTITLE 1,Transacciones Tarjeta
try:
  log.info("CREATING VIEW SorteoDepositos_TransaccionesTarjeta")
  query = spark.sql(f"""
		SELECT 
          dd.NodeId as NodoId
          ,3 as IdSistema
          ,try_cast(dd.ExternalTransactionId as bigint) as ExternalTransactionId
		FROM {TABLE_AUX_CDRID_DEPOSITDRAW} as dd 
		WHERE dd.type != 'Online'
      and try_cast(dd.ExternalTransactionId as bigint) is not null
      and dd.CreationDate >= '{START_DATE}'
      and dd.CreationDate <= '{END_DATE}'
    """)
  
  query.createOrReplaceTempView("SorteoDepositos_TransaccionesTarjeta")
  log.info("VIEW SorteoDepositos_TransaccionesTarjeta created")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW: SorteoDepositos_TransaccionesTarjeta --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,cache_saldo_tarjeta
try:
    log.info("CREATING VIEW cache_saldo_tarjeta")
    query = spark.sql(f"""
        select 
            t.TransaccionId,
            t.NodoId,
            t.IdSistema,
            t.CDRID,
            tb.cdr_PaymentMethod as MedioCobro,
            t.Cantidad,
            cast(t.BalanceFinal-t.Cantidad as numeric(23,10)) as SaldoInicial,
            cast(t.BalanceFinal  as numeric(23,10))as SaldoFinal
        from
            (       
                select 
                    a.a_NodesNr as NodoId,
                    t.t_TransactionsId as TransaccionId,
                    j.j_Amount/100.0 as Cantidad,
                    j.j_CreditBalance/100.0 as BalanceFinal,
                    aux.IdSistema,
                    CASE WHEN instr(t.t_Comment, 'CDRID:') > 0 AND length(ltrim(substring(t.t_Comment, 7))) > 0
                        THEN substring(t.t_Comment,length('CDRID:') + 1)
                        ELSE NULL
                    END AS CDRID
                from {TABLE_MADRID_JOURNALENTRIES} AS j 
                join {TABLE_MADRID_TRANSACTIONS} AS t 
                    on (j.j_TransactionsNr = t.t_TransactionsId)
                join {TABLE_MADRID_ACCOUNTS} AS a 
                    on (j.j_CreditAccountNr = a.a_AccountsId)
                join SorteoDepositos_TransaccionesTarjeta AS aux 
                    on( aux.ExternalTransactionId = t.t_TransactionsId 
                    and a.a_NodesNr = aux.NodoId) 
                where 
                    j.j_StatusNr = 100001
                and a.a_AccountNamesNr = 1

                UNION ALL
                    
                select a.a_NodesNr as NodoId,
                    t.t_TransactionsId as TransaccionId,
                    -j.j_Amount/100.0 as Cantidad,
                    j.j_DebitBalance/100.0 as BalanceFinal,		   	
                    aux.IdSistema,
                    CASE WHEN instr(t.t_Comment, 'CDRID:') > 0 AND length(ltrim(substring(t.t_Comment, 7))) > 0
                        THEN substring(t.t_Comment,length('CDRID:') + 1)
                        ELSE NULL
                    END AS CDRID
                from {TABLE_MADRID_JOURNALENTRIES} AS j 
                join {TABLE_MADRID_TRANSACTIONS} AS t 
                    on (j_TransactionsNr = t.t_TransactionsId)
                join {TABLE_MADRID_ACCOUNTS} AS a 
                    on (j_DebitAccountNr = a_AccountsId )
                join SorteoDepositos_TransaccionesTarjeta AS aux 
                    on( aux.ExternalTransactionId = t.t_TransactionsId 
                    and a.a_NodesNr = aux.NodoId) 
                where 
                    j.j_StatusNr = 100001
                and a.a_AccountNamesNr = 1

            ) t
        left join {TABLE_CDRID_TRANSACTIONBASE} AS tb 
        on (tb.cdr_code = t.CDRID) 
    """)
    query.createOrReplaceTempView("cache_saldo_tarjeta")
    log.info("VIEW cache_saldo_tarjeta created")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW: cache_saldo_tarjeta  --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,cache_saldo_online
try:
    query = spark.sql(f"""
        SELECT 
             CDRIDTRAN.cdr_previousbalanace as SaldoInicial
            ,CDRIDTRAN.cdr_postbalance as SaldoFinal
            ,dd.ExternalTransactionId
		FROM {TABLE_AUX_CDRID_DEPOSITDRAW} AS dd 
		INNER JOIN {TABLE_CDRID_TRANSACTIONBASE} AS CDRIDTRAN 
		    on( lower(trim(dd.ExternalTransactionId)) = lower(trim(CDRIDTRAN.cdr_code)) )
		WHERE dd.type = 'Online'
        and dd.CreationDate >= '{START_DATE}'
        and dd.CreationDate <= '{END_DATE}'
    """)
    query.createOrReplaceTempView("cache_saldo_online")

except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW: cache_saldo_online --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Load Data

# COMMAND ----------

# DBTITLE 1,First Query
try:
    query = spark.sql(f"""
		SELECT 
			dd.Id as id_deposit_draws
			,dd.GameAmount as game_amount
			,dd.ServiceAmount as service_amount
			,dd.InitialTotalAmount as initial_total_amount
			,dd.CustodialAmount as custodial_amount
			,dd.PlayedAmount as played_amount
			,dd.Draw as draw_amount
			,dd.Promotion as promotion_amount
			,dd.FinalTotalAmount as final_total_amount
			,dd.CasinoCards as casino_cards
			,dd.OwnedCards as owned_cards
			,CDRIDTRAN.cdr_previousbalanace as SaldoInicial
			,CDRIDTRAN.cdr_postbalance as SaldoFinal
			,dd.TicketId as ticket_id
			,dd.NodeId as bgt_nodes_id
			,3 as id_system
			,case
				when dd.type = 'Online' then 'Online'
				when dd.type = 'BGTCard' then 'Tarjetas'
				else 'Desconocido' 
			end as bgt_node_types_cd --Tipo
			,case 
   				when type = 'Online' then dd.NodeId 
				else null 
			end as customer_node_id --ContactoId
			,case 
   				when type = 'BGTCard' then dd.NodeId 
          		else null 
			end as customercard_node_id --TarjetaId
			,dd.TillId as terminal_node_id --TerminalId
			,dd.CashierId as cashier_node_id
			,dd.ShopId as SalaId
			,dd.ExternalTransactionId as external_transaction_id
			,try_cast(dd.ExternalTransactionId as bigint) as transaction_id
			,case 
   				when dd.type='BGTCard' then -3
				when dd.type='Online' then coalesce(CDRIDTRAN.cdr_PaymentMethod,-4) 
			end AS cd_deposit_method --MedioDeposito
			,dd.CreationDate as transactions_creation_date --FechaSorteoUtc
			,cast(null as timestamp) as transactions_local_business_creation_date --FechaCreacionLocalJornadaNegocio
			,cast(null as timestamp) as transactions_local_creation_date --FechaCreacionLocalNatural

		FROM {TABLE_AUX_CDRID_DEPOSITDRAW} AS dd 

		INNER JOIN v_lookup_node_to_country AS node 
            on (node.bgt_nodes_id = dd.NodeId
            and node.src_system_id = 3)

		LEFT JOIN {TABLE_CDRID_TRANSACTIONBASE} AS CDRIDTRAN 
  			on (lower(trim(dd.ExternalTransactionId)) = lower(trim(CDRIDTRAN.cdr_code)) 
			and CDRIDTRAN.cdr_TransactionType = 754310001)
		WHERE dd.CreationDate >= '{START_DATE}'
          and dd.CreationDate <= '{END_DATE}'
    """)
    query.createOrReplaceTempView("SorteoDepositos")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW: SorteoDepositos --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add nodes
try:
    log.info(f"START ADDED NODES DATA")
        
    query = spark.sql(f"""
      SELECT  
        sd.*,
        COALESCE(dim.id_node, 0) AS id_node,
        COALESCE(dim.license_id, 0) AS license_id,
        COALESCE(dim.id_license, 0) AS id_license
      FROM SorteoDepositos AS sd
      LEFT JOIN {DIM_NODES} as dim
        ON ( sd.id_system = dim.system_id 
        AND sd.bgt_nodes_id = dim.nodes_id )
      WHERE dim.nodes_id <> 0
      and dim.nodes_id is not null
    """) 
    
    query.createOrReplaceTempView("SorteoDepositos_addnodes")
    log.info(f"FINISH ADDED NODES DATA")
except Exception as ex:
    log.error(f"ERROR ADDING NODES DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add customer
try:
    log.info(f"START ADDED contact DATA")
        
    query = spark.sql(f"""
        with contact as (
            SELECT 
                c.id_customer,
                c.id_system,
                c.contact_node_id,
                case 
                    when c.id_hall = 0 
                    then coalesce(s.id_hall,0) 
                else c.id_hall 
                end as id_hall
            FROM {DIM_CUSTOMER} as c 
            LEFT JOIN {DIM_HALL} as s 
                on( c.id_license = s.id_license 
                and s.hall_type in ('Presencial','Online') )
            WHERE c.id_customer > 0
        )
        SELECT 
            sd.*,
            COALESCE(c.id_customer, 0) AS id_customer,
            c.id_hall as id_hall_customer
        FROM SorteoDepositos_addnodes as sd
        LEFT JOIN contact as c
            on( sd.id_system = c.id_system
            and sd.customer_node_id = c.contact_node_id)
    """)
    
    query.createOrReplaceTempView("SorteoDepositos_addcustomer")
    log.info(f"FINISH ADDED contact DATA")
except Exception as ex:
    log.error(f"ERROR ADDING contact DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add customercard
try:
    log.info(f"START ADDED customercard DATA")
    query = spark.sql(f"""
        with customercard as (
            SELECT
                t.id_customercard
                ,case 
                    when t.id_hall = 0 
                    then coalesce(s.id_hall,0) 
                    else t.id_hall 
                end id_hall
                ,t.id_system
                ,t.customercard_node_id
            FROM {DIM_CUSTOMERCARD} as t 
            LEFT JOIN {DIM_HALL} as s 
            on(t.id_license = s.id_license 
            and s.hall_type in ('Presencial','Online'))
            where t.customercard_node_id <> 0
        )
        SELECT 
            sd.*,
            COALESCE(c.id_customercard, 0) AS id_customercard,
            c.id_hall as id_hall_customercard
        FROM SorteoDepositos_addcustomer as sd
        LEFT JOIN customercard as c
            on( sd.id_system = c.id_system
            and sd.customercard_node_id = c.customercard_node_id)
    """)
    query.createOrReplaceTempView("SorteoDepositos_addcustomercard")
    log.info(f"FINISH ADDED customercard DATA")
except Exception as ex:
    log.error(f"ERROR ADDING customercard DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add terminal
try:
    log.info(f"START ADDED terminal DATA")
        
    query = spark.sql(f"""
        SELECT 
            sd.*,
            COALESCE(t.id_terminal, 0) AS id_terminal,
            t.id_hall as id_hall_terminal
        FROM SorteoDepositos_addcustomercard as sd
        LEFT JOIN {DIM_TERMINALS} AS t
            on( sd.id_system = t.id_system
            and sd.terminal_node_id = t.terminal_node_id)
        where t.terminal_node_id <> -1
    """)
    
    query.createOrReplaceTempView("SorteoDepositos_addterminal")
    log.info(f"FINISH ADDED terminal DATA")
except Exception as ex:
    log.error(f"ERROR ADDING terminal DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add hall
try:
    log.info(f"START ADDED hall DATA")
    query = spark.sql(f"""
        SELECT 
            sd.*,
            CASE
                WHEN sd.SalaId IS NOT NULL THEN hall.id_hall
                WHEN sd.customer_node_id IS NOT NULL THEN sd.id_hall_customer
                WHEN sd.terminal_node_id IS NOT NULL THEN sd.id_hall_terminal
                WHEN sd.customercard_node_id IS NOT NULL THEN sd.id_hall_customercard
                ELSE 0
            END AS id_hall
        FROM SorteoDepositos_addterminal as sd
        LEFT JOIN {DIM_HALL} as hall
            on(sd.id_system = hall.id_system
            and sd.SalaId = hall.hall_node_id
            and hall.hall_node_id <> -1
            and hall.hall_node_id is not null)
    """)
    query.createOrReplaceTempView("SorteoDepositos_addhall")
    log.info(f"FINISH ADDED hall DATA")
except Exception as ex:
    log.error(f"ERROR ADDING hall DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add deposit method
try:
    log.info(f"START ADDED deposit method DATA")
    query = spark.sql(f"""
        SELECT 
            sd.*,
            COALESCE(dm.id_deposit_method, 0) AS id_deposit_method
        FROM SorteoDepositos_addhall as sd
        LEFT JOIN {DIM_DEPOSIT_METHOD} as dm
            on(sd.cd_deposit_method = dm.cd_deposit_method)
    """)
    query.createOrReplaceTempView("SorteoDepositos_adddepositmethod")
    log.info(f"FINISH ADDED deposit method DATA")
except Exception as ex:
    log.error(f"ERROR ADDING deposit method DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add partnership/geography
try:
    log.info(f"START ADDED partnership/geography DATA")
    query = spark.sql(f"""
        SELECT 
            sd.*,
            COALESCE(hall.id_partnership, 0) AS id_partnership,
            COALESCE(hall.id_geography, 0) AS id_geography
        FROM SorteoDepositos_adddepositmethod as sd
        LEFT JOIN {DIM_HALL} as hall
            on (sd.id_hall = hall.id_hall
            and hall.hall_node_id <> -1
            and hall.hall_node_id is not null)
    """)
    query.createOrReplaceTempView("SorteoDepositos_addpartnership_geography")
    log.info(f"FINISH ADDED partnership/geography DATA")
except Exception as ex:
    log.error(f"ERROR ADDING partnership/geography DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add thirdparties
try:
    log.info(f"START ADDED thirdparties DATA")
    query = spark.sql(f"""
        SELECT 
            sd.*,
            COALESCE(part.id_thirdparties, 0) AS id_thirdparties
        FROM SorteoDepositos_addpartnership_geography as sd
        LEFT JOIN {DIM_PARTNERSHIP} as part
            on(sd.id_partnership = part.id_partnership)
    """)
    query.createOrReplaceTempView("SorteoDepositos_addthirdparties")
    log.info(f"FINISH ADDED thirdparties DATA")
except Exception as ex:
    log.error(f"ERROR ADDING thirdparties DATA --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Adding cache tables

# COMMAND ----------

# DBTITLE 1,add cache_saldo_tarjeta
try:
    log.info(f"START ADDED cache_saldo_tarjeta DATA")
    query = spark.sql(f"""
        SELECT 
            sd.*,
            cache.SaldoInicial as SaldoInicial_Tarjeta,
            cache.SaldoFinal as SaldoFinal_Tarjeta
        FROM SorteoDepositos_addthirdparties as sd
        LEFT JOIN cache_saldo_tarjeta as cache
            on(sd.id_system = cache.IdSistema
            and sd.transaction_id = cache.TransaccionId)
    """)
    query.createOrReplaceTempView("SorteoDepositos_addcache_tarjeta")
    log.info(f"FINISH ADDED cache_saldo_tarjeta DATA")
except Exception as ex:
    log.error(f"ERROR ADDING cache_saldo_tarjeta DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add cache_saldo_online
try:
    log.info(f"START ADDED cache_saldo_online DATA")
    query = spark.sql(f"""
        SELECT 
            sd.*,
            cache.SaldoInicial as SaldoInicial_Online,
            cache.SaldoFinal as SaldoFinal_Online
        FROM SorteoDepositos_addcache_tarjeta as sd
        LEFT JOIN cache_saldo_online as cache
            on(sd.external_transaction_id = cache.ExternalTransactionId)
    """)
    query.createOrReplaceTempView("SorteoDepositos_addcache_online")
    log.info(f"FINISH ADDED cache_saldo_online DATA")
except Exception as ex:
    log.error(f"ERROR ADDING cache_saldo_online DATA --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Control Balance and Adding Country and Timezone Data

# COMMAND ----------

try:
    log.info(f"START ADDED DATA ABOUT COUNTRY AND TIMEZONE")
    query = spark.sql(f"""
        SELECT 
            sd.id_deposit_draws,
            sd.game_amount,
            sd.service_amount,
            sd.initial_total_amount,
            sd.custodial_amount,
            sd.played_amount,
            sd.draw_amount,
            sd.promotion_amount,
            sd.final_total_amount,
            sd.casino_cards,
            sd.owned_cards,
            sd.ticket_id,
            sd.bgt_nodes_id,
            sd.id_system,
            sd.bgt_node_types_cd,
            sd.customer_node_id,
            sd.customercard_node_id,
            sd.terminal_node_id,
            sd.cashier_node_id,
            sd.external_transaction_id,
            sd.cd_deposit_method,
            sd.transactions_creation_date,
            sd.transactions_local_business_creation_date,
            sd.transactions_local_creation_date,
            sd.id_node,
            sd.id_license,
            sd.id_customer,
            sd.id_customercard,
            sd.id_terminal,
            sd.id_hall,
            sd.id_deposit_method,
            sd.id_partnership,
            sd.id_geography,
            sd.id_thirdparties,
            CASE 
                WHEN sd.bgt_node_types_cd = 'Tarjetas' THEN sd.SaldoInicial_Tarjeta
                WHEN sd.SaldoInicial IS NULL THEN sd.SaldoInicial_Online
                ELSE sd.SaldoInicial
            END AS initial_balance,
            CASE 
                WHEN sd.bgt_node_types_cd = 'Tarjetas' THEN sd.SaldoFinal_Tarjeta
                WHEN sd.SaldoFinal IS NULL THEN sd.SaldoFinal_Online
                ELSE sd.SaldoFinal
            END AS final_balance,            
            root.country,
            root.time_zone,
            root.offset_business_time
        FROM SorteoDepositos_addcache_online as sd
        left join {ROOT_COUNTRIES_CALENDAR} as root 
            on sd.license_id = root.node_root_bgt_id
            and sd.id_system = root.src_system_id
    """)
    query.createOrReplaceTempView("SorteoDepositosFinal")
    log.info(f"FINISH ADDED DATA ABOUT COUNTRY AND TIMEZONE")
except Exception as ex:
    log.error(f"ERROR ADDING DATA ABOUT COUNTRY AND TIMEZONE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    df_final = spark.table("SorteoDepositosFinal")
    # Aplicamos función para crear las columnas de auditoria
    df_final = functions_delta.add_audit_columns(spark, df_final)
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
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST")
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update checkpoint

# COMMAND ----------

try:
    if (MODE == 'Incremental' or MODE == 'Full') :  
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Obtener también el máximo ID para el checkpoint
        max_date_df = spark.sql(f"""SELECT MAX(transactions_creation_date) as max_date FROM {DST_FULL_TABLE_NAME}""").first().max_date
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        if max_date_df is not None:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="silver_dynamics.codereid_aux_cdrid.depositdraw, silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_date_df), 
                column_name_data_date="transactions_creation_date", 
                load_type=MODE,
                type_key=LST_KEY
            )
        else:
            log.info("No records processed or no max_checkpoint_date - Checkpoint not updated")
        
        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_date_df}") 
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed or no max_checkpoint_date - Checkpoint not updated") 
        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #End data process

# COMMAND ----------

try:
    log.info("Limpiando vistas y cachés")
    
    # UNCACHE de todas las tablas cacheadas 
    cache_tables = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except Exception as e:
            log.warning(f"Warning uncaching {table}: {e}")
    
    log.info("Cachés liberados")
    
    # Drop vistas temporales
    temp_views = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except Exception as e:
            log.warning(f"Warning dropping view {view}: {e}")
    
    log.info("Limpieza completada")

    log.info("Dropeo de TempsView")
    # Eliminar vistas temporales
    spark.catalog.dropTempView("SorteoDepositos_TransaccionesTarjeta")
    spark.catalog.dropTempView("cache_saldo_tarjeta")
    spark.catalog.dropTempView("cache_saldo_online")
    spark.catalog.dropTempView("SorteoDepositos")
    spark.catalog.dropTempView("SorteoDepositos_addnodes")
    spark.catalog.dropTempView("SorteoDepositos_addcustomer")
    spark.catalog.dropTempView("SorteoDepositos_addcustomercard")
    spark.catalog.dropTempView("SorteoDepositos_addterminal")
    spark.catalog.dropTempView("SorteoDepositos_addhall")
    spark.catalog.dropTempView("SorteoDepositos_adddepositmethod")
    spark.catalog.dropTempView("SorteoDepositos_addpartnership_geography")
    spark.catalog.dropTempView("SorteoDepositos_addthirdparties")
    spark.catalog.dropTempView("SorteoDepositos_addcache_tarjeta")
    spark.catalog.dropTempView("SorteoDepositos_addcache_online")
    spark.catalog.dropTempView("SorteoDepositosFinal")

except Exception as e:
    log.warning(f"Warning limpiando: {e}")

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
