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
TABLE_AUX_CDRID_TAXRETENTIONWITHDRAW = f"{CATALOG_PREFIX}silver_dynamics.codereid_aux_cdrid.taxretentionwithdraw"
TABLE_CDRID_ACCOUNTBASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.accountbase"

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
DIM_WITHDRAW_METHOD = f"{CATALOG_PREFIX}gold_products.online.dim_withdraw_method"
DIM_PARTNERSHIP = f"{CATALOG_PREFIX}gold_products.sportbook.dim_partnership"

#Numero Folio
TABLE_CSS_ACCOUNT = f"{CATALOG_PREFIX}silver_dynamics.css.account"
TABLE_CSS_SISTEMA = f"{CATALOG_PREFIX}silver_dynamics.css.iav_sistema"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = f"fact_withdraw_taxs_{country}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["withdraw_tax_id", "bgt_nodes_id"]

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
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} --> {ex}")    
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
        START_DATE = '1900-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando toda la tabla")

    else:  
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
        """).first().last_date
        
        DAYS_BACK = dbutils.widgets.get("DAYS_BACK").strip()
        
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
# MAGIC ##Cache

# COMMAND ----------

# DBTITLE 1,transacciones_tarjeta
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

# MAGIC %md
# MAGIC ##Load Data 

# COMMAND ----------

# DBTITLE 1,vRetencionesDepositos
try:
    query = spark.sql(f"""
        SELECT 
            Id as withdraw_tax_id, --IdRetencion 
            NodeId as bgt_nodes_id,
            3 as id_system, --IdSistema
            'BGTCard' as bgt_node_types_cd, --Tipo 
            null as ContactoNodoId,
            NodeId as TarjetaNodoId, 
            TillId as TerminalNodoId, 
            ShopId as SalaNodoId, 
            PreviousTaxRetentionWithDrawid as before_withdraw_tax_id, --IdRetencionAnterior, 
            TotalTaxAmount as tax_amount, --TotalRetencion 
            PeriodTo as transactions_local_creation_date, --FechaRetencion
            date_format(PeriodTo, 'yyyyMMddHH') as transactions_local_creation_date_hour, --FechaRetencionKey
            TRY_CAST(Tax.ExternalId as bigint) as externalid,
            case 
                when TotalTaxAmount=0 
                then 0 
                else FederalTax 
            end as federal_type, --TipoFederal
            FederalTaxAmount as federal_tax_amount, --RetencionFederal
            case 
                when FederalTaxAmount=0 
                then 0 
                else ((1.00/FederalTax)*FederalTaxAmount) 
            end As total_gross_win_calculated_by_fed_tax, --TotalGrossWinCalculatedByFedTax
            case 
                when LocalTaxAmount=0 
                then 0 
                else ((1.00/LocalTax)*LocalTaxAmount) 
            end As total_gross_win_by_local_tax, --TotalGrossWinByLocalTax
            case 
                when TotalTaxAmount=0 
                then 0 
                else localtax 
            end as local_type, --TipoLocal
            LocalTaxAmount as local_tax, --RetencionLocal
            coalesce(ChargedTo, 'Player') as charged_to,
            754310004 AS cd_withdraw_method --MedioCobro 
        FROM {TABLE_AUX_CDRID_TAXRETENTIONWITHDRAW} as Tax 

        INNER JOIN v_lookup_node_to_country AS node
            on (node.bgt_nodes_id = Tax.NodeId
            and node.src_system_id = 3)

        LEFT OUTER JOIN {TABLE_CDRID_TRANSACTIONBASE} as CDRIDTRAN 
            on( lower(trim(Tax.ExternalId)) = lower(trim(CDRIDTRAN.cdr_code)) )
        where ExternalId not in ('First Widthraw','NotYetDefined') 
        and TRY_CAST(Tax.ExternalId as bigint) is not null
        and totaltaxamount <> 0
        and CDRIDTRAN.cdr_code is null

        UNION

        SELECT 
            Id as withdraw_tax_id,
            NodeId as bgt_nodes_id,
            3 as id_system, 
            'Online' as bgt_node_types_cd, 
            NodeId as ContactoNodoId,
            null as TarjetaNodoId, 
            null as TerminalNodoId, 
            CAST(a.iav_nodo as int) as SalaNodoId, 
            PreviousTaxRetentionWithDrawid as before_withdraw_tax_id, 
            TotalTaxAmount as tax_amount, 
            PeriodTo as transactions_local_creation_date, 
            date_format(PeriodTo, 'yyyyMMddHH') as transactions_local_creation_date_hour, 
            null as externalid,
            CASE
                WHEN TotalTaxAmount=0 THEN 0
                ELSE FederalTax
            END AS federal_type,
            FederalTaxAmount as federal_tax_amount,
            CASE
                WHEN FederalTaxAmount=0 THEN 0
                ELSE ((1.00/FederalTax)*FederalTaxAmount)
            END AS total_gross_win_calculated_by_fed_tax,
            CASE
                WHEN LocalTaxAmount=0 THEN 0
                ELSE ((1.00/LocalTax)*LocalTaxAmount)
            END AS total_gross_win_by_local_tax,
            CASE
                WHEN TotalTaxAmount=0 THEN 0
                ELSE LocalTax
            END AS local_type,
            LocalTaxAmount as local_tax,
            coalesce(ChargedTo, 'Player') as charged_to,
            CDRIDTRAN.cdr_PaymentMethod AS cd_withdraw_method
        FROM {TABLE_AUX_CDRID_TAXRETENTIONWITHDRAW} as TRD  

        INNER JOIN v_lookup_node_to_country AS node
            on (node.bgt_nodes_id = TRD.NodeId
            and node.src_system_id = 3)

        inner join {TABLE_CDRID_TRANSACTIONBASE} as CDRIDTRAN 
            on( lower(trim(TRD.ExternalId)) = lower(trim(CDRIDTRAN.cdr_code)) )
        LEFT OUTER JOIN {TABLE_CDRID_ACCOUNTBASE} as a  
            ON ( CDRIDTRAN.cdr_LocalId = a.AccountId )
        WHERE 
        ( CDRIDTRAN.statuscode is null  or CDRIDTRAN.statuscode=754310001 ) 
    """)
    query.createOrReplaceTempView("vRetencionesDepositos")
except Exception as ex:
    log.error(f"ERROR CREATING TEMPVIEW: vRetencionesDepositos --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add nodes
try:
    log.info(f"START ADDED nodes DATA")
    query = spark.sql(f"""
      SELECT  
        vRD.*,
        COALESCE(dim.id_node, 0) AS id_node
      FROM vRetencionesDepositos AS vRD
      LEFT JOIN {DIM_NODES} as dim
        ON ( vRD.id_system = dim.system_id 
        AND vRD.bgt_nodes_id = dim.nodes_id )
      WHERE dim.nodes_id <> 0
      and dim.nodes_id is not null
    """) 
    query.createOrReplaceTempView("vRetencionesDepositos_addnodes")
    log.info(f"FINISH ADDED nodes DATA")
except Exception as ex:
    log.error(f"ERROR ADDING nodes DATA --> {ex}")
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
            where t.id_system <> 0
        )
        SELECT 
            vRD.*,
            COALESCE(customercard.id_customercard, 0) AS id_customercard,
            customercard.id_hall as id_hall_customercard
        FROM vRetencionesDepositos_addnodes as vRD
        LEFT JOIN customercard
            on(vRD.id_system = customercard.id_system
            and vRD.TarjetaNodoId = customercard.customercard_node_id)
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addcustomercard")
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
            vRD.*,
            COALESCE(t.id_terminal, 0) AS id_terminal,
            t.id_hall as id_hall_terminal
        FROM vRetencionesDepositos_addcustomercard as vRD
        LEFT JOIN {DIM_TERMINALS} AS t
            on( vRD.id_system = t.id_system
            and vRD.TerminalNodoId = t.terminal_node_id)
        where t.terminal_node_id <> -1
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addterminal")
    log.info(f"FINISH ADDED terminal DATA")
except Exception as ex:
    log.error(f"ERROR ADDING terminal DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add contact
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
            vRD.*,
            COALESCE(c.id_customer, 0) AS id_customer,
            c.id_hall as id_hall_customer
        FROM vRetencionesDepositos_addterminal as vRD
        LEFT JOIN contact as c
            on( vRD.id_system = c.id_system
            and vRD.ContactoNodoId = c.contact_node_id)
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addcontact")
    log.info(f"FINISH ADDED contact DATA")
except Exception as ex:
    log.error(f"ERROR ADDING contact DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add hall
try:
    log.info(f"START ADDED hall DATA")
    query = spark.sql(f"""
        SELECT 
            vRD.*,
            CASE
                WHEN vRD.SalaNodoId IS NOT NULL THEN hall.id_hall
                WHEN vRD.ContactoNodoId IS NOT NULL THEN vRD.id_hall_customer
                WHEN vRD.TerminalNodoId IS NOT NULL THEN vRD.id_hall_terminal
                WHEN vRD.TarjetaNodoId IS NOT NULL THEN vRD.id_hall_customercard
                ELSE 0
            END AS id_hall
        FROM vRetencionesDepositos_addcontact as vRD
        LEFT JOIN {DIM_HALL} as hall
            on(vRD.id_system = hall.id_system
            and vRD.SalaNodoId = hall.hall_node_id
            and hall.hall_node_id <> -1
            and hall.hall_node_id is not null)
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addhall")
    log.info(f"FINISH ADDED hall DATA")
except Exception as ex:
    log.error(f"ERROR ADDING hall DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add partnership/geography/thirdparties
try:
    log.info(f"START ADDED partnership/geography DATA")
    query = spark.sql(f"""
        with dimensions as (
            SELECT
                s.id_hall,
                s.id_license,
                s.id_geography, 
                s.id_partnership,
                p.id_thirdparties
            FROM {DIM_HALL} as s  
            LEFT JOIN {DIM_PARTNERSHIP} as p  
                on( s.id_partnership = p.id_partnership )
            WHERE s.hall_node_id <> -1
        )
        SELECT 
            vRD.*,
            COALESCE(d.id_license, 0) AS id_license,
            COALESCE(d.id_geography, 0) AS id_geography,
            COALESCE(d.id_partnership, 0) AS id_partnership,
            COALESCE(d.id_thirdparties, 0) AS id_thirdparties
        FROM vRetencionesDepositos_addhall as vRD
        LEFT JOIN dimensions as d
            on(vRD.id_hall = d.id_hall)
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addpartnership")
    log.info(f"FINISH ADDED partnership/geography DATA")
except Exception as ex:
    log.error(f"ERROR ADDING partnership/geography DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add cache_saldo_tarjeta
try:
    log.info(f"START ADDED cache_saldo_tarjeta DATA")
    query = spark.sql(f"""
        SELECT 
            vRD.*,
            cache.CDRID,
            cache.MedioCobro as MedioCobroCdrid
        FROM vRetencionesDepositos_addpartnership as vRD
        LEFT JOIN cache_saldo_tarjeta as cache
            on(vRD.id_system = cache.IdSistema
            and vRD.externalid = cache.TransaccionId)
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addcache_tarjeta")
    log.info(f"FINISH ADDED cache_saldo_tarjeta DATA")
except Exception as ex:
    log.error(f"ERROR ADDING cache_saldo_tarjeta DATA --> {ex}")
    raise

# COMMAND ----------

# DBTITLE 1,add numero folio
try:
    log.info(f"START ADDED withdraw method DATA")
    query = spark.sql(f"""
        WITH NumeroFolio AS (
            SELECT  
                cast(iav_nodo as int) as nodoId,
                3 as id_system,
                iav_numerodefolio as paper_number
            FROM {TABLE_CSS_ACCOUNT} AS a 
            LEFT JOIN {TABLE_CSS_SISTEMA} as b
                ON b.iav_sistemaid = a.iav_sistemaid
            WHERE b.iav_name = 'Madrid' 
              AND a.iav_numerodefolio IS NOT NULL  
        )                  
        SELECT 
            vRD.withdraw_tax_id,
            vRD.bgt_nodes_id,
            vRD.id_system,
            vRD.bgt_node_types_cd,
            vRD.before_withdraw_tax_id,
            vRD.tax_amount,
            vRD.transactions_local_creation_date,
            vRD.transactions_local_creation_date_hour,
            vRD.federal_type,
            vRD.federal_tax_amount,
            vRD.total_gross_win_calculated_by_fed_tax,
            vRD.total_gross_win_by_local_tax,
            vRD.local_type,
            vRD.local_tax,
            vRD.charged_to,
            vRD.id_node,
            vRD.id_customercard,
            vRD.id_terminal,
            vRD.id_customer,
            coalesce(vRD.id_hall,0) as id_hall,
            vRD.id_license,
            vRD.id_geography,
            vRD.id_partnership,
            vRD.id_thirdparties,
            COALESCE(vRD.MedioCobroCdrid, vRD.cd_withdraw_method) AS cd_withdraw_method,
            nf.paper_number
        FROM vRetencionesDepositos_addcache_tarjeta AS vRD
        LEFT JOIN NumeroFolio AS nf
            ON (vRD.bgt_nodes_id = nf.nodoId
            AND vRD.id_system = nf.id_system)
    """)
    query.createOrReplaceTempView("vRetencionesDepositos_addnum_folio")
    log.info(f"FINISH ADDED numero folio DATA")
except Exception as ex:
    log.error(f"ERROR ADDING numero folio DATA --> {ex}")
    raise       

# COMMAND ----------

# DBTITLE 1,add withdraw method
try:
    log.info(f"START ADDED withdraw method DATA")
    query = spark.sql(f"""
        SELECT 
            vRD.*,
            wm.id_withdraw_method --IdMedioCobro
        FROM vRetencionesDepositos_addnum_folio as vRD
        LEFT JOIN {DIM_WITHDRAW_METHOD} as wm
            on(vRD.cd_withdraw_method = wm.cod_withdraw_method)
    """)
    query.createOrReplaceTempView("vRetencionesDepositosFinal")
    log.info(f"FINISH ADDED withdraw method DATA")
except Exception as ex:
    log.error(f"ERROR ADDING withdraw method DATA --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audit columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    df_final = spark.table("vRetencionesDepositosFinal")
    # Aplicamos función para crear las columnas de auditoria
    df_final = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Destination Table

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
# MAGIC ## Write Destination Table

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
        max_date_df = spark.sql(f"""SELECT MAX(transactions_local_creation_date) as max_date FROM {DST_FULL_TABLE_NAME}""").first().max_date
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        if max_date_df is not None:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="silver_dynamics.codereid_aux_cdrid.taxretentionwithdraw, silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase, silver_dynamics.codereid_cdrid_mscrm.accountbase",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=last_data_date, 
                column_name_data_date="transactions_local_creation_date", 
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
    spark.catalog.dropTempView("vRetencionesDepositos")

    spark.catalog.dropTempView("vRetencionesDepositos_addnodes")
    spark.catalog.dropTempView("vRetencionesDepositos_addcustomercard")
    spark.catalog.dropTempView("vRetencionesDepositos_addterminal")
    spark.catalog.dropTempView("vRetencionesDepositos_addcontact")
    spark.catalog.dropTempView("vRetencionesDepositos_addhall")
    spark.catalog.dropTempView("vRetencionesDepositos_addpartnership")
    spark.catalog.dropTempView("vRetencionesDepositos_addcache_tarjeta")
    spark.catalog.dropTempView("vRetencionesDepositos_addnum_folio")
    spark.catalog.dropTempView("vRetencionesDepositosFinal")

except Exception as e:
    log.warning(f"Warning limpiando: {e}")

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
