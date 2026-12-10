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

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# DBTITLE 1,Parameters configuration
# # Creating widgets for leveraging parameters, and printing the parameters
# dbutils.widgets.text("DATE_INI", '', "DATE_INI")
# dbutils.widgets.text("DATE_FIN", '', "DATE_FIN")
# dbutils.widgets.dropdown("MODE", "Full", ["Incremental", "Full", "ByDate"])
# dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
# # Widgets de rango inyectados normalmente por el task calculate_range
# # Para ejecución manual: start_date vacío = Full load desde 1900-01-01
# dbutils.widgets.text("start_date", "", "start_date")
# dbutils.widgets.text("end_date", "2026-06-30 23:59:59", "end_date")
# #dbutils.widgets.removeAll()

# COMMAND ----------

LICENSE = dbutils.widgets.get("LICENSE") 
MODE = dbutils.widgets.get("MODE")

SYSTEM = None
if LICENSE == "victoria":
    SYSTEM = 2 
elif LICENSE == "madrid":
    SYSTEM = 3
elif LICENSE == "valencia":
    SYSTEM = 1
else:
    raise ValueError(f"Unknown LICENSE: {LICENSE}")

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"  # Catálogo de origen 
SRC_SCHEMA= f"{LICENSE}_paymentservice" # Esquema de origen
SRC_TABLE= "transactions"
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
# DST_CATALOG= f"qa_silver_staging"  # Catálogo de destino
DST_SCHEMA= "bgt" # Esquema de destino

DST_TABLE_1 = f"bgt_sports_shop_hall_transactions_{LICENSE}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME_1= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_1}"

DST_TABLE_2 = f"bgt_sports_shop_ticket_transactions_{LICENSE}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME_2= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_2}"

DST_TABLE_3 = f"bgt_sports_shop_transactions_{LICENSE}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME_3= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_3}"

LST_KEY_1 =["transactions_id","src_system_id","bgt_nodes_id"]
LST_KEY_2 =["transactions_id","src_system_id","bgt_nodes_id","bet_ticket_id"]
LST_KEY_3 =["transactions_id","src_system_id","bgt_nodes_id"]


DYNAMICS_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de dynamics


#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"




spark.conf.set("spark.databricks.io.cache.enabled", "true")
#spark.conf.get("spark.databricks.io.cache.enabled")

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
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXIST CHECK_POINT CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN OR ALREDY EXIST")
except Exception as ex:
    log.error(f"IN CREATE TABLE CHECK_POINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"MODE = {MODE}")
        log.info(f"GET LAST VALUE FOR {DST_FULL_TABLE_NAME_3} IN CHECKPOINT AS START DATE")

        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE_3}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date

        START_DATE = str(last_checkpoint_value)

        log.info(f"GET LAST VALUE PRESENT IN {SRC_FULL_TABLE_NAME} AS END DATE")

        END_DATE = spark.sql(f"""
            SELECT MAX(t_CreationDate) as max_date FROM {SRC_FULL_TABLE_NAME} 
            WHERE t_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
        """).first().max_date

    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        START_DATE = None
        END_DATE = None
        if DATE_INI_str and DATE_FIN_str and DATE_INI_str != 'null' and DATE_FIN_str != 'null':
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA FROM {START_DATE} TO {END_DATE}")
        else:
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")

    else:  # Full Mode
        log.info(f"MODE = {MODE}")
        START_DATE = '1900-01-01'

        END_DATE = spark.sql(f"""
            SELECT MAX(t_CreationDate) as max_date FROM {SRC_FULL_TABLE_NAME}
        """).first().max_date

        END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())

    log.info(f"MODE={MODE} START_DATE={START_DATE} END_DATE={END_DATE}")
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Temp Tables Setup
# MAGIC Identificador único por ejecución para aislar tablas temp entre runs concurrentes.
# MAGIC Las tablas viven en `{catalog}.etl` y se borran en el `finally` final.

# COMMAND ----------

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
try:
    RUN_ID = ctx.taskRunId().get()
except Exception:
    import uuid
    RUN_ID = uuid.uuid4().hex[:12]

TMP_SCHEMA = f"{DST_CATALOG}.etl"
TMP = f"{TMP_SCHEMA}.aux_bgt_sports_shop_{LICENSE}_{RUN_ID}"
TMP_STEPS = ("step_1", "step_2_A", "step_2_B", "step_2_final", "step_2_BgtTaxId", "step_3_A", "step_3_B", "step_3_C", "step_3_final")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TMP_SCHEMA}")
log.info(f"Temp tables prefix: {TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Step 1 View

# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_1")
    step_1_query = f"""

        select distinct
            t.t_TransactionsId
            ,t.t_CreationDate as TransactionUtcDate
            ,t.t_TransactionTypesNr
            ,t.t_BetTicketsNr
            ,j.j_DebitAccountNr
            ,j.j_CreditAccountNr
            ,j.j_BalanceParam1
            ,j.j_BalanceParam2
            ,j.j_Amount
            ,t.t_Amount3
            ,t.t_Amount4
            ,t.t_Comment
            ,j.j_DebitBalance
            ,j.j_CreditBalance
            ,t.t_NodesNr2
            ,t.t_NodesNr3
            ,{SYSTEM} as IdSistema
            ,ad.a_AccountNamesNr as debit_a_AccountNamesNr
            ,ad.a_NodesNr as debit_a_NodesNr
            ,ac.a_AccountNamesNr as credit_a_AccountNamesNr
            ,ac.a_NodesNr as credit_a_NodesNr
        from {SRC_CATALOG}.{LICENSE}_paymentservice.journalentries j
        join {SRC_FULL_TABLE_NAME} t
        on (j_TransactionsNr = t_TransactionsId)
        left join {SRC_CATALOG}.{SRC_SCHEMA}.accounts ad
        on (j.j_DebitAccountNr = ad.a_AccountsId)
        left join {SRC_CATALOG}.{SRC_SCHEMA}.accounts ac
        on (j.j_CreditAccountNr = ac.a_AccountsId)
        where j_StatusNr = 100001
        and t.t_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
        and t.t_CreationDate <= CAST('{END_DATE}' AS TIMESTAMP)

        """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_1 AS " + step_1_query)
    log.info(f"{TMP}_step_1 created")

except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_1 --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Step 2 Views

# COMMAND ----------

# MAGIC %md
# MAGIC **CDR_Code**

# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_2_A")
    step_2_A_query = f"""
        --Victoria_TransaccionesShopPaso2_TransactionIdRef_Corrections
        SELECT IdSistema,
        TRY_CAST(CASE WHEN charindex(' ',LTRIM(UPPER(
        CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING)
        WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
        ELSE NULL END
        ))) <> 0 
        THEN replace(RTRIM(CAST(substring(LTRIM(UPPER(
        CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING)
        WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
        ELSE NULL END)),1,charindex(' ',LTRIM(UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING)
        WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
        ELSE NULL END)))) AS STRING)),'Ý','Y')
        ELSE CAST(replace(LTRIM(UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING)
        WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
        ELSE NULL END)),'Ý','Y') AS STRING) END AS BIGINT)
        AS TransactionsId_Ref
        ,t_Comment

        FROM {TMP}_step_1 p1
        where (charindex('Siebel ID:',t_Comment) <> 0 OR charindex('Transaction ID:',t_Comment) <> 0 OR charindex('Dynamics ID:',t_Comment) <> 0 OR charindex('CDRID:',t_Comment) <> 0)
        and (charindex('CAS-',t_Comment) <> 0 and charindex('corrección',t_Comment) <> 0)


    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_2_A AS " + step_2_A_query)
    log.info(f"{TMP}_step_2_A created")
except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_2_A --> {ex}")
    raise ex

# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_2_B")
    step_2_B_query = f"""
    --Victoria_TransaccionesShopPaso2_TransactionsCrdCode

    SELECT
    replace(LTRIM(UPPER(CASE WHEN charindex('Siebel ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,len('Siebel ID:')+1,len(p1.t_Comment)-len('Siebel ID:')) AS STRING)
    WHEN charindex('Transaction ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,charindex('Transaction ID:',p1.t_Comment)+len('Transaction ID:')+1,7) AS STRING)
    WHEN charindex('Dynamics ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,len('Dynamics ID:')+1,len(p1.t_Comment)-len('Dynamics ID:')) AS STRING)
    
    WHEN charindex('CDRID:',p1.t_Comment) <> 0 AND LEN(LTRIM(substring(p1.t_Comment,7,len(p1.t_Comment)))) > 0 AND charindex('(',p1.t_Comment) = 0 THEN 
    TRIM(CAST(substring(p1.t_Comment,len('CDRID:')+1,len(p1.t_Comment)-len('CDRID:')) AS STRING))
    WHEN charindex('CDRID:',p1.t_Comment) <> 0 AND LEN(LTRIM(substring(p1.t_Comment,7,len(p1.t_Comment)))) > 0 AND charindex('(',p1.t_Comment) <> 0 THEN
    TRIM(CAST(substring(p1.t_Comment,len('CDRID:')+1,charindex('(',p1.t_Comment)-len('CDRID:')-1) AS STRING))

    ELSE NULL END)),'Ý','Y') AS CDR_code
    ,t.TransactionsId_Ref AS TransactionsId

    FROM {SRC_FULL_TABLE_NAME} p1 
    JOIN {TMP}_step_2_A t
    ON( p1.t_TransactionsId = t.TransactionsId_Ref)

    UNION ALL

    SELECT DISTINCT
    replace(LTRIM(UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING)
    WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
    WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)

    WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) = 0 THEN 
    TRIM(CAST(substring(t_Comment,len('CDRID:')+1,len(t_Comment)-len('CDRID:')) AS STRING))
    WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) <> 0 THEN
    TRIM(CAST(substring(t_Comment,len('CDRID:')+1,charindex('(',t_Comment)-len('CDRID:')-1) AS STRING))

    ELSE NULL END)),'Ý','Y') AS CDR_code
    ,p1.t_TransactionsId AS TransactionsId 

    FROM {TMP}_step_1 p1 
    WHERE (charindex('Siebel ID:',t_Comment) <> 0 OR charindex('Transaction ID:',t_Comment) <> 0 OR charindex('Dynamics ID:',t_Comment) <> 0 OR charindex('CDRID:',t_Comment) <> 0)


    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_2_B AS " + step_2_B_query)
    log.info(f"{TMP}_step_2_B created")
except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_2_B --> {ex}")
    raise ex

# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_2_final")
    step_2_final_query = f"""
    /*Transacciones del CRM que tiene una referencia a otra transaccion donde almacena el ID de CDRID*/

    SELECT DISTINCT
    cast(t.cdr_code as STRING) as SiebelId,
    c.cdr_playernodeid as ContactoNodoId,

    sr.src_system_id as SistemaId 

    FROM {DYNAMICS_CATALOG}.codereid_cdrid_mscrm.cdr_transactionbase t 

    inner join {DYNAMICS_CATALOG}.codereid_cdrid_mscrm.contactbase c 
    on ( t.cdr_TranactionId = c.ContactId ) 

    inner join {DYNAMICS_CATALOG}.codereid_cdrid_mscrm.iav_partnerbase p  
    on (c.cdr_partnerid = p.iav_partnerId) 

    inner join {DYNAMICS_CATALOG}.codereid_cdrid_mscrm.iav_sistemabase s 
    on(p.iav_sistemaId = s.iav_sistemaId) 

    inner join {DST_CATALOG}.config.system_root sr 

    on(sr.src_system_dyn_cdr_id = s.iav_sistemaId)  
    inner join (SELECT CASE WHEN charindex(' ',CDR_code) <> 0 THEN CAST(RTRIM(substring(CDR_code,1,charindex(' ',CDR_code))) AS STRING) ELSE CDR_code END AS CDR_code

    FROM {TMP}_step_2_B 
    ) ts
    ON (t.cdr_code = ts.CDR_code)
    WHERE p.iav_clave = 'NAC_OL'

    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_2_final AS " + step_2_final_query)
    log.info(f"{TMP}_step_2_final created")
except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_2_final --> {ex}")
    raise ex

# COMMAND ----------

# Cleanup intermediate temp tables (early space release; final cleanup also covers them)
log.info("Dropping intermediate temp tables step_2_A, step_2_B")
for _step in ("step_2_A", "step_2_B"):
    try:
        spark.sql(f"DROP TABLE IF EXISTS {TMP}_{_step}")
    except Exception as e:
        log.warning(f"Could not drop {TMP}_{_step}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC **BgtTaxId**

# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_2_BgtTaxId")
    step_2_BgtTaxId_query = f"""

	/* Transacciones con BgtTaxId */
	select IdSistema, p2.BgtTransactionId as TransactionId, p1.t_TransactionsId as BgtRefTaxId, p1.debit_a_NodesNr as BgtRefNodesNr, n.bgt_node_types_cd as BgtRefCodTipoNodoNr, cast(n.bgt_node_type_name as varchar(30)) as BgtRefNodoTipo
	from {TMP}_step_1 p1  join
	{DST_CATALOG}.bgt.active_nodes_bgt n  on(p1.debit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) join
	(select 
	t_TransactionsId as BgtTransactionId, TRY_CAST( 
	(CASE WHEN charindex('BgtTaxId:',p2.t_Comment) <> 0 AND LEN(LTRIM(substring(p2.t_Comment,7,len(p2.t_Comment)))) > 0 THEN 
	CAST(substring(p2.t_Comment,len('BgtTaxId:')+1,len(p2.t_Comment)-len('BgtTaxId:')) AS STRING)
	else null end) as bigint) as BgtTaxId 
	from {TMP}_step_1 p2  
	where p2.t_BetTicketsNr = -1
	and charindex('BgtTaxId:',p2.t_Comment) <> 0 ) p2
	on( p1.t_TransactionsId = p2.BgtTaxId )
	where p1.debit_a_AccountNamesNr = 1

	union

	select IdSistema,p2.BgtTransactionId as TransactionId, p1.t_TransactionsId as BgtRefTaxId, p1.credit_a_NodesNr as BgtRefNodesNr, n.bgt_node_types_cd as BgtRefCodTipoNodoNr, cast(n.bgt_node_type_name as String) as BgtRefNodoTipo 
	from {TMP}_step_1 p1  join
	{DST_CATALOG}.bgt.active_nodes_bgt n  on(p1.credit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) join
	(select 
	t_TransactionsId as BgtTransactionId, TRY_CAST( 
	(CASE WHEN charindex('BgtTaxId:',p2.t_Comment) <> 0 AND LEN(LTRIM(substring(p2.t_Comment,7,len(p2.t_Comment)))) > 0 THEN 
	CAST(substring(p2.t_Comment,len('BgtTaxId:')+1,len(p2.t_Comment)-len('BgtTaxId:')) AS STRING)
	else null end) as bigint) as BgtTaxId 
	from {TMP}_step_1 p2  
	where p2.t_BetTicketsNr = -1
	and charindex('BgtTaxId:',p2.t_Comment) <> 0 ) p2
	on( p1.t_TransactionsId = p2.BgtTaxId )
	where p1.credit_a_AccountNamesNr = 1

	union

	/* Taxes withdraws */
	select IdSistema,p2.BgtTaxId as TransactionId, p1.t_TransactionsId as BgtRefTaxId, p1.debit_a_NodesNr as BgtRefNodesNr, n.bgt_node_types_cd as BgtRefCodTipoNodoNr, cast(n.bgt_node_type_name as STRING) as BgtRefNodoTipo
	from {TMP}_step_1 p1  join
	{DST_CATALOG}.bgt.active_nodes_bgt n  on(p1.debit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) join
	(select 
	t_TransactionsId as BgtTransactionId, TRY_CAST( 
	(CASE WHEN charindex('BgtTaxId:',p2.t_Comment) <> 0 AND LEN(LTRIM(substring(p2.t_Comment,7,len(p2.t_Comment)))) > 0 THEN 
	CAST(substring(p2.t_Comment,len('BgtTaxId:')+1,len(p2.t_Comment)-len('BgtTaxId:')) AS STRING)
	else null end) as bigint) as BgtTaxId 
	from {TMP}_step_1 p2  
	where p2.t_BetTicketsNr = -1
	and charindex('BgtTaxId:',p2.t_Comment) <> 0 ) p2
	on( p1.t_TransactionsId = p2.BgtTransactionId )
	where n.bgt_node_types_cd <> 10111
	and p1.debit_a_AccountNamesNr = 36

	union

	select IdSistema,p2.BgtTaxId as TransactionId, p1.t_TransactionsId as BgtRefTaxId, p1.credit_a_NodesNr as BgtRefNodesNr, n.bgt_node_types_cd as BgtRefCodTipoNodoNr, cast(n.bgt_node_type_name as STRING) as BgtRefNodoTipo 
	from {TMP}_step_1 p1  join
	{DST_CATALOG}.bgt.active_nodes_bgt n  on(p1.credit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) join
	(select 
	t_TransactionsId as BgtTransactionId, TRY_CAST( 
	(CASE WHEN charindex('BgtTaxId:',p2.t_Comment) <> 0 AND LEN(LTRIM(substring(p2.t_Comment,7,len(p2.t_Comment)))) > 0 THEN 
	CAST(substring(p2.t_Comment,len('BgtTaxId:')+1,len(p2.t_Comment)-len('BgtTaxId:')) AS STRING)
	else null end) as bigint) as BgtTaxId 
	from {TMP}_step_1 p2  
	where p2.t_BetTicketsNr = -1
	and charindex('BgtTaxId:',p2.t_Comment) <> 0 ) p2
	on( p1.t_TransactionsId = p2.BgtTransactionId )
	where n.bgt_node_types_cd <> 10111
	and p1.credit_a_AccountNamesNr = 36

	UNION

	/*Transacciones de Taxes withdraw: Buscar Transaccion Ref de tipo Pago Saldos*/
	SELECT 
		p1.IdSistema,
		p1.t_TransactionsId AS TransactionId,
		t.t_TransactionsId AS BgtRefTaxId,
		t.BgtRefNodesNr,
		t.BgtRefCodTipoNodoNr,
		t.BgtRefNodoTipo
	FROM {TMP}_step_1 p1
	JOIN {DST_CATALOG}.bgt.active_nodes_bgt n
		ON (p1.debit_a_NodesNr = n.bgt_nodes_id AND n.src_system_id = {SYSTEM} AND n.is_test = false)
	LEFT JOIN (
			SELECT
				aux.t_TransactionsId,
				aux.debit_a_NodesNr AS BgtRefNodesNr,
				n2.bgt_node_types_cd AS BgtRefCodTipoNodoNr,
				CAST(n2.bgt_node_type_name AS STRING) AS BgtRefNodoTipo,
				aux.t_TransactionsId AS aux_TransactionsId,
				aux_ref.p1_TransactionsId,
				ROW_NUMBER() OVER (
					PARTITION BY aux_ref.p1_TransactionsId
					ORDER BY aux.t_TransactionsId DESC
				) AS rn
			FROM {TMP}_step_1 aux
			JOIN {DST_CATALOG}.bgt.active_nodes_bgt n2
				ON (aux.debit_a_NodesNr = n2.bgt_nodes_id AND n2.src_system_id = {SYSTEM} AND n2.is_test = false)
			JOIN (
				SELECT
					p1.t_TransactionsId AS p1_TransactionsId,
					p1.t_TransactionsId - 10 AS min_id,
					p1.t_TransactionsId AS max_id
				FROM {TMP}_step_1 p1
			) aux_ref
				ON aux.t_TransactionsId < aux_ref.p1_TransactionsId
					AND aux.t_TransactionsId >= aux_ref.min_id
			WHERE aux.t_TransactionTypesNr = 2008
				AND aux.debit_a_AccountNamesNr = 1
				AND CHARINDEX('Taxes withdraw', aux.t_Comment) <> 0
	) t
		ON p1.t_TransactionsId = t.p1_TransactionsId AND t.rn = 1
	WHERE p1.t_TransactionTypesNr = 62
		AND p1.debit_a_AccountNamesNr = 1

	UNION

	/*Transacciones de Pago Saldos: Buscar Transaccion Ref de tipo Taxes withdraw*/
	SELECT 
	p1.IdSistema,
	p1.t_TransactionsId AS TransactionId,
	t.t_TransactionsId AS BgtRefTaxId,
	t.BgtRefNodesNr,
	t.BgtRefCodTipoNodoNr,
	t.BgtRefNodoTipo
	FROM {TMP}_step_1 p1
	JOIN {DST_CATALOG}.bgt.active_nodes_bgt n
	ON (p1.debit_a_NodesNr = n.bgt_nodes_id AND n.src_system_id = {SYSTEM} AND n.is_test = false)
	LEFT JOIN (
		SELECT
		aux.t_TransactionsId,
		aux.debit_a_NodesNr AS BgtRefNodesNr,
		n2.bgt_node_types_cd AS BgtRefCodTipoNodoNr,
		CAST(n2.bgt_node_type_name AS STRING) AS BgtRefNodoTipo,
		aux_ref.p1_TransactionsId,
		ROW_NUMBER() OVER (
			PARTITION BY aux_ref.p1_TransactionsId
			ORDER BY aux.t_TransactionsId ASC
		) AS rn
		FROM {TMP}_step_1 aux
		JOIN {DST_CATALOG}.bgt.active_nodes_bgt n2
		ON (aux.debit_a_NodesNr = n2.bgt_nodes_id AND n2.src_system_id = {SYSTEM} AND n2.is_test = false)
		JOIN (
		SELECT
			p1.t_TransactionsId AS p1_TransactionsId,
			p1.t_TransactionsId + 10 AS max_id,
			p1.t_TransactionsId AS min_id
		FROM {TMP}_step_1 p1
		) aux_ref
		ON aux.t_TransactionsId > aux_ref.p1_TransactionsId
			AND aux.t_TransactionsId <= aux_ref.max_id
		WHERE aux.t_TransactionTypesNr = 62
	) t
	ON p1.t_TransactionsId = t.p1_TransactionsId AND t.rn = 1
	WHERE p1.t_TransactionTypesNr = 2008
	AND p1.debit_a_AccountNamesNr = 1
	AND CHARINDEX('Taxes withdraw', p1.t_Comment) <> 0
	AND t.BgtRefCodTipoNodoNr <> 10111

	UNION

	-- 28/05/2025 Pablo Martinez  Se incluye busqueda de nodos de referencia para retenciones sobre depósitos. BAUBIAADD-2560

	/* Transacciones con Taxes deposit from */
	select IdSistema,p2.BgtTransactionId as TransactionId, p1.t_TransactionsId as BgtRefTaxId, p1.credit_a_NodesNr as BgtRefNodesNr, n.bgt_node_types_cd as BgtRefCodTipoNodoNr, cast(n.bgt_node_type_name as STRING) as BgtRefNodoTipo 
	from {TMP}_step_1 p1  join
	{DST_CATALOG}.bgt.active_nodes_bgt n  on(p1.credit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) join
	(select 
	t_TransactionsId as BgtTransactionId, TRY_CAST( 
	(CASE WHEN charindex('Taxes deposit from',p2.t_Comment) <> 0 AND LEN(LTRIM(substring(p2.t_Comment,7,len(p2.t_Comment)))) > 0 THEN 
	CAST(substring(p2.t_Comment,len('Taxes deposit from')+1,len(p2.t_Comment)-len('Taxes deposit from')) AS STRING)
	else null end) as bigint) as BgtTaxId 
	from {TMP}_step_1 p2  
	where p2.t_BetTicketsNr = -1
	and p2.t_TransactionTypesNr = 2008
	and p2.debit_a_AccountNamesNr = 1
	and charindex('Taxes deposit from',p2.t_Comment) <> 0 
	) p2
	on( p1.t_TransactionsId = p2.BgtTaxId )
	where p1.t_TransactionTypesNr = 61
	and p1.credit_a_AccountNamesNr = 36
	and n.bgt_node_types_cd <> 10111


    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_2_BgtTaxId AS " + step_2_BgtTaxId_query)
    log.info(f"{TMP}_step_2_BgtTaxId created")
except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_2_BgtTaxId --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Step 3 Views

# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_3_A")

    step_3_A_query = f"""

    select
    p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,sum(p1.Amount) as Amount
    ,sum(p1.c_Amount) as c_Amount
    ,sum(p1.d_Amount) as d_Amount
    ,sum(p1.t_Amount3) as t_Amount3 
    ,sum(p1.t_Amount4) as t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.a_NodesNr
    ,p1.CodTipoNodoNr 
    ,p1.NodoTipo 
    ,p1.node_root_bgt_id 
    ,p1.a_AccountNamesNr
    ,cast(null as BIGINT) as j_DebitBalance	
    ,cast(null as BIGINT) as j_CreditBalance
    ,p1.SiebelId
    ,p1.CdrId
    ,tr.t_NodesNr2
    ,tr.CodTipoNodoNr2
    ,tr.NodoTipo2
    ,p1.CdrId_Flag
    ,COALESCE(p1.SiebelId,p1.CdrId) AS CDR_Code
    ,cast(NULL as STRING) as DynTrxCode
    ,cast(NULL as STRING) as BetId
    ,cast(NULL as STRING) as DrawDeposit
    ,cast(NULL as STRING) as TaxesWithdraw
    ,cast(NULL as STRING) as BgtTaxId
    ,cast(0 as INTEGER) as NegativeBalanceAdjustmentFlag
    ,cast(NULL as STRING) as TaxDepositId
    from
    (
    /* Metricas a nivel de tarjeta */
    select
    p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,-p1.j_Amount as Amount
    , 0 as c_Amount
    ,-p1.j_Amount as d_Amount
    ,p1.t_Amount3
    ,p1.t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.debit_a_NodesNr as a_NodesNr
    ,n.bgt_node_types_cd as CodTipoNodoNr 
    ,cast(n.bgt_node_type_name as STRING) as NodoTipo  
    ,n.node_root_bgt_id 
    ,p1.debit_a_AccountNamesNr as a_AccountNamesNr
    ,UPPER(CASE WHEN charindex('Siebel ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,len('Siebel ID:')+1,len(p1.t_Comment)-len('Siebel ID:')) AS STRING) 
        WHEN charindex('Transaction ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,charindex('Transaction ID:',p1.t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,len('Dynamics ID:')+1,len(p1.t_Comment)-len('Dynamics ID:')) AS STRING)
    ELSE NULL END) AS SiebelId

    ,CASE WHEN charindex('CDRID:',p1.t_Comment) <> 0 AND LEN(LTRIM(substring(p1.t_Comment,7,len(p1.t_Comment)))) > 0 AND charindex('(',p1.t_Comment) = 0 THEN 
    TRIM(CAST(substring(p1.t_Comment,len('CDRID:')+1,len(p1.t_Comment)-len('CDRID:')) AS STRING))
        WHEN charindex('CDRID:',p1.t_Comment) <> 0 AND LEN(LTRIM(substring(p1.t_Comment,7,len(p1.t_Comment)))) > 0 AND charindex('(',p1.t_Comment) <> 0 THEN
    TRIM(CAST(substring(p1.t_Comment,len('CDRID:')+1,charindex('(',p1.t_Comment)-len('CDRID:')-1) AS STRING))
    else null end as CdrId

    ,cast(CASE WHEN charindex('CDRID:',p1.t_Comment) <> 0  or charindex('Dynamics ID:',p1.t_Comment) <> 0 THEN 1 ELSE 0 END as INTEGER) as CdrId_Flag

    from {TMP}_step_1 p1  
        join {DST_CATALOG}.bgt.active_nodes_bgt n 
        on(p1.debit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) 
    where p1.debit_a_AccountNamesNr in (1,4,5,6,7,8,11,12,15,16,17,18,19,21,22,24,25,27,28,29,31,32,33,34,35,36,39,42,44,45,400,1020,1021,1022,1023,2701,2704,2705,4100,4101,4102,4103)
        and n.src_system_id = {SYSTEM}
        and p1.t_BetTicketsNr > 0
        and n.bgt_node_type_name = 'CustomerCards'  
    union all

    select
    p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,p1.j_Amount as Amount
    ,p1.j_Amount as c_Amount
    ,0 as d_Amount
    ,p1.t_Amount3
    ,p1.t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.credit_a_NodesNr as a_NodesNr
    ,n.bgt_node_types_cd as CodTipoNodoNr 
    ,cast(n.bgt_node_type_name as STRING) as NodoTipo  
    ,n.node_root_bgt_id     
    ,p1.credit_a_AccountNamesNr as a_AccountNamesNr
    ,UPPER(CASE WHEN charindex('Siebel ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,len('Siebel ID:')+1,len(p1.t_Comment)-len('Siebel ID:')) AS STRING)
        WHEN charindex('Transaction ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,charindex('Transaction ID:',p1.t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',p1.t_Comment) <> 0 THEN CAST(substring(p1.t_Comment,len('Dynamics ID:')+1,len(p1.t_Comment)-len('Dynamics ID:')) AS STRING)
    ELSE NULL END) AS SiebelId

    ,CASE WHEN charindex('CDRID:',p1.t_Comment) <> 0 AND LEN(LTRIM(substring(p1.t_Comment,7,len(p1.t_Comment)))) > 0 AND charindex('(',p1.t_Comment) = 0 THEN 
    TRIM(CAST(substring(p1.t_Comment,len('CDRID:')+1,len(p1.t_Comment)-len('CDRID:')) AS STRING))
        WHEN charindex('CDRID:',p1.t_Comment) <> 0 AND LEN(LTRIM(substring(p1.t_Comment,7,len(p1.t_Comment)))) > 0 AND charindex('(',p1.t_Comment) <> 0 THEN
    TRIM(CAST(substring(p1.t_Comment,len('CDRID:')+1,charindex('(',p1.t_Comment)-len('CDRID:')-1) AS STRING))
    else null end as CdrId

    ,cast(CASE WHEN charindex('CDRID:',p1.t_Comment) <> 0  or charindex('Dynamics ID:',p1.t_Comment) <> 0 THEN 1 ELSE 0 END as INTEGER) as CdrId_Flag
    from {TMP}_step_1 p1  
        join {DST_CATALOG}.bgt.active_nodes_bgt n 
        on(p1.credit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) 
    where p1.credit_a_AccountNamesNr in (1,4,5,6,7,8,11,12,15,16,17,18,19,21,22,24,25,27,28,29,31,32,33,34,35,36,39,42,44,45,400,1020,1021,1022,1023,2701,2704,2705,4100,4101,4102,4103)
        and n.src_system_id = {SYSTEM} 
        and p1.t_BetTicketsNr > 0
        and n.bgt_node_type_name = 'CustomerCards'  
    ) p1
    -- Nodo Reasignación: Nodo2 (primer match por t_TransactionsId, precalculado una sola vez con ROW_NUMBER en vez de LATERAL correlacionado)
    LEFT JOIN (
        select ranked.t_BetTicketsNr, ranked.t_NodesNr2, ranked.CodTipoNodoNr2, ranked.NodoTipo2
        from (
            select t2.t_TransactionsId
                ,t2.t_BetTicketsNr
                ,t2.t_NodesNr2
                ,n.bgt_node_types_cd as CodTipoNodoNr2
                ,cast(n.bgt_node_type_name as STRING) as NodoTipo2
                ,ROW_NUMBER() OVER (PARTITION BY t2.t_BetTicketsNr ORDER BY t2.t_TransactionsId) as rn
            from {SRC_FULL_TABLE_NAME} t2
            join {DST_CATALOG}.bgt.active_nodes_bgt n
            on(t2.t_NodesNr2 = n.bgt_nodes_id AND n.is_test = false AND n.src_system_id = {SYSTEM})
            where t2.t_TransactionTypesNr in (100,101)
            and t2.t_NodesNr2 <> 0
        ) ranked
        where ranked.rn = 1
    ) tr
    on (tr.t_BetTicketsNr = p1.t_BetTicketsNr)
    -- Las tarjetas NO pueden tener Nodo2 igual al Nodo1, debe de ser un terminal
    where tr.t_NodesNr2 != p1.a_NodesNr and tr.t_NodesNr2 IS NOT NULL
    group by 
    p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.a_NodesNr
    ,p1.CodTipoNodoNr
    ,p1.NodoTipo
    ,p1.node_root_bgt_id
    ,p1.a_AccountNamesNr
    ,p1.SiebelId
    ,p1.CdrId
    ,tr.t_NodesNr2
    ,tr.CodTipoNodoNr2
    ,tr.NodoTipo2
    ,p1.CdrId_Flag

    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_3_A AS " + step_3_A_query)
    log.info(f"{TMP}_step_3_A created")

except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_3_A --> {ex}")
    raise ex

# COMMAND ----------

# DBTITLE 1,Cell 26
try:
    log.info(f"Building {TMP}_step_3_B")
    step_3_B_query = f"""
        select
        t.t_TransactionsId
        ,t.t_BetTicketsNr
        ,t.t_TransactionTypesNr
        ,t.j_BalanceParam1
        ,t.j_BalanceParam2
        ,sum(t.Amount) as Amount
        ,sum(t.c_Amount) as c_Amount
        ,sum(t.d_Amount) as d_Amount
        ,sum(t.t_Amount3) as t_Amount3 
        ,sum(t.t_Amount4) as t_Amount4
        ,t.t_Comment
        ,t.TransactionUtcDate
        ,t.IdSistema
        ,t.a_NodesNr
        ,t.CodTipoNodoNr
        ,t.NodoTipo
        ,t.node_root_bgt_id
        ,t.a_AccountNamesNr
        ,cast(null as BIGINT) as j_DebitBalance	
        ,cast(null as BIGINT) as j_CreditBalance 
        ,t.SiebelId
        ,t.CdrId
        ,t.t_NodesNr2
        ,t.CodTipoNodoNr2
        ,t.NodoTipo2
        ,t.CdrId_Flag 
        ,COALESCE(t.SiebelId,t.CdrId) AS CDR_Code
        from 
        (
        /* Metricas a nivel de terminal o sala*/
        select p1.t_TransactionsId
        ,p1.t_BetTicketsNr
        ,p1.t_TransactionTypesNr
        ,p1.j_BalanceParam1
        ,p1.j_BalanceParam2
        ,-p1.j_Amount as Amount
        , 0 as c_Amount
        ,-p1.j_Amount as d_Amount
        ,p1.t_Amount3
        ,p1.t_Amount4
        ,p1.t_Comment
        ,p1.TransactionUtcDate
        ,p1.IdSistema
        ,p1.debit_a_NodesNr as a_NodesNr
        ,n.bgt_node_types_cd as CodTipoNodoNr 
        ,cast(n.bgt_node_type_name as STRING) as NodoTipo 
        ,p1.debit_a_NodesNr AS t_NodesNr2
        ,n.bgt_node_types_cd as CodTipoNodoNr2 
        ,cast(n.bgt_node_type_name as STRING) as NodoTipo2
        ,n.node_root_bgt_id
        ,p1.debit_a_AccountNamesNr as a_AccountNamesNr

        ,UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING) 
        WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
        ELSE NULL END) AS SiebelId

        ,CASE WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) = 0 THEN 
        TRIM(CAST(substring(t_Comment,len('CDRID:')+1,len(t_Comment)-len('CDRID:')) AS STRING))
        WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) <> 0 THEN
        TRIM(CAST(substring(t_Comment,len('CDRID:')+1,charindex('(',t_Comment)-len('CDRID:')-1) AS STRING))
        else null end as CdrId

        ,cast(CASE WHEN charindex('CDRID:',t_Comment) <> 0 or charindex('Dynamics ID:',t_Comment) <> 0  THEN 1 ELSE 0 END as INTEGER) as CdrId_Flag

        from {TMP}_step_1 p1   
        join {DST_CATALOG}.bgt.active_nodes_bgt n 
        on(p1.debit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) 
        where p1.debit_a_AccountNamesNr in (1,4,5,6,7,8,11,12,15,16,17,18,19,21,22,24,25,27,28,29,31,32,33,34,35,36,39,42,44,45,400,1020,1021,1022,1023,2701,2704,2705,4100,4101,4102,4103) 
        and n.src_system_id = {SYSTEM}   
        and p1.t_BetTicketsNr > 0
        and n.bgt_node_type_name  <>  'CustomerCards' 

        union all

        select p1.t_TransactionsId
        ,p1.t_BetTicketsNr
        ,p1.t_TransactionTypesNr
        ,p1.j_BalanceParam1
        ,p1.j_BalanceParam2
        ,p1.j_Amount as Amount
        ,p1.j_Amount as c_Amount
        ,0 as d_Amount
        ,p1.t_Amount3
        ,p1.t_Amount4
        ,p1.t_Comment
        ,p1.TransactionUtcDate
        ,p1.IdSistema
        ,p1.credit_a_NodesNr as a_NodesNr
        ,n.bgt_node_types_cd as CodTipoNodoNr 
        ,cast(n.bgt_node_type_name as STRING) as NodoTipo 
        ,p1.credit_a_NodesNr AS t_NodesNr2
        ,n.bgt_node_types_cd as CodTipoNodoNr2 
        ,cast(n.bgt_node_type_name as STRING) as NodoTipo2
        ,n.node_root_bgt_id
        ,p1.credit_a_AccountNamesNr as a_AccountNamesNr
        ,UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING)
        WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
        WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
        ELSE NULL END) AS SiebelId

        ,CASE WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) = 0 THEN 
        TRIM(CAST(substring(t_Comment,len('CDRID:')+1,len(t_Comment)-len('CDRID:')) AS STRING))
        WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) <> 0 THEN
        TRIM(CAST(substring(t_Comment,len('CDRID:')+1,charindex('(',t_Comment)-len('CDRID:')-1) AS STRING))
        else null end as CdrId

        ,cast(CASE WHEN charindex('CDRID:',t_Comment) <> 0 or charindex('Dynamics ID:',t_Comment) <> 0  THEN 1 ELSE 0 END as INTEGER) as CdrId_Flag

        from {TMP}_step_1 p1  
        join {DST_CATALOG}.bgt.active_nodes_bgt n 
        on(p1.credit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) 
        where p1.credit_a_AccountNamesNr in (1,4,5,6,7,8,11,12,15,16,17,18,19,21,22,24,25,27,28,29,31,32,33,34,35,36,39,42,44,45,400,1020,1021,1022,1023,2701,2704,2705,4100,4101,4102,4103)
        and n.src_system_id = {SYSTEM} 
        and p1.t_BetTicketsNr > 0
        and n.bgt_node_type_name  <>  'CustomerCards' 

        union all

        /* Metricas a nivel de licencia - Folder */
        select p1.t_TransactionsId
        ,p1.t_BetTicketsNr
        ,p1.t_TransactionTypesNr
        ,p1.j_BalanceParam1
        ,p1.j_BalanceParam2
        ,-p1.j_Amount as Amount
        , 0 as c_Amount
        ,-p1.j_Amount as d_Amount
        ,p1.t_Amount3
        ,p1.t_Amount4
        ,p1.t_Comment
        ,p1.TransactionUtcDate
        ,p1.IdSistema
        ,p1.debit_a_NodesNr as a_NodesNr
        ,101 as CodTipoNodoNr
        ,cast('LicenciaFolder' as STRING) NodoTipo 
        ,p1.debit_a_NodesNr AS t_NodesNr2
        ,101 as CodTipoNodoNr2
        ,cast('LicenciaFolder' as STRING) as NodoTipo2
        ,n.node_root_bgt_id
        ,p1.debit_a_AccountNamesNr as a_AccountNamesNr
        ,NULL AS SiebelId
        ,NULL as CdrId
        ,cast(0 as INTEGER) as CDRID_Flag
        from {TMP}_step_1 p1  
        join {DST_CATALOG}.bgt.root_active_nodes_bgt  n 
        on(p1.debit_a_NodesNr = n.node_folder_bgt_id and n.is_node_online = 0)  
        where p1.debit_a_AccountNamesNr in (31,32,33,35,1020,1021,1022,1023,4100,4101,4102,4103)
        and n.src_system_id = {SYSTEM}  
        and p1.t_BetTicketsNr > 0

        union all

        select p1.t_TransactionsId
        ,p1.t_BetTicketsNr
        ,p1.t_TransactionTypesNr
        ,p1.j_BalanceParam1
        ,p1.j_BalanceParam2
        ,p1.j_Amount as Amount
        ,p1.j_Amount as c_Amount
        ,0 as d_Amount
        ,p1.t_Amount3
        ,p1.t_Amount4
        ,p1.t_Comment
        ,p1.TransactionUtcDate
        ,p1.IdSistema
        ,p1.credit_a_NodesNr as a_NodesNr
        ,101 as CodTipoNodoNr
        ,cast('LicenciaFolder' as STRING) NodoTipo
        ,p1.credit_a_NodesNr AS t_NodesNr2
        ,101 as CodTipoNodoNr2
        ,cast('LicenciaFolder' as STRING) as NodoTipo2
        ,n.node_root_bgt_id
        ,p1.credit_a_AccountNamesNr as a_AccountNamesNr
        ,NULL AS SiebelId
        ,NULL as CdrId
        ,cast(0 as INTEGER) as CDRID_Flag

        from {TMP}_step_1 p1  
        join {DST_CATALOG}.bgt.root_active_nodes_bgt  n 
        on(p1.credit_a_NodesNr = n.node_folder_bgt_id and n.is_node_online = 0)  
        where p1.credit_a_AccountNamesNr in (31,32,33,35,1020,1021,1022,1023,4100,4101,4102,4103)
        and n.src_system_id = {SYSTEM} 
        and p1.t_BetTicketsNr > 0
        ) t
        group by 
        t.t_TransactionsId
        ,t.t_BetTicketsNr
        ,t.t_TransactionTypesNr
        ,t.j_BalanceParam1
        ,t.j_BalanceParam2
        ,t.t_Comment
        ,t.TransactionUtcDate
        ,t.IdSistema
        ,t.a_NodesNr
        ,t.CodTipoNodoNr
        ,t.NodoTipo
        ,t.node_root_bgt_id
        ,t.a_AccountNamesNr
        ,t.SiebelId
        ,t.CdrId
        ,t.t_NodesNr2
        ,t.CodTipoNodoNr2
        ,t.NodoTipo2
        ,t.CdrId_Flag

    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_3_B AS " + step_3_B_query)
    log.info(f"{TMP}_step_3_B created")

except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_3_B --> {ex}")
    raise ex

# COMMAND ----------

# DBTITLE 1,Cell 27
try:
    log.info(f"Building {TMP}_step_3_C")
    step_3_C_query = f"""

    select
    t.t_TransactionsId
    ,t.t_BetTicketsNr
    ,t.t_TransactionTypesNr
    ,t.j_BalanceParam1
    ,t.j_BalanceParam2
    ,sum(t.Amount) as Amount
    ,sum(t.c_Amount) as c_Amount
    ,sum(t.d_Amount) as d_Amount
    ,sum(t.t_Amount3) as t_Amount3 
    ,sum(t.t_Amount4) as t_Amount4
    ,t.t_Comment
    ,t.TransactionUtcDate
    ,t.IdSistema
    ,t.a_NodesNr
    ,t.CodTipoNodoNr
    ,t.NodoTipo
    ,t.node_root_bgt_id 
    ,t.a_AccountNamesNr
    ,t.j_DebitBalance
    ,t.j_CreditBalance
    ,t.SiebelId
    ,t.CdrId
    ,t.t_NodesNr2
    ,t.CodTipoNodoNr2
    ,t.NodoTipo2
    ,t.CdrId_Flag
    ,COALESCE(t.SiebelId,t.CdrId) AS CDR_Code

    ,DynTrxCode
    ,BetId
    ,DrawDeposit
    ,TaxesWithdraw
    ,BgtTaxId
    ,NegativeBalanceAdjustmentFlag
    ,TaxDepositId 
    from 
    (
    /* Metricas a nivel de terminal, tarjeta o sala*/
    select 
    p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,-p1.j_Amount as Amount
    , 0 as c_Amount
    ,-p1.j_Amount as d_Amount
    ,p1.t_Amount3
    ,p1.t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.debit_a_NodesNr as a_NodesNr
    ,n.bgt_node_types_cd as CodTipoNodoNr 
    ,cast(n.bgt_node_type_name as STRING) as NodoTipo 
    ,p1.t_NodesNr2
    ,n2.bgt_node_types_cd as CodTipoNodoNr2 
    ,cast(n2.bgt_node_type_name as STRING) as NodoTipo2 
    ,n.node_root_bgt_id
    ,p1.debit_a_AccountNamesNr as a_AccountNamesNr
    ,p1.j_DebitBalance
    ,p1.j_CreditBalance
    ,UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING) 
    WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
    WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
    ELSE NULL END) AS SiebelId

    ,CASE WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) = 0 THEN 
    TRIM(CAST(substring(t_Comment,len('CDRID:')+1,len(t_Comment)-len('CDRID:')) AS STRING))
    WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) <> 0 THEN
    TRIM(CAST(substring(t_Comment,len('CDRID:')+1,charindex('(',t_Comment)-len('CDRID:')-1) AS STRING))
    else null end as CdrId

    ,cast(CASE WHEN charindex('CDRID:',t_Comment) <> 0  or charindex('Dynamics ID:',t_Comment) <> 0 THEN 1 ELSE 0 END as INTEGER) as CdrId_Flag

		,CASE WHEN charindex('DynTrxCode:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('DynTrxCode:')+1,len(t_Comment)-len('DynTrxCode:')) AS STRING)
		else null end as DynTrxCode
									 
		,CASE WHEN charindex('BETID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('BETID:')+1,len(t_Comment)-len('BETID:')) AS STRING)
		else null end as BetId	  
					   
		,CASE WHEN charindex('Draw Deposit',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('Draw Deposit')+1,len(t_Comment)-len('Draw Deposit')) AS STRING)
		else null end as DrawDeposit
							  
		,CASE WHEN charindex('Taxes withdraw',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CASE WHEN len(t_Comment)-len('Taxes withdraw') > 0 THEN
		CAST(substring(t_Comment,len('Taxes withdraw')+1,len(t_Comment)-len('Taxes withdraw')) AS STRING)
		ELSE CAST('TaxesWithdraw' AS STRING) END
		else null end as TaxesWithdraw

		,CASE WHEN charindex('BgtTaxId:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('BgtTaxId:')+1,len(t_Comment)-len('BgtTaxId:')) AS STRING) 			     else null end as BgtTaxId

		,cast(CASE WHEN t_Comment = 'NegativeBalanceAdjustment' THEN 1 ELSE 0 END as INTEGER) AS NegativeBalanceAdjustmentFlag

		-- 26/05/2025 Jesus Blanco  Se incluyen retenciones sobre depósitos y retiradas. BAUBIAADD-2560
		,CASE WHEN charindex('Taxes deposit from',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
			CASE WHEN len(t_Comment)-len('Taxes deposit from') > 0 THEN
					CAST(substring(t_Comment,len('Taxes deposit from')+2,len(t_Comment)-len('Taxes deposit from')) AS STRING)
			ELSE NULL END
		ELSE null END as TaxDepositId

    from {TMP}_step_1 p1
    join {DST_CATALOG}.bgt.active_nodes_bgt n 
    on(p1.debit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) 
    LEFT JOIN {DST_CATALOG}.bgt.active_nodes_bgt n2
    on( p1.t_NodesNr2 = n2.bgt_nodes_id AND n2.is_test = false AND n2.src_system_id = {SYSTEM}) 
    where p1.debit_a_AccountNamesNr in (1,4,5,6,7,8,11,12,15,16,17,18,19,21,22,24,25,27,28,29,31,32,33,34,35,36,39,42,44,45,1020,1021,1022,1023,2701,2704,2705,116,117,4100,4101,4102,4103)
    and n.src_system_id = {SYSTEM}  
    and p1.t_BetTicketsNr = -1

    union all

    select 
    p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,p1.j_Amount as Amount
    ,p1.j_Amount as c_Amount
    ,0 as d_Amount
    ,p1.t_Amount3
    ,p1.t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.credit_a_NodesNr as a_NodesNr
    ,n.bgt_node_types_cd as CodTipoNodoNr 
    ,cast(n.bgt_node_type_name as STRING) as NodoTipo 
    ,p1.t_NodesNr2
    ,n2.bgt_node_types_cd as CodTipoNodoNr2 
    ,cast(n2.bgt_node_type_name as STRING) as NodoTipo2 
    ,n.node_root_bgt_id 
    ,p1.credit_a_AccountNamesNr as a_AccountNamesNr
    ,p1.j_DebitBalance
    ,p1.j_CreditBalance
    ,UPPER(CASE WHEN charindex('Siebel ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Siebel ID:')+1,len(t_Comment)-len('Siebel ID:')) AS STRING) 
    WHEN charindex('Transaction ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,charindex('Transaction ID:',t_Comment)+len('Transaction ID:')+1,7) AS STRING)
    WHEN charindex('Dynamics ID:',t_Comment) <> 0 THEN CAST(substring(t_Comment,len('Dynamics ID:')+1,len(t_Comment)-len('Dynamics ID:')) AS STRING)
    ELSE NULL END) AS SiebelId

    ,CASE WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) = 0 THEN 
    TRIM(CAST(substring(t_Comment,len('CDRID:')+1,len(t_Comment)-len('CDRID:')) AS STRING))
    WHEN charindex('CDRID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 AND charindex('(',t_Comment) <> 0 THEN
    TRIM(CAST(substring(t_Comment,len('CDRID:')+1,charindex('(',t_Comment)-len('CDRID:')-1) AS STRING))
    else null end as CdrId

    ,cast(CASE WHEN charindex('CDRID:',t_Comment) <> 0  or charindex('Dynamics ID:',t_Comment) <> 0 THEN 1 ELSE 0 END as INTEGER) as CdrId_Flag

		,CASE WHEN charindex('DynTrxCode:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('DynTrxCode:')+1,len(t_Comment)-len('DynTrxCode:')) AS STRING)
		else null end as DynTrxCode

		,CASE WHEN charindex('BETID:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('BETID:')+1,len(t_Comment)-len('BETID:')) AS STRING)
		else null end as BetId

		,CASE WHEN charindex('Draw Deposit',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('Draw Deposit')+1,len(t_Comment)-len('Draw Deposit')) AS STRING)
		else null end as DrawDeposit

		,CASE WHEN charindex('Taxes withdraw',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CASE WHEN len(t_Comment)-len('Taxes withdraw') > 0 THEN
		CAST(substring(t_Comment,len('Taxes withdraw')+1,len(t_Comment)-len('Taxes withdraw')) AS STRING)
		ELSE CAST('TaxesWithdraw' AS STRING) END
		else null end as TaxesWithdraw

		,CASE WHEN charindex('BgtTaxId:',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
		CAST(substring(t_Comment,len('BgtTaxId:')+1,len(t_Comment)-len('BgtTaxId:')) AS STRING)
		else null end as BgtTaxId

		,cast(CASE WHEN t_Comment = 'NegativeBalanceAdjustment' THEN 1 ELSE 0 END as INTEGER) AS NegativeBalanceAdjustmentFlag

		-- 26/05/2025 Jesus Blanco  Se incluyen retenciones sobre depósitos y retiradas. BAUBIAADD-2560
		,CASE WHEN charindex('Taxes deposit from',t_Comment) <> 0 AND LEN(LTRIM(substring(t_Comment,7,len(t_Comment)))) > 0 THEN 
			CASE WHEN len(t_Comment)-len('Taxes deposit from') > 0 THEN
					CAST(substring(t_Comment,len('Taxes deposit from')+2,len(t_Comment)-len('Taxes deposit from')) AS STRING)
			ELSE NULL END
		ELSE null END as TaxDepositId

    from {TMP}_step_1  p1
    join {DST_CATALOG}.bgt.active_nodes_bgt n
    on(p1.credit_a_NodesNr = n.bgt_nodes_id AND n.is_test = false) 
    LEFT JOIN {DST_CATALOG}.bgt.active_nodes_bgt n2
    on( p1.t_NodesNr2 = n2.bgt_nodes_id AND n2.is_test = false AND n2.src_system_id = {SYSTEM})
    where p1.credit_a_AccountNamesNr in (1,4,5,6,7,8,11,12,15,16,17,18,19,21,22,24,25,27,28,29,31,32,33,34,35,36,39,42,44,45,1020,1021,1022,1023,2701,2704,2705,116,117,4100,4101,4102,4103)
    and n.src_system_id = {SYSTEM}  
    and p1.t_BetTicketsNr = -1

    union all

    /* Metricas a nivel de licencia - Folder */
    select p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,-p1.j_Amount as Amount
    , 0 as c_Amount
    ,-p1.j_Amount as d_Amount
    ,p1.t_Amount3
    ,p1.t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.debit_a_NodesNr as a_NodesNr
    ,101 as CodTipoNodoNr
    ,cast('LicenciaFolder' as STRING) NodoTipo
    ,p1.t_NodesNr2
    ,n2.bgt_node_types_cd as CodTipoNodoNr2 
    ,cast(n2.bgt_node_type_name as STRING) as NodoTipo2 
    ,n.node_root_bgt_id  
    ,p1.debit_a_AccountNamesNr as a_AccountNamesNr
    ,NULL AS j_DebitBalance
    ,NULL AS j_CreditBalance
    ,NULL AS SiebelId
    ,NULL as CdrId
    ,cast(0 as INTEGER) as CDRID_Flag

		,NULL as DynTrxCode
		,NULL as BetId
		,NULL as DrawDeposit
		,NULL as TaxesWithdraw
		,NULL as BgtTaxId
		,cast(0 as INTEGER) as NegativeBalanceAdjustmentFlag
		,NULL as TaxDepositId

    from {TMP}_step_1  p1
    join {DST_CATALOG}.bgt.root_active_nodes_bgt n  
    on(p1.debit_a_NodesNr = n.node_folder_bgt_id and n.is_node_online = 0) 
    LEFT JOIN {DST_CATALOG}.bgt.active_nodes_bgt n2
    on( p1.t_NodesNr2 = n2.bgt_nodes_id AND n2.is_test = false AND n2.src_system_id = {SYSTEM})
    where p1.debit_a_AccountNamesNr in (31,32,33,35,1020,1021,1022,1023,4100,4101,4102,4103)
    and n.src_system_id = {SYSTEM}
    and p1.t_BetTicketsNr = -1

    union all

    select p1.t_TransactionsId
    ,p1.t_BetTicketsNr
    ,p1.t_TransactionTypesNr
    ,p1.j_BalanceParam1
    ,p1.j_BalanceParam2
    ,p1.j_Amount as Amount
    ,p1.j_Amount as c_Amount
    ,0 as d_Amount
    ,p1.t_Amount3
    ,p1.t_Amount4
    ,p1.t_Comment
    ,p1.TransactionUtcDate
    ,p1.IdSistema
    ,p1.credit_a_NodesNr as a_NodesNr
    ,101 as CodTipoNodoNr
    ,cast('LicenciaFolder' as STRING) NodoTipo
    ,p1.t_NodesNr2
    ,n2.bgt_node_types_cd as CodTipoNodoNr2 
    ,cast(n2.bgt_node_type_name as STRING) as NodoTipo2  
    ,n.node_root_bgt_id 
    ,p1.credit_a_AccountNamesNr as a_AccountNamesNr
    ,NULL AS j_DebitBalance
    ,NULL AS j_CreditBalance
    ,NULL AS SiebelId
    ,NULL as CdrId
    ,cast(0 as INTEGER) as CDRID_Flag


		,NULL as DynTrxCode
		,NULL as BetId
		,NULL as DrawDeposit
		,NULL as TaxesWithdraw
		,NULL as BgtTaxId
		,cast(0 as INTEGER) as NegativeBalanceAdjustmentFlag --bit
		,NULL as TaxDepositId

    from {TMP}_step_1  p1
    join {DST_CATALOG}.bgt.root_active_nodes_bgt n  
    on(p1.credit_a_NodesNr = n.node_folder_bgt_id and n.is_node_online = 0) 
    LEFT JOIN {DST_CATALOG}.bgt.active_nodes_bgt n2
    on( p1.t_NodesNr2 = n2.bgt_nodes_id AND n2.is_test = false AND n2.src_system_id = {SYSTEM})
    where p1.credit_a_AccountNamesNr in (31,32,33,35,1020,1021,1022,1023,4100,4101,4102,4103)
    and n.src_system_id = {SYSTEM} 
    and p1.t_BetTicketsNr = -1

    ) t
    group by 
    t.t_TransactionsId
    ,t.t_BetTicketsNr
    ,t.t_TransactionTypesNr
    ,t.j_BalanceParam1
    ,t.j_BalanceParam2
    ,t.t_Comment
    ,t.TransactionUtcDate
    ,t.IdSistema
    ,t.a_NodesNr
    ,t.CodTipoNodoNr
    ,t.NodoTipo
    ,t.node_root_bgt_id 
    ,t.a_AccountNamesNr
    ,t.j_DebitBalance
    ,t.j_CreditBalance
    ,t.SiebelId
    ,t.CdrId
    ,t.t_NodesNr2
    ,t.CodTipoNodoNr2
    ,t.NodoTipo2
    ,t.CdrId_Flag

	  ,t.DynTrxCode
	  ,t.BetId
	  ,t.DrawDeposit
	  ,t.TaxesWithdraw
	  ,t.BgtTaxId
	  ,t.NegativeBalanceAdjustmentFlag
    ,t.TaxDepositId 


    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_3_C AS " + step_3_C_query)
    log.info(f"{TMP}_step_3_C created")

except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_3_C --> {ex}")
    raise ex


# COMMAND ----------

try:
    log.info(f"Building {TMP}_step_3_final")
    step_3_final_query = f"""

    select * from {TMP}_step_3_A
    union all
    select *,
    cast(NULL as STRING) as DynTrxCode
		,cast(NULL as STRING) as BetId
		,cast(NULL as STRING) as DrawDeposit
		,cast(NULL as STRING) as TaxesWithdraw
		,cast(NULL as STRING) as BgtTaxId
		,cast(0 as INTEGER) as NegativeBalanceAdjustmentFlag
		,cast(NULL as STRING) as TaxDepositId 
    from {TMP}_step_3_B
    union all
    select * from {TMP}_step_3_C

    """
    spark.sql(f"CREATE OR REPLACE TABLE {TMP}_step_3_final AS " + step_3_final_query)
    log.info(f"{TMP}_step_3_final created")
except Exception as ex:
    log.error(f"ERROR BUILDING TABLE step_3_final --> {ex}")
    raise ex

# COMMAND ----------

# Cleanup intermediate temp tables (early space release; final cleanup also covers them)
log.info("Dropping intermediate temp tables step_3_A, step_3_B, step_3_C")
for _step in ("step_3_A", "step_3_B", "step_3_C"):
    try:
        spark.sql(f"DROP TABLE IF EXISTS {TMP}_{_step}")
    except Exception as e:
        log.warning(f"Could not drop {TMP}_{_step}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Final Dataframes

# COMMAND ----------

# MAGIC %md
# MAGIC ###bgt_sports_shop_hall_transactions

# COMMAND ----------

try:
    log.info(f"CREATING DF FOR {DST_FULL_TABLE_NAME_1}")   
    final_query = f"""

    select x.*
    from
    (
    select 
    p1.t_TransactionsId as transactions_id
    ,n.country as country
    ,n.time_zone as time_zone
    ,n.offset_business_time as offset_business_time
    ,p1.TransactionUtcDate as transactions_creation_date 
    ,FROM_UTC_TIMESTAMP(transactions_creation_date, time_zone) as transactions_local_creation_date
    ,TIMESTAMPADD(HOUR, -offset_business_time, FROM_UTC_TIMESTAMP(transactions_creation_date, time_zone)) as transactions_local_business_creation_date
    ,date_format(transactions_local_creation_date, 'yyyyMMdd') * 100 + hour(transactions_local_creation_date) as  transactions_local_creation_date_hour 
    ,p1.a_NodesNr as bgt_nodes_id 
    ,p1.CodTipoNodoNr as bgt_node_types_cd  
    ,p1.NodoTipo as bgt_node_type_name
    ,p1.t_NodesNr2 as bgt_nodes_id_2 
    ,p1.CodTipoNodoNr2 as bgt_node_types_cd_2 
    ,p1.NodoTipo2 as bgt_node_type_name_2
    ,p1.j_BalanceParam1 as product_cd  
    ,p1.j_BalanceParam2 as subproduct_cd 
    ,p1.IdSistema as src_system_id

    --DT8601
    ,sum(case when (a_accountNamesNr = 44 and t_TransactionTypesNr = 77) then Amount else NULL end) as shop_safe_2_shop_sec_safe, 
    --DT8602
    sum(case when (a_accountNamesNr = 44 and t_TransactionTypesNr = 78) then Amount else NULL end) as shop_sec_safe_2_shop_safe, 
    --RC03
    sum(case when (a_accountNamesNr = 34) then Amount else NULL end) as over_short_bookings, 
    --RC04
    sum(case when (a_accountNamesNr = 45) then Amount else NULL end) * (-1) as general_expense, 
    --RC05
    sum(case when (a_accountNamesNr = 42 and t_TransactionTypesNr = 75) then Amount else NULL end) as shop_safe_2_bank,
    --RC06
    sum(case when (a_accountNamesNr = 42 and t_TransactionTypesNr = 76) then Amount else NULL end) * (-1) as bank_2_shop_safe, 
    --RC07
    sum(case when (a_accountNamesNr = 42 and t_TransactionTypesNr = 81) then Amount else NULL end) as shop_safe_2_central_bank, 
    --RC08
    sum(case when (a_accountNamesNr = 42 and t_TransactionTypesNr = 82) then Amount else NULL end) * (-1) as central_bank_2_shop_safe, 
    --RC09
    sum(case when (a_accountNamesNr = 44) then Amount else NULL end) * (-1) as shop_sec_safe_2_shop_safe_mex, 
    --RS10-A
    sum(case when (a_accountNamesNr = 31 and t_TransactionTypesNr in (42,47,48,1018,1020,1021) and NodoTipo = 'LicenciaFolder') then Amount else NULL end) as pending_bank_transfers, 
    --RS10-B
    sum(case when (a_accountNamesNr = 33 and t_TransactionTypesNr = 43 and NodoTipo = 'LicenciaFolder') then Amount else NULL end) as io_bank_transfers, 
    --RS10-C
    sum(case when (a_accountNamesNr = 32 and t_TransactionTypesNr in (45,1019) and NodoTipo = 'LicenciaFolder') then Amount else NULL end) as payed_out_bank_transfers, 
    --RS11
    sum(case when (a_accountNamesNr = 32 and t_TransactionTypesNr in (44,45,1019) and NodoTipo = 'LicenciaFolder') then Amount else NULL end) as payout_bank_transfer, 
    --RS12
    sum(case when (a_accountNamesNr = 32 and t_TransactionTypesNr in (45,1019) and NodoTipo = 'LicenciaFolder') then Amount else NULL end) as rebooked_bank_transfer, 
    --RS13
    sum(case when (a_accountNamesNr = 35 and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as bank_transfer_fees, 
    --RS14-A
    sum(case when (a_accountNamesNr = 1020 and t_TransactionTypesNr in (42,47,48,1018,1020,1021) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as pending_payout_halcash, 
    --RS14-B
    sum(case when (a_accountNamesNr = 1022 and t_TransactionTypesNr = 43 and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as io_payout_halcash, 
    --RS14-C
    sum(case when (a_accountNamesNr = 1021 and t_TransactionTypesNr in (45,1019) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as payed_out_payout_halcash, 
    --RS15
    sum(case when (a_accountNamesNr = 1021 and t_TransactionTypesNr in (44,45,1019) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as payout_halcash, 
    --RS16
    sum(case when (a_accountNamesNr = 1021 and t_TransactionTypesNr in (45,1019) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) * (-1) as rebook_halcash, 
    --RS17
    sum(case when (a_accountNamesNr = 1023 and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as halcash_fees, 
    --RS18
    sum(case when (a_accountNamesNr = 1020 and t_TransactionTypesNr in (47,1020) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) * (-1) as rebooked_pending_halcash_payments, 
    --RS19
    sum(case when (a_accountNamesNr = 31 and t_TransactionTypesNr in (47,1020) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) * (-1) as rebooked_pending_bank_transfers, 
    --RS77
    --Mexico y Panama
    cast(NULL AS BIGINT) as promotional_vouchers, 
    --RS78
    --Mexico y Panama
    cast(NULL AS BIGINT) as promotional_tax, 
    --WT03
    sum(case when (a_accountNamesNr = 1 and t_TransactionTypesNr in (160,161) and NodoTipo = 'Rebook') then Amount else NULL end) as payout_paper_bet_ticket_2_online_user_balance, 
    --RS23
    sum(case when (a_accountNamesNr = 4101 and t_TransactionTypesNr in (1018) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end)  * (-1) as pending_payout_abanca, 
    --RS24
    sum(case when (a_accountNamesNr = 4103 and t_TransactionTypesNr in (44) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as payout_abanca, 
    --RS25
    sum(case when (a_accountNamesNr = 4103 and t_TransactionTypesNr in (45,1019) and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) * (-1) as rebook_abanca, 
    --RS26
    sum(case when (a_accountNamesNr = 4102 and NodoTipo = 'LicenciaFolder' ) then Amount else NULL end) as abanca_fees, 
    --NS01
    sum(case when (a_accountNamesNr = 4101 and t_TransactionTypesNr in (1018) and NodoTipo = 'LicenciaFolder' ) then 1 else 0 end) as pending_payout_abanca_num,
    --NS02
    sum(case when (a_accountNamesNr = 4103 and t_TransactionTypesNr in (44) and NodoTipo = 'LicenciaFolder' ) then 1 else 0 end) as payout_abanca_num, 
    --NS03
    sum(case when (a_accountNamesNr = 4103 and t_TransactionTypesNr in (45,1019) and NodoTipo = 'LicenciaFolder' ) then 1 else 0 end) as rebook_abanca_num, 
    --NS04
    sum(case when (a_accountNamesNr = 4102 and NodoTipo = 'LicenciaFolder' ) then 1 else 0 end) as abanca_fees_num  

    from {TMP}_step_3_final p1 

    inner join {DST_CATALOG}.bgt.active_nodes_bgt n 
    on p1.a_NodesNr = n.bgt_nodes_id and n.src_system_id = {SYSTEM}

    where (a_accountNamesNr in (1,31,32,33,34,35,42,44,45,1020,1021,1022,1023,4100,4101,4102,4103))

    group by 			
    p1.t_TransactionsId
    ,p1.TransactionUtcDate
    ,p1.a_NodesNr 
    ,p1.CodTipoNodoNr
    ,p1.NodoTipo
    ,p1.t_NodesNr2
    ,p1.CodTipoNodoNr2
    ,p1.NodoTipo2
    ,p1.j_BalanceParam1 
    ,p1.j_BalanceParam2 
    ,p1.IdSistema

    ,n.country
    ,n.time_zone
    ,n.offset_business_time

    ) x

    WHERE 
    (
    shop_safe_2_shop_sec_safe IS NOT NULL OR
    shop_sec_safe_2_shop_safe IS NOT NULL OR
    over_short_bookings IS NOT NULL OR
    general_expense IS NOT NULL OR
    shop_safe_2_bank IS NOT NULL OR
    bank_2_shop_safe IS NOT NULL OR
    shop_safe_2_central_bank IS NOT NULL OR
    central_bank_2_shop_safe IS NOT NULL OR
    shop_sec_safe_2_shop_safe_mex IS NOT NULL OR
    pending_bank_transfers IS NOT NULL OR
    io_bank_transfers IS NOT NULL OR
    payed_out_bank_transfers IS NOT NULL OR
    payout_bank_transfer IS NOT NULL OR
    rebooked_bank_transfer IS NOT NULL OR
    bank_transfer_fees IS NOT NULL OR
    pending_payout_halcash IS NOT NULL OR
    io_payout_halcash IS NOT NULL OR
    payed_out_payout_halcash IS NOT NULL OR
    payout_halcash IS NOT NULL OR
    rebook_halcash IS NOT NULL OR
    halcash_fees IS NOT NULL OR
    rebooked_pending_halcash_payments IS NOT NULL OR
    rebooked_pending_bank_transfers IS NOT NULL OR
    promotional_vouchers IS NOT NULL OR
    promotional_tax IS NOT NULL OR
    payout_paper_bet_ticket_2_online_user_balance IS NOT NULL OR
    pending_payout_abanca IS NOT NULL OR
    payout_abanca IS NOT NULL OR
    rebook_abanca IS NOT NULL OR
    abanca_fees IS NOT NULL 
    )

    """
    df_final = spark.sql(final_query)

except Exception as ex:
    log.error(f"ERROR CREATING DF FOR {DST_FULL_TABLE_NAME_1} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Count - bgt_sports_shop_hall_transactions
# MAGIC

# COMMAND ----------

try:
    log.info(f"START COUNT FINAL DATA FOR {DST_FULL_TABLE_NAME_1}")
    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")
#(10m)
except Exception as ex:
    log.error(f"ERROR COUNT FINAL DATA FOR {DST_FULL_TABLE_NAME_1} --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Audit columns - bgt_sports_shop_hall_transactions

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_1}")
    # Aplicamos función para crear las columnas de auditoria
    df_final = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_1}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_1} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Create Destination Table - bgt_sports_shop_hall_transactions

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_1}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE_1, df_final)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_1}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME_1} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_1}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Write Destination Table - bgt_sports_shop_hall_transactions

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME_1}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME_1}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME_1, df_final, LST_KEY_1)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME_1}")
        log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME_1}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###bgt_sports_shop_ticket_transactions

# COMMAND ----------

try:
    log.info(f"CREATING DF FOR {DST_FULL_TABLE_NAME_2}")   
    final_query = f"""

    select x.*
    from
    (
    select 
    p1.t_TransactionsId as transactions_id
    ,n.country as country
    ,n.time_zone as time_zone
    ,n.offset_business_time as offset_business_time
    ,p1.TransactionUtcDate as transactions_creation_date
    ,FROM_UTC_TIMESTAMP(transactions_creation_date, time_zone) as transactions_local_creation_date 
    ,TIMESTAMPADD(HOUR, -offset_business_time, FROM_UTC_TIMESTAMP(transactions_creation_date, time_zone)) as transactions_local_business_creation_date
    ,date_format(transactions_local_creation_date, 'yyyyMMdd') * 100 + hour(transactions_local_creation_date) as  transactions_local_creation_date_hour 
    ,p1.a_NodesNr as bgt_nodes_id 
    ,p1.CodTipoNodoNr as bgt_node_types_cd  
    ,p1.NodoTipo as bgt_node_type_name
    ,p1.t_NodesNr2 as  bgt_nodes_id_2 
    ,p1.CodTipoNodoNr2 as bgt_node_types_cd_2 
    ,p1.NodoTipo2  as bgt_node_type_name_2
    ,p1.t_BetTicketsNr as bet_ticket_id
    ,p1.j_BalanceParam1 as product_cd 
    ,p1.j_BalanceParam2 as subproduct_cd 
    ,p1.IdSistema as src_system_id

    --RW01
    ,sum(case when (a_accountNamesNr = 22) then Amount else NULL end) as io_bets_tickets, 

    --DT09
    --España
    sum(case when (a_accountNamesNr=12 and t_TransactionTypesNr in(160, 161, 170, 171, 180, 181, 200, 201, 210, 211, 220, 221,1170,1171)) then Amount else NULL end) * (-1) as bet_payouts, 

    --DT10
    --España
    sum(case when (a_accountNamesNr=24 and t_TransactionTypesNr in(160, 161, 170, 171, 180, 181, 200, 201, 210, 211, 220, 221,1170,1171)) then Amount else NULL end) * (-1) as storno_payouts, 

    --DT100
    (sum(case when (a_accountNamesNr = 2705  and t_TransactionTypesNr IN (160,161,170,171,180,181,200,201,210,211,220,221,230,1170,1171) and t_BetTicketsNr > 0 ) then Amount * (-1)
    when (a_accountNamesNr = 2701 and CodTipoNodoNr = 10111 ) then Amount else NULL end)) as paid_out_tax_2, 

    --DT99
    (sum(case when (a_accountNamesNr = 2704  and t_TransactionTypesNr IN (160,161,170,171,180,181,200,201,210,211,220,221,230,1170,1171) and t_BetTicketsNr > 0 ) then Amount * (-1)
    when (a_accountNamesNr = 4 and CodTipoNodoNr = 10111 )
    then Amount else NULL end)) as  paid_out_tax_1, 

    --DT3601
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr in (170,171,1170,1171) and CodTipoNodoNr != 10111) then Amount else NULL end) as bet_ticket_2_cash,  

    --RB012-A
    sum(case when ( CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 12 and t_TransactionTypesNr in (160,170,180,210,220,1170)) then Amount else NULL end) * (-1) as claimed_payout_destination_won_amount_for_payout, 

    --RB012-B
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 24 and t_TransactionTypesNr in (160,170,180,210,220,1170)) then Amount else NULL end) * (-1) as claimed_payout_destination_storno_amount_for_payout, 

    --RB012-C
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 1 and t_TransactionTypesNr = 161) then Amount else NULL end) as claimed_payout_destination_balance,  

    --RB012-D
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr in (171,1171)) then Amount else NULL end) as claimed_payout_destination_tac_cash_purse,  

    --RB012-E
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 6 and t_TransactionTypesNr = 181) then Amount else NULL end) as claimed_payout_destination_open_value_ticket, 

    --RB012-F
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 7 and t_TransactionTypesNr = 221) then Amount else NULL end) as claimed_payout_destination_open_cash_tickets,  

    --RB012-G
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 1020 and t_TransactionTypesNr = 211) then Amount else NULL end) as claimed_payout_destination_pending_payouts_halcash,  

    --RB012-H
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 31 and t_TransactionTypesNr = 211) then Amount else NULL end) as claimed_payout_destination_pending_bank_transfer, 

    --RB012-I
    --Mexico y Panama
    cast(NULL AS BIGINT) as claimed_payout_destination_customer_cards, 

    --RB13
    sum(case when (a_accountNamesNr in (12,24) and t_TransactionTypesNr in(230,240)) then Amount else NULL end) as expired_winnings_stornos_source,

    --RB15-A
    sum(case when ((a_AccountNamesNr in (29) and t_TransactionTypesNr in(201) and CodTipoNodoNr <> 10111) 
    or (a_AccountNamesNr in (12,24) and t_TransactionTypesNr in(200) and CodTipoNodoNr <> 10111)) then Amount else NULL end) as claimed_bet_payout_customer_card_old,  

    --RB15-B
    sum(case when (CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and a_accountNamesNr = 1 and t_TransactionTypesNr in (121,131,151,161,191)) then Amount else NULL end) as claimed_bet_payout_customer_card, 

    --RB16
    sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 23749, 335093, 335110) then
        (case when (a_accountNamesNr=400 and t_TransactionTypesNr in(100,1100)) then Amount * (-1) 
                else NULL end)  else null end)  as place_bet_2_okto_balance,  
        
    --RB17
        sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 23749, 335093, 335110) then
        (case when (a_accountNamesNr=400 and t_TransactionTypesNr in(160,161)) then Amount  
                else NULL end)  else null end)  as bet_ticket_2_okto_balance,  

    --RC01-A
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr =101) then Amount else NULL end) * (-1) as bets_paid_in_cash, 

    --RC01-B: ESPAÑA / DT103: MEXICO y PANAMA
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr =2001 and CodTipoNodoNr != 10111) then Amount else NULL end) * (-1) as credit_ticket_paid_in_cash, 

    --RC01-C
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr =2000 and CodTipoNodoNr != 10111) then Amount else NULL end) * (-1) as cash_ticket_paid_in_cash,  

    --RC01-E
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr =1101) then Amount else NULL end) as roll_back_bets_paid_in_cash, 

    --RC02
    sum(case when (a_accountNamesNr = 21  and t_TransactionTypesNr in (170,171,30,31,32,33,1170,1171)) then Amount else NULL end) as cash_payout, 

    --RC21-A
    sum(case when (CodTipoNodoNr <> 10111 and a_accountNamesNr = 1 and t_TransactionTypesNr in (36,37,38,39)) then Amount else NULL end) as bets_paid_by_value_ticket_card, 

    --RC21-B
    sum(case when (CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and a_accountNamesNr = 1 and t_TransactionTypesNr in(100,1100)) then Amount else NULL end) * (-1) as bets_paid_by_customer_card, 

    --RC29
    sum(case when (CodTipoNodoNr in (10112,10115,10118) and a_accountNamesNr = 24  and t_TransactionTypesNr in (160,161)) then Amount else NULL end) * (-1)  as storno_payouts_on_terminal_balance, 

    --RC30
    sum(case when (CodTipoNodoNr in (10112,10115,10114,10118) and a_accountNamesNr = 22  and t_TransactionTypesNr in (171,1171)) then Amount else NULL end) * (-1)  as io_bet_ticket_2_cash, 

    --RS09-A
    sum(case when (CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and a_accountNamesNr = 1 and t_TransactionTypesNr in (121,131,151,160,191)) then Amount else NULL end) as winnings_2_customers_card, 

    --RS09-B
    sum(case when (CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and a_accountNamesNr = 1 and t_TransactionTypesNr in (161)) then Amount else NULL end) as roll_back_winnings_2_customers_card, 

    --RS09-C
    sum(case when (CodTipoNodoNr <> 10111 and a_accountNamesNr in (12,24) and t_TransactionTypesNr in(200,201)) then Amount else NULL end) * (-1) as winnings_2_value_ticket_card 

    from {TMP}_step_3_final p1 
    inner join {DST_CATALOG}.bgt.active_nodes_bgt n 
    on p1.a_NodesNr = n.bgt_nodes_id and n.src_system_id = {SYSTEM}

    where (a_accountNamesNr in (1,4,6,7,11,12,21,22,24,25,29,31,1020,2701,2704,2705))

    group by 			
    p1.t_TransactionsId
    ,p1.TransactionUtcDate
    ,p1.a_NodesNr 
    ,p1.CodTipoNodoNr
    ,p1.NodoTipo
    ,p1.t_NodesNr2
    ,p1.CodTipoNodoNr2
    ,p1.NodoTipo2
    ,p1.t_BetTicketsNr
    ,p1.j_BalanceParam1 
    ,p1.j_BalanceParam2 
    ,p1.IdSistema

    ,n.country
    ,n.time_zone
    ,n.offset_business_time


    ) x
    WHERE 
    (io_bets_tickets IS NOT NULL OR
    bet_payouts IS NOT NULL OR
    storno_payouts IS NOT NULL OR
    paid_out_tax_2 IS NOT NULL OR
    paid_out_tax_1 IS NOT NULL OR
    bet_ticket_2_cash IS NOT NULL OR
    claimed_payout_destination_won_amount_for_payout IS NOT NULL OR
    claimed_payout_destination_storno_amount_for_payout IS NOT NULL OR
    claimed_payout_destination_balance IS NOT NULL OR
    claimed_payout_destination_tac_cash_purse IS NOT NULL OR
    claimed_payout_destination_open_value_ticket IS NOT NULL OR
    claimed_payout_destination_open_cash_tickets IS NOT NULL OR
    claimed_payout_destination_pending_payouts_halcash IS NOT NULL OR
    claimed_payout_destination_pending_bank_transfer IS NOT NULL OR
    claimed_payout_destination_customer_cards IS NOT NULL OR
    expired_winnings_stornos_source IS NOT NULL OR
    claimed_bet_payout_customer_card_old IS NOT NULL OR
    claimed_bet_payout_customer_card IS NOT NULL OR
    bets_paid_in_cash IS NOT NULL OR
    credit_ticket_paid_in_cash IS NOT NULL OR
    cash_ticket_paid_in_cash IS NOT NULL OR
    roll_back_bets_paid_in_cash IS NOT NULL OR
    cash_payout IS NOT NULL OR
    bets_paid_by_value_ticket_card IS NOT NULL OR
    bets_paid_by_customer_card IS NOT NULL OR
    storno_payouts_on_terminal_balance IS NOT NULL OR
    io_bet_ticket_2_cash IS NOT NULL OR
    winnings_2_customers_card IS NOT NULL OR
    roll_back_winnings_2_customers_card IS NOT NULL OR
    winnings_2_value_ticket_card IS NOT NULL OR 
    place_bet_2_okto_balance IS NOT NULL OR
    bet_ticket_2_okto_balance IS NOT NULL)

    """
    df_final = spark.sql(final_query)

except Exception as ex:
    log.error(f"ERROR CREATING DF FOR {DST_FULL_TABLE_NAME_2} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Count - bgt_sports_shop_ticket_transactions

# COMMAND ----------

try:
    log.info(f"START COUNT FINAL DATA FOR {DST_FULL_TABLE_NAME_2}")
    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")

except Exception as ex:
    log.error(f"ERROR COUNT FINAL DATA FOR {DST_FULL_TABLE_NAME_2} --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Audit columns - bgt_sports_shop_ticket_transactions

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_2}")
    # Aplicamos función para crear las columnas de auditoria
    df_final = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_2}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_2} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Create Destination Table - bgt_sports_shop_ticket_transactions

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_2}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE_2, df_final)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_2}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME_2} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_2}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Write Destination Table - bgt_sports_shop_ticket_transactions

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME_2}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME_2}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME_2, df_final, LST_KEY_2)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME_2}")
        log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME_2}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###bgt_sports_shop_transactions

# COMMAND ----------

try: 
    log.info(f"CREATING DF FOR {DST_FULL_TABLE_NAME_3}")   
    final_query = f"""

    select x.*
    from
    (
    select 
    p1.t_TransactionsId as transactions_id
    ,n.country as country
    ,n.time_zone as time_zone
    ,n.offset_business_time as offset_business_time
    ,p1.TransactionUtcDate as transactions_creation_date
    ,FROM_UTC_TIMESTAMP(transactions_creation_date, time_zone) as transactions_local_creation_date
    ,TIMESTAMPADD(HOUR, -offset_business_time, FROM_UTC_TIMESTAMP(transactions_creation_date, time_zone)) AS transactions_local_business_creation_date
    ,date_format(transactions_local_creation_date, 'yyyyMMdd') * 100 + hour(transactions_local_creation_date) as  transactions_local_creation_date_hour 
    ,p1.a_NodesNr as bgt_nodes_id 
    ,p1.CodTipoNodoNr as bgt_node_types_cd 
    ,p1.NodoTipo as bgt_node_type_name
    ,p1.t_NodesNr2 as bgt_nodes_id_2 
    ,p1.CodTipoNodoNr2 as bgt_node_types_cd_2 
    ,p1.NodoTipo2 as bgt_node_type_name_2
    ,p1.j_BalanceParam1 as product_cd 
    ,p1.j_BalanceParam2 as subproduct_cd 
    ,p1.IdSistema as src_system_id
    ,p1.SiebelId as siebel_id
    ,p2.ContactoNodoId as contact_bgt_nodes_id
    ,COALESCE(p2.SistemaId, p1.IdSistema) as contact_src_system_id 
    ,p1.Cdrid as cdrid

    ,p1.DrawDeposit as draw_deposit
    ,p1.TaxesWithdraw as taxes_withdraw
    ,p1.TaxDepositId as tax_deposit_id
    ,p3.BgtRefTaxId as bgt_ref_tax_id
    ,p3.BgtRefNodesNr as bgt_ref_nodes_id
    ,p3.BgtRefCodTipoNodoNr as bgt_ref_node_types_cd
    ,p3.BgtRefNodoTipo as bgt_ref_nodes_type

    --DT2
    ,sum(case when (a_accountNamesNr in (8,27)) then Amount else NULL end) as io_vouchers, 

    --DT6 
    sum(
    --Mexico , Panama, Colombia
    case when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10112,10114,10115,10118,102) and a_accountNamesNr = 36 and t_TransactionTypesNr = 2007 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) 
            else null end)
    as  balance_terminal_2_customer_card,

    --DT7 
    sum(
        --Mexico , Panama, Colombia
        case when p1.node_root_bgt_id in (4120, 2206, 335093) then
            --Mexico , Panama,
            case when p1.node_root_bgt_id in (4120, 2206) then
                    (case when (a_accountNamesNr = 1 and t_TransactionTypesNr in (2008,2009) and NodoTipo = 'CustomerCards' ) then Amount else NULL end) 
            else
            --Colombia
                    (case when (a_accountNamesNr = 1 and t_TransactionTypesNr in (2008,2009) and NodoTipo = 'CustomerCards' and TaxDepositId IS NULL and TaxesWithdraw IS NULL ) then Amount else NULL end) 
            end
        else null end)
        as  redemption,

    --DT3602
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr in (30,31,32,33)) then Amount else NULL end) as cash_payout_vouchers, 
    --DT53
    sum(case when (a_accountNamesNr = 42 and t_TransactionTypesNr in (63,64,65,66,67,68,86)) then Amount else NULL end) * (-1) as terminal_2_shop_safe, 
    --DT54
    sum(case when (a_accountNamesNr = 42 and t_TransactionTypesNr in (69,70,71,72,73,74,85)) then Amount else NULL end) as shop_safe_2_terminal, 
    --DT56
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr = 85) then Amount else NULL end) as shop_safe_2_terminal_for_terminal, 
    --DT55
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr = 86) then Amount else NULL end) as terminal_2_shop_safe_for_terminal, 

    --DT72-A 
    sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr = 62 and NodoTipo2 <> 'BalanceContainer') then Amount else NULL end)
    --Mexico , Panama, Colombia
            when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10115,10114) and a_accountNamesNr = 21 and t_TransactionTypesNr = 62 and CodTipoNodoNr2 in (10112,10115,10114,10118)) then Amount else NULL end	) 
            else null end)
        as balance_2_cash,

    --DT72-B 
    sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr in (40,41) and NodoTipo2 <> 'BalanceContainer') then Amount else NULL end) 
    --Mexico , Panama, Colombia
            when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr = 10111 and a_accountNamesNr = 1 and t_TransactionTypesNr = 62 and NodoTipo =  'CustomerCards') then Amount else NULL end)
            else null end) * (-1)
    as  balance_2_cash_card,

    --DT73-A 
    sum(
    --Mexico , Panama, Colombia
    case when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr = 10111 and a_accountNamesNr = 1 and t_TransactionTypesNr = 61 and NodoTipo =  'CustomerCards') then Amount else NULL end) 
            else null end)
    as  cash_2_balance_card,

    --DT73 
    sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr = 61 and NodoTipo2 <> 'BalanceContainer') then Amount else NULL end) 
    --Mexico , Panama, Colombia
            when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10115,10114) and a_accountNamesNr = 21 and t_TransactionTypesNr = 61 and NodoTipo2 = 'CustomerCards') then Amount else NULL end	) 
            else null end) * (-1)
    as cash_2_balance,

    --WM01
    sum(case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr = 61  and NodoTipo2 = 'BalanceContainer'  and LEN(LTRIM(p1.SiebelId)) > 0) then Amount else NULL end) * (-1) as cash_2_balance_online, 
    --WM10
    sum(case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr = 62 and NodoTipo2 = 'BalanceContainer'  and LEN(LTRIM(p1.SiebelId)) > 0) then Amount else NULL end) as balance_2_cash_online, 

    --WT01
    sum(case when (a_accountNamesNr = 36 and t_TransactionTypesNr = 2007 and NodoTipo = 'CCBalanceContainer' and LEN(LTRIM(CDRID)) > 0)then case when ABS(c_Amount) > 0 then c_Amount else NULL end else NULL end) as rebook_customer_card_2_online_balance_container, 

    --WT02
    sum(case when (a_accountNamesNr = 36 and t_TransactionTypesNr = 2007 and NodoTipo = 'CCBalanceContainer' and LEN(LTRIM(CDRID)) > 0)then case when ABS(d_Amount) > 0 then d_Amount else NULL end else NULL end) * (-1) as rebook_online_balance_container_2_customer_card,

    --RB14
    sum(case when (a_accountNamesNr = 39) then Amount else NULL end) as expired_card, 

    --RC04
    sum(case when (a_accountNamesNr = 45) then Amount else NULL end) * (-1) as general_expense,  

    --RC14
    COALESCE(sum(case when (FROM_UTC_TIMESTAMP(p1.TransactionUtcDate, n.time_zone) >= CAST('2012-05-29 00:00' AS TIMESTAMP)
    and a_accountNamesNr in (16,17,18,5,15,19) and t_TransactionTypesNr in(18,19,20,21,22,23,63,64,65,66,67,68,1000,1001,1002,1003,1004,1005)) then Amount else NULL end),0.0) 
    +COALESCE(sum(case when (FROM_UTC_TIMESTAMP(p1.TransactionUtcDate, n.time_zone) >= CAST('2023-01-09 07:00' AS TIMESTAMP) and a_accountNamesNr in (117,116) and t_TransactionTypesNr in(320)) then Amount else NULL end),0.0)
    as discharge_cash, 

    --RC16
    COALESCE(sum(case when (FROM_UTC_TIMESTAMP(p1.TransactionUtcDate, n.time_zone) >= CAST('2012-05-29 00:00' AS TIMESTAMP) and a_accountNamesNr in (16,17,18,5,15,19) and t_TransactionTypesNr in(24,25,26,27,28,29,69,70,71,72,73,74,1006,1007,1008,1009,1010,1011)) then Amount else NULL end),0.0) * (-1) 
    +COALESCE(sum(case when (FROM_UTC_TIMESTAMP(p1.TransactionUtcDate, n.time_zone) >= CAST('2023-01-09 07:00' AS TIMESTAMP) and a_accountNamesNr in (117,116) and t_TransactionTypesNr in(324)) then Amount else NULL end),0.0)* (-1)
    as load_cash, 

    --RC20
    COALESCE(sum(case when (a_accountNamesNr in(5,15,19,16,17,18) and t_TransactionTypesNr in (3,10,11,12,13,14)) then Amount else NULL end),0.0) * (-1) 
    +COALESCE(sum(case when (FROM_UTC_TIMESTAMP(p1.TransactionUtcDate, n.time_zone) >= CAST('2023-01-09 07:00' AS TIMESTAMP) and a_accountNamesNr in (117,116) and t_TransactionTypesNr in(311)) then Amount else NULL end),0.0)* (-1)
    as cash_in_sst, 

    --RC22
    sum(case when (a_accountNamesNr = 28)  then Amount else NULL end) as fee_voucher_ticket_card,  

    --RC23-A
    sum(case when (a_accountNamesNr = 21 and t_TransactionTypesNr in (40,41)) then Amount else NULL end) as cash_payout_value_ticket_card,

    --RC23-B
    sum(case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21 and t_TransactionTypesNr in (62) and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) as cash_payout_customer_card,  

    --RC24
    COALESCE(sum(case when (a_accountNamesNr in(16,17,18) and t_TransactionTypesNr in (15,16,17)) then Amount else NULL end),0.0) 
    +COALESCE(sum(case when (FROM_UTC_TIMESTAMP(p1.TransactionUtcDate, n.time_zone) >= CAST('2023-01-09 07:00' AS TIMESTAMP) and a_accountNamesNr in (117,116) and t_TransactionTypesNr in(315)) then Amount else NULL end),0.0)
    as cash_out_sst,  

    --RC25
    sum(case when (CodTipoNodoNr = 10112 and a_accountNamesNr = 36  and t_TransactionTypesNr in(3,10,11,12,13,14,15,16,17,2007) and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) as top_up_customer_cards_terminal, 

    --RC28
    sum(case when (CodTipoNodoNr in (10115,10118) and a_accountNamesNr = 21  and t_TransactionTypesNr = 61 and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) * (-1) as top_up_customer_cards_terminal_till,  

    --RC28.1 CAMBIADO
    --Mexico y Panama
    --cast(NULL AS BIGINT) as cash_deposits, 

				sum(
				--Mexico , Panama, Colombia
				case when p1.node_root_bgt_id in (4120, 2206, 335093) then
						  (case when (CodTipoNodoNr in (10112,10114,10115,102) and a_accountNamesNr = 21 and t_TransactionTypesNr = 61 and NodoTipo2 != 'CustomerCards' and CodTipoNodoNr2 != 10111) then Amount else NULL end) 
					 else null end) * (-1)
				as  cash_deposits,

    --RC28.2 
    sum(
    --Mexico , Panama, Colombia
    case when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr = 10115 and a_accountNamesNr = 21 and t_TransactionTypesNr = 61 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) 
            else null end) * (-1)
    as  cash_in_customer_card,

    --RC23.1 
    sum(
    --Mexico , Panama, Colombia
    case when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr in (10112,10114,10115,102) and a_accountNamesNr = 21 and t_TransactionTypesNr = 62 and NodoTipo2 != 'CustomerCards' and CodTipoNodoNr2 != 10111) then Amount else NULL end) 
            else null end)
    as  cash_charge,

    --RC23.2 
    sum(
    --Mexico , Panama, Colombia
    case when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (CodTipoNodoNr = 10115 and a_accountNamesNr = 21 and t_TransactionTypesNr = 62 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) 
            else null end)
    as  cash_out_customer_card,

    --RS01
    sum(case when (a_accountNamesNr in (6,7) and t_TransactionTypesNr not in(90, 92, 93, 94) and CodTipoNodoNr in (10112,10115,10114,10118)) then c_Amount else NULL end) as issue_voucher, 

    --RS02 
    sum(
    --España
    case when (p1.node_root_bgt_id not in (4120, 2206, 335093)) then
            case when (a_accountNamesNr in (1,21) and t_TransactionTypesNr in(30,31,6,7,32,33) and CodTipoNodoNr in (10112,10115,10114,10118)) then Amount else NULL end
    --Mexico , Panama, Colombia
            when (p1.node_root_bgt_id in (4120, 2206, 335093)) then
            case when (a_accountNamesNr in (1,21) and t_TransactionTypesNr in(30,31,6,7,32,33) and CodTipoNodoNr in (10112,10115,10114,102))
            OR (a_accountNamesNr = 1 and t_TransactionTypesNr = 7 and CodTipoNodoNr = 10111) then Amount else NULL end
    else null end
    ) as payout_value_and_cash_ticket,

    --RS07
    sum(case when (a_accountNamesNr = 6 and t_TransactionTypesNr in(90, 92, 93, 94) and CodTipoNodoNr in (10112,10115,10114,10118)) then Amount else NULL end) * (-1) as expired_value_tickets_source,  

    --RS21
    sum(case when (a_accountNamesNr = 1 and t_TransactionTypesNr in(4,5) and CodTipoNodoNr = 10111) then Amount else NULL end) * (-1) as customer_card_balance_2_voucher, 

    --RS22
    (sum(case when (a_accountNamesNr = 1 and t_TransactionTypesNr in(6,7) and CodTipoNodoNr = 10111) then Amount else NULL end)) as voucher_2_customer_card_balance,  

    --WX01
    sum(
    case when (a_accountNamesNr = 1 and t_TransactionTypesNr = 2009 and p1.j_DebitBalance=0 and CodTipoNodoNr = 10111 and NodoTipo = 'Online') then -Amount 
    when (a_accountNamesNr = 1 and t_TransactionTypesNr = 2009 and p1.j_CreditBalance=0 and CodTipoNodoNr = 10111 and NodoTipo = 'Online') then Amount
    else NULL end)
    as  jackpots,  

    --RS23: Importe DepOsitos Okto
    sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 335093) then
    (case when ( a_accountNamesNr = 1 and t_TransactionTypesNr in (2025) ) then Amount else NULL end) 
    else null end) as  oktopay_payment_2_balance, 

    --RS24: Importe Retiradas Okto
    sum(
    --España
    case when p1.node_root_bgt_id not in (4120, 2206, 335093) then 
    (case when (a_accountNamesNr = 1 and t_TransactionTypesNr in (2026) ) then Amount * (-1) else NULL end)  
    else null end) as  balance_2_oktopay_payment,

    sum(
        case when p1.node_root_bgt_id in (4120, 2206, 335093) then
            --Mexico , Panama,
            case when p1.node_root_bgt_id in (4120, 2206) then
                    (case when (a_accountNamesNr = 1 and t_TransactionTypesNr = 2008 and CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards') then Amount else NULL end) 
            else
            --Colombia
                    (case when (a_accountNamesNr = 1 and t_TransactionTypesNr = 2008 and CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards' and TaxDepositId IS NULL and TaxesWithdraw IS NULL) then Amount else NULL end) 
            end
        else null end)
        as  balance_2_third_party_clearing_customer_card,


    sum(
    --Mexico , Panama, Colombia
    case when p1.node_root_bgt_id in (4120, 2206, 335093) then
                (case when (a_accountNamesNr = 1 and t_TransactionTypesNr = 2009 and CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards' /*and DrawDeposit IS NOT NULL*/) then Amount else NULL end) 
            else null end)
    as  third_party_clearing_2_balance_customer_card,
    
    -- Solo Madrid (Sistema=3) calcula estas métricas; Victoria/Valencia = NULL (alineado con SSIS vTranShop*Paso2)
    sum(case when {SYSTEM} = 3 and a_accountNamesNr = 36 and t_TransactionTypesNr = 2007 and CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and NodoTipo2 = 'CCBalanceContainer' and LEN(LTRIM(CDRID)) > 0 then Amount else NULL end) 
    as customer_card_balance_2_online_balance_container,

    sum(case when {SYSTEM} = 3 and a_accountNamesNr = 36 and t_TransactionTypesNr = 2007 and NodoTipo = 'CCBalanceContainer' and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards'  and LEN(LTRIM(CDRID)) > 0 then Amount else NULL end) 
    as online_balance_container_2_customer_card_balance,

    sum(
    --Colombia
    case when p1.node_root_bgt_id in (335093) then
                (case when (a_accountNamesNr = 1 and t_TransactionTypesNr = 2008 and CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards' and CodTipoNodoNr2 = 10111 and NodoTipo2 = 'CustomerCards' and TaxDepositId IS NOT NULL) then Amount * (-1) else NULL end) 
            else null end)
    as  tax_deposit,

    sum(
    --Colombia
    case when p1.node_root_bgt_id in (335093) then
            (case when (a_accountNamesNr = 1 and t_TransactionTypesNr in (2008) and CodTipoNodoNr = 10111 and NodoTipo = 'CustomerCards'  and CodTipoNodoNr2 = 10111 and TaxesWithdraw IS NOT NULL) then Amount * (-1) else NULL end) 
            else null end)
    as  tax_withdraw

    from {TMP}_step_3_final p1 
    left join {TMP}_step_2_final p2 
    on( p1.CDR_Code = p2.SiebelId )

    left join {TMP}_step_2_BgtTaxId  p3 
    on( p1.t_TransactionsId = p3.TransactionId )

    inner join {DST_CATALOG}.bgt.active_nodes_bgt n 
    on p1.a_NodesNr = n.bgt_nodes_id and n.src_system_id = {SYSTEM}

    WHERE a_accountNamesNr in (1,5,6,7,8,15,16,17,18,19,21,27,28,36,39,42,116,117)
    group by 			
    p1.t_TransactionsId
    ,p1.TransactionUtcDate
    ,p1.a_NodesNr 
    ,p1.CodTipoNodoNr
    ,p1.NodoTipo
    ,p1.t_NodesNr2
    ,p1.CodTipoNodoNr2
    ,p1.NodoTipo2
    ,p1.j_BalanceParam1 
    ,p1.j_BalanceParam2 
    ,p1.IdSistema
    ,p1.SiebelId
    ,p2.ContactoNodoId
    ,p1.Cdrid
    
    ,n.country
    ,n.time_zone
    ,n.offset_business_time,
    p2.SistemaId    

    ,p1.DrawDeposit
    ,p1.TaxesWithdraw
    ,p1.TaxDepositId
    ,p3.BgtRefTaxId
    ,p3.BgtRefNodesNr
    ,p3.BgtRefCodTipoNodoNr
    ,p3.BgtRefNodoTipo

    ) x

    WHERE 
    (
    io_vouchers IS NOT NULL OR
    balance_terminal_2_customer_card IS NOT NULL OR
    redemption IS NOT NULL OR
    cash_payout_vouchers IS NOT NULL OR
    terminal_2_shop_safe IS NOT NULL OR
    shop_safe_2_terminal IS NOT NULL OR
    shop_safe_2_terminal_for_terminal IS NOT NULL OR
    terminal_2_shop_safe_for_terminal IS NOT NULL OR
    balance_2_cash IS NOT NULL OR
    balance_2_cash_card IS NOT NULL OR
    cash_2_balance_card IS NOT NULL OR
    cash_2_balance IS NOT NULL OR
    cash_2_balance_online IS NOT NULL OR
    balance_2_cash_online IS NOT NULL OR
    rebook_customer_card_2_online_balance_container IS NOT NULL OR
    rebook_online_balance_container_2_customer_card IS NOT NULL OR
    expired_card IS NOT NULL OR
    general_expense IS NOT NULL OR
    discharge_cash != 0 OR
    load_cash != 0 OR
    cash_in_sst != 0 OR
    fee_voucher_ticket_card IS NOT NULL OR
    cash_payout_value_ticket_card IS NOT NULL OR
    cash_payout_customer_card IS NOT NULL OR
    cash_out_sst != 0 OR
    top_up_customer_cards_terminal IS NOT NULL OR
    top_up_customer_cards_terminal_till IS NOT NULL OR
    cash_deposits IS NOT NULL OR
    cash_in_customer_card IS NOT NULL OR
    cash_charge IS NOT NULL OR
    cash_out_customer_card IS NOT NULL OR
    issue_voucher IS NOT NULL OR
    payout_value_and_cash_ticket IS NOT NULL OR
    expired_value_tickets_source IS NOT NULL OR
    customer_card_balance_2_voucher IS NOT NULL OR
    voucher_2_customer_card_balance IS NOT NULL OR
    jackpots IS NOT NULL OR
    oktopay_payment_2_balance IS NOT NULL OR
    balance_2_oktopay_payment IS NOT NULL OR
    
    balance_2_third_party_clearing_customer_card IS NOT NULL OR
    third_party_clearing_2_balance_customer_card IS NOT NULL OR
    customer_card_balance_2_online_balance_container IS NOT NULL OR
    online_balance_container_2_customer_card_balance IS NOT NULL OR
    tax_deposit IS NOT NULL OR
    tax_withdraw IS NOT NULL
    )

    """
    df_final = spark.sql(final_query)

except Exception as ex:
    log.error(f"ERROR CREATING DF FOR {DST_FULL_TABLE_NAME_3} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Count - bgt_sports_shop_transactions

# COMMAND ----------

try:
    log.info(f"START COUNT FINAL DATA FOR {DST_FULL_TABLE_NAME_3}")
    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")

except Exception as ex:
    log.error(f"ERROR COUNT FINAL DATA FOR {DST_FULL_TABLE_NAME_3} --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Audit columns - bgt_sports_shop_transactions

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_3}")
    # Aplicamos función para crear las columnas de auditoria
    df_final = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_3}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME_3} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Create Destination Table - bgt_sports_shop_transactions

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_3}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE_3, df_final)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_3}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME_3} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME_3}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ####Write Destination Table - bgt_sports_shop_transactions

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME_3}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME_3}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME_3, df_final, LST_KEY_3)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME_3}")
        log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME_3}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Close log and clean views

# COMMAND ----------

# DBTITLE 1,DIAG — Raíz causa 5.989 ausentes Victoria: t_BetTicketsNr y t_NodesNr2
# MAGIC %skip
# MAGIC %sql
# MAGIC -- DIAGNÓSTICO: ¿por qué 5.989 transacciones Victoria (abril 2026) tienen journal j_StatusNr=100001
# MAGIC -- pero no llegaron a bgt_sports_shop_transactions_victoria?
# MAGIC --
# MAGIC -- Hipótesis:
# MAGIC --  A) t_BetTicketsNr ∉ {-1, >0}  → no las maneja ningún step
# MAGIC --  B) t_BetTicketsNr = -1 pero t_NodesNr2 no está en active_nodes_bgt  → INNER JOIN en step_3_C la descarta
# MAGIC
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC           SELECT 1
# MAGIC           FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC           WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC             AND tc2.Sistema = 2
# MAGIC             AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC ausentesIds AS (
# MAGIC     SELECT tc.t_TransactionsId
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string),1,8),'yyyyMMdd') >= '2026-04-02'
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string),1,8),'yyyyMMdd') <  '2026-04-30'
# MAGIC       AND NOT EXISTS (
# MAGIC           SELECT 1 FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC           WHERE tc.t_TransactionsId = v.transactions_id
# MAGIC             AND tc.Sistema = v.src_system_id AND tc.a_NodesNr = v.bgt_nodes_id
# MAGIC       )
# MAGIC )
# MAGIC SELECT
# MAGIC     t.t_BetTicketsNr_bucket,
# MAGIC     t.t_NodesNr2_estado,
# MAGIC     COUNT(1) AS cnt
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         CASE
# MAGIC             WHEN sv.t_BetTicketsNr > 0  THEN 'BetTicketsNr > 0 (step_3_A/B)'
# MAGIC             WHEN sv.t_BetTicketsNr = -1 THEN 'BetTicketsNr = -1 (step_3_C)'
# MAGIC             WHEN sv.t_BetTicketsNr = 0  THEN 'BetTicketsNr = 0 (ningún step)'
# MAGIC             ELSE                             'BetTicketsNr otro: ' || cast(sv.t_BetTicketsNr as string)
# MAGIC         END AS t_BetTicketsNr_bucket,
# MAGIC         CASE
# MAGIC             WHEN sv.t_BetTicketsNr = -1 AND an2.bgt_nodes_id IS NOT NULL
# MAGIC                 THEN 'NodesNr2 válido en active_nodes_bgt'
# MAGIC             WHEN sv.t_BetTicketsNr = -1 AND sv.t_NodesNr2 = 0
# MAGIC                 THEN 'NodesNr2 = 0 (INNER JOIN falla)'
# MAGIC             WHEN sv.t_BetTicketsNr = -1 AND sv.t_NodesNr2 IS NULL
# MAGIC                 THEN 'NodesNr2 NULL (INNER JOIN falla)'
# MAGIC             WHEN sv.t_BetTicketsNr = -1
# MAGIC                 THEN 'NodesNr2 no registrado en active_nodes_bgt'
# MAGIC             ELSE 'N/A'
# MAGIC         END AS t_NodesNr2_estado
# MAGIC     FROM ausentesIds a
# MAGIC     INNER JOIN qa_silver_bgt_victoria.victoria_paymentservice.transactions sv
# MAGIC         ON a.t_TransactionsId = sv.t_TransactionsId
# MAGIC     LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt an2
# MAGIC         ON sv.t_NodesNr2 = an2.bgt_nodes_id
# MAGIC         AND an2.src_system_id = 2
# MAGIC         AND an2.is_test = false
# MAGIC ) t
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY cnt DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        DESTINATIONS = [
            (DST_TABLE_1, DST_FULL_TABLE_NAME_1, LST_KEY_1),
            (DST_TABLE_2, DST_FULL_TABLE_NAME_2, LST_KEY_2),
            (DST_TABLE_3, DST_FULL_TABLE_NAME_3, LST_KEY_3),
        ]
        for table_name, full_table_name, lst_key in DESTINATIONS:
            log.info(f"START REGISTER CHECKPOINT: {full_table_name}")

            max_date_df = spark.sql(f"""
                SELECT MAX(transactions_creation_date) as max_date FROM {full_table_name}
            """).first().max_date

            if max_date_df is None:
                log.info(f"No data in {table_name} - Checkpoint not updated")
                continue

            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=f"{SRC_FULL_TABLE_NAME}",
                schema_name=DST_SCHEMA,
                table_name=table_name,
                last_id='',
                last_data_date=str(max_date_df),
                column_name_data_date="transactions_creation_date",
                load_type=MODE,
                type_key=f"Por columnas {lst_key}"
            )
            log.info(f"FINISH REGISTER CHECKPOINT for {table_name} - Last date: {max_date_df}")

except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# Cleanup temp tables and bridge views
log.info("Cleaning up temporary tables")
for step in TMP_STEPS:
    try:
        spark.sql(f"DROP TABLE IF EXISTS {TMP}_{step}")
    except Exception as e:
        log.warning(f"Could not drop {TMP}_{step}: {e}")
log.info("Temporary tables cleaned successfully")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
