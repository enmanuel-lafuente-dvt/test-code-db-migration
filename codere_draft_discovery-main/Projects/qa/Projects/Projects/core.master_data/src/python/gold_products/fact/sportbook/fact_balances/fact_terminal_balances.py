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

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.text("transaction_date_hour",'',"transaction_date_hour")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "PAN","MEX"])
#dbutils.widgets.removeAll()

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
COUNTRY = dbutils.widgets.get("COUNTRY")
country = COUNTRY.lower()


# Origen de los datos (fuente)

SRC_CATALOG_VICTORIA= f"{CATALOG_PREFIX}silver_bgt_victoria"  # Catálogo de origen 
SRC_SCHEMA_VICTORIA= f"victoria_paymentservice" # Esquema de origen
SRC_TABLE_VICTORIA= "transactions"
SRC_FULL_TABLE_NAME_VICTORIA= f"{SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.{SRC_TABLE_VICTORIA}"

SRC_CATALOG_VALENCIA= f"{CATALOG_PREFIX}silver_bgt_valencia"  # Catálogo de origen 
SRC_SCHEMA_VALENCIA= f"valencia_paymentservice" # Esquema de origen
SRC_TABLE_VALENCIA= "transactions"
SRC_FULL_TABLE_NAME_VALENCIA= f"{SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.{SRC_TABLE_VALENCIA}"

SRC_CATALOG_MADRID= f"{CATALOG_PREFIX}silver_bgt_madrid"  # Catálogo de origen 
SRC_SCHEMA_MADRID= f"madrid_paymentservice" # Esquema de origen
SRC_TABLE_MADRID= "transactions"
SRC_FULL_TABLE_NAME_MADRID= f"{SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.{SRC_TABLE_MADRID}"


SRC_CATALOG_NODES= f"{CATALOG_PREFIX}silver_staging"   
SRC_SCHEMA_NODES= f"bgt"
SRC_TABLE_NODES= "active_nodes_bgt"
SRC_TABLE_NODES_ROOT_CALENDAR= "nodes_root_countries_calendar"
SRC_FULL_TABLE_NAME_NODES= f"{SRC_CATALOG_NODES}.{SRC_SCHEMA_NODES}.{SRC_TABLE_NODES}"
SRC_FULL_TABLE_NAME_NODES_ROOT_CALENDAR= f"{SRC_CATALOG_NODES}.{SRC_SCHEMA_NODES}.{SRC_TABLE_NODES_ROOT_CALENDAR}"



# Destino de los datos 

DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = f"fact_terminal_balances_{country}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# tablas auxiliares
SRC_CATALOG_AUX_ACCOUNT= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
SRC_SCHEMA_AUX_ACCOUNT= "etl" # Esquema de destino
SRC_TABLE_AUX_ACCOUNT = f"aux_account_{DST_TABLE}"  # Nombre de tabla destino
SRC_FULL_TABLE_NAME_AUX_ACCOUNT= f"{SRC_CATALOG_AUX_ACCOUNT}.{SRC_SCHEMA_AUX_ACCOUNT}.{SRC_TABLE_AUX_ACCOUNT}"


#Config Checkpoint
#SCHEMA_CHECKPOINT= "config"
#TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/fact/sportbook/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get transaction_date_hour

# COMMAND ----------

try:
    transaction_date_hour = dbutils.widgets.get("transaction_date_hour")
    transaction_date_hour = datetime.strptime(transaction_date_hour, "%Y-%m-%d %H:%M:%S")
    log.info(f"transaction_date_hour: {transaction_date_hour}")
    
except Exception as ex:
    log.error(f"ERROR GETTING RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###DF final

# COMMAND ----------

try: 
    log.info(f"START CREATING aux_view")

    if COUNTRY == 'ESP':
        query = f""" 

		select a.* 
		,ROW_NUMBER () OVER (PARTITION BY bgt_nodes_id, license ORDER BY j_JournalEntryMax DESC) AS RowNum
		from (
		select c.bgt_nodes_id, c.license, c.j_JournalEntryMax, c2.j_CreditBalance as Balance, c2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'C' as JournalEntryType
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j  
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a 
  		on (a_AccountsId = j_CreditAccountNr AND a_AccountNamesNr in (21) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Madrid' group by a.bgt_nodes_id, a.license) c
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries c2 on (c2.j_JournalEntriesId = c.j_JournalEntryMax)
		UNION ALL
		select d.bgt_nodes_id, d.license, d.j_JournalEntryMax, d2.j_DebitBalance as Balance, d2.j_CreationDate
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'D' as JournalEntryType
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
        on (a_AccountsId = j_DebitAccountNr AND a_AccountNamesNr in (21) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Madrid' group by a.bgt_nodes_id, a.license) d
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries d2 on (d2.j_JournalEntriesId = d.j_JournalEntryMax)
		UNION ALL
		--Calculo SST
		select c.bgt_nodes_id, c.license, c.j_JournalEntryMax, c2.j_CreditBalance as Balance, c2.j_CreationDate 
		from
		(select  a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'C' as JournalEntryType
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a 
        on (a_AccountsId = j_CreditAccountNr AND a_AccountNamesNr in (5,15,16,17,18,19) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Madrid' group by a.bgt_nodes_id, a.license) c
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries c2 on (c2.j_JournalEntriesId = c.j_JournalEntryMax)
		UNION ALL
		select d.bgt_nodes_id, d.license, d.j_JournalEntryMax, d2.j_DebitBalance as Balance, d2.j_CreationDate
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'D' as JournalEntryType
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
        on (a_AccountsId = j_DebitAccountNr AND a_AccountNamesNr in (5,15,16,17,18,19) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Madrid' group by a.bgt_nodes_id, a.license) d
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries d2 on (d2.j_JournalEntriesId = d.j_JournalEntryMax)
   
		UNION ALL

		select c.bgt_nodes_id, c.license, c.j_JournalEntryMax, c2.j_CreditBalance as Balance, c2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'C' as JournalEntryType
		from {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.transactions t 
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries j  
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a 
  		on (a_AccountsId = j_CreditAccountNr AND a_AccountNamesNr in (21) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Valencia' group by a.bgt_nodes_id, a.license) c
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries c2 on (c2.j_JournalEntriesId = c.j_JournalEntryMax)
		UNION ALL
		select d.bgt_nodes_id, d.license, d.j_JournalEntryMax, d2.j_DebitBalance as Balance, d2.j_CreationDate
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'D' as JournalEntryType
		from {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.transactions t 
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
        on (a_AccountsId = j_DebitAccountNr AND a_AccountNamesNr in (21) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Valencia' group by a.bgt_nodes_id, a.license) d
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries d2 on (d2.j_JournalEntriesId = d.j_JournalEntryMax)
		UNION ALL
		--Calculo SST
		select c.bgt_nodes_id, c.license, c.j_JournalEntryMax, c2.j_CreditBalance as Balance, c2.j_CreationDate 
		from
		(select  a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'C' as JournalEntryType
		from {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.transactions t 
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a 
        on (a_AccountsId = j_CreditAccountNr AND a_AccountNamesNr in (5,15,16,17,18,19) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Valencia' group by a.bgt_nodes_id, a.license) c
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries c2 on (c2.j_JournalEntriesId = c.j_JournalEntryMax)
		UNION ALL
		select d.bgt_nodes_id, d.license, d.j_JournalEntryMax, d2.j_DebitBalance as Balance, d2.j_CreationDate
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'D' as JournalEntryType
	    from {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.transactions t 
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
        on (a_AccountsId = j_DebitAccountNr AND a_AccountNamesNr in (5,15,16,17,18,19) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Valencia' group by a.bgt_nodes_id, a.license) d
		join {SRC_CATALOG_VALENCIA}.{SRC_SCHEMA_VALENCIA}.journalentries d2 on (d2.j_JournalEntriesId = d.j_JournalEntryMax)
  
		UNION ALL

		select c.bgt_nodes_id, c.license, c.j_JournalEntryMax, c2.j_CreditBalance as Balance, c2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'C' as JournalEntryType
		from {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.transactions t 
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries j  
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a 
  		on (a_AccountsId = j_CreditAccountNr AND a_AccountNamesNr in (21) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Victoria' group by a.bgt_nodes_id, a.license) c
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries c2 on (c2.j_JournalEntriesId = c.j_JournalEntryMax)
		UNION ALL
		select d.bgt_nodes_id, d.license, d.j_JournalEntryMax, d2.j_DebitBalance as Balance, d2.j_CreationDate
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'D' as JournalEntryType
		from {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.transactions t 
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
        on (a_AccountsId = j_DebitAccountNr AND a_AccountNamesNr in (21) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Victoria' group by a.bgt_nodes_id, a.license) d
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries d2 on (d2.j_JournalEntriesId = d.j_JournalEntryMax)
		UNION ALL
		--Calculo SST
		select c.bgt_nodes_id, c.license, c.j_JournalEntryMax, c2.j_CreditBalance as Balance, c2.j_CreationDate 
		from
		(select  a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'C' as JournalEntryType
		from {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.transactions t 
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a 
        on (a_AccountsId = j_CreditAccountNr AND a_AccountNamesNr in (5,15,16,17,18,19) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Victoria' group by a.bgt_nodes_id, a.license) c
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries c2 on (c2.j_JournalEntriesId = c.j_JournalEntryMax)
		UNION ALL
		select d.bgt_nodes_id, d.license, d.j_JournalEntryMax, d2.j_DebitBalance as Balance, d2.j_CreationDate
		from
		(select a.bgt_nodes_id, a.license, max(j_JournalEntriesId) as j_JournalEntryMax, 'D' as JournalEntryType
		from {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.transactions t 
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries j 
        on (j_TransactionsNr = t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
        on (a_AccountsId = j_DebitAccountNr AND a_AccountNamesNr in (5,15,16,17,18,19) AND j_StatusNr = 100001 )
		where t_CreationDate < '{transaction_date_hour}'
		and a.license = 'Victoria' group by a.bgt_nodes_id, a.license) d
		join {SRC_CATALOG_VICTORIA}.{SRC_SCHEMA_VICTORIA}.journalentries d2 on (d2.j_JournalEntriesId = d.j_JournalEntryMax)

		) a


        """
    elif COUNTRY == 'PAN':
        query = f""" 
		select a.* 
		,ROW_NUMBER () OVER (PARTITION BY bgt_nodes_id, license ORDER BY j_JournalEntryMax DESC) AS RowNum
		from (
		select a1.bgt_nodes_id, a1.license, a1.j_JournalEntryMax, a2.j_CreditBalance as Balance, a2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j.j_JournalEntriesId) as j_JournalEntryMax
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
		on (j.j_TransactionsNr = t.t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
		on (a.a_AccountsId = j.j_CreditAccountNr AND j.j_StatusNr = 100001)
		where  t.t_CreationDate <= '{transaction_date_hour}'
		and a.license = 'Panama' group by a.bgt_nodes_id, a.license) a1
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries a2 on (a2.j_JournalEntriesId = a1.j_JournalEntryMax)

		UNION ALL
  
		select a1.bgt_nodes_id, a1.license, a1.j_JournalEntryMax, a2.j_CreditBalance as Balance, a2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j.j_JournalEntriesId) as j_JournalEntryMax
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
		on (j.j_TransactionsNr = t.t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
		on (a.a_AccountsId = j.j_DebitAccountNr AND j.j_StatusNr = 100001)
		where   t.t_CreationDate <= '{transaction_date_hour}'
		and a.license = 'Panama' group by a.bgt_nodes_id, a.license) a1   
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries a2 on (a2.j_JournalEntriesId = a1.j_JournalEntryMax)
		) a

        """

    elif COUNTRY == 'MEX':
        query = f""" 
		select a.* 
		,ROW_NUMBER () OVER (PARTITION BY bgt_nodes_id, license ORDER BY j_JournalEntryMax DESC) AS RowNum
		from (
		select a1.bgt_nodes_id, a1.license, a1.j_JournalEntryMax, a2.j_CreditBalance as Balance, a2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j.j_JournalEntriesId) as j_JournalEntryMax
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
		on (j.j_TransactionsNr = t.t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
		on (a.a_AccountsId = j.j_CreditAccountNr AND j.j_StatusNr = 100001)
		where  t.t_CreationDate <= '{transaction_date_hour}'
		and a.license = 'Mexico' group by a.bgt_nodes_id, a.license) a1
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries a2 on (a2.j_JournalEntriesId = a1.j_JournalEntryMax)

		UNION ALL
  
		select a1.bgt_nodes_id, a1.license, a1.j_JournalEntryMax, a2.j_CreditBalance as Balance, a2.j_CreationDate 
		from
		(select a.bgt_nodes_id, a.license, max(j.j_JournalEntriesId) as j_JournalEntryMax
		from {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.transactions t 
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries j 
		on (j.j_TransactionsNr = t.t_TransactionsId)
		join {SRC_FULL_TABLE_NAME_AUX_ACCOUNT} a
		on (a.a_AccountsId = j.j_DebitAccountNr AND j.j_StatusNr = 100001)
		where  t.t_CreationDate <= '{transaction_date_hour}'
		and a.license = 'Mexico' group by a.bgt_nodes_id, a.license) a1
		join {SRC_CATALOG_MADRID}.{SRC_SCHEMA_MADRID}.journalentries a2 on (a2.j_JournalEntriesId = a1.j_JournalEntryMax)
		) a

        """

    df = spark.sql(query)
    df.createOrReplaceTempView("aux_view")   
    log.info(f"aux_view created successfully")

except Exception as ex:
    log.error(f"ERROR CREATING aux_view  --> {ex}")    
    raise ex

# COMMAND ----------

try: 
    log.info(f"START CREATING aux2_view")

    query = f""" 
    select a.*
    , cast('{transaction_date_hour}' as TIMESTAMP) as transactions_date
    , cast(((YEAR(cast('{transaction_date_hour}' as TIMESTAMP)) * 100 + MONTH(cast('{transaction_date_hour}' as TIMESTAMP))) * 100 + DAY(cast('{transaction_date_hour}' as TIMESTAMP))) * 100 + DATEPART("HOUR",cast('{transaction_date_hour}' as TIMESTAMP)) as int) AS transactions_date_hour
    , '{COUNTRY}' as cod_country
    , case when a.license ='Valencia' then cast(1 as int) when a.license ='Victoria' then cast(2 as int) else cast(3 as int) end as src_system_id
    from aux_view a
    where a.Balance > 0	and a.RowNum = 1
    """

    df = spark.sql(query)
    df.createOrReplaceTempView("aux2_view") 
    log.info(f"aux2_view created successfully")
    
except Exception as ex:
    log.error(f"ERROR CREATING aux2_view  --> {ex}")    
    raise ex

# COMMAND ----------

try: 
    log.info(f"START CREATING df_final")

    query = f""" 
    select 
    a.bgt_nodes_id
    ,a.license	
    ,a.j_JournalEntryMax as last_journal_id
    ,a.Balance	as balance_amount
    ,a.j_CreationDate as journal_creation_date
    ,a.transactions_date as transactions_local_creation_date
    ,a.transactions_date_hour as transactions_local_creation_date_hour
    ,a.cod_country
    ,a.src_system_id	
    ,dn.id_node as id_node

    ,dn.id_terminal
    ,dn.id_customercard
    ,dn.id_license
    ,dn.id_hall
    ,dn.id_partnership
    ,dn.id_thirdparties
    ,dn.id_geography
    ,nrcc.time_zone
    ,convert_timezone(nrcc.time_zone, 'UTC', transactions_date) as transactions_creation_date
	,TIMESTAMPADD(HOUR, nrcc.offset_business_time, transactions_date) AS transactions_local_business_creation_date

    from aux2_view a
    left join {DST_CATALOG}.sportbook.dim_nodes dn
    on dn.nodes_id = a.bgt_nodes_id and dn.system_id = a.src_system_id
    join {SRC_FULL_TABLE_NAME_NODES} as an
    on a.bgt_nodes_id = an.bgt_nodes_id and a.src_system_id=an.src_system_id and an.is_test = false
    join {SRC_FULL_TABLE_NAME_NODES_ROOT_CALENDAR} as nrcc
    on an.node_root_bgt_id = nrcc.node_root_bgt_id and an.src_system_id=nrcc.src_system_id

    """

    df_final = spark.sql(query)
    log.info(f"df_final created successfully")
    

except Exception as ex:
    log.error(f"ERROR CREATING df_final  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Count

# COMMAND ----------

#try:
#    log.info(f"START COUNT FINAL DATA ")
#    record_count = df_final.count()
#    log.info(f"Total records to process: {record_count}")

#except Exception as ex:
#    log.error(f"ERROR COUNT FINAL DATA --> {ex}")    
#    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Audit columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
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
# MAGIC ###Delete records

# COMMAND ----------

try:
    log.info(f"START DELETING RECORDS IN {DST_FULL_TABLE_NAME}")
    spark.sql(f"DELETE FROM {DST_FULL_TABLE_NAME} WHERE transactions_local_creation_date = '{transaction_date_hour}'")
    log.info(f"RECORDS DELETED IN {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR DELETING RECORDS IN {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    #if record_count == 0:
    #    log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    #else:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

    functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_final)    
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    #log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

 # Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.catalog.dropTempView("aux_view")
    spark.catalog.dropTempView("aux2_view")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
