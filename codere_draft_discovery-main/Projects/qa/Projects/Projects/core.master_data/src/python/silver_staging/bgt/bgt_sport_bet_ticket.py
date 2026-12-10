# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC
# MAGIC
# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
# dbutils.widgets.text("DATE_INI",'',"DATE_INI")
# dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
# dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
# dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.removeAll()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

LICENSE = dbutils.widgets.get("LICENSE") 
MODE = dbutils.widgets.get("MODE")

SISTEMA = None
if LICENSE == "victoria":
    SISTEMA = 2 
elif LICENSE == "madrid":
    SISTEMA = 3
elif LICENSE == "valencia":
    SISTEMA = 1

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}silver_bgt_{LICENSE}"  # Catálogo de origen 
SRC_SCHEMA= f"{LICENSE}_bettingservice" # Esquema de origen
SRC_TABLE= "bettickets"
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA= "bgt" # Esquema de destino
DST_TABLE = f"bgt_sport_bet_ticket_{LICENSE}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY =["bet_ticket_id","src_system_id"]

#Funcion Catalog
FUNC_CATALOG= f"{CATALOG_PREFIX}common"


#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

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

### Cleanup Temp Tables from previous run

TMP_STEPS = ["first_step", "initial_table", "bank_legs", "num_lineas", "is_payback", "is_free_bet", "fecha_resolucion", "mejora_tu_premio", "sports_ticket", "selecciones_ticket", "pago_ticket", "nodo_reasignado", "multiplicador", "final"]

for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")
log.info("Temp tables cleanup completed")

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
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"MODE = {MODE}")
        log.info(f"GET LAST VALUE FOR {DST_FULL_TABLE_NAME} IN CHEKPOINT AS START DATE")
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        

        START_DATE = str(last_checkpoint_value)
        
        log.info(f"GET LAST VALUE PRESENT IN {SRC_FULL_TABLE_NAME} AS END DATE")

        # query devuelve directamente la fecha máxima
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(bt_CreationDate) as fecha FROM {SRC_FULL_TABLE_NAME} 
                WHERE bt_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
                UNION ALL
                SELECT MAX(bt_LastActivityDate) as fecha FROM {SRC_FULL_TABLE_NAME} 
                WHERE bt_LastActivityDate >= CAST('{START_DATE}' AS TIMESTAMP)
            )
        """).first().max_date
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        # Inicializar fechas
        START_DATE = None
        END_DATE = None 
        if DATE_INI_str != 'null' and DATE_INI_str != '' and DATE_FIN_str != 'null' and DATE_FIN_str != '': 
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")   
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full Mode
        log.info(f"MODE = {MODE}")
        START_DATE = '1900-01-01'
        
        # Para Full: sin filtro WHERE
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(bt_CreationDate) as fecha FROM {SRC_CATALOG}.{LICENSE}_bettingservice.BetTickets
                UNION ALL
                SELECT MAX(bt_LastActivityDate) as fecha FROM {SRC_CATALOG}.{LICENSE}_bettingservice.BetTickets
            )
        """).first().max_date

        # Convertir a string si es necesario
        END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())
    
    log.info(f"START_DATE: {START_DATE} END_DATE: {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #Beginning of Table Creation

# COMMAND ----------

# MAGIC %md
# MAGIC ### First step

# COMMAND ----------

try:
    log.info("START - Creating First Step table")

    query = f"""
        CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_first_step AS
        SELECT  
         bt.bt_BetTicketsId as bet_ticket_id
        ,n.src_system_id as src_system_id
        ,CAST(bt.bt_PIN as string) as bet_ticket_pin
        ,concat(CAST(bt.bt_PIN as string), CAST(bt.bt_BetTicketsId as string)) as bet_ticket_pin_id
        ,'Desktop' AS bet_ticket_online_device

        ,bt.bt_NodesNr as bgt_nodes_id
        ,n.bgt_node_type_name as bgt_node_type_name

        ,CASE WHEN n.src_system_id == 3 then n.country else 'España' end as country
        ,n.time_zone
        ,7 as offset_business_time

        ,bt.bt_CreationDate as bet_ticket_creation_date 
        ,bt.bt_LastActivityDate as bet_ticket_modification_date 
        ,FROM_UTC_TIMESTAMP(bt.bt_CreationDate, n.time_zone) AS bet_ticket_local_creation_date
        ,TIMESTAMPADD(HOUR, -(offset_business_time), FROM_UTC_TIMESTAMP(bt.bt_CreationDate, n.time_zone)) AS bet_ticket_local_business_creation_date

        ,be.be_X as bet_ticket_x
        ,be.be_Y as bet_ticket_y
        ,be.be_NumberOfWays as bet_ticket_number_of_ways
        ,be.be_Stake/100.00 as bet_ticket_stake
        ,be.be_WonAmount/100.00 as bet_ticket_won_amount
        ,be.be_StornoAmount/100.00 as bet_ticket_storno_amount
        ,CAST(bt.bt_Status as smallint) as bet_ticket_status  
        ,bt.bt_BettingServiceVersion as bet_ticket_service_version
        ,bt.bt_ClientIP as bet_ticket_client_ip
        ,bt.bt_ClientVersion as bet_ticket_client_version
        ,bt.bt_ValidityPeriodInDays as bet_ticket_client_validity_period_in_days
        ,bt.bt_MaxPayoutAmount/100.00 as bet_ticket_max_payout_amount


        FROM {SRC_CATALOG}.{LICENSE}_bettingservice.BetTickets bt  
        join {SRC_CATALOG}.{LICENSE}_bettingservice.Bets be on(bt.bt_BetTicketsId = be.be_BetticketsNr) 
        join {DST_CATALOG}.bgt.active_nodes_bgt n 
            ON ( bt.bt_NodesNr = n.bgt_nodes_id and n.src_system_id = {SISTEMA} )
        where 
        (bt.bt_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
        and bt.bt_CreationDate <= CAST('{END_DATE}' AS TIMESTAMP))
        or 
        (bt.bt_LastActivityDate >= CAST('{START_DATE}' AS TIMESTAMP)
        and bt.bt_LastActivityDate <= CAST('{END_DATE}' AS TIMESTAMP))
        """

    spark.sql(query)

    log.info(f"First Step table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING INITIAL TABLE -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Initial Table

# COMMAND ----------

try:
    log.info("START - Creating the Initial Table")
    
    query = f"""
        CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table AS
        SELECT 
        iv.bet_ticket_id
        , iv.src_system_id
        , iv.bet_ticket_pin
        , iv.bet_ticket_pin_id
        , iv.bet_ticket_online_device

        , iv.bgt_nodes_id
        , iv.bgt_node_type_name
        , iv.country
        , iv.time_zone
        , iv.offset_business_time

        , iv.bet_ticket_creation_date
        , iv.bet_ticket_modification_date
        , iv.bet_ticket_local_creation_date
        , iv.bet_ticket_local_business_creation_date

        , iv.bet_ticket_x
        , iv.bet_ticket_y
        , iv.bet_ticket_number_of_ways
        , iv.bet_ticket_stake
        , iv.bet_ticket_won_amount
        , iv.bet_ticket_storno_amount
        , iv.bet_ticket_status  
        , iv.bet_ticket_service_version
        , iv.bet_ticket_client_ip
        , iv.bet_ticket_client_version
        , iv.bet_ticket_client_validity_period_in_days
        , 0 as IdProveedor
        , CAST(t.btboi_BonusOffersNr AS INT) as GeneratedBonusId
        , t.btboi_GeneratedVoucherCode as GeneratedVoucherCode
        FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_first_step iv 
        LEFT OUTER JOIN 
        (
            select 
             btboi.btboi_BetTicketsNr
            ,btboi.btboi_BonusOffersNr
            ,btboi.btboi_GeneratedVoucherCode
            ,row_number() over (partition by btboi.btboi_BetTicketsNr order by COALESCE(bv.bv_CreationDate, CURRENT_TIMESTAMP()) ASC, btboi.btboi_BetTicketBonusOfferInformationsId ASC) as orderNumber
            from {DST_CATALOG}.etl.aux_{DST_TABLE}_first_step iv 
            join {SRC_CATALOG}.{LICENSE}_bettingservice.betticketbonusofferinformations btboi
                on ( btboi.btboi_BetTicketsNr = iv.bet_ticket_id )
            left join {SRC_CATALOG}.{LICENSE}_bonusservice.bonusvouchers bv
                on ( btboi.btboi_GeneratedVoucherCode = bv.bv_BonusVoucherCode )
            where btboi.btboi_UsedVoucherCode IS NULL 
            and btboi.btboi_BonusType in (1,2,7,10,10)
        ) t
        on (iv.bet_ticket_id = t.btboi_BetTicketsNr)
        where COALESCE(t.orderNumber, 1) = 1
        order by bet_ticket_id
    
    """

    spark.sql(query)

    log.info(f"Initial Table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING INITIAL TABLE -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 view : BankLegs_view 

# COMMAND ----------

try:  

    log.info("START - Creating BankLegs table")

    BankLegs_query = f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_bank_legs AS
    select iv.bet_ticket_id as bet_ticket_id
    , count(distinct coalesce(btai.btai_EventID,0)) as bet_ticket_bank_legs
    from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
    join {SRC_CATALOG}.{LICENSE}_bettingservice.bets be  on (be.be_BetTicketsNr=iv.bet_ticket_id) 
    join {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br  on(be.be_BetsId=br.br_BetsNr and br.br_L_isBankLeg = true) left outer join {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos btai  
    on(iv.bet_ticket_id=btai.btai_BetTicketsNr and br.br_ResultsNr = btai.btai_BetResultsNr and btai.btai_CultureId in(7, -1))
    group by iv.bet_ticket_id
    """
    spark.sql(BankLegs_query)

    log.info("BankLegs table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 view : NumLineas_view 

# COMMAND ----------

try: 
    log.info("START - Creating NumLineas table")
    
    NumLineas_query = f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_num_lineas AS
    select IdTicket
    ,sum(N1) as NumLineas
		from(
            SELECT distinct 
                            
            iv.bet_ticket_id as IdTicket, 
            BetResults.br_BetTypeLegsNr as bl_BetTypeLegsNr, 
            BetResults.br_TL_Type as BetLegType,
            {FUNC_CATALOG}.bgt.f_getnumberofbetlegcombinations(BetResults.br_TL_Type,count(1) over (partition by iv.bet_ticket_id,BetResults.br_BetTypeLegsNr, BetResults.br_TL_Type)) as N1    
            from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv  join
            {SRC_CATALOG}.{LICENSE}_bettingservice.bets Bets  on( iv.bet_ticket_id = be_BetTicketsNr ) join
            {SRC_CATALOG}.{LICENSE}_bettingservice.betresults BetResults  on(be_BetsID=br_BetsNr)
            where br_TL_Type in(13004,13008,13032) and br_VL_Place <0 
            group by iv.bet_ticket_id,br_BetTypeLegsNr,BetResults.br_TL_Type

			UNION ALL
		
			select distinct iv.bet_ticket_id as IdTicket,
					br_BetTypeLegsNr,
					br_TL_Type as BetLegType,
					1 as N1
			from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv  join
				{SRC_CATALOG}.{LICENSE}_bettingservice.bets Bets  
    			on( iv.bet_ticket_id = be_BetTicketsNr ) join
				{SRC_CATALOG}.{LICENSE}_bettingservice.betresults BetResults  
    			on(be_BetsID=br_BetsNr)
			where br_TL_Type in(13004,13008,13032) and 
				br_VL_Place>-1
			group by iv.bet_ticket_id,br_BetTypeLegsNr,BetResults.br_TL_Type

			UNION ALL

			select distinct iv.bet_ticket_id as IdTicket,
					br_ResultsNr,
					br_TL_Type as BetLegType,
					1 as N1
			from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv  join
				{SRC_CATALOG}.{LICENSE}_bettingservice.bets Bets  on( iv.bet_ticket_id = be_BetTicketsNr ) join
				{SRC_CATALOG}.{LICENSE}_bettingservice.betresults BetResults  on(be_BetsID=br_BetsNr)
			where br_TL_Type in(12998,13000,13001,13002,13016,13064,13128) 
			group by iv.bet_ticket_id,br_ResultsNr,BetResults.br_TL_Type

			UNION ALL

			select ref2ext.bet_ticket_id,
					ref2ext.br_BetTypeLegsNr,
					ref2ext.btl_Type,
					sum(ref2ext.N) as N1 from
			(select  ref2.bet_ticket_id,ref2.br_BetTypeLegsNr,ref2.btl_Type,round(exp(sum(log(NULLIF(N, 0)))),0) as N from 
				(select bet_ticket_id,btai_EventId,br_BetTypeLegsNr,btl_Type,count(*) as N from 
					(
					select  iv.bet_ticket_id,
							btl_BetTypeLegsId,
							br_BetTypeLegsNr,
							btl_Type,
							(select btai_EventId 
							from {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos   
							where iv.bet_ticket_id = btai_BetTicketsNr and 
								btai_BetResultsNr = br_ResultsNr LIMIT 1) as btai_EventId
					from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv  join
						{SRC_CATALOG}.{LICENSE}_bettingservice.bets on( iv.bet_ticket_id = be_BetTicketsNr ) join
						{SRC_CATALOG}.{LICENSE}_bettingservice.bettypelegs on(be_BetsID=btl_BetsNr and btl_Type=13256) join
						{SRC_CATALOG}.{LICENSE}_bettingservice.betresults on(br_BetTypeLegsNr = btl_BetTypeLegsId and be_BetsID = br_BetsNr and br_TL_Type = 13256) 
					
					) as ref2int
				group by bet_ticket_id,btai_EventID,br_BetTypeLegsNr,btl_Type
				) as ref2
				group by bet_ticket_id,br_BetTypeLegsNr,btl_Type
			) as ref2ext
			group by bet_ticket_id,br_BetTypeLegsNr,btl_Type    
		) as ref
	group by IdTicket
	"""
 
    spark.sql(NumLineas_query)
    
    log.info("NumLineas table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 view : IsPayback_view 

# COMMAND ----------

try: 
    log.info("START - Creating IsPayback table")


    IsPayback_query = f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_is_payback AS
    select iv.bet_ticket_id as IdTicket, 
           CAST(1 AS INT) AS IsPayback
    FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
    join {SRC_CATALOG}.{LICENSE}_bettingservice.bets be 
        ON be.be_betticketsnr = iv.bet_ticket_id  
	join {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br 
        ON be.be_BetsId = br.br_BetsNr 
        AND br.br_IsPaybackResult = true 
    group by iv.bet_ticket_id
    """
    
    spark.sql(IsPayback_query)

    log.info("IsPayback table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 view : IsFreeBet_view 

# COMMAND ----------

try: 
    log.info("START - Creating IsFreeBet table")


    _bonus_types_freebet     = "(1,2,7,10)"
    _bonus_types_nonfreebet  = "= 11"

    IsFreeBet_query = f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_is_free_bet AS
    select
    iv.bet_ticket_id as IdTicket, 
    cast(1 as INT) IsFreeBet, 
    bo.bo_BonusOfferId as BonusId, 
    bv.bv_BonusVoucherCode as VoucherCode , 
    btboi.btboi_BetTicketsNr as GeneratedVoucherByTicketId
        FROM {SRC_CATALOG}.{LICENSE}_bettingservice.BetTicketProperties btp  
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv  
            on (iv.bet_ticket_id = btp.btp_BetTicketsNr and (btp.btp_keyTypesNr = 22  OR btp.btp_Key = 'VoucherCode')) 
        INNER JOIN {SRC_CATALOG}.{LICENSE}_BonusService.BonusVouchers bv  
            on (btp.btp_Value = bv.bv_BonusVoucherCode  ) 
        INNER JOIN {SRC_CATALOG}.{LICENSE}_BonusService.BonusOffers bo 
            ON (bv.bv_BonusOfferNr = bo.bo_BonusOfferId and bo.bo_BonusTypeNr IN {_bonus_types_freebet})
        LEFT JOIN {SRC_CATALOG}.{LICENSE}_bettingservice.BetTicketBonusOfferInformations btboi  
            ON (btboi.btboi_GeneratedVoucherCode = bv.bv_BonusVoucherCode) 

    union all

    select 
    iv.bet_ticket_id as IdTicket, 
    cast(0 as INT) IsFreeBet, 
    bo.bo_BonusOfferId as BonusId, 
    null as VoucherCode, 
    null as GeneratedVoucherByTicketId
        FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.BetTicketBonusOfferInformations btboi 
        on (iv.bet_ticket_id = btboi.btboi_BetTicketsNr)
        join {SRC_CATALOG}.{LICENSE}_BonusService.BonusOffers bo 
        ON (btboi.btboi_BonusOffersNr = bo.bo_BonusOfferId and bo.bo_BonusTypeNr {_bonus_types_nonfreebet})

    """

    spark.sql(IsFreeBet_query)

    log.info("IsFreeBet table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 view : FechaResolucion_view 

# COMMAND ----------

try: 
    log.info("START - Creating FechaResolucion table")

    FechaResolucion_query = f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_fecha_resolucion AS
    select iv.bet_ticket_id,
           MAX(t.t_CreationDate) as FechaResolucionUtc,
           from_utc_timestamp(MAX(t.t_CreationDate), iv.time_zone) as FechaResolucionLocal,
           from_utc_timestamp(TIMESTAMPADD(HOUR, -(iv.offset_business_time), MAX(t.t_CreationDate)), iv.time_zone) as FechaResolucionJornadaNegocio
    from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv
    join {SRC_CATALOG}.{LICENSE}_paymentservice.transactions t 
        ON t.t_BetTicketsNr = iv.bet_ticket_id
        AND t.t_TransactionTypesNr in (120,121,130,131)
    group by iv.bet_ticket_id, iv.offset_business_time, iv.time_zone
    """

    spark.sql(FechaResolucion_query)

    log.info("FechaResolucion table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 view : MejoraTuPremio_view 

# COMMAND ----------

try: 
    log.info("START - Creating MejoraTuPremio table")


    MejoraTuPremio_query = f"""
        CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_mejora_tu_premio AS
        select t.bet_ticket_id, 
        case when max(NumberMejora) > 0 then cast(1 as INT) else cast(0 as INT) end as IsMejoraTuPremio
        from
            (
            select iv.bet_ticket_id,
                    count(distinct tsp.sport_bgt_code) as NumberMejora
            from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
            join {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos btai
                ON( iv.bet_ticket_id = btai.btai_betticketsnr )
            join {DST_CATALOG}.bgt.sports_bgt_mapping tsp 
                ON( tsp.sport_bgt_code = btai.btai_SportsId and tsp.sport_bgt_name = 'Mejora tu premio')
            group by iv.bet_ticket_id
            
            union all 

            select iv.bet_ticket_id,
                    count(1) as NumberMejora
            from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
            join {SRC_CATALOG}.{LICENSE}_bettingservice.betticketbonusofferinformations btb 
                ON( btb.btboi_BetTicketsNr = iv.bet_ticket_id )
            join {SRC_CATALOG}.{LICENSE}_bonusservice.bonusoffers bo 
                ON( btb.btboi_BonusOffersNr = bo.bo_BonusOfferId and bo.bo_BonusTypeNr = 6)
            group by iv.bet_ticket_id

            ) t
            group by bet_ticket_id

    """

    spark.sql(MejoraTuPremio_query)

    log.info("MejoraTuPremio table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 view : SportsTicket_view 

# COMMAND ----------

try: 
    log.info("START - Creating SportsTicket table")
  
    SportsTicket_query = f"""

      CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_sports_ticket AS
      select 
       bet_ticket_id
      ,SportCode
      ,cast(case when ifnull(NumberSports,0) > 1 then -1 else ifnull(SportsId,0) end as bigint) as SportsId
      ,case when ifnull(NumberSports,0) > 1 then -2 else ifnull(SportCode,0) end as IdDeporte
      ,NumberSports
      from
        (select iv.bet_ticket_id
                ,min(tsp.sport_bgt_code) as SportCode
                ,min(tsp.dim_sport_id) as SportsId
                ,count(distinct tsp.dim_sport_id) as NumberSports
        from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv
        join {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos btai
          ON (iv.bet_ticket_id = btai.btai_betticketsnr)
        join {DST_CATALOG}.bgt.sports_bgt_mapping tsp
          ON (tsp.sport_bgt_code = btai.btai_SportsId
        and not tsp.sport_bgt_name = 'Mejora tu premio')
        group by iv.bet_ticket_id 
        ) t

    """

    spark.sql(SportsTicket_query)

    log.info("SportsTicket table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 view : SeleccionesTicket_view 

# COMMAND ----------

try: 
    log.info("START - Creating SeleccionesTicket table")

    SeleccionesTicket_query = f"""

        CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_selecciones_ticket AS
        select
            IdTicket as bet_ticket_id
            ,NumIsLive
            ,NumIsNotLive
            ,Selecciones
            ,cast(case  when (Selecciones) = (NumIsNotLive) then 1          
                        when (Selecciones) = (NumIsLive) then 2            
                        when (NumIsLive) > 0 AND (NumIsNotLive) > 0 then 3 
                        else 0 end as tinyint) as IdClasificacionTicket   
            from
                (select 
                    aux.IdTicket,
                    sum(case when aux.btai_IsLive = false then 0 else 1 end) as NumIsLive, 
                    sum(case when aux.btai_IsLive = false then 1 else 0 end) as NumIsNotLive, 
                    sum(1) as Selecciones
                        from (
                            select btai.btai_betticketsnr as IdTicket
                                , btai.btai_IsLive
                                , tsp.sport_bgt_name
                                , ROW_NUMBER() over (partition by btai.btai_betticketsnr, btai.btai_BetResultsNr order by btai.btai_EventId desc, btai.btai_CultureId desc) Orden
                                from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv  
                                join {SRC_CATALOG}.{LICENSE}_bettingservice.betticketadditionalinfos btai
                                ON ( iv.bet_ticket_id = btai.btai_betticketsnr )
                                left join {DST_CATALOG}.bgt.sports_bgt_mapping tsp 
                                ON ( tsp.sport_bgt_code = btai.btai_SportsId )
                            ) aux
                    where aux.Orden = 1
                      and (aux.sport_bgt_name IS NULL OR aux.sport_bgt_name != 'Mejora tu premio')
                    group by aux.IdTicket) t

    """

    spark.sql(SeleccionesTicket_query)

    log.info("SeleccionesTicket table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 view : PagoTicket_view 

# COMMAND ----------

try: 
    log.info("START - Creating PagoTicket table")

  
    PagoTicket_query = f"""

    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_pago_ticket AS
    select iv.bet_ticket_id
      ,MAX(btt.btt_CreationDate) as FechaPagoTicketUtc
      ,from_utc_timestamp(MAX(btt.btt_CreationDate),iv.time_zone) AS FechaPagoTicketLocal
      ,timestampadd(HOUR,-iv.offset_business_time,from_utc_timestamp(MAX(btt.btt_CreationDate),iv.time_zone)) AS FechaPagoTicketJornadaNegocio
      ,MAX(btt.btt_TargetNodesNr) as CodNodoPagoTicket
    from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
    join {SRC_CATALOG}.{LICENSE}_bettingservice.bettickettransactions btt 
    ON ( iv.bet_ticket_id = btt.btt_BetTicketsNr
      and (btt.btt_PaidoutWinnings+btt.btt_PaidoutStornos) > 0
      and btt.btt_BetTicketTransactionTypesNr = 3 )
    GROUP BY iv.bet_ticket_id, iv.offset_business_time, iv.time_zone

    """

    spark.sql(PagoTicket_query)

    log.info("PagoTicket table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 view : NodoReasignado_view 

# COMMAND ----------

try: 
    log.info("START - Creating NodoReasignado table")

    NodoReasignado_query = f"""
        CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_nodo_reasignado AS
        SELECT
            iv.bet_ticket_id,
            t2.CodNodoReasignado
        FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv
        JOIN LATERAL (
            SELECT 
                CASE 
                    WHEN COALESCE(t2.t_NodesNr2, 0) = 0 
                    THEN t2.t_NodesNr1 
                    ELSE t2.t_NodesNr2 
                END AS CodNodoReasignado
            FROM {SRC_CATALOG}.{LICENSE}_paymentservice.transactions t2
            WHERE t2.t_transactiontypesnr IN (100, 101)
            AND t2.t_betticketsnr = iv.bet_ticket_id
            ORDER BY t2.t_TransactionsId
            LIMIT 1
        ) t2

    """

    spark.sql(NodoReasignado_query)

    log.info("NodoReasignado table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11 view : Multiplicador_view 

# COMMAND ----------

try: 
    log.info("START - Creating Multiplicador table")

    Multiplicador_query = f"""

    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_multiplicador AS
    select bet_ticket_id
    ,max(TipoComplejidadPata) as TipoComplejidadPata
    ,CAST(case	
            when min(sign(MultiplicadorInicial)) = -1 then -1.00
            else  
                case when bet_ticket_x=1 then sum(MultiplicadorInicial) 
                    else 
                    case when bet_ticket_x=bet_ticket_y and bet_ticket_x>1 and bet_ticket_number_of_ways < 2 then COALESCE(EXP(SUM(LOG(ABS(NULLIF(MultiplicadorInicial,0.0))))),0.0) 
                    else AVG(MultiplicadorInicial)  
                end
            end
    end as decimal(38,4)) as MultiplicadorInicial
    ,CAST(case	
            when min(sign(MultiplicadorResolucion)) = -1 then -1.00
            else  
                case when bet_ticket_x=1 then sum(MultiplicadorResolucion)
                    else 
                    case when bet_ticket_x=bet_ticket_y and bet_ticket_x>1 and bet_ticket_number_of_ways < 2 then 
                        (case when SUM(CASE WHEN MultiplicadorResolucion=0.00 THEN 1 ELSE 0 END)>0 then 0.00 
                                else COALESCE(EXP(SUM(LOG(ABS(NULLIF((CASE WHEN MultiplicadorInicial=0.00 THEN 1 ELSE 0 END),0.0))))),0.0) 
                        end) 
                    else AVG(MultiplicadorResolucion) 
                    end
                end
    end as decimal(38,4)) as MultiplicadorResolucion
    from
    (
        select distinct 
        iv.bet_ticket_id
        ,iv.bet_ticket_x
        ,iv.bet_ticket_y
        ,iv.bet_ticket_number_of_ways
        ,cast(1 as tinyint) as TipoComplejidadPata
        ,br.br_odd as MultiplicadorInicial
        ,br.br_SettlementOdd as MultiplicadorResolucion
        from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.bets be
        on (iv.bet_ticket_id = be.be_BetticketsNr) 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br
        on (br.br_TL_Type = 12997 and be.be_BetsId = br.br_BetsNr) 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.bettypelegs btl
        on (be.be_BetsId = btl.btl_BetsNr and br.br_BetTypeLegsNr= btl.btl_BettypeLegsId)

        union all 

        select iv.bet_ticket_id
        ,iv.bet_ticket_x
        ,iv.bet_ticket_y
        ,iv.bet_ticket_number_of_ways
        ,cast(1 as tinyint) as TipoComplejidadPata
        ,br.br_odd as MultiplicadorInicial
        ,br.br_SettlementOdd as MultiplicadorResolucion
        from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.bets be
        on (iv.bet_ticket_id = be.be_BetticketsNr) 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br
        on (br.br_TL_Type in(13004,13008,13032) and be.be_BetsId = br.br_BetsNr) 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.bettypelegs btl
        on (be.be_BetsId = btl.btl_BetsNr and br.br_BetTypeLegsNr = btl.btl_BettypeLegsId)


        union all 

        select iv.bet_ticket_id
        ,iv.bet_ticket_x
        ,iv.bet_ticket_y
        ,iv.bet_ticket_number_of_ways
        ,cast(0 as tinyint) as TipoComplejidadPata
        ,br.br_odd as MultiplicadorInicial
        ,br.br_SettlementOdd as MultiplicadorResolucion
        from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.bets be
        on (iv.bet_ticket_id = be.be_BetticketsNr) 
        join {SRC_CATALOG}.{LICENSE}_bettingservice.betresults br
        on (br.br_TL_Type in(12998,13000,13001,13002,13016,13064,13128,13256) and be.be_BetsId=br.br_BetsNr)
    ) t
    group by bet_ticket_id, bet_ticket_x, bet_ticket_y, bet_ticket_number_of_ways

    """

    spark.sql(Multiplicador_query)

    log.info("Multiplicador table created successfully")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA")

    final_query = f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_final AS
    select 
         iv.bet_ticket_id
        , iv.src_system_id           
        , iv.bgt_nodes_id            
        , iv.bgt_node_type_name      
        , iv.bet_ticket_pin         
        , iv.bet_ticket_pin_id     
        , iv.country
        , iv.time_zone as time_zone
        , iv.offset_business_time
        , iv.bet_ticket_creation_date 
        , iv.bet_ticket_modification_date 
        , iv.bet_ticket_local_creation_date
        , iv.bet_ticket_local_business_creation_date
        , iv.bet_ticket_x
        , iv.bet_ticket_y
        , iv.bet_ticket_number_of_ways
        , iv.bet_ticket_stake
        , iv.bet_ticket_won_amount
        , iv.bet_ticket_storno_amount
        , iv.bet_ticket_status  
        , iv.bet_ticket_service_version
        , iv.bet_ticket_client_ip
        , iv.bet_ticket_client_version
        , iv.bet_ticket_client_validity_period_in_days
        , COALESCE(mtplv.MultiplicadorInicial, 0) AS initial_odd
        , COALESCE(
            CAST(
                CASE 
                    WHEN iv.bet_ticket_status = 3001 AND iv.bet_ticket_stake <> 0 
                        THEN (iv.bet_ticket_won_amount + iv.bet_ticket_storno_amount) / NULLIF(iv.bet_ticket_stake, 0)
                    ELSE mtplv.MultiplicadorResolucion
                END 
            AS DECIMAL(10,4)), 0) AS settlement_odd   
        , CASE 
                WHEN iv.bgt_node_type_name <> 'CustomerCards' 
                    THEN COALESCE(iv.bgt_nodes_id, 0) 
                ELSE COALESCE(nrav.CodNodoReasignado, 0)
            END AS bgt_node_channel_id
        , COALESCE(ifv.IsFreeBet, 0) AS is_freebet
        , COALESCE(blv.bet_ticket_bank_legs, 0) AS bet_ticket_bank_leg
        , COALESCE(mtpv.IsMejoraTuPremio, 0) AS has_improve_bet_prize
        , COALESCE(IsPayback, 0) AS is_payback
        , sltv.IdClasificacionTicket as id_bet_clasification
        , COALESCE(sptv.NumberSports,0) AS bet_ticket_number_sports
        , CASE 
                WHEN sptv.IdDeporte IS NULL 
                    THEN CASE 
                            WHEN sptv.NumberSports IS NULL THEN 0
                            WHEN sptv.NumberSports > 1 THEN -2
                            ELSE sptv.IdDeporte
                        END
                ELSE sptv.IdDeporte
            END AS id_sport
        , CASE 
                WHEN sptv.SportsId IS NULL 
                    THEN CASE 
                            WHEN sptv.NumberSports > 1 THEN -1 
                            ELSE sptv.SportsId
                        END
                ELSE sptv.SportsId
            END AS bgt_sport_code
        , sptv.SportCode as sport_code
        , sltv.NumIsLive as bet_ticket_number_live
        , sltv.NumIsNotLive as bet_ticket_number_not_live
        , sltv.Selecciones as bet_ticket_number_selections
        , nlv.NumLineas as bet_ticket_number_lines
        , COALESCE(ifv.BonusId, 0) AS bonus_id
        , COALESCE(ifv.VoucherCode, '') AS voucher_code
        , iv.bet_ticket_online_device as bet_ticket_online_device
        , COALESCE(ifv.GeneratedVoucherByTicketId, 0) AS generated_voucher_by_ticket_id
        , iv.GeneratedBonusId as generated_bonus_id
        , iv.GeneratedVoucherCode as generated_voucher_code
        , ptv.CodNodoPagoTicket as bet_ticket_paidout_node_id
        , ptv.FechaPagoTicketUtc as bet_ticket_paidout_creation_date
        , ptv.FechaPagoTicketLocal as bet_ticket_paidout_local_creation_date
        , ptv.FechaPagoTicketJornadaNegocio as bet_ticket_paidout_local_business_creation_date
        , frv.FechaResolucionUtc as bet_ticket_settled_creation_date
        , frv.FechaResolucionLocal as bet_ticket_settled_local_creation_date
        , frv.FechaResolucionJornadaNegocio as bet_ticket_settled_local_business_creation_date
        , mtplv.TipoComplejidadPata as bet_type_leg
        
        from {DST_CATALOG}.etl.aux_{DST_TABLE}_initial_table iv
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_bank_legs blv
            ON iv.bet_ticket_id = blv.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_num_lineas nlv
            ON iv.bet_ticket_id = nlv.IdTicket
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_is_payback ipv
            ON iv.bet_ticket_id = ipv.IdTicket
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_is_free_bet ifv
            ON iv.bet_ticket_id = ifv.IdTicket
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_fecha_resolucion frv
            ON iv.bet_ticket_id = frv.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_mejora_tu_premio mtpv
            ON iv.bet_ticket_id = mtpv.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_sports_ticket sptv
            ON iv.bet_ticket_id = sptv.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_selecciones_ticket sltv
            ON iv.bet_ticket_id = sltv.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_pago_ticket ptv
            ON iv.bet_ticket_id = ptv.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_nodo_reasignado nrav
            ON iv.bet_ticket_id = nrav.bet_ticket_id
        left join {DST_CATALOG}.etl.aux_{DST_TABLE}_multiplicador mtplv
            ON iv.bet_ticket_id = mtplv.bet_ticket_id

    """
    spark.sql(final_query)
    df_final = spark.table(f"{DST_CATALOG}.etl.aux_{DST_TABLE}_final")

    log.info(f"Final table created successfully")
    

except Exception as ex:
    log.error(f"ERROR CREATING TABLE  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Count

# COMMAND ----------

try:
    log.info(f"START COUNT FINAL DATA ")
    record_count = df_final.count()
    log.info(f"Total records to process: {record_count}")

except Exception as ex:
    log.error(f"ERROR COUNT FINAL DATA --> {ex}")    
    raise ex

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
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if (MODE == 'Incremental' or MODE == 'Full') and record_count > 0 :  
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Obtener también el máximo ID para el checkpoint
        max_date_df = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(bet_ticket_creation_date) as fecha FROM {DST_FULL_TABLE_NAME} 
                UNION ALL
                SELECT MAX(bet_ticket_modification_date) as fecha FROM {DST_FULL_TABLE_NAME}
            )
        """).first().max_date
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{SRC_FULL_TABLE_NAME}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_date_df), 
            column_name_data_date="bet_ticket_creation_date or bet_ticket_modification_date", 
            load_type=MODE,
            type_key=f"Por columnas bet_ticket_creation_date or bet_ticket_modification_date" 
        )
        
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
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


