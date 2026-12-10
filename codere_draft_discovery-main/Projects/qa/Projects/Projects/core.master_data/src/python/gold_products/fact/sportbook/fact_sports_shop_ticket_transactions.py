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

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "COL", "PAN","MEX"])
#dbutils.widgets.removeAll()


# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
COUNTRY = dbutils.widgets.get("COUNTRY")
country = COUNTRY.lower()

# Origen de los datos (fuente)

SRC_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de origen 
SRC_SCHEMA= f"bgt" # Esquema de origen

SRC_TABLE_VICTORIA= "bgt_sports_shop_ticket_transactions_victoria"
SRC_FULL_TABLE_NAME_VICTORIA= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE_VICTORIA}"

SRC_TABLE_VALENCIA= "bgt_sports_shop_ticket_transactions_valencia"
SRC_FULL_TABLE_NAME_VALENCIA= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE_VALENCIA}"

SRC_TABLE_MADRID= "bgt_sports_shop_ticket_transactions_madrid"
SRC_FULL_TABLE_NAME_MADRID= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE_MADRID}"


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = f"fact_sports_shop_ticket_transactions_{country}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY =["bgt_nodes_id","id_system","transactions_local_creation_date_hour","cod_product","cod_subproduct","bet_ticket_id","bgt_reassigned_nodes_id"]

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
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
        if COUNTRY != 'ESP':
            END_DATE = spark.sql(f"""

                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_MADRID} 
                    WHERE transactions_creation_date >= '{START_DATE}'

            """).first().max_date
        else:
            END_DATE = spark.sql(f"""
                    SELECT MAX(max_date) as max_date from
                    (
                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_MADRID} 
                    WHERE transactions_creation_date >= '{START_DATE}'
                    UNION
                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_VICTORIA} 
                    WHERE transactions_creation_date >= '{START_DATE}'
                    UNION
                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_VALENCIA} 
                    WHERE transactions_creation_date >= '{START_DATE}'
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
        if COUNTRY != 'ESP':
            END_DATE = spark.sql(f"""

                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_MADRID} 

            """).first().max_date
        else:
            END_DATE = spark.sql(f"""
                    SELECT MAX(max_date) as max_date from
                    (
                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_MADRID} 
                    UNION
                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_VICTORIA} 
                    UNION
                    SELECT MAX(transactions_creation_date) as max_date FROM {SRC_FULL_TABLE_NAME_VALENCIA} 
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
# MAGIC ###Read Data

# COMMAND ----------

# MAGIC %md
# MAGIC ###initial_view

# COMMAND ----------

try: 
    log.info(f"START CREATING initial_view")

    query = f"""

	SELECT 
	s.src_system_time_zone as ZonaHorariaSistema
	,tps.src_system_id as IdSistema
	,tps.bgt_nodes_id as CodNodo
	,tps.bgt_node_types_cd as CodTipoNodo
	,cast(tps.bgt_node_type_name as STRING) as NodoTipo
	,tps.bgt_nodes_id_2 as CodNodoReasignado
	,tps.bgt_node_types_cd_2 as CodTipoNodoReasignado
	,cast(tps.bgt_node_type_name_2 as STRING) as NodoTipoReasignado
	,tps.product_cd as CodProducto
	,tps.subproduct_cd as CodSubProducto
	,tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion
	,CAST(tc.bet_ticket_local_creation_date AS TIMESTAMP) as FechaEmisionTicketSistema 
	,cast(date_format(tc.bet_ticket_local_creation_date, 'yyyyMMddHH')  AS INT)as FechaEmisionTicketSistemaKey
	,tps.bet_ticket_id as CodTicket
	,coalesce(tc.bet_ticket_status,0) as Status 
	,case when tc.bet_ticket_x = 1 then 1 
		when COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0) AND COALESCE(tc.bet_ticket_x , 0) > 1 THEN 
			CASE 
				WHEN COALESCE(tc.bet_ticket_number_of_ways, 0) > 1 THEN 2
				ELSE 3
			END 
		WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0) AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN 4
		ELSE 0
	END as IdTipoTicket 

	,tps.BetPayouts
	,tps.StornoPayouts
	,tps.BetsPaidInCash
	,tps.BetsPaidByValueTicketCard
	,tps.BetsPaidByCustomerCard

	,(
	case when ABS(coalesce(BetsPaidByValueTicketCard,0) + coalesce(BetsPaidByCustomerCard,0)) > 0 then 
	coalesce(BetsPaidByValueTicketCard,0.0) + coalesce(BetsPaidByCustomerCard,0.0) else null end
	)  AS TotalBetsPaidByValueTicketCard

	,tps.Winnings2ValueTicketCard
	,tps.Winnings2CustomersCard
	,(case when ABS(coalesce(Winnings2ValueTicketCard,0.0) + coalesce(Winnings2CustomersCard,0.0) + coalesce(RollBackWinnings2CustomersCard,0.0)) > 0 then 
	coalesce(Winnings2ValueTicketCard,0.0) + coalesce(Winnings2CustomersCard,0.0) + coalesce(RollBackWinnings2CustomersCard,0.0)  else null end
	) AS TotalWinnings2ValueTicketCard

	,tps.IObetsTickets
	,tps.StornoPayoutsOnTerminalBalance
	,tps.CashPayout
	,tps.ClaimedPayoutDestination_WonAmountForPayout
	,tps.ClaimedPayoutDestination_StornoAmountForPayout
	,tps.ClaimedPayoutDestination_Balance
	,tps.ClaimedPayoutDestination_TACCashPurse
	,tps.ClaimedPayoutDestination_OpenValueTicket
	,tps.ClaimedPayoutDestination_OpenCashTickets
	,tps.ClaimedPayoutDestination_PendingPayoutsHalcash
	,tps.ClaimedPayoutDestination_PendingBankTransfer
	,tps.ClaimedPayoutDestination_CustomerCards
	,tps.PaidOutTax1
	,tps.PaidOutTax2
	,tps.BetTicket2Cash
	,tps.ClaimedBetPayoutCustomerCard
	,tps.ClaimedBetPayoutCustomerCardOld
	,(
	case when ABS(coalesce(ClaimedBetPayoutCustomerCard,0) + coalesce(ClaimedBetPayoutCustomerCardOld,0)) > 0 then 
	coalesce(ClaimedBetPayoutCustomerCard,0) + coalesce(ClaimedBetPayoutCustomerCardOld,0) else null end
	) AS TotalClaimedBetPayoutCustomerCard

	,tps.CreditTicketPaidInCash
	,tps.CashTicketPaidInCash
	,tps.ExpiredWinningsStornosSource
	,tps.RollBackWinnings2CustomersCard
	,tps.RollBackBetsPaidInCash
	,tps.IOBetTicket2Cash

	,Pais
	,ZonaHoraria
	,HoraInicioJornadaNegocio
	,FechaTransaccionUTC
	,FechaTransaccionLocalJornadaNegocio
	,FechaTransaccionLocalNatural


	from
	(select 
	tps.src_system_id, --Sistema
	tps.bet_ticket_id, --t_BetTicketsNr
	tps.bgt_nodes_id, --a_NodesNr
	tps.bgt_node_types_cd, --CodTipoNodoNr
	tps.bgt_node_type_name,  --NodoTipo
	tps.bgt_nodes_id_2, --t_NodesNr2
	tps.bgt_node_types_cd_2, --CodTipoNodoNr2
	tps.bgt_node_type_name_2, --NodoTipo2
	tps.product_cd, --CodProducto
	tps.subproduct_cd, --CodSubProducto
	tps.transactions_local_creation_date_hour  --DiaHoraCreacionTransaccion
	,sum(bet_payouts)/100.0 as BetPayouts
	,sum(storno_payouts)/100.0 as StornoPayouts
	,sum(bets_paid_in_cash)/100.0 as BetsPaidInCash
	,sum(bets_paid_by_value_ticket_card)/100.0 as BetsPaidByValueTicketCard
	,sum(bets_paid_by_customer_card)/100.0 as BetsPaidByCustomerCard
	,sum(winnings_2_value_ticket_card)/100.0 as Winnings2ValueTicketCard
	,sum(winnings_2_customers_card)/100.0 as Winnings2CustomersCard
	,sum(io_bets_tickets)/100.0 as IObetsTickets
	,sum(storno_payouts_on_terminal_balance)/100.0 as StornoPayoutsOnTerminalBalance
	,sum(cash_payout)/100.0 as CashPayout
	,sum(claimed_payout_destination_won_amount_for_payout)/100.0 as ClaimedPayoutDestination_WonAmountForPayout
	,sum(claimed_payout_destination_storno_amount_for_payout)/100.0 as ClaimedPayoutDestination_StornoAmountForPayout
	,sum(claimed_payout_destination_balance)/100.0 as ClaimedPayoutDestination_Balance
	,sum(claimed_payout_destination_tac_cash_purse)/100.0 as ClaimedPayoutDestination_TACCashPurse
	,sum(claimed_payout_destination_open_value_ticket)/100.0 as ClaimedPayoutDestination_OpenValueTicket
	,sum(claimed_payout_destination_open_cash_tickets)/100.0 as ClaimedPayoutDestination_OpenCashTickets
	,sum(claimed_payout_destination_pending_payouts_halcash)/100.0 as ClaimedPayoutDestination_PendingPayoutsHalcash
	,sum(claimed_payout_destination_pending_bank_transfer)/100.0 as ClaimedPayoutDestination_PendingBankTransfer
	,sum(paid_out_tax_1)/100.0 as PaidOutTax1
	,sum(paid_out_tax_2)/100.0 as PaidOutTax2
	,sum(bet_ticket_2_cash)/100.0 as BetTicket2Cash
	,sum(claimed_bet_payout_customer_card)/100.0 as ClaimedBetPayoutCustomerCard
	,sum(claimed_bet_payout_customer_card_old)/100.0 as ClaimedBetPayoutCustomerCardOld
	,sum(credit_ticket_paid_in_cash)/100.0 as CreditTicketPaidInCash
	,sum(cash_ticket_paid_in_cash)/100.0 as CashTicketPaidInCash
	,sum(expired_winnings_stornos_source)/100.0 as ExpiredWinningsStornosSource
	,sum(roll_back_winnings_2_customers_card)/100.0 as RollBackWinnings2CustomersCard
	,sum(roll_back_bets_paid_in_cash)/100.0 as RollBackBetsPaidInCash 
	,sum(io_bet_ticket_2_cash)/100.0 as IOBetTicket2Cash
	,sum(claimed_payout_destination_customer_cards)/100.0 as ClaimedPayoutDestination_CustomerCards

	,nrcc.cod_country as Pais
	,tps.time_zone as ZonaHoraria
	,tps.offset_business_time as HoraInicioJornadaNegocio
	,date_trunc('HOUR', tps.transactions_creation_date) as FechaTransaccionUTC
	,date_trunc('HOUR', tps.transactions_local_business_creation_date) as FechaTransaccionLocalJornadaNegocio
	,date_trunc('HOUR', tps.transactions_local_creation_date) as FechaTransaccionLocalNatural

	from {SRC_FULL_TABLE_NAME_MADRID} as tps 

	join {SRC_CATALOG}.bgt.active_nodes_bgt as an
	on tps.bgt_nodes_id = an.bgt_nodes_id and tps.src_system_id=an.src_system_id and an.is_test = false
	join {SRC_CATALOG}.bgt.nodes_root_countries_calendar as nrcc
	on an.node_root_bgt_id = nrcc.node_root_bgt_id and an.src_system_id=nrcc.src_system_id

	where
	date_trunc('HOUR', tps.transactions_creation_date) >= date_trunc('HOUR', '{START_DATE}')
	and date_trunc('HOUR', tps.transactions_creation_date) <= date_trunc('HOUR', '{END_DATE}')
	and cod_country='{COUNTRY}'


	group by tps.src_system_id, tps.bet_ticket_id, 
	tps.bgt_nodes_id,tps.bgt_node_types_cd,tps.bgt_node_type_name,tps.bgt_nodes_id_2,tps.bgt_node_types_cd_2,tps.bgt_node_type_name_2, tps.product_cd, 
	tps.subproduct_cd, tps.transactions_local_creation_date_hour

	,nrcc.cod_country,tps.time_zone,tps.offset_business_time
	,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)


	) tps

	join {SRC_CATALOG}.config.system_root s 
	on tps.src_system_id = s.src_system_id
	left outer join
	{SRC_CATALOG}.bgt.bgt_sport_bet_ticket_madrid as tc 
	on tps.src_system_id = tc.src_system_id and tps.bet_ticket_id = tc.bet_ticket_id 
    """

    if COUNTRY == 'ESP':
        query += f""" 
    UNION

	SELECT 
	s.src_system_time_zone as ZonaHorariaSistema
	,tps.src_system_id as IdSistema
	,tps.bgt_nodes_id as CodNodo
	,tps.bgt_node_types_cd as CodTipoNodo
	,cast(tps.bgt_node_type_name as STRING) as NodoTipo
	,tps.bgt_nodes_id_2 as CodNodoReasignado
	,tps.bgt_node_types_cd_2 as CodTipoNodoReasignado
	,cast(tps.bgt_node_type_name_2 as STRING) as NodoTipoReasignado
	,tps.product_cd as CodProducto
	,tps.subproduct_cd as CodSubProducto
	,tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion
	,CAST(tc.bet_ticket_local_creation_date AS TIMESTAMP) as FechaEmisionTicketSistema 
	,cast(date_format(tc.bet_ticket_local_creation_date, 'yyyyMMddHH')  AS INT)as FechaEmisionTicketSistemaKey
	,tps.bet_ticket_id as CodTicket
	,coalesce(tc.bet_ticket_status,0) as Status 
	,case when tc.bet_ticket_x = 1 then 1 
		when COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0) AND COALESCE(tc.bet_ticket_x , 0) > 1 THEN 
			CASE 
				WHEN COALESCE(tc.bet_ticket_number_of_ways, 0) > 1 THEN 2
				ELSE 3
			END 
		WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0) AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN 4
		ELSE 0
	END as IdTipoTicket 

	,tps.BetPayouts
	,tps.StornoPayouts
	,tps.BetsPaidInCash
	,tps.BetsPaidByValueTicketCard
	,tps.BetsPaidByCustomerCard

	,(
	case when ABS(coalesce(BetsPaidByValueTicketCard,0) + coalesce(BetsPaidByCustomerCard,0)) > 0 then 
	coalesce(BetsPaidByValueTicketCard,0.0) + coalesce(BetsPaidByCustomerCard,0.0) else null end
	)  AS TotalBetsPaidByValueTicketCard

	,tps.Winnings2ValueTicketCard
	,tps.Winnings2CustomersCard
	,(case when ABS(coalesce(Winnings2ValueTicketCard,0.0) + coalesce(Winnings2CustomersCard,0.0) + coalesce(RollBackWinnings2CustomersCard,0.0)) > 0 then 
	coalesce(Winnings2ValueTicketCard,0.0) + coalesce(Winnings2CustomersCard,0.0) + coalesce(RollBackWinnings2CustomersCard,0.0)  else null end
	) AS TotalWinnings2ValueTicketCard

	,tps.IObetsTickets
	,tps.StornoPayoutsOnTerminalBalance
	,tps.CashPayout
	,tps.ClaimedPayoutDestination_WonAmountForPayout
	,tps.ClaimedPayoutDestination_StornoAmountForPayout
	,tps.ClaimedPayoutDestination_Balance
	,tps.ClaimedPayoutDestination_TACCashPurse
	,tps.ClaimedPayoutDestination_OpenValueTicket
	,tps.ClaimedPayoutDestination_OpenCashTickets
	,tps.ClaimedPayoutDestination_PendingPayoutsHalcash
	,tps.ClaimedPayoutDestination_PendingBankTransfer
	,tps.ClaimedPayoutDestination_CustomerCards
	,tps.PaidOutTax1
	,tps.PaidOutTax2
	,tps.BetTicket2Cash
	,tps.ClaimedBetPayoutCustomerCard
	,tps.ClaimedBetPayoutCustomerCardOld
	,(
	case when ABS(coalesce(ClaimedBetPayoutCustomerCard,0) + coalesce(ClaimedBetPayoutCustomerCardOld,0)) > 0 then 
	coalesce(ClaimedBetPayoutCustomerCard,0) + coalesce(ClaimedBetPayoutCustomerCardOld,0) else null end
	) AS TotalClaimedBetPayoutCustomerCard

	,tps.CreditTicketPaidInCash
	,tps.CashTicketPaidInCash
	,tps.ExpiredWinningsStornosSource
	,tps.RollBackWinnings2CustomersCard
	,tps.RollBackBetsPaidInCash
	,tps.IOBetTicket2Cash

	,Pais
	,ZonaHoraria
	,HoraInicioJornadaNegocio
	,FechaTransaccionUTC
	,FechaTransaccionLocalJornadaNegocio
	,FechaTransaccionLocalNatural


	from
	(select 
	tps.src_system_id, --Sistema
	tps.bet_ticket_id, --t_BetTicketsNr
	tps.bgt_nodes_id, --a_NodesNr
	tps.bgt_node_types_cd, --CodTipoNodoNr
	tps.bgt_node_type_name,  --NodoTipo
	tps.bgt_nodes_id_2, --t_NodesNr2
	tps.bgt_node_types_cd_2, --CodTipoNodoNr2
	tps.bgt_node_type_name_2, --NodoTipo2
	tps.product_cd, --CodProducto
	tps.subproduct_cd, --CodSubProducto
	tps.transactions_local_creation_date_hour  --DiaHoraCreacionTransaccion
	,sum(bet_payouts)/100.0 as BetPayouts
	,sum(storno_payouts)/100.0 as StornoPayouts
	,sum(bets_paid_in_cash)/100.0 as BetsPaidInCash
	,sum(bets_paid_by_value_ticket_card)/100.0 as BetsPaidByValueTicketCard
	,sum(bets_paid_by_customer_card)/100.0 as BetsPaidByCustomerCard
	,sum(winnings_2_value_ticket_card)/100.0 as Winnings2ValueTicketCard
	,sum(winnings_2_customers_card)/100.0 as Winnings2CustomersCard
	,sum(io_bets_tickets)/100.0 as IObetsTickets
	,sum(storno_payouts_on_terminal_balance)/100.0 as StornoPayoutsOnTerminalBalance
	,sum(cash_payout)/100.0 as CashPayout
	,sum(claimed_payout_destination_won_amount_for_payout)/100.0 as ClaimedPayoutDestination_WonAmountForPayout
	,sum(claimed_payout_destination_storno_amount_for_payout)/100.0 as ClaimedPayoutDestination_StornoAmountForPayout
	,sum(claimed_payout_destination_balance)/100.0 as ClaimedPayoutDestination_Balance
	,sum(claimed_payout_destination_tac_cash_purse)/100.0 as ClaimedPayoutDestination_TACCashPurse
	,sum(claimed_payout_destination_open_value_ticket)/100.0 as ClaimedPayoutDestination_OpenValueTicket
	,sum(claimed_payout_destination_open_cash_tickets)/100.0 as ClaimedPayoutDestination_OpenCashTickets
	,sum(claimed_payout_destination_pending_payouts_halcash)/100.0 as ClaimedPayoutDestination_PendingPayoutsHalcash
	,sum(claimed_payout_destination_pending_bank_transfer)/100.0 as ClaimedPayoutDestination_PendingBankTransfer
	,sum(paid_out_tax_1)/100.0 as PaidOutTax1
	,sum(paid_out_tax_2)/100.0 as PaidOutTax2
	,sum(bet_ticket_2_cash)/100.0 as BetTicket2Cash
	,sum(claimed_bet_payout_customer_card)/100.0 as ClaimedBetPayoutCustomerCard
	,sum(claimed_bet_payout_customer_card_old)/100.0 as ClaimedBetPayoutCustomerCardOld
	,sum(credit_ticket_paid_in_cash)/100.0 as CreditTicketPaidInCash
	,sum(cash_ticket_paid_in_cash)/100.0 as CashTicketPaidInCash
	,sum(expired_winnings_stornos_source)/100.0 as ExpiredWinningsStornosSource
	,sum(roll_back_winnings_2_customers_card)/100.0 as RollBackWinnings2CustomersCard
	,sum(roll_back_bets_paid_in_cash)/100.0 as RollBackBetsPaidInCash 
	,sum(io_bet_ticket_2_cash)/100.0 as IOBetTicket2Cash
	,sum(claimed_payout_destination_customer_cards)/100.0 as ClaimedPayoutDestination_CustomerCards

	,nrcc.cod_country as Pais
	,tps.time_zone as ZonaHoraria
	,tps.offset_business_time as HoraInicioJornadaNegocio
	,date_trunc('HOUR', tps.transactions_creation_date) as FechaTransaccionUTC
	,date_trunc('HOUR', tps.transactions_local_business_creation_date) as FechaTransaccionLocalJornadaNegocio
	,date_trunc('HOUR', tps.transactions_local_creation_date) as FechaTransaccionLocalNatural


	from {SRC_FULL_TABLE_NAME_VICTORIA} as tps 

	join {SRC_CATALOG}.bgt.active_nodes_bgt as an
	on tps.bgt_nodes_id = an.bgt_nodes_id and tps.src_system_id=an.src_system_id and an.is_test = false
	join {SRC_CATALOG}.bgt.nodes_root_countries_calendar as nrcc
	on an.node_root_bgt_id = nrcc.node_root_bgt_id and an.src_system_id=nrcc.src_system_id

	where
	tps.transactions_creation_date >= '{START_DATE}'
	and tps.transactions_creation_date <= '{END_DATE}'
	and cod_country='{COUNTRY}'


	group by tps.src_system_id, tps.bet_ticket_id, 
	tps.bgt_nodes_id,tps.bgt_node_types_cd,tps.bgt_node_type_name,tps.bgt_nodes_id_2,tps.bgt_node_types_cd_2,tps.bgt_node_type_name_2, tps.product_cd, 
	tps.subproduct_cd, tps.transactions_local_creation_date_hour

	,nrcc.cod_country,tps.time_zone,tps.offset_business_time
	,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)

	) tps

	join {SRC_CATALOG}.config.system_root s 
	on tps.src_system_id = s.src_system_id
	left outer join
	{SRC_CATALOG}.bgt.bgt_sport_bet_ticket_victoria as tc 
	on tps.src_system_id = tc.src_system_id and tps.bet_ticket_id = tc.bet_ticket_id and tps.src_system_id = tc.src_system_id



    UNION 


	SELECT 
	s.src_system_time_zone as ZonaHorariaSistema
	,tps.src_system_id as IdSistema
	,tps.bgt_nodes_id as CodNodo
	,tps.bgt_node_types_cd as CodTipoNodo
	,cast(tps.bgt_node_type_name as STRING) as NodoTipo
	,tps.bgt_nodes_id_2 as CodNodoReasignado
	,tps.bgt_node_types_cd_2 as CodTipoNodoReasignado
	,cast(tps.bgt_node_type_name_2 as STRING) as NodoTipoReasignado
	,tps.product_cd as CodProducto
	,tps.subproduct_cd as CodSubProducto
	,tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion
	,CAST(tc.bet_ticket_local_creation_date AS TIMESTAMP) as FechaEmisionTicketSistema 
	,cast(date_format(tc.bet_ticket_local_creation_date, 'yyyyMMddHH')  AS INT)as FechaEmisionTicketSistemaKey
	,tps.bet_ticket_id as CodTicket
	,coalesce(tc.bet_ticket_status,0) as Status 
	,case when tc.bet_ticket_x = 1 then 1 
		when COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0) AND COALESCE(tc.bet_ticket_x , 0) > 1 THEN 
			CASE 
				WHEN COALESCE(tc.bet_ticket_number_of_ways, 0) > 1 THEN 2
				ELSE 3
			END 
		WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0) AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN 4
		ELSE 0
	END as IdTipoTicket 

	,tps.BetPayouts
	,tps.StornoPayouts
	,tps.BetsPaidInCash
	,tps.BetsPaidByValueTicketCard
	,tps.BetsPaidByCustomerCard

	,(
	case when ABS(coalesce(BetsPaidByValueTicketCard,0) + coalesce(BetsPaidByCustomerCard,0)) > 0 then 
	coalesce(BetsPaidByValueTicketCard,0.0) + coalesce(BetsPaidByCustomerCard,0.0) else null end
	)  AS TotalBetsPaidByValueTicketCard

	,tps.Winnings2ValueTicketCard
	,tps.Winnings2CustomersCard
	,(case when ABS(coalesce(Winnings2ValueTicketCard,0.0) + coalesce(Winnings2CustomersCard,0.0) + coalesce(RollBackWinnings2CustomersCard,0.0)) > 0 then 
	coalesce(Winnings2ValueTicketCard,0.0) + coalesce(Winnings2CustomersCard,0.0) + coalesce(RollBackWinnings2CustomersCard,0.0)  else null end
	) AS TotalWinnings2ValueTicketCard

	,tps.IObetsTickets
	,tps.StornoPayoutsOnTerminalBalance
	,tps.CashPayout
	,tps.ClaimedPayoutDestination_WonAmountForPayout
	,tps.ClaimedPayoutDestination_StornoAmountForPayout
	,tps.ClaimedPayoutDestination_Balance
	,tps.ClaimedPayoutDestination_TACCashPurse
	,tps.ClaimedPayoutDestination_OpenValueTicket
	,tps.ClaimedPayoutDestination_OpenCashTickets
	,tps.ClaimedPayoutDestination_PendingPayoutsHalcash
	,tps.ClaimedPayoutDestination_PendingBankTransfer
	,tps.ClaimedPayoutDestination_CustomerCards
	,tps.PaidOutTax1
	,tps.PaidOutTax2
	,tps.BetTicket2Cash
	,tps.ClaimedBetPayoutCustomerCard
	,tps.ClaimedBetPayoutCustomerCardOld
	,(
	case when ABS(coalesce(ClaimedBetPayoutCustomerCard,0) + coalesce(ClaimedBetPayoutCustomerCardOld,0)) > 0 then 
	coalesce(ClaimedBetPayoutCustomerCard,0) + coalesce(ClaimedBetPayoutCustomerCardOld,0) else null end
	) AS TotalClaimedBetPayoutCustomerCard

	,tps.CreditTicketPaidInCash
	,tps.CashTicketPaidInCash
	,tps.ExpiredWinningsStornosSource
	,tps.RollBackWinnings2CustomersCard
	,tps.RollBackBetsPaidInCash
	,tps.IOBetTicket2Cash

	,Pais
	,ZonaHoraria
	,HoraInicioJornadaNegocio
	,FechaTransaccionUTC
	,FechaTransaccionLocalJornadaNegocio
	,FechaTransaccionLocalNatural

	from
	(select 
	tps.src_system_id, --Sistema
	tps.bet_ticket_id, --t_BetTicketsNr
	tps.bgt_nodes_id, --a_NodesNr
	tps.bgt_node_types_cd, --CodTipoNodoNr
	tps.bgt_node_type_name,  --NodoTipo
	tps.bgt_nodes_id_2, --t_NodesNr2
	tps.bgt_node_types_cd_2, --CodTipoNodoNr2
	tps.bgt_node_type_name_2, --NodoTipo2
	tps.product_cd, --CodProducto
	tps.subproduct_cd, --CodSubProducto
	tps.transactions_local_creation_date_hour  --DiaHoraCreacionTransaccion
	,sum(bet_payouts)/100.0 as BetPayouts
	,sum(storno_payouts)/100.0 as StornoPayouts
	,sum(bets_paid_in_cash)/100.0 as BetsPaidInCash
	,sum(bets_paid_by_value_ticket_card)/100.0 as BetsPaidByValueTicketCard
	,sum(bets_paid_by_customer_card)/100.0 as BetsPaidByCustomerCard
	,sum(winnings_2_value_ticket_card)/100.0 as Winnings2ValueTicketCard
	,sum(winnings_2_customers_card)/100.0 as Winnings2CustomersCard
	,sum(io_bets_tickets)/100.0 as IObetsTickets
	,sum(storno_payouts_on_terminal_balance)/100.0 as StornoPayoutsOnTerminalBalance
	,sum(cash_payout)/100.0 as CashPayout
	,sum(claimed_payout_destination_won_amount_for_payout)/100.0 as ClaimedPayoutDestination_WonAmountForPayout
	,sum(claimed_payout_destination_storno_amount_for_payout)/100.0 as ClaimedPayoutDestination_StornoAmountForPayout
	,sum(claimed_payout_destination_balance)/100.0 as ClaimedPayoutDestination_Balance
	,sum(claimed_payout_destination_tac_cash_purse)/100.0 as ClaimedPayoutDestination_TACCashPurse
	,sum(claimed_payout_destination_open_value_ticket)/100.0 as ClaimedPayoutDestination_OpenValueTicket
	,sum(claimed_payout_destination_open_cash_tickets)/100.0 as ClaimedPayoutDestination_OpenCashTickets
	,sum(claimed_payout_destination_pending_payouts_halcash)/100.0 as ClaimedPayoutDestination_PendingPayoutsHalcash
	,sum(claimed_payout_destination_pending_bank_transfer)/100.0 as ClaimedPayoutDestination_PendingBankTransfer
	,sum(paid_out_tax_1)/100.0 as PaidOutTax1
	,sum(paid_out_tax_2)/100.0 as PaidOutTax2
	,sum(bet_ticket_2_cash)/100.0 as BetTicket2Cash
	,sum(claimed_bet_payout_customer_card)/100.0 as ClaimedBetPayoutCustomerCard
	,sum(claimed_bet_payout_customer_card_old)/100.0 as ClaimedBetPayoutCustomerCardOld
	,sum(credit_ticket_paid_in_cash)/100.0 as CreditTicketPaidInCash
	,sum(cash_ticket_paid_in_cash)/100.0 as CashTicketPaidInCash
	,sum(expired_winnings_stornos_source)/100.0 as ExpiredWinningsStornosSource
	,sum(roll_back_winnings_2_customers_card)/100.0 as RollBackWinnings2CustomersCard
	,sum(roll_back_bets_paid_in_cash)/100.0 as RollBackBetsPaidInCash 
	,sum(io_bet_ticket_2_cash)/100.0 as IOBetTicket2Cash
	,sum(claimed_payout_destination_customer_cards)/100.0 as ClaimedPayoutDestination_CustomerCards

	,nrcc.cod_country as Pais
	,tps.time_zone as ZonaHoraria
	,tps.offset_business_time as HoraInicioJornadaNegocio
	,date_trunc('HOUR', tps.transactions_creation_date) as FechaTransaccionUTC
	,date_trunc('HOUR', tps.transactions_local_business_creation_date) as FechaTransaccionLocalJornadaNegocio
	,date_trunc('HOUR', tps.transactions_local_creation_date) as FechaTransaccionLocalNatural

	from {SRC_FULL_TABLE_NAME_VALENCIA} as tps 

	join {SRC_CATALOG}.bgt.active_nodes_bgt as an
	on tps.bgt_nodes_id = an.bgt_nodes_id and tps.src_system_id=an.src_system_id and an.is_test = false
	join {SRC_CATALOG}.bgt.nodes_root_countries_calendar as nrcc
	on an.node_root_bgt_id = nrcc.node_root_bgt_id and an.src_system_id=nrcc.src_system_id

	where
	date_trunc('HOUR', tps.transactions_creation_date) >= date_trunc('HOUR', '{START_DATE}')
	and date_trunc('HOUR', tps.transactions_creation_date) <= date_trunc('HOUR', '{END_DATE}')
	and cod_country='{COUNTRY}'


	group by tps.src_system_id, tps.bet_ticket_id, 
	tps.bgt_nodes_id,tps.bgt_node_types_cd,tps.bgt_node_type_name,tps.bgt_nodes_id_2,tps.bgt_node_types_cd_2,tps.bgt_node_type_name_2, tps.product_cd, 
	tps.subproduct_cd, tps.transactions_local_creation_date_hour

	,nrcc.cod_country,tps.time_zone,tps.offset_business_time
	,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)

	) tps

	join {SRC_CATALOG}.config.system_root s 
	on tps.src_system_id = s.src_system_id
	left outer join
	{SRC_CATALOG}.bgt.bgt_sport_bet_ticket_valencia as tc 
	on tps.src_system_id = tc.src_system_id and tps.bet_ticket_id = tc.bet_ticket_id 


        """




    df = spark.sql(query)
    df.createOrReplaceTempView("initial_view")

    
    log.info(f"initial_view created successfully")
    

except Exception as ex:
    log.error(f"ERROR CREATING initial_view  --> {ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###dim_nodos

# COMMAND ----------

try:
    log.info(f"CREATING TEMP VIEW dim_nodes_view")
    query = f"""

    SELECT iv.*
    --system_id AS IdSistema 
    --,nodes_id as NodoId 
    ,dn.id_node as IdNodo  
    ,dn.id_terminal as IdTerminal 
    ,dn.id_customercard as IdTarjeta  
    ,dn.id_customer as IdContacto 
    ,dn.id_license as IdPartner 
    ,dn.id_hall as IdSala  
    ,dn.id_partnership as IdSociedad  
    ,dn.id_thirdparties as IdSocio  
    ,dn.id_geography as IdGeografia  

    FROM initial_view iv
    left join {DST_CATALOG}.sportbook.dim_nodes dn
    on dn.nodes_id = iv.CodNodo and dn.system_id = iv.IdSistema


    """
    df = spark.sql(query)
    df.createOrReplaceTempView("dim_nodes_view")
    
except Exception as ex:
    log.error(f"ERROR CREATING TEMP VIEW dim_nodes_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###dim_nodo_reasignado
# MAGIC

# COMMAND ----------

try:
    log.info(f"CREATING TEMP VIEW dim_reassigned_nodes_view")
    query = f"""

    SELECT dn.*
    ,dn2.id_node as IdNodoReasignado  
    ,dn2.id_terminal as IdTerminalReasignado 
    ,dn2.id_customercard as IdTarjetaReasignado  
    --,dn2.id_client as IdContactoReasignado 
    --,dn2.id_license as IdPartnerReasignado 
    ,dn2.id_hall as IdSalaReasignado 
    ,dn2.id_partnership as IdSociedadReasignado  
    ,dn2.id_thirdparties as IdSocioReasignado 
    ,dn2.id_geography as IdGeografiaReasignado  

    FROM dim_nodes_view dn
    left join {DST_CATALOG}.sportbook.dim_nodes dn2
    on dn2.nodes_id = dn.CodNodoReasignado and dn2.system_id = dn.IdSistema


    """
    df = spark.sql(query)
    df.createOrReplaceTempView("dim_reassigned_nodes_view")
    
except Exception as ex:
    log.error(f"ERROR CREATING TEMP VIEW dim_reassigned_nodes_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###dim_product

# COMMAND ----------

try:
    log.info(f"CREATING TEMP VIEW dim_product_view")
    query = f"""

    SELECT drn.*
    ,dbf.id_product as IdProducto

    FROM dim_reassigned_nodes_view drn
    left join {DST_CATALOG}.online.dim_bet_feed dbf 

    on dbf.cod_product = drn.CodProducto and dbf.cod_subproduct = drn.CodSubProducto


    """
    df = spark.sql(query)
    df.createOrReplaceTempView("dim_product_view")
    
except Exception as ex:
    log.error(f"ERROR CREATING TEMP VIEW dim_product_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###Final Dataframe

# COMMAND ----------

try:
    log.info(f"CREATING df_final")
    query = f"""

    select 
    IdSistema as id_system
    ,CodNodo as bgt_nodes_id
    ,CodTipoNodo as cod_bgt_node_types
    ,NodoTipo as bgt_node_type
    ,CodNodoReasignado as bgt_reassigned_nodes_id
    ,CodTipoNodoReasignado as cod_bgt_reassigned_nodes_types
    ,NodoTipoReasignado as bgt_reassigned_nodes_type
    ,CodProducto as cod_product
    ,CodSubProducto as cod_subproduct
    ,FechaEmisionTicketSistema as bet_ticket_creation_date
    ,FechaEmisionTicketSistemaKey as bet_ticket_creation_date_key
    ,CodTicket as bet_ticket_id
    ,IdTipoTicket as id_type_of_bet
    ,BetPayouts as bet_payout
    ,StornoPayouts as storno_paytout
    ,BetsPaidInCash as bet_paid_incash
    ,BetsPaidByValueTicketCard as bet_paid_by_valueticketcard
    ,BetsPaidByCustomerCard as bet_paid_by_customercard
    ,TotalBetsPaidByValueTicketCard as total_bet_paid_by_valueticketcard
    ,Winnings2ValueTicketCard as winnings2valueticketcard
    ,Winnings2CustomersCard as winnings2customercard
    ,TotalWinnings2ValueTicketCard as totalwinnings2valueticketcard
    ,IObetsTickets as io_betticket
    ,StornoPayoutsOnTerminalBalance as storno_paytout_on_terminalbalance
    ,CashPayout as cash_payout
    ,ClaimedPayoutDestination_WonAmountForPayout as claimed_payout_destination_wonamount_forpayout
    ,ClaimedPayoutDestination_StornoAmountForPayout as claimed_payout_destination_stornoamount_for_payout
    ,ClaimedPayoutDestination_Balance as claimed_payout_destination_balance
    ,ClaimedPayoutDestination_TACCashPurse as claimed_payout_destination_tac_cashpurse
    ,ClaimedPayoutDestination_OpenValueTicket as claimed_payout_destination_openvalueticket
    ,ClaimedPayoutDestination_OpenCashTickets as claimed_payout_destination_opencashticket
    ,ClaimedPayoutDestination_PendingPayoutsHalcash as claimed_payout_destination_pending_payout_halcash
    ,ClaimedPayoutDestination_PendingBankTransfer as claimed_payout_destination_pending_banktransfer
    ,ClaimedPayoutDestination_CustomerCards as claimed_payout_destination_customercard
    ,PaidOutTax1 as paidout_tax1
    ,PaidOutTax2 as paidout_tax2
    ,BetTicket2Cash as betticket2cash
    ,ClaimedBetPayoutCustomerCard as claimed_betpayout_customercard
    ,ClaimedBetPayoutCustomerCardOld as claimed_betpayout_customercard_old
    ,TotalClaimedBetPayoutCustomerCard as total_claimed_betpayout_customercard
    ,CreditTicketPaidInCash as creditticket_paidin_cash
    ,CashTicketPaidInCash as cashticket_paidin_cash
    ,ExpiredWinningsStornosSource as expired_winnings_stornos_source
    ,RollBackWinnings2CustomersCard as rollback_winnings2customercard
    ,RollBackBetsPaidInCash as rollback_bets_paidin_cash
    ,IOBetTicket2Cash as  iobet_ticket2cash
    ,Pais as cod_country
    ,ZonaHoraria as time_zone
    ,HoraInicioJornadaNegocio as offset_business_time
    ,FechaTransaccionUTC as transactions_creation_date
    ,FechaTransaccionLocalJornadaNegocio as transactions_local_business_creation_date
    ,FechaTransaccionLocalNatural as transactions_local_creation_date
    ,cast(((YEAR(FechaTransaccionLocalNatural) * 100 + MONTH(FechaTransaccionLocalNatural)) * 100 + DAY(FechaTransaccionLocalNatural)) * 100 + DATEPART("HOUR",FechaTransaccionLocalNatural) as int) as transactions_local_creation_date_hour
    ,case when IdNodo is null then 0 else IdNodo end as id_node
    ,case when IdTerminal>0 then IdTerminal else null end as id_terminal
    ,case when nodoTipo='CustomerCards'  and IdTarjeta>0  then IdTarjeta else null end as id_customercard
    ,case when nodoTipo='Online'  and IdContacto>0 then IdContacto else null end as id_customer
    ,IdPartner as id_license
    ,case when nodoTipo='CustomerCards' then IdSalaReasignado else IdSala end as id_hall
    ,case when nodoTipo='CustomerCards' then IdSociedadReasignado else IdSociedad end as id_partnership
    ,case when nodoTipo='CustomerCards' then IdSocioReasignado else IdSocio end as id_thirdparties
    ,case when nodoTipo='CustomerCards' then IdGeografiaReasignado else IdGeografia end as id_geography
    ,case when IdNodoReasignado is null then 0 else IdNodoReasignado end as id_node_reassigned
    ,case when IdProducto is null then 0 else IdProducto end as id_bet_feed

    from 
    dim_product_view


    """
    df_final = spark.sql(query)
    
except Exception as ex:
    log.error(f"ERROR CREATING df_final --> {ex}")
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
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    #if record_count == 0:
    #    log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    #else:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    #log.info(f"Successfully merged {record_count} records")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    #if (MODE == 'Incremental' or MODE == 'Full') and record_count > 0 :  
    if (MODE == 'Incremental' or MODE == 'Full') :  
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Obtener también el máximo ID para el checkpoint
        max_date_df = spark.sql(f"""
                                
                SELECT MAX(transactions_creation_date) as max_date FROM {DST_FULL_TABLE_NAME} 

        """).first().max_date

        if COUNTRY != 'ESP':
            source_name=f"{SRC_FULL_TABLE_NAME_MADRID}"
        else:
            source_name=f"{SRC_FULL_TABLE_NAME_MADRID},{SRC_FULL_TABLE_NAME_VALENCIA},{SRC_FULL_TABLE_NAME_VICTORIA}"
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=source_name,
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_date_df), 
            column_name_data_date="transactions_creation_date", 
            load_type=MODE,
            type_key=f"For columns: bgt_nodes_id,id_system,transactions_local_creation_date_hour,cod_product,cod_subproduct,bet_ticket_id,bgt_reassigned_nodes_id"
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

 # Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.catalog.dropTempView("initial_view")
    spark.catalog.dropTempView("dim_nodes_view")
    spark.catalog.dropTempView("dim_reassigned_nodes_view")
    spark.catalog.dropTempView("dim_product_view")

    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
