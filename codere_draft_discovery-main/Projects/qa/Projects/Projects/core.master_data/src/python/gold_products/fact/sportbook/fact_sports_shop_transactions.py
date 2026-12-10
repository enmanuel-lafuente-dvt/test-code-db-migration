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

SRC_TABLE_VICTORIA= "bgt_sports_shop_transactions_victoria"
SRC_FULL_TABLE_NAME_VICTORIA= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE_VICTORIA}"

SRC_TABLE_VALENCIA= "bgt_sports_shop_transactions_valencia"
SRC_FULL_TABLE_NAME_VALENCIA= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE_VALENCIA}"

SRC_TABLE_MADRID= "bgt_sports_shop_transactions_madrid"
SRC_FULL_TABLE_NAME_MADRID= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE_MADRID}"



# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}gold_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = f"fact_sports_shop_transactions_{country}"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY =["bgt_nodes_id","id_system","bgt_reassigned_nodes_id","transactions_local_creation_date_hour","cod_product","cod_subproduct","cdrid_id","siebel_id"]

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
        
        log.info(f"GET LAST VALUE PRESENT AS END DATE")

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

try: #PARAMETRIZAR FECHAS
    log.info(f"START CREATING initial_view")

    query = f"""
    select 
    max(s.src_system_time_zone) as ZonaHorariaSistema
    ,tps.Sistema as IdSistema
    ,tps.a_NodesNr as CodNodo
    ,tps.CodTipoNodoNr as CodTipoNodo
    ,cast(tps.NodoTipo as STRING) as NodoTipo
    ,tps.t_NodesNr2 as CodNodoReasignado
    ,tps.CodTipoNodoNr2 as CodTipoNodoReasignado
    ,cast(tps.NodoTipo2 as STRING) as NodoTipoReasignado
    ,tps.CodProducto
    ,tps.CodSubProducto
    ,tps.DiaHoraCreacionTransaccion
    ,tps.SiebelId
    ,tps.ContactoNodoId
    ,tps.ContactoNodoSistemaId
    ,tps.CDRID
    ,sum(CashInSST)/100.0 as CashInSST
    ,sum(CashOutSST)/100.0 as CashOutSST
    ,sum(CashPayoutValueTicketCard)/100.0 as CashPayoutValueTicketCard
    ,sum(CashPayoutCustomerCard)/100.0 as CashPayoutCustomerCard
    ,(case when ABS(coalesce(sum(CashPayoutValueTicketCard),0) + coalesce(sum(CashPayoutCustomerCard),0)) > 0 then 
        coalesce(sum(CashPayoutValueTicketCard),0) + coalesce(sum(CashPayoutCustomerCard),0) else null end
    ) /100.0 AS TotalCashPayoutValueTicketCard
    ,sum(IOvouchers)/100.0 as IOvouchers
    --DT2-A : PANAMA, Importe de vouchers cruzados balance deudor
    ,case when sum(IOvouchers) > 0.0 then sum(IOvouchers)/100.0 else NULL end as IOvouchersDebit
    --DT2-B : PANAMA, Importe de vouchers cruzados balance acreedor
    ,case when sum(IOvouchers) < 0.0 then sum(IOvouchers)/100.0 else NULL end as IOvouchersCredit
    ,sum(TopUpCustomerCardsTerminal)/100.0 as TopUpCustomerCardsTerminal
    ,sum(TopUpCustomerCardsTerminalTill)/100.0 as TopUpCustomerCardsTerminalTill
    ,sum(PayoutValueAndCashTicket)/100.0 as PayoutValueAndCashTicket
    ,sum(IssueVoucher)/100.0 as IssueVoucher
    ,sum(DischargeCash)/100.0 as DischargeCash
    ,sum(LoadCash)/100.0 as LoadCash
    ,sum(Terminal2ShopSafe)/100.0 as Terminal2ShopSafe
    ,sum(ShopSafe2Terminal)/100.0 as ShopSafe2Terminal
    ,sum(Terminal2ShopSafeForTerminal)/100.0 as Terminal2ShopSafeForTerminal
    ,sum(ShopSafe2TerminalForTerminal)/100.0 as ShopSafe2TerminalForTerminal
    ,sum(CashPayoutVouchers)/100.0 as CashPayoutVouchers
    ,sum(ExpiredValueTicketsSource)/100.0 as ExpiredValueTicketsSource
    ,sum(Balance2Cash)/100.0 as Balance2Cash
    ,sum(Cash2Balance)/100.0 as Cash2Balance
    ,sum(Balance2CashOnline)/100.0 as Balance2CashOnline
    ,sum(Cash2BalanceOnline)/100.0 as Cash2BalanceOnline
    ,sum(Balance2CashCard)/100.0 as Balance2CashCard
    ,sum(ExpiredCard)/100.0 as ExpiredCard
    ,sum(FeeVoucherTicketCard)/100.0 as FeeVoucherTicketCard
    /* Cambio de definición de métricas WT01 y WT02 */
    ,sum(RebookOnlineBalanceContainer2CustomerCard)/100.0 as RebookCustomerCard2OnlineBalanceContainer
    ,sum(RebookCustomerCard2OnlineBalanceContainer)/100.0 as RebookOnlineBalanceContainer2CustomerCard

    ,sum(BalanceTerminal2CustomerCard)/100.0 as BalanceTerminal2CustomerCard
    ,sum(Redemption)/100.0 as Redemption
    ,sum(Cash2BalanceCard)/100.0 as Cash2BalanceCard
    ,sum(CashDeposits)/100.0 as CashDeposits

    ,sum(CashInCustomerCard)/100.0 as CashInCustomerCard
    ,sum(CashCharge)/100.0 as CashCharge
    ,sum(CashOutCustomerCard)/100.0 as CashOutCustomerCard
    ,sum(CustomerCardBalance2Voucher)/100.0 as CustomerCardBalance2Voucher
    ,sum(Voucher2CustomerCardBalance)/100.0 as Voucher2CustomerCardBalance
    ,sum(JackPots)/100.0 as JackPots
    ,sum(Balance2ThirdPartyClearingCustomerCard)/100.0 as Balance2ThirdPartyClearingCustomerCard
    ,sum(ThirdPartyClearing2BalanceCustomerCard)/100.0 as ThirdPartyClearing2BalanceCustomerCard
    ,sum(CustomerCardBalance2OnlineBalanceContainer)/100.0 as CustomerCardBalance2OnlineBalanceContainer
    ,sum(OnlineBalanceContainer2CustomerCardBalance)/100.0 as OnlineBalanceContainer2CustomerCardBalance

    ,Pais
    ,ZonaHoraria
    ,HoraInicioJornadaNegocio
    ,FechaTransaccionUTC
    ,FechaTransaccionLocalJornadaNegocio
    ,FechaTransaccionLocalNatural


    from
    (
    select 
    tps.src_system_id as Sistema, 
    tps.bgt_nodes_id as a_NodesNr, 
    tps.bgt_node_types_cd as CodTipoNodoNr, 
    tps.bgt_node_type_name as NodoTipo, 
    tps.bgt_nodes_id_2 as t_NodesNr2, 
    tps.bgt_node_types_cd_2 as CodTipoNodoNr2, 
    tps.bgt_node_type_name_2 as NodoTipo2, 
    tps.product_cd as CodProducto, 
    tps.subproduct_cd as CodSubProducto, 
    tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion, 
    tps.siebel_id as SiebelId, 
    tps.contact_bgt_nodes_id as ContactoNodoId, 
    tps.contact_src_system_id as ContactoNodoSistemaId, 
    tps.cdrid as  CDRID
    ,sum(cash_in_sst) as CashInSST
    ,sum(cash_out_sst) as CashOutSST
    ,sum(cash_payout_value_ticket_card) as CashPayoutValueTicketCard
    ,sum(cash_payout_customer_card) as CashPayoutCustomerCard
    ,sum(io_vouchers) as IOvouchers
    ,sum(top_up_customer_cards_terminal) as TopUpCustomerCardsTerminal
    ,sum(top_up_customer_cards_terminal_till) as TopUpCustomerCardsTerminalTill
    ,sum(payout_value_and_cash_ticket) as PayoutValueAndCashTicket
    ,sum(issue_voucher) as IssueVoucher
    ,sum(discharge_cash) as DischargeCash
    ,sum(load_cash) as LoadCash
    ,sum(terminal_2_shop_safe) as Terminal2ShopSafe
    ,sum(shop_safe_2_terminal) as ShopSafe2Terminal
    ,sum(terminal_2_shop_safe_for_terminal) as Terminal2ShopSafeForTerminal
    ,sum(shop_safe_2_terminal_for_terminal) as ShopSafe2TerminalForTerminal
    ,sum(cash_payout_vouchers) as CashPayoutVouchers
    ,sum(expired_value_tickets_source) as ExpiredValueTicketsSource
    ,sum(balance_2_cash) as Balance2Cash
    ,sum(cash_2_balance) as Cash2Balance
    ,sum(balance_2_cash_online) as Balance2CashOnline
    ,sum(cash_2_balance_online) as Cash2BalanceOnline
    ,sum(balance_2_cash_card) as Balance2CashCard
    ,sum(expired_card) as ExpiredCard
    ,sum(fee_voucher_ticket_card) as FeeVoucherTicketCard
    ,sum(rebook_customer_card_2_online_balance_container) as RebookCustomerCard2OnlineBalanceContainer
    ,sum(rebook_online_balance_container_2_customer_card) as RebookOnlineBalanceContainer2CustomerCard
    ,sum(balance_terminal_2_customer_card) as BalanceTerminal2CustomerCard
    ,sum(redemption) as Redemption
    ,sum(cash_2_balance_card) as Cash2BalanceCard
    ,sum(cash_deposits) as CashDeposits
    ,sum(cash_in_customer_card) as CashInCustomerCard
    ,sum(cash_charge) as CashCharge
    ,sum(cash_out_customer_card) as CashOutCustomerCard
    ,sum(customer_card_balance_2_voucher) as CustomerCardBalance2Voucher
    ,sum(voucher_2_customer_card_balance) as Voucher2CustomerCardBalance
    ,sum(jackpots) as JackPots
    ,sum(balance_2_third_party_clearing_customer_card) as Balance2ThirdPartyClearingCustomerCard 
    ,sum(third_party_clearing_2_balance_customer_card) as ThirdPartyClearing2BalanceCustomerCard 
    ,sum(customer_card_balance_2_online_balance_container) as CustomerCardBalance2OnlineBalanceContainer 
    ,sum(online_balance_container_2_customer_card_balance) as OnlineBalanceContainer2CustomerCardBalance 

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
    and taxes_withdraw is null  and cod_country='{COUNTRY}'

    -- Transacciones SIN impuestos de retirada de depósito (Balance2ThirdPartyClearing)

    group by tps.transactions_local_creation_date_hour, tps.src_system_id, tps.bgt_nodes_id, tps.bgt_nodes_id_2, tps.product_cd, tps.subproduct_cd,
    tps.bgt_node_types_cd,tps.bgt_node_type_name,
    tps.bgt_node_types_cd_2,tps.bgt_node_type_name_2,
    tps.siebel_id,tps.contact_bgt_nodes_id,tps.contact_src_system_id,tps.cdrid


    ,nrcc.cod_country,tps.time_zone,tps.offset_business_time
    ,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)

    union 

    select
    tps.src_system_id as Sistema, 
    tps.bgt_nodes_id as a_NodesNr, 
    tps.bgt_node_types_cd as CodTipoNodoNr,
    tps.bgt_node_type_name as NodoTipo, 
    coalesce(tps.bgt_ref_nodes_id,tps.bgt_nodes_id_2) as t_NodesNr2, 
    coalesce(tps.bgt_ref_node_types_cd,tps.bgt_node_types_cd_2) as CodTipoNodoNr2,
    coalesce(tps.bgt_ref_nodes_type,tps.bgt_node_type_name_2) as NodoTipo2, 
    tps.product_cd as CodProducto, 
    tps.subproduct_cd as CodSubProducto, 
    tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion, 
    tps.siebel_id as SiebelId, 
    tps.contact_bgt_nodes_id as ContactoNodoId, 
    tps.contact_src_system_id as ContactoNodoSistemaId, 
    tps.cdrid as CDRID 
    ,sum(cash_in_sst) as CashInSST
    ,sum(cash_out_sst) as CashOutSST
    ,sum(cash_payout_value_ticket_card) as CashPayoutValueTicketCard
    ,sum(cash_payout_customer_card) as CashPayoutCustomerCard
    ,sum(io_vouchers) as IOvouchers
    ,sum(top_up_customer_cards_terminal) as TopUpCustomerCardsTerminal
    ,sum(top_up_customer_cards_terminal_till) as TopUpCustomerCardsTerminalTill
    ,sum(payout_value_and_cash_ticket) as PayoutValueAndCashTicket
    ,sum(issue_voucher) as IssueVoucher
    ,sum(discharge_cash) as DischargeCash
    ,sum(load_cash) as LoadCash
    ,sum(terminal_2_shop_safe) as Terminal2ShopSafe
    ,sum(shop_safe_2_terminal) as ShopSafe2Terminal
    ,sum(terminal_2_shop_safe_for_terminal) as Terminal2ShopSafeForTerminal
    ,sum(shop_safe_2_terminal_for_terminal) as ShopSafe2TerminalForTerminal
    ,sum(cash_payout_vouchers) as CashPayoutVouchers
    ,sum(expired_value_tickets_source) as ExpiredValueTicketsSource
    ,sum(balance_2_cash) as Balance2Cash
    ,sum(cash_2_balance) as Cash2Balance
    ,sum(balance_2_cash_online) as Balance2CashOnline
    ,sum(cash_2_balance_online) as Cash2BalanceOnline
    ,sum(balance_2_cash_card) as Balance2CashCard
    ,sum(expired_card) as ExpiredCard
    ,sum(fee_voucher_ticket_card) as FeeVoucherTicketCard
    ,sum(rebook_customer_card_2_online_balance_container) as RebookCustomerCard2OnlineBalanceContainer
    ,sum(rebook_online_balance_container_2_customer_card) as RebookOnlineBalanceContainer2CustomerCard
    ,sum(balance_terminal_2_customer_card) as BalanceTerminal2CustomerCard
    ,sum(redemption) as Redemption
    ,sum(cash_2_balance_card) as Cash2BalanceCard
    ,sum(cash_deposits) as CashDeposits
    ,sum(cash_in_customer_card) as CashInCustomerCard
    ,sum(cash_charge) as CashCharge
    ,sum(cash_out_customer_card) as CashOutCustomerCard
    ,sum(customer_card_balance_2_voucher) as CustomerCardBalance2Voucher
    ,sum(voucher_2_customer_card_balance) as Voucher2CustomerCardBalance
    ,sum(jackpots) as JackPots
    ,sum(balance_2_third_party_clearing_customer_card) as Balance2ThirdPartyClearingCustomerCard 
    ,sum(third_party_clearing_2_balance_customer_card) as ThirdPartyClearing2BalanceCustomerCard 
    ,sum(customer_card_balance_2_online_balance_container) as CustomerCardBalance2OnlineBalanceContainer
    ,sum(online_balance_container_2_customer_card_balance) as OnlineBalanceContainer2CustomerCardBalance 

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
    and taxes_withdraw is not null and cod_country='{COUNTRY}'

    group by tps.transactions_local_creation_date_hour, tps.src_system_id, tps.bgt_nodes_id, 
    coalesce(tps.bgt_ref_nodes_id,tps.bgt_nodes_id_2), 
    tps.product_cd, tps.subproduct_cd,
    tps.bgt_node_types_cd,tps.bgt_node_type_name,
    coalesce(tps.bgt_ref_node_types_cd,tps.bgt_node_types_cd_2),coalesce(tps.bgt_ref_nodes_type,tps.bgt_node_type_name_2), 
    tps.siebel_id,tps.contact_bgt_nodes_id,tps.contact_src_system_id,tps.cdrid

    ,nrcc.cod_country,tps.time_zone,tps.offset_business_time
    ,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)

    ) tps

    join {SRC_CATALOG}.config.system_root s 
    on tps.Sistema = s.src_system_id

    group by tps.DiaHoraCreacionTransaccion, tps.Sistema, tps.a_NodesNr, tps.t_NodesNr2, tps.CodProducto, tps.CodSubProducto,
    tps.CodTipoNodoNr,tps.NodoTipo,tps.CodTipoNodoNr2,tps.NodoTipo2,tps.SiebelId,tps.ContactoNodoId,tps.ContactoNodoSistemaId,tps.CDRID

    ,tps.Pais,tps.ZonaHoraria,tps.HoraInicioJornadaNegocio
    ,tps.FechaTransaccionUTC,tps.FechaTransaccionLocalJornadaNegocio,tps.FechaTransaccionLocalNatural

    """

    if COUNTRY == 'ESP':
        query += f""" 
        UNION

        select 
        max(s.src_system_time_zone) as ZonaHorariaSistema
        ,tps.Sistema as IdSistema
        ,tps.a_NodesNr as CodNodo
        ,tps.CodTipoNodoNr as CodTipoNodo
        ,cast(tps.NodoTipo as STRING) as NodoTipo
        ,tps.t_NodesNr2 as CodNodoReasignado
        ,tps.CodTipoNodoNr2 as CodTipoNodoReasignado
        ,cast(tps.NodoTipo2 as STRING) as NodoTipoReasignado
        ,tps.CodProducto
        ,tps.CodSubProducto
        ,tps.DiaHoraCreacionTransaccion
        ,tps.SiebelId
        ,tps.ContactoNodoId
        ,tps.ContactoNodoSistemaId
        ,tps.CDRID
        ,sum(CashInSST)/100.0 as CashInSST
        ,sum(CashOutSST)/100.0 as CashOutSST
        ,sum(CashPayoutValueTicketCard)/100.0 as CashPayoutValueTicketCard
        ,sum(CashPayoutCustomerCard)/100.0 as CashPayoutCustomerCard
        ,(case when ABS(coalesce(sum(CashPayoutValueTicketCard),0) + coalesce(sum(CashPayoutCustomerCard),0)) > 0 then 
            coalesce(sum(CashPayoutValueTicketCard),0) + coalesce(sum(CashPayoutCustomerCard),0) else null end
        ) /100.0 AS TotalCashPayoutValueTicketCard
        ,sum(IOvouchers)/100.0 as IOvouchers
        --DT2-A : PANAMA, Importe de vouchers cruzados balance deudor
        ,case when sum(IOvouchers) > 0.0 then sum(IOvouchers)/100.0 else NULL end as IOvouchersDebit
        --DT2-B : PANAMA, Importe de vouchers cruzados balance acreedor
        ,case when sum(IOvouchers) < 0.0 then sum(IOvouchers)/100.0 else NULL end as IOvouchersCredit
        ,sum(TopUpCustomerCardsTerminal)/100.0 as TopUpCustomerCardsTerminal
        ,sum(TopUpCustomerCardsTerminalTill)/100.0 as TopUpCustomerCardsTerminalTill
        ,sum(PayoutValueAndCashTicket)/100.0 as PayoutValueAndCashTicket
        ,sum(IssueVoucher)/100.0 as IssueVoucher
        ,sum(DischargeCash)/100.0 as DischargeCash
        ,sum(LoadCash)/100.0 as LoadCash
        ,sum(Terminal2ShopSafe)/100.0 as Terminal2ShopSafe
        ,sum(ShopSafe2Terminal)/100.0 as ShopSafe2Terminal
        ,sum(Terminal2ShopSafeForTerminal)/100.0 as Terminal2ShopSafeForTerminal
        ,sum(ShopSafe2TerminalForTerminal)/100.0 as ShopSafe2TerminalForTerminal
        ,sum(CashPayoutVouchers)/100.0 as CashPayoutVouchers
        ,sum(ExpiredValueTicketsSource)/100.0 as ExpiredValueTicketsSource
        ,sum(Balance2Cash)/100.0 as Balance2Cash
        ,sum(Cash2Balance)/100.0 as Cash2Balance
        ,sum(Balance2CashOnline)/100.0 as Balance2CashOnline
        ,sum(Cash2BalanceOnline)/100.0 as Cash2BalanceOnline
        ,sum(Balance2CashCard)/100.0 as Balance2CashCard
        ,sum(ExpiredCard)/100.0 as ExpiredCard
        ,sum(FeeVoucherTicketCard)/100.0 as FeeVoucherTicketCard
        /* Cambio de definición de métricas WT01 y WT02 */
        ,sum(RebookOnlineBalanceContainer2CustomerCard)/100.0 as RebookCustomerCard2OnlineBalanceContainer
        ,sum(RebookCustomerCard2OnlineBalanceContainer)/100.0 as RebookOnlineBalanceContainer2CustomerCard

        ,sum(BalanceTerminal2CustomerCard)/100.0 as BalanceTerminal2CustomerCard
        ,sum(Redemption)/100.0 as Redemption
        ,sum(Cash2BalanceCard)/100.0 as Cash2BalanceCard
        ,sum(CashDeposits)/100.0 as CashDeposits

        ,sum(CashInCustomerCard)/100.0 as CashInCustomerCard
        ,sum(CashCharge)/100.0 as CashCharge
        ,sum(CashOutCustomerCard)/100.0 as CashOutCustomerCard
        ,sum(CustomerCardBalance2Voucher)/100.0 as CustomerCardBalance2Voucher
        ,sum(Voucher2CustomerCardBalance)/100.0 as Voucher2CustomerCardBalance
        ,sum(JackPots)/100.0 as JackPots
        ,sum(Balance2ThirdPartyClearingCustomerCard)/100.0 as Balance2ThirdPartyClearingCustomerCard
        ,sum(ThirdPartyClearing2BalanceCustomerCard)/100.0 as ThirdPartyClearing2BalanceCustomerCard
        ,sum(CustomerCardBalance2OnlineBalanceContainer)/100.0 as CustomerCardBalance2OnlineBalanceContainer
        ,sum(OnlineBalanceContainer2CustomerCardBalance)/100.0 as OnlineBalanceContainer2CustomerCardBalance

        ,Pais
        ,ZonaHoraria
        ,HoraInicioJornadaNegocio
        ,FechaTransaccionUTC
        ,FechaTransaccionLocalJornadaNegocio
        ,FechaTransaccionLocalNatural


        from
        (
        select 
        tps.src_system_id as Sistema, 
        tps.bgt_nodes_id as a_NodesNr, 
        tps.bgt_node_types_cd as CodTipoNodoNr, 
        tps.bgt_node_type_name as NodoTipo, 
        tps.bgt_nodes_id_2 as t_NodesNr2, 
        tps.bgt_node_types_cd_2 as CodTipoNodoNr2, 
        tps.bgt_node_type_name_2 as NodoTipo2, 
        tps.product_cd as CodProducto, 
        tps.subproduct_cd as CodSubProducto, 
        tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion, 
        tps.siebel_id as SiebelId, 
        tps.contact_bgt_nodes_id as ContactoNodoId, 
        tps.contact_src_system_id as ContactoNodoSistemaId, 
        tps.cdrid as  CDRID
        ,sum(cash_in_sst) as CashInSST
        ,sum(cash_out_sst) as CashOutSST
        ,sum(cash_payout_value_ticket_card) as CashPayoutValueTicketCard
        ,sum(cash_payout_customer_card) as CashPayoutCustomerCard
        ,sum(io_vouchers) as IOvouchers
        ,sum(top_up_customer_cards_terminal) as TopUpCustomerCardsTerminal
        ,sum(top_up_customer_cards_terminal_till) as TopUpCustomerCardsTerminalTill
        ,sum(payout_value_and_cash_ticket) as PayoutValueAndCashTicket
        ,sum(issue_voucher) as IssueVoucher
        ,sum(discharge_cash) as DischargeCash
        ,sum(load_cash) as LoadCash
        ,sum(terminal_2_shop_safe) as Terminal2ShopSafe
        ,sum(shop_safe_2_terminal) as ShopSafe2Terminal
        ,sum(terminal_2_shop_safe_for_terminal) as Terminal2ShopSafeForTerminal
        ,sum(shop_safe_2_terminal_for_terminal) as ShopSafe2TerminalForTerminal
        ,sum(cash_payout_vouchers) as CashPayoutVouchers
        ,sum(expired_value_tickets_source) as ExpiredValueTicketsSource
        ,sum(balance_2_cash) as Balance2Cash
        ,sum(cash_2_balance) as Cash2Balance
        ,sum(balance_2_cash_online) as Balance2CashOnline
        ,sum(cash_2_balance_online) as Cash2BalanceOnline
        ,sum(balance_2_cash_card) as Balance2CashCard
        ,sum(expired_card) as ExpiredCard
        ,sum(fee_voucher_ticket_card) as FeeVoucherTicketCard
        ,sum(rebook_customer_card_2_online_balance_container) as RebookCustomerCard2OnlineBalanceContainer
        ,sum(rebook_online_balance_container_2_customer_card) as RebookOnlineBalanceContainer2CustomerCard
        ,sum(balance_terminal_2_customer_card) as BalanceTerminal2CustomerCard
        ,sum(redemption) as Redemption
        ,sum(cash_2_balance_card) as Cash2BalanceCard
        ,sum(cash_deposits) as CashDeposits
        ,sum(cash_in_customer_card) as CashInCustomerCard
        ,sum(cash_charge) as CashCharge
        ,sum(cash_out_customer_card) as CashOutCustomerCard
        ,sum(customer_card_balance_2_voucher) as CustomerCardBalance2Voucher
        ,sum(voucher_2_customer_card_balance) as Voucher2CustomerCardBalance
        ,sum(jackpots) as JackPots
        ,sum(balance_2_third_party_clearing_customer_card) as Balance2ThirdPartyClearingCustomerCard 
        ,sum(third_party_clearing_2_balance_customer_card) as ThirdPartyClearing2BalanceCustomerCard 
        ,sum(customer_card_balance_2_online_balance_container) as CustomerCardBalance2OnlineBalanceContainer 
        ,sum(online_balance_container_2_customer_card_balance) as OnlineBalanceContainer2CustomerCardBalance 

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
        date_trunc('HOUR', tps.transactions_creation_date) >= date_trunc('HOUR', '{START_DATE}')
        and date_trunc('HOUR', tps.transactions_creation_date) <= date_trunc('HOUR', '{END_DATE}')
        and taxes_withdraw is null  and cod_country='{COUNTRY}'

        -- Transacciones SIN impuestos de retirada de depósito (Balance2ThirdPartyClearing)

        group by tps.transactions_local_creation_date_hour, tps.src_system_id, tps.bgt_nodes_id, tps.bgt_nodes_id_2, tps.product_cd, tps.subproduct_cd,
        tps.bgt_node_types_cd,tps.bgt_node_type_name,
        tps.bgt_node_types_cd_2,tps.bgt_node_type_name_2,
        tps.siebel_id,tps.contact_bgt_nodes_id,tps.contact_src_system_id,tps.cdrid

        ,nrcc.cod_country,tps.time_zone,tps.offset_business_time
        ,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)


        union 

        select
        tps.src_system_id as Sistema, 
        tps.bgt_nodes_id as a_NodesNr, 
        tps.bgt_node_types_cd as CodTipoNodoNr,
        tps.bgt_node_type_name as NodoTipo, 
        coalesce(tps.bgt_ref_nodes_id,tps.bgt_nodes_id_2) as t_NodesNr2, 
        coalesce(tps.bgt_ref_node_types_cd,tps.bgt_node_types_cd_2) as CodTipoNodoNr2,
        coalesce(tps.bgt_ref_nodes_type,tps.bgt_node_type_name_2) as NodoTipo2, 
        tps.product_cd as CodProducto, 
        tps.subproduct_cd as CodSubProducto, 
        tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion, 
        tps.siebel_id as SiebelId, 
        tps.contact_bgt_nodes_id as ContactoNodoId, 
        tps.contact_src_system_id as ContactoNodoSistemaId, 
        tps.cdrid as CDRID 
        ,sum(cash_in_sst) as CashInSST
        ,sum(cash_out_sst) as CashOutSST
        ,sum(cash_payout_value_ticket_card) as CashPayoutValueTicketCard
        ,sum(cash_payout_customer_card) as CashPayoutCustomerCard
        ,sum(io_vouchers) as IOvouchers
        ,sum(top_up_customer_cards_terminal) as TopUpCustomerCardsTerminal
        ,sum(top_up_customer_cards_terminal_till) as TopUpCustomerCardsTerminalTill
        ,sum(payout_value_and_cash_ticket) as PayoutValueAndCashTicket
        ,sum(issue_voucher) as IssueVoucher
        ,sum(discharge_cash) as DischargeCash
        ,sum(load_cash) as LoadCash
        ,sum(terminal_2_shop_safe) as Terminal2ShopSafe
        ,sum(shop_safe_2_terminal) as ShopSafe2Terminal
        ,sum(terminal_2_shop_safe_for_terminal) as Terminal2ShopSafeForTerminal
        ,sum(shop_safe_2_terminal_for_terminal) as ShopSafe2TerminalForTerminal
        ,sum(cash_payout_vouchers) as CashPayoutVouchers
        ,sum(expired_value_tickets_source) as ExpiredValueTicketsSource
        ,sum(balance_2_cash) as Balance2Cash
        ,sum(cash_2_balance) as Cash2Balance
        ,sum(balance_2_cash_online) as Balance2CashOnline
        ,sum(cash_2_balance_online) as Cash2BalanceOnline
        ,sum(balance_2_cash_card) as Balance2CashCard
        ,sum(expired_card) as ExpiredCard
        ,sum(fee_voucher_ticket_card) as FeeVoucherTicketCard
        ,sum(rebook_customer_card_2_online_balance_container) as RebookCustomerCard2OnlineBalanceContainer
        ,sum(rebook_online_balance_container_2_customer_card) as RebookOnlineBalanceContainer2CustomerCard
        ,sum(balance_terminal_2_customer_card) as BalanceTerminal2CustomerCard
        ,sum(redemption) as Redemption
        ,sum(cash_2_balance_card) as Cash2BalanceCard
        ,sum(cash_deposits) as CashDeposits
        ,sum(cash_in_customer_card) as CashInCustomerCard
        ,sum(cash_charge) as CashCharge
        ,sum(cash_out_customer_card) as CashOutCustomerCard
        ,sum(customer_card_balance_2_voucher) as CustomerCardBalance2Voucher
        ,sum(voucher_2_customer_card_balance) as Voucher2CustomerCardBalance
        ,sum(jackpots) as JackPots
        ,sum(balance_2_third_party_clearing_customer_card) as Balance2ThirdPartyClearingCustomerCard 
        ,sum(third_party_clearing_2_balance_customer_card) as ThirdPartyClearing2BalanceCustomerCard 
        ,sum(customer_card_balance_2_online_balance_container) as CustomerCardBalance2OnlineBalanceContainer
        ,sum(online_balance_container_2_customer_card_balance) as OnlineBalanceContainer2CustomerCardBalance 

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
        date_trunc('HOUR', tps.transactions_creation_date) >= date_trunc('HOUR', '{START_DATE}')
        and date_trunc('HOUR', tps.transactions_creation_date) <= date_trunc('HOUR', '{END_DATE}')
        and taxes_withdraw is not null and cod_country='{COUNTRY}'

        group by tps.transactions_local_creation_date_hour, tps.src_system_id, tps.bgt_nodes_id, 
        coalesce(tps.bgt_ref_nodes_id,tps.bgt_nodes_id_2), 
        tps.product_cd, tps.subproduct_cd,
        tps.bgt_node_types_cd,tps.bgt_node_type_name,
        coalesce(tps.bgt_ref_node_types_cd,tps.bgt_node_types_cd_2),coalesce(tps.bgt_ref_nodes_type,tps.bgt_node_type_name_2), 
        tps.siebel_id,tps.contact_bgt_nodes_id,tps.contact_src_system_id,tps.cdrid

        ,nrcc.cod_country,tps.time_zone,tps.offset_business_time
        ,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)


        ) tps

        join {SRC_CATALOG}.config.system_root s 
        on tps.Sistema = s.src_system_id

        group by tps.DiaHoraCreacionTransaccion, tps.Sistema, tps.a_NodesNr, tps.t_NodesNr2, tps.CodProducto, tps.CodSubProducto,
        tps.CodTipoNodoNr,tps.NodoTipo,tps.CodTipoNodoNr2,tps.NodoTipo2,tps.SiebelId,tps.ContactoNodoId,tps.ContactoNodoSistemaId,tps.CDRID

        ,tps.Pais,tps.ZonaHoraria,tps.HoraInicioJornadaNegocio
        ,tps.FechaTransaccionUTC,tps.FechaTransaccionLocalJornadaNegocio,tps.FechaTransaccionLocalNatural



        UNION 


        select 
        max(s.src_system_time_zone) as ZonaHorariaSistema
        ,tps.Sistema as IdSistema
        ,tps.a_NodesNr as CodNodo
        ,tps.CodTipoNodoNr as CodTipoNodo
        ,cast(tps.NodoTipo as STRING) as NodoTipo
        ,tps.t_NodesNr2 as CodNodoReasignado
        ,tps.CodTipoNodoNr2 as CodTipoNodoReasignado
        ,cast(tps.NodoTipo2 as STRING) as NodoTipoReasignado
        ,tps.CodProducto
        ,tps.CodSubProducto
        ,tps.DiaHoraCreacionTransaccion
        ,tps.SiebelId
        ,tps.ContactoNodoId
        ,tps.ContactoNodoSistemaId
        ,tps.CDRID
        ,sum(CashInSST)/100.0 as CashInSST
        ,sum(CashOutSST)/100.0 as CashOutSST
        ,sum(CashPayoutValueTicketCard)/100.0 as CashPayoutValueTicketCard
        ,sum(CashPayoutCustomerCard)/100.0 as CashPayoutCustomerCard
        ,(case when ABS(coalesce(sum(CashPayoutValueTicketCard),0) + coalesce(sum(CashPayoutCustomerCard),0)) > 0 then 
            coalesce(sum(CashPayoutValueTicketCard),0) + coalesce(sum(CashPayoutCustomerCard),0) else null end
        ) /100.0 AS TotalCashPayoutValueTicketCard
        ,sum(IOvouchers)/100.0 as IOvouchers
        --DT2-A : PANAMA, Importe de vouchers cruzados balance deudor
        ,case when sum(IOvouchers) > 0.0 then sum(IOvouchers)/100.0 else NULL end as IOvouchersDebit
        --DT2-B : PANAMA, Importe de vouchers cruzados balance acreedor
        ,case when sum(IOvouchers) < 0.0 then sum(IOvouchers)/100.0 else NULL end as IOvouchersCredit
        ,sum(TopUpCustomerCardsTerminal)/100.0 as TopUpCustomerCardsTerminal
        ,sum(TopUpCustomerCardsTerminalTill)/100.0 as TopUpCustomerCardsTerminalTill
        ,sum(PayoutValueAndCashTicket)/100.0 as PayoutValueAndCashTicket
        ,sum(IssueVoucher)/100.0 as IssueVoucher
        ,sum(DischargeCash)/100.0 as DischargeCash
        ,sum(LoadCash)/100.0 as LoadCash
        ,sum(Terminal2ShopSafe)/100.0 as Terminal2ShopSafe
        ,sum(ShopSafe2Terminal)/100.0 as ShopSafe2Terminal
        ,sum(Terminal2ShopSafeForTerminal)/100.0 as Terminal2ShopSafeForTerminal
        ,sum(ShopSafe2TerminalForTerminal)/100.0 as ShopSafe2TerminalForTerminal
        ,sum(CashPayoutVouchers)/100.0 as CashPayoutVouchers
        ,sum(ExpiredValueTicketsSource)/100.0 as ExpiredValueTicketsSource
        ,sum(Balance2Cash)/100.0 as Balance2Cash
        ,sum(Cash2Balance)/100.0 as Cash2Balance
        ,sum(Balance2CashOnline)/100.0 as Balance2CashOnline
        ,sum(Cash2BalanceOnline)/100.0 as Cash2BalanceOnline
        ,sum(Balance2CashCard)/100.0 as Balance2CashCard
        ,sum(ExpiredCard)/100.0 as ExpiredCard
        ,sum(FeeVoucherTicketCard)/100.0 as FeeVoucherTicketCard
        /* Cambio de definición de métricas WT01 y WT02 */
        ,sum(RebookOnlineBalanceContainer2CustomerCard)/100.0 as RebookCustomerCard2OnlineBalanceContainer
        ,sum(RebookCustomerCard2OnlineBalanceContainer)/100.0 as RebookOnlineBalanceContainer2CustomerCard

        ,sum(BalanceTerminal2CustomerCard)/100.0 as BalanceTerminal2CustomerCard
        ,sum(Redemption)/100.0 as Redemption
        ,sum(Cash2BalanceCard)/100.0 as Cash2BalanceCard
        ,sum(CashDeposits)/100.0 as CashDeposits

        ,sum(CashInCustomerCard)/100.0 as CashInCustomerCard
        ,sum(CashCharge)/100.0 as CashCharge
        ,sum(CashOutCustomerCard)/100.0 as CashOutCustomerCard
        ,sum(CustomerCardBalance2Voucher)/100.0 as CustomerCardBalance2Voucher
        ,sum(Voucher2CustomerCardBalance)/100.0 as Voucher2CustomerCardBalance
        ,sum(JackPots)/100.0 as JackPots
        ,sum(Balance2ThirdPartyClearingCustomerCard)/100.0 as Balance2ThirdPartyClearingCustomerCard
        ,sum(ThirdPartyClearing2BalanceCustomerCard)/100.0 as ThirdPartyClearing2BalanceCustomerCard
        ,sum(CustomerCardBalance2OnlineBalanceContainer)/100.0 as CustomerCardBalance2OnlineBalanceContainer
        ,sum(OnlineBalanceContainer2CustomerCardBalance)/100.0 as OnlineBalanceContainer2CustomerCardBalance

        ,Pais
        ,ZonaHoraria
        ,HoraInicioJornadaNegocio
        ,FechaTransaccionUTC
        ,FechaTransaccionLocalJornadaNegocio
        ,FechaTransaccionLocalNatural


        from
        (
        select 
        tps.src_system_id as Sistema, 
        tps.bgt_nodes_id as a_NodesNr, 
        tps.bgt_node_types_cd as CodTipoNodoNr, 
        tps.bgt_node_type_name as NodoTipo, 
        tps.bgt_nodes_id_2 as t_NodesNr2, 
        tps.bgt_node_types_cd_2 as CodTipoNodoNr2, 
        tps.bgt_node_type_name_2 as NodoTipo2, 
        tps.product_cd as CodProducto, 
        tps.subproduct_cd as CodSubProducto, 
        tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion, 
        tps.siebel_id as SiebelId, 
        tps.contact_bgt_nodes_id as ContactoNodoId, 
        tps.contact_src_system_id as ContactoNodoSistemaId, 
        tps.cdrid as  CDRID
        ,sum(cash_in_sst) as CashInSST
        ,sum(cash_out_sst) as CashOutSST
        ,sum(cash_payout_value_ticket_card) as CashPayoutValueTicketCard
        ,sum(cash_payout_customer_card) as CashPayoutCustomerCard
        ,sum(io_vouchers) as IOvouchers
        ,sum(top_up_customer_cards_terminal) as TopUpCustomerCardsTerminal
        ,sum(top_up_customer_cards_terminal_till) as TopUpCustomerCardsTerminalTill
        ,sum(payout_value_and_cash_ticket) as PayoutValueAndCashTicket
        ,sum(issue_voucher) as IssueVoucher
        ,sum(discharge_cash) as DischargeCash
        ,sum(load_cash) as LoadCash
        ,sum(terminal_2_shop_safe) as Terminal2ShopSafe
        ,sum(shop_safe_2_terminal) as ShopSafe2Terminal
        ,sum(terminal_2_shop_safe_for_terminal) as Terminal2ShopSafeForTerminal
        ,sum(shop_safe_2_terminal_for_terminal) as ShopSafe2TerminalForTerminal
        ,sum(cash_payout_vouchers) as CashPayoutVouchers
        ,sum(expired_value_tickets_source) as ExpiredValueTicketsSource
        ,sum(balance_2_cash) as Balance2Cash
        ,sum(cash_2_balance) as Cash2Balance
        ,sum(balance_2_cash_online) as Balance2CashOnline
        ,sum(cash_2_balance_online) as Cash2BalanceOnline
        ,sum(balance_2_cash_card) as Balance2CashCard
        ,sum(expired_card) as ExpiredCard
        ,sum(fee_voucher_ticket_card) as FeeVoucherTicketCard
        ,sum(rebook_customer_card_2_online_balance_container) as RebookCustomerCard2OnlineBalanceContainer
        ,sum(rebook_online_balance_container_2_customer_card) as RebookOnlineBalanceContainer2CustomerCard
        ,sum(balance_terminal_2_customer_card) as BalanceTerminal2CustomerCard
        ,sum(redemption) as Redemption
        ,sum(cash_2_balance_card) as Cash2BalanceCard
        ,sum(cash_deposits) as CashDeposits
        ,sum(cash_in_customer_card) as CashInCustomerCard
        ,sum(cash_charge) as CashCharge
        ,sum(cash_out_customer_card) as CashOutCustomerCard
        ,sum(customer_card_balance_2_voucher) as CustomerCardBalance2Voucher
        ,sum(voucher_2_customer_card_balance) as Voucher2CustomerCardBalance
        ,sum(jackpots) as JackPots
        ,sum(balance_2_third_party_clearing_customer_card) as Balance2ThirdPartyClearingCustomerCard 
        ,sum(third_party_clearing_2_balance_customer_card) as ThirdPartyClearing2BalanceCustomerCard 
        ,sum(customer_card_balance_2_online_balance_container) as CustomerCardBalance2OnlineBalanceContainer 
        ,sum(online_balance_container_2_customer_card_balance) as OnlineBalanceContainer2CustomerCardBalance 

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
        and taxes_withdraw is null  and cod_country='{COUNTRY}'

        -- Transacciones SIN impuestos de retirada de depósito (Balance2ThirdPartyClearing)

        group by tps.transactions_local_creation_date_hour, tps.src_system_id, tps.bgt_nodes_id, tps.bgt_nodes_id_2, tps.product_cd, tps.subproduct_cd,
        tps.bgt_node_types_cd,tps.bgt_node_type_name,
        tps.bgt_node_types_cd_2,tps.bgt_node_type_name_2,
        tps.siebel_id,tps.contact_bgt_nodes_id,tps.contact_src_system_id,tps.cdrid

        ,nrcc.cod_country,tps.time_zone,tps.offset_business_time
        ,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)        

        union 

        select
        tps.src_system_id as Sistema, 
        tps.bgt_nodes_id as a_NodesNr, 
        tps.bgt_node_types_cd as CodTipoNodoNr,
        tps.bgt_node_type_name as NodoTipo, 
        coalesce(tps.bgt_ref_nodes_id,tps.bgt_nodes_id_2) as t_NodesNr2, 
        coalesce(tps.bgt_ref_node_types_cd,tps.bgt_node_types_cd_2) as CodTipoNodoNr2,
        coalesce(tps.bgt_ref_nodes_type,tps.bgt_node_type_name_2) as NodoTipo2, 
        tps.product_cd as CodProducto, 
        tps.subproduct_cd as CodSubProducto, 
        tps.transactions_local_creation_date_hour as DiaHoraCreacionTransaccion, 
        tps.siebel_id as SiebelId, 
        tps.contact_bgt_nodes_id as ContactoNodoId, 
        tps.contact_src_system_id as ContactoNodoSistemaId, 
        tps.cdrid as CDRID 
        ,sum(cash_in_sst) as CashInSST
        ,sum(cash_out_sst) as CashOutSST
        ,sum(cash_payout_value_ticket_card) as CashPayoutValueTicketCard
        ,sum(cash_payout_customer_card) as CashPayoutCustomerCard
        ,sum(io_vouchers) as IOvouchers
        ,sum(top_up_customer_cards_terminal) as TopUpCustomerCardsTerminal
        ,sum(top_up_customer_cards_terminal_till) as TopUpCustomerCardsTerminalTill
        ,sum(payout_value_and_cash_ticket) as PayoutValueAndCashTicket
        ,sum(issue_voucher) as IssueVoucher
        ,sum(discharge_cash) as DischargeCash
        ,sum(load_cash) as LoadCash
        ,sum(terminal_2_shop_safe) as Terminal2ShopSafe
        ,sum(shop_safe_2_terminal) as ShopSafe2Terminal
        ,sum(terminal_2_shop_safe_for_terminal) as Terminal2ShopSafeForTerminal
        ,sum(shop_safe_2_terminal_for_terminal) as ShopSafe2TerminalForTerminal
        ,sum(cash_payout_vouchers) as CashPayoutVouchers
        ,sum(expired_value_tickets_source) as ExpiredValueTicketsSource
        ,sum(balance_2_cash) as Balance2Cash
        ,sum(cash_2_balance) as Cash2Balance
        ,sum(balance_2_cash_online) as Balance2CashOnline
        ,sum(cash_2_balance_online) as Cash2BalanceOnline
        ,sum(balance_2_cash_card) as Balance2CashCard
        ,sum(expired_card) as ExpiredCard
        ,sum(fee_voucher_ticket_card) as FeeVoucherTicketCard
        ,sum(rebook_customer_card_2_online_balance_container) as RebookCustomerCard2OnlineBalanceContainer
        ,sum(rebook_online_balance_container_2_customer_card) as RebookOnlineBalanceContainer2CustomerCard
        ,sum(balance_terminal_2_customer_card) as BalanceTerminal2CustomerCard
        ,sum(redemption) as Redemption
        ,sum(cash_2_balance_card) as Cash2BalanceCard
        ,sum(cash_deposits) as CashDeposits
        ,sum(cash_in_customer_card) as CashInCustomerCard
        ,sum(cash_charge) as CashCharge
        ,sum(cash_out_customer_card) as CashOutCustomerCard
        ,sum(customer_card_balance_2_voucher) as CustomerCardBalance2Voucher
        ,sum(voucher_2_customer_card_balance) as Voucher2CustomerCardBalance
        ,sum(jackpots) as JackPots
        ,sum(balance_2_third_party_clearing_customer_card) as Balance2ThirdPartyClearingCustomerCard 
        ,sum(third_party_clearing_2_balance_customer_card) as ThirdPartyClearing2BalanceCustomerCard 
        ,sum(customer_card_balance_2_online_balance_container) as CustomerCardBalance2OnlineBalanceContainer
        ,sum(online_balance_container_2_customer_card_balance) as OnlineBalanceContainer2CustomerCardBalance 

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
        and taxes_withdraw is not null and cod_country='{COUNTRY}'

        group by tps.transactions_local_creation_date_hour, tps.src_system_id, tps.bgt_nodes_id, 
        coalesce(tps.bgt_ref_nodes_id,tps.bgt_nodes_id_2), 
        tps.product_cd, tps.subproduct_cd,
        tps.bgt_node_types_cd,tps.bgt_node_type_name,
        coalesce(tps.bgt_ref_node_types_cd,tps.bgt_node_types_cd_2),coalesce(tps.bgt_ref_nodes_type,tps.bgt_node_type_name_2), 
        tps.siebel_id,tps.contact_bgt_nodes_id,tps.contact_src_system_id,tps.cdrid

        ,nrcc.cod_country,tps.time_zone,tps.offset_business_time
        ,date_trunc('HOUR', tps.transactions_creation_date),date_trunc('HOUR', tps.transactions_local_business_creation_date),date_trunc('HOUR', tps.transactions_local_creation_date)

        ) tps

        join {SRC_CATALOG}.config.system_root s 
        on tps.Sistema = s.src_system_id

        group by tps.DiaHoraCreacionTransaccion, tps.Sistema, tps.a_NodesNr, tps.t_NodesNr2, tps.CodProducto, tps.CodSubProducto,
        tps.CodTipoNodoNr,tps.NodoTipo,tps.CodTipoNodoNr2,tps.NodoTipo2,tps.SiebelId,tps.ContactoNodoId,tps.ContactoNodoSistemaId,tps.CDRID

        ,tps.Pais,tps.ZonaHoraria,tps.HoraInicioJornadaNegocio
        ,tps.FechaTransaccionUTC,tps.FechaTransaccionLocalJornadaNegocio,tps.FechaTransaccionLocalNatural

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
# MAGIC ###dim_customer

# COMMAND ----------

try:
    log.info(f"CREATING TEMP VIEW dim_customer_view")
    query = f"""

    SELECT dn2.*
    , id_customer as IdContactoTransCdrid --id_customer

    FROM dim_reassigned_nodes_view dn2
    left join {DST_CATALOG}.online.dim_customer dc 

    on dc.contact_node_id = dn2.ContactoNodoId and dc.id_system = dn2.IdSistema

    """
    df = spark.sql(query)
    df.createOrReplaceTempView("dim_customer_view")
    
except Exception as ex:
    log.error(f"ERROR CREATING TEMP VIEW dim_customer_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###dim_product

# COMMAND ----------

try:
    log.info(f"CREATING TEMP VIEW dim_product_view")
    query = f"""

    SELECT dc.*
    ,dbf.id_product as IdProducto

    FROM dim_customer_view dc
    left join {DST_CATALOG}.online.dim_bet_feed dbf 

    on dbf.cod_product = dc.CodProducto and dbf.cod_subproduct = dc.CodSubProducto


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
    ,SiebelId as siebel_id
    ,CDRID as cdrid_id
    ,CashInSST as cashin_sst
    ,CashOutSST as cashout_sst
    ,CashPayoutValueTicketCard as cashpayout_valueticketcard
    ,CashPayoutCustomerCard as cashpayout_customercard
    ,TotalCashPayoutValueTicketCard as total_cashpayout_valueticketcard
    ,IOvouchers as io_vouchers
    ,IOvouchersDebit as io_vouchers_debit
    ,IOvouchersCredit as io_vouchers_credit
    ,TopUpCustomerCardsTerminal as topup_customercard_terminal
    ,TopUpCustomerCardsTerminalTill as topup_customercard_terminal_till
    ,PayoutValueAndCashTicket as payout_valuecashticket
    ,IssueVoucher as issuevoucher
    ,DischargeCash as discharge_cash
    ,LoadCash as load_cash
    ,Terminal2ShopSafe as terminal2shopsafe
    ,ShopSafe2Terminal as shopsafe2terminal
    ,Terminal2ShopSafeForTerminal as terminal2shopsafe_terminal
    ,ShopSafe2TerminalForTerminal as shopsafe2terminal_terminal
    ,CashPayoutVouchers as cashpayout_voucher
    ,ExpiredValueTicketsSource as expired_valuetickets
    ,Balance2Cash as balance2cash
    ,Cash2Balance as cash2balance
    ,Balance2CashOnline as balance2cash_oline
    ,Cash2BalanceOnline as cash2balance_online
    ,Balance2CashCard as balance2cashcard
    ,ExpiredCard as expired_customercard
    ,FeeVoucherTicketCard as fee_voucher_ticketcard
    ,RebookCustomerCard2OnlineBalanceContainer as rebook_customercard2online_balancecontainer
    ,RebookOnlineBalanceContainer2CustomerCard as rebook_online_balancecontainer2customercard
    ,BalanceTerminal2CustomerCard as balance_terminal2customercard
    ,Redemption as redemption
    ,Cash2BalanceCard as cash2balancecard
    ,CashDeposits as cash_deposits
    ,CashInCustomerCard as cashin_customercard
    ,CashCharge as cash_charge
    ,CashOutCustomerCard as cashout_customercard
    ,CustomerCardBalance2Voucher as customercard_balance2voucher
    ,Voucher2CustomerCardBalance as voucher2customercard_balance
    ,JackPots as jackpot
    ,Balance2ThirdPartyClearingCustomerCard as balance2thirdparty_clearing_customercard
    ,ThirdPartyClearing2BalanceCustomerCard as thirdparty_clearing2balance_customercard
    ,CustomerCardBalance2OnlineBalanceContainer as customercard_balance2online_balancecontainer
    ,OnlineBalanceContainer2CustomerCardBalance as online_balancecontainer2customercard_balance
    ,Pais as cod_country
    ,ZonaHoraria as time_zone
    ,HoraInicioJornadaNegocio as offset_business_time
    ,FechaTransaccionUTC as transactions_creation_date
    ,FechaTransaccionLocalJornadaNegocio as transactions_local_business_creation_date
    ,FechaTransaccionLocalNatural as transactions_local_creation_date
    , cast(((YEAR(FechaTransaccionLocalNatural) * 100 + MONTH(FechaTransaccionLocalNatural)) * 100 + DAY(FechaTransaccionLocalNatural)) * 100 + DATEPART("HOUR",FechaTransaccionLocalNatural) as int) as transactions_local_creation_date_hour
    ,IdNodo as id_node
    ,case when nodoTipo='Shops' and IdTerminalReasignado>0 then IdTerminalReasignado when (nodoTipo!='Shops' or nodoTipo is null) and IdTerminal>0 then IdTerminal else null end as id_terminal 
    ,case when ((nodoTipo='Terminals' and NodoTipoReasignado='CustomerCards') or (nodoTipo='CCBalanceContainer' and NodoTipoReasignado='CustomerCards')) and IdTarjetaReasignado>0 then IdTarjetaReasignado 
    when !((nodoTipo='Terminals' and NodoTipoReasignado='CustomerCards') or (nodoTipo='CCBalanceContainer' and NodoTipoReasignado='CustomerCards')) and IdTarjeta>0 then IdTarjeta  else null end as id_customercard
    ,case when IdContactoTransCdrid is not null and IdContactoTransCdrid>0  then IdContactoTransCdrid
        when IdContactoTransCdrid is null and IdContacto>0 then IdContacto  else null end as id_customer
    ,IdPartner as id_license
    ,case when nodoTipo='CustomerCards' then IdSalaReasignado else IdSala end as id_hall
    ,case when nodoTipo='CustomerCards' then IdSociedadReasignado else IdSociedad end as id_partnership
    ,case when nodoTipo='CustomerCards' then IdSocioReasignado else IdSocio end as id_thirdparties
    ,case when nodoTipo='CustomerCards' then IdGeografiaReasignado else IdGeografia end as id_geography
    ,IdNodoReasignado as id_node_reassigned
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
            type_key=f"For columns: bgt_nodes_id,id_system,bgt_reassigned_nodes_id,transactions_local_creation_date_hour,cod_product,cod_subproduct,cdrid,siebelid"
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
    spark.catalog.dropTempView("dim_customer")
    spark.catalog.dropTempView("dim_nodes_view")
    spark.catalog.dropTempView("dim_reassigned_nodes_view")
    spark.catalog.dropTempView("dim_product_view")

    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
