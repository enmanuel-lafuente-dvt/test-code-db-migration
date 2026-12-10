# Databricks notebook source
# MAGIC %md
# MAGIC # Validar tabla BGT Sports Shop Transactions

# COMMAND ----------

dbutils.widgets.text("FECHA_INICIO", "2025-05-01")
dbutils.widgets.text("FECHA_FIN", "2026-05-01")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checklist de validación
# MAGIC - [x] 0 - Mapeo de campos origen → destino
# MAGIC - [x] 1 - Volumetría total origen vs destino (con filtro de nodos válidos)
# MAGIC - [x] 2 - Detección de nodos TEST en destino
# MAGIC - [x] 3 - Estudio de PKs duplicadas en origen y destino
# MAGIC - [x] 4 - Comparativa de hash por fila (PKs coincidentes)
# MAGIC - [x] 5 - Drill-down de diferencias columna a columna

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 — Mapeo de campos origen → destino
# MAGIC
# MAGIC | Origen (`stg.TransaccionesShop`) | Destino (`bgt_sports_shop_transactions_*`) | Comentario |
# MAGIC |---|---|---|
# MAGIC | `t_TransactionsId` | `transactions_id` | PK |
# MAGIC | `Sistema` | `src_system_id` | 1=Valencia, 2=Victoria, 3=Madrid |
# MAGIC | `a_NodesNr` | `bgt_nodes_id` | PK |
# MAGIC | `CodTipoNodoNr` | `bgt_node_types_cd` | Tipo de nodo |
# MAGIC | `NodoTipo` | `bgt_node_type_name` | Nombre del tipo de nodo |
# MAGIC | `t_NodesNr2` | `bgt_nodes_id_2` | Nodo secundario |
# MAGIC | `CodTipoNodoNr2` | `bgt_node_types_cd_2` | Tipo nodo secundario |
# MAGIC | `NodoTipo2` | `bgt_node_type_name_2` | Nombre nodo secundario |
# MAGIC | `CodProducto` | `product_cd` | Código de producto |
# MAGIC | `CodSubProducto` | `subproduct_cd` | Código de subproducto |
# MAGIC | `SiebelId` | `siebel_id` | ID de Siebel (CRM) |
# MAGIC | `ContactoNodoId` | `contact_bgt_nodes_id` | Nodo del contacto (CRM) |
# MAGIC | `ContactoNodoSistemaId` | `contact_src_system_id` | Sistema del contacto (CRM) |
# MAGIC | `CDRID` | `cdrid` | ID de CDR (CRM) |
# MAGIC | `DrawDeposit` | `draw_deposit` | Retiro de depósito |
# MAGIC | `TaxesWithdraw` | `taxes_withdraw` | Retiro de impuestos |
# MAGIC | `TaxDepositId` | `tax_deposit_id` | ID de depósito de impuesto |
# MAGIC | `BgtRefTaxId` | `bgt_ref_tax_id` | ID de referencia de tax |
# MAGIC | `BgtRefNodesNr` | `bgt_ref_nodes_id` | Nodo de referencia de tax |
# MAGIC | `BgtRefCodTipoNodoNr` | `bgt_ref_node_types_cd` | Tipo nodo ref tax |
# MAGIC | `BgtRefNodoTipo` | `bgt_ref_nodes_type` | Nombre tipo nodo ref tax |
# MAGIC | `CashInSST` | `cash_in_sst` | Entrada de efectivo SST |
# MAGIC | `CashOutSST` | `cash_out_sst` | Salida de efectivo SST |
# MAGIC | `CashPayoutValueTicketCard` | `cash_payout_value_ticket_card` | Pago en efectivo de ticket |
# MAGIC | `CashPayoutCustomerCard` | `cash_payout_customer_card` | Pago en efectivo de tarjeta |
# MAGIC | `IOvouchers` | `io_vouchers` | DT2 - IO Vouchers |
# MAGIC | `TopUpCustomerCardsTerminal` | `top_up_customer_cards_terminal` | Recarga de tarjetas |
# MAGIC | `TopUpCustomerCardsTerminalTill` | `top_up_customer_cards_terminal_till` | Recarga de tarjetas caja |
# MAGIC | `PayoutValueAndCashTicket` | `payout_value_and_cash_ticket` | Pago de ticket valor/efectivo |
# MAGIC | `IssueVoucher` | `issue_voucher` | Emisión de voucher |
# MAGIC | `DischargeCash` | `discharge_cash` | Descarga de efectivo |
# MAGIC | `LoadCash` | `load_cash` | Carga de efectivo |
# MAGIC | `Terminal2ShopSafe` | `terminal_2_shop_safe` | DT53 |
# MAGIC | `ShopSafe2Terminal` | `shop_safe_2_terminal` | DT54 |
# MAGIC | `Terminal2ShopSafeForTerminal` | `terminal_2_shop_safe_for_terminal` | DT56 |
# MAGIC | `ShopSafe2TerminalForTerminal` | `shop_safe_2_terminal_for_terminal` | DT55 |
# MAGIC | `CashPayoutVouchers` | `cash_payout_vouchers` | DT3602 |
# MAGIC | `ExpiredValueTicketsSource` | `expired_value_tickets_source` | Tickets valor expirados |
# MAGIC | `Balance2Cash` | `balance_2_cash` | Saldo a efectivo |
# MAGIC | `Cash2Balance` | `cash_2_balance` | Efectivo a saldo |
# MAGIC | `Balance2CashOnline` | `balance_2_cash_online` | Saldo online a efectivo |
# MAGIC | `Cash2BalanceOnline` | `cash_2_balance_online` | Efectivo a saldo online |
# MAGIC | `Balance2CashCard` | `balance_2_cash_card` | Saldo a tarjeta efectivo |
# MAGIC | `ExpiredCard` | `expired_card` | Tarjeta expirada |
# MAGIC | `FeeVoucherTicketCard` | `fee_voucher_ticket_card` | Comisión voucher/ticket |
# MAGIC | `RebookCustomerCard2OnlineBalanceContainer` | `rebook_customer_card_2_online_balance_container` | Rebook tarjeta→online |
# MAGIC | `RebookOnlineBalanceContainer2CustomerCard` | `rebook_online_balance_container_2_customer_card` | Rebook online→tarjeta |
# MAGIC | `BalanceTerminal2CustomerCard` | `balance_terminal_2_customer_card` | DT6 |
# MAGIC | `Redemption` | `redemption` | DT7 |
# MAGIC | `Cash2BalanceCard` | `cash_2_balance_card` | Efectivo a tarjeta de saldo |
# MAGIC | `CashDeposits` | `cash_deposits` | Depósitos en efectivo |
# MAGIC | `CashInCustomerCard` | `cash_in_customer_card` | Efectivo entra en tarjeta |
# MAGIC | `CashCharge` | `cash_charge` | Cargo en efectivo |
# MAGIC | `CashOutCustomerCard` | `cash_out_customer_card` | Efectivo sale de tarjeta |
# MAGIC | `CustomerCardBalance2Voucher` | `customer_card_balance_2_voucher` | Saldo tarjeta a voucher |
# MAGIC | `Voucher2CustomerCardBalance` | `voucher_2_customer_card_balance` | Voucher a saldo tarjeta |
# MAGIC | `JackPots` | `jackpots` | Jackpots |
# MAGIC | `GeneralExpense` | `general_expense` | Gasto general |
# MAGIC | `Balance2ThirdPartyClearingCustomerCard` | `balance_2_third_party_clearing_customer_card` | Saldo a clearing 3rd |
# MAGIC | `ThirdPartyClearing2BalanceCustomerCard` | `third_party_clearing_2_balance_customer_card` | Clearing 3rd a saldo |
# MAGIC | `CustomerCardBalance2OnlineBalanceContainer` | `customer_card_balance_2_online_balance_container` | Saldo tarjeta→online |
# MAGIC | `OnlineBalanceContainer2CustomerCardBalance` | `online_balance_container_2_customer_card_balance` | Online→saldo tarjeta |
# MAGIC | `OktopayPayment2Balance` | `oktopay_payment_2_balance` | Pago Oktobet a saldo |
# MAGIC | `Balance2OktopayPayment` | `balance_2_oktopay_payment` | Saldo a pago Oktobet |
# MAGIC | `TaxDeposit` | `tax_deposit` | Depósito de impuesto |
# MAGIC | `TaxWithdraw` | `tax_withdraw` | Retiro de impuesto |
# MAGIC
# MAGIC **Columnas derivadas en destino (no comparables directamente):** `country`, `time_zone`, `offset_business_time`, `transactions_*_date*`, `hashcode`, `insert_date`, `update_date`.

# COMMAND ----------

mapeo_origen_destino = {
    "t_TransactionsId": "transactions_id",
    "Sistema": "src_system_id",
    "a_NodesNr": "bgt_nodes_id",
    "CodTipoNodoNr": "bgt_node_types_cd",
    "NodoTipo": "bgt_node_type_name",
    "t_NodesNr2": "bgt_nodes_id_2",
    "CodTipoNodoNr2": "bgt_node_types_cd_2",
    "NodoTipo2": "bgt_node_type_name_2",
    "CodProducto": "product_cd",
    "CodSubProducto": "subproduct_cd",
    "SiebelId": "siebel_id",
    "ContactoNodoId": "contact_bgt_nodes_id",
    "ContactoNodoSistemaId": "contact_src_system_id",
    "CDRID": "cdrid",
    "DrawDeposit": "draw_deposit",
    "TaxesWithdraw": "taxes_withdraw",
    "TaxDepositId": "tax_deposit_id",
    "BgtRefTaxId": "bgt_ref_tax_id",
    "BgtRefNodesNr": "bgt_ref_nodes_id",
    "BgtRefCodTipoNodoNr": "bgt_ref_node_types_cd",
    "BgtRefNodoTipo": "bgt_ref_nodes_type",
    "CashInSST": "cash_in_sst",
    "CashOutSST": "cash_out_sst",
    "CashPayoutValueTicketCard": "cash_payout_value_ticket_card",
    "CashPayoutCustomerCard": "cash_payout_customer_card",
    "IOvouchers": "io_vouchers",
    "TopUpCustomerCardsTerminal": "top_up_customer_cards_terminal",
    "TopUpCustomerCardsTerminalTill": "top_up_customer_cards_terminal_till",
    "PayoutValueAndCashTicket": "payout_value_and_cash_ticket",
    "IssueVoucher": "issue_voucher",
    "DischargeCash": "discharge_cash",
    "LoadCash": "load_cash",
    "Terminal2ShopSafe": "terminal_2_shop_safe",
    "ShopSafe2Terminal": "shop_safe_2_terminal",
    "Terminal2ShopSafeForTerminal": "terminal_2_shop_safe_for_terminal",
    "ShopSafe2TerminalForTerminal": "shop_safe_2_terminal_for_terminal",
    "CashPayoutVouchers": "cash_payout_vouchers",
    "ExpiredValueTicketsSource": "expired_value_tickets_source",
    "Balance2Cash": "balance_2_cash",
    "Cash2Balance": "cash_2_balance",
    "Balance2CashOnline": "balance_2_cash_online",
    "Cash2BalanceOnline": "cash_2_balance_online",
    "Balance2CashCard": "balance_2_cash_card",
    "ExpiredCard": "expired_card",
    "FeeVoucherTicketCard": "fee_voucher_ticket_card",
    "RebookCustomerCard2OnlineBalanceContainer": "rebook_customer_card_2_online_balance_container",
    "RebookOnlineBalanceContainer2CustomerCard": "rebook_online_balance_container_2_customer_card",
    "BalanceTerminal2CustomerCard": "balance_terminal_2_customer_card",
    "Redemption": "redemption",
    "Cash2BalanceCard": "cash_2_balance_card",
    "CashDeposits": "cash_deposits",
    "CashInCustomerCard": "cash_in_customer_card",
    "CashCharge": "cash_charge",
    "CashOutCustomerCard": "cash_out_customer_card",
    "CustomerCardBalance2Voucher": "customer_card_balance_2_voucher",
    "Voucher2CustomerCardBalance": "voucher_2_customer_card_balance",
    "JackPots": "jackpots",
    "GeneralExpense": "general_expense",
    "Balance2ThirdPartyClearingCustomerCard": "balance_2_third_party_clearing_customer_card",
    "ThirdPartyClearing2BalanceCustomerCard": "third_party_clearing_2_balance_customer_card",
    "CustomerCardBalance2OnlineBalanceContainer": "customer_card_balance_2_online_balance_container",
    "OnlineBalanceContainer2CustomerCardBalance": "online_balance_container_2_customer_card_balance",
    "OktopayPayment2Balance": "oktopay_payment_2_balance",
    "Balance2OktopayPayment": "balance_2_oktopay_payment",
    "TaxDeposit": "tax_deposit",
    "TaxWithdraw": "tax_withdraw",
}

PKs = [
    "transactions_id",
    "src_system_id",
    "bgt_nodes_id"
]

SISTEMAS = {
    1: "Valencia",
    2: "Victoria",
    3: "Madrid"
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 — Volumetría

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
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
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE to_date(v.transactions_creation_date) >= :FECHA_INICIO
# MAGIC       AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC         ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id AND tc.a_NodesNr = v.bgt_nodes_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC       AND to_date(v.transactions_creation_date) >= :FECHA_INICIO AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC )
# MAGIC SELECT 'Victoria' AS licencia, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     orig.cnt_origen, dest.cnt_destino, coincidentes.cnt_match,
# MAGIC     orig.cnt_origen - coincidentes.cnt_match AS solo_en_origen,
# MAGIC     dest.cnt_destino - coincidentes.cnt_match AS solo_en_destino
# MAGIC FROM orig, dest, coincidentes

# COMMAND ----------

# DBTITLE 1,Valencia
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC           SELECT 1
# MAGIC           FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC           WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC             AND tc2.Sistema = 1
# MAGIC             AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 1
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE to_date(v.transactions_creation_date) >= :FECHA_INICIO AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia v
# MAGIC         ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id AND tc.a_NodesNr = v.bgt_nodes_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 1
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC       AND to_date(v.transactions_creation_date) >= :FECHA_INICIO AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC )
# MAGIC SELECT 'Valencia' AS licencia, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     orig.cnt_origen, dest.cnt_destino, coincidentes.cnt_match,
# MAGIC     orig.cnt_origen - coincidentes.cnt_match AS solo_en_origen,
# MAGIC     dest.cnt_destino - coincidentes.cnt_match AS solo_en_destino
# MAGIC FROM orig, dest, coincidentes

# COMMAND ----------

# DBTITLE 1,Madrid
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt an WHERE an.src_system_id = 3 AND an.is_test = false
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 3
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE to_date(v.transactions_creation_date) >= :FECHA_INICIO AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid v
# MAGIC         ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id AND tc.a_NodesNr = v.bgt_nodes_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 3
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC       AND to_date(v.transactions_creation_date) >= :FECHA_INICIO AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC )
# MAGIC SELECT 'Madrid' AS licencia, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     orig.cnt_origen, dest.cnt_destino, coincidentes.cnt_match,
# MAGIC     orig.cnt_origen - coincidentes.cnt_match AS solo_en_origen,
# MAGIC     dest.cnt_destino - coincidentes.cnt_match AS solo_en_destino
# MAGIC FROM orig, dest, coincidentes

# COMMAND ----------

# DBTITLE 1,Transacciones del descuadre volumétrico
# MAGIC %md
# MAGIC ### Transacciones del descuadre volumétrico

# COMMAND ----------

# DBTITLE 1,Victoria — solo en origen
# MAGIC %sql
# MAGIC WITH valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt WHERE src_system_id=2 AND is_test=false)
# MAGIC SELECT 'Victoria' AS licencia, 'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr,
# MAGIC     to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd') AS fecha
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND NOT EXISTS (SELECT 1 FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     WHERE v.transactions_id=tc.t_TransactionsId AND v.src_system_id=tc.Sistema AND v.bgt_nodes_id=tc.a_NodesNr
# MAGIC       AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN)
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Victoria — solo en destino
# MAGIC %sql
# MAGIC WITH valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt WHERE src_system_id=2 AND is_test=false)
# MAGIC SELECT 'Victoria' AS licencia, 'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.transactions_id, v.src_system_id, v.bgt_nodes_id, to_date(v.transactions_creation_date) AS fecha
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC INNER JOIN valid_nodes vn ON v.bgt_nodes_id=vn.bgt_nodes_id
# MAGIC WHERE to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC   AND NOT EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.a_NodesNr=vn2.bgt_nodes_id
# MAGIC     WHERE tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC       AND tc.Sistema=2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN)
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Valencia — solo en origen
# MAGIC %sql
# MAGIC WITH valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt WHERE src_system_id=1 AND is_test=false)
# MAGIC SELECT 'Valencia' AS licencia, 'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr,
# MAGIC     to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd') AS fecha
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema=1
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND NOT EXISTS (SELECT 1 FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia v
# MAGIC     WHERE v.transactions_id=tc.t_TransactionsId AND v.src_system_id=tc.Sistema AND v.bgt_nodes_id=tc.a_NodesNr
# MAGIC       AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN)
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Valencia — solo en destino
# MAGIC %sql
# MAGIC WITH valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt WHERE src_system_id=1 AND is_test=false)
# MAGIC SELECT 'Valencia' AS licencia, 'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.transactions_id, v.src_system_id, v.bgt_nodes_id, to_date(v.transactions_creation_date) AS fecha
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia v
# MAGIC INNER JOIN valid_nodes vn ON v.bgt_nodes_id=vn.bgt_nodes_id
# MAGIC WHERE to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC   AND NOT EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.a_NodesNr=vn2.bgt_nodes_id
# MAGIC     WHERE tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC       AND tc.Sistema=1
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN)
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Madrid — solo en origen
# MAGIC %sql
# MAGIC WITH valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt WHERE src_system_id=3 AND is_test=false)
# MAGIC SELECT 'Madrid' AS licencia, 'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr,
# MAGIC     to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd') AS fecha
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr=vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema=3
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND NOT EXISTS (SELECT 1 FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid v
# MAGIC     WHERE v.transactions_id=tc.t_TransactionsId AND v.src_system_id=tc.Sistema AND v.bgt_nodes_id=tc.a_NodesNr
# MAGIC       AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN)
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Madrid — solo en destino
# MAGIC %sql
# MAGIC WITH valid_nodes AS (SELECT DISTINCT bgt_nodes_id FROM qa_silver_staging.bgt.active_nodes_bgt WHERE src_system_id=3 AND is_test=false)
# MAGIC SELECT 'Madrid' AS licencia, 'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.transactions_id, v.src_system_id, v.bgt_nodes_id, to_date(v.transactions_creation_date) AS fecha
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid v
# MAGIC INNER JOIN valid_nodes vn ON v.bgt_nodes_id=vn.bgt_nodes_id
# MAGIC WHERE to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC   AND NOT EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.a_NodesNr=vn2.bgt_nodes_id
# MAGIC     WHERE tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC       AND tc.Sistema=3
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN)
# MAGIC LIMIT 100

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 — Detección de nodos TEST en destino

# COMMAND ----------

# DBTITLE 1,Todas las licencias
# MAGIC %sql
# MAGIC SELECT 'Victoria' AS licencia, COUNT(1) AS filas_con_nodo_test
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC INNER JOIN qa_silver_staging.bgt.active_nodes_bgt an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=2
# MAGIC WHERE an.is_test=true AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'Valencia', COUNT(1)
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia v
# MAGIC INNER JOIN qa_silver_staging.bgt.active_nodes_bgt an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=1
# MAGIC WHERE an.is_test=true AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'Madrid', COUNT(1)
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid v
# MAGIC INNER JOIN qa_silver_staging.bgt.active_nodes_bgt an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=3
# MAGIC WHERE an.is_test=true AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 — Estudio de PKs duplicadas
# MAGIC PK = (`transactions_id`, `src_system_id`, `bgt_nodes_id`).

# COMMAND ----------

# DBTITLE 1,Todas las licencias
# MAGIC %sql
# MAGIC WITH dup_origen AS (
# MAGIC     SELECT Sistema, COUNT(1) AS cnt
# MAGIC     FROM (SELECT t_TransactionsId, Sistema, a_NodesNr
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop
# MAGIC         WHERE Sistema IN (1,2,3)
# MAGIC           AND to_date(substring(cast(DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC           AND to_date(substring(cast(DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC         GROUP BY t_TransactionsId, Sistema, a_NodesNr HAVING COUNT(1)>1) GROUP BY Sistema
# MAGIC ),
# MAGIC dup_destino AS (
# MAGIC     SELECT 'Victoria' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (SELECT transactions_id, src_system_id, bgt_nodes_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria
# MAGIC         WHERE to_date(transactions_creation_date)>=:FECHA_INICIO AND to_date(transactions_creation_date)<:FECHA_FIN
# MAGIC         GROUP BY transactions_id, src_system_id, bgt_nodes_id HAVING COUNT(1)>1)
# MAGIC     UNION ALL SELECT 'Valencia', COUNT(1)
# MAGIC     FROM (SELECT transactions_id, src_system_id, bgt_nodes_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia
# MAGIC         WHERE to_date(transactions_creation_date)>=:FECHA_INICIO AND to_date(transactions_creation_date)<:FECHA_FIN
# MAGIC         GROUP BY transactions_id, src_system_id, bgt_nodes_id HAVING COUNT(1)>1)
# MAGIC     UNION ALL SELECT 'Madrid', COUNT(1)
# MAGIC     FROM (SELECT transactions_id, src_system_id, bgt_nodes_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid
# MAGIC         WHERE to_date(transactions_creation_date)>=:FECHA_INICIO AND to_date(transactions_creation_date)<:FECHA_FIN
# MAGIC         GROUP BY transactions_id, src_system_id, bgt_nodes_id HAVING COUNT(1)>1)
# MAGIC )
# MAGIC SELECT COALESCE(d_d.sistema, CASE d_o.Sistema WHEN 1 THEN 'Valencia' WHEN 2 THEN 'Victoria' WHEN 3 THEN 'Madrid' END) AS sistema,
# MAGIC     :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     COALESCE(d_o.cnt,0) AS grupos_duplicados_origen,
# MAGIC     COALESCE(d_d.cnt,0) AS grupos_duplicados_destino
# MAGIC FROM dup_origen d_o
# MAGIC FULL OUTER JOIN dup_destino d_d ON CASE d_o.Sistema WHEN 1 THEN 'Valencia' WHEN 2 THEN 'Victoria' WHEN 3 THEN 'Madrid' END = d_d.sistema
# MAGIC ORDER BY sistema

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 — Comparativa de hash por fila (PKs coincidentes)
# MAGIC
# MAGIC Hash SHA-256 sobre todas las columnas métricas y CRM mapeadas.

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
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
# MAGIC matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(tc.SiebelId,''), coalesce(cast(tc.ContactoNodoId as string),''), coalesce(cast(tc.ContactoNodoSistemaId as string),''),
# MAGIC             coalesce(tc.CDRID,''), coalesce(tc.DrawDeposit,''), coalesce(tc.TaxesWithdraw,''), coalesce(tc.TaxDepositId,''),
# MAGIC             coalesce(cast(tc.BgtRefTaxId as string),''), coalesce(cast(tc.BgtRefNodesNr as string),''),
# MAGIC             coalesce(cast(tc.BgtRefCodTipoNodoNr as string),''), coalesce(tc.BgtRefNodoTipo,''),
# MAGIC             coalesce(cast(cast(coalesce(tc.CashInSST, 0) as decimal(24,1)) as string),'0'), coalesce(cast(cast(coalesce(tc.CashOutSST, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(tc.CashPayoutValueTicketCard as string),''), coalesce(cast(tc.CashPayoutCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.IOvouchers as string),''), coalesce(cast(tc.TopUpCustomerCardsTerminal as string),''),
# MAGIC             coalesce(cast(tc.TopUpCustomerCardsTerminalTill as string),''), coalesce(cast(tc.PayoutValueAndCashTicket as string),''),
# MAGIC             coalesce(cast(tc.IssueVoucher as string),''), coalesce(cast(cast(coalesce(tc.DischargeCash, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(cast(coalesce(tc.LoadCash, 0) as decimal(24,1)) as string),'0'), coalesce(cast(tc.Terminal2ShopSafe as string),''),
# MAGIC             coalesce(cast(tc.ShopSafe2Terminal as string),''), coalesce(cast(tc.Terminal2ShopSafeForTerminal as string),''),
# MAGIC             coalesce(cast(tc.ShopSafe2TerminalForTerminal as string),''), coalesce(cast(tc.CashPayoutVouchers as string),''),
# MAGIC             coalesce(cast(tc.ExpiredValueTicketsSource as string),''),
# MAGIC             coalesce(cast(tc.Balance2Cash as string),''), coalesce(cast(tc.Cash2Balance as string),''),
# MAGIC             coalesce(cast(tc.Balance2CashOnline as string),''), coalesce(cast(tc.Cash2BalanceOnline as string),''),
# MAGIC             coalesce(cast(tc.Balance2CashCard as string),''), coalesce(cast(tc.ExpiredCard as string),''),
# MAGIC             coalesce(cast(tc.FeeVoucherTicketCard as string),''),
# MAGIC             coalesce(cast(tc.RebookCustomerCard2OnlineBalanceContainer as string),''),
# MAGIC             coalesce(cast(tc.RebookOnlineBalanceContainer2CustomerCard as string),''),
# MAGIC             coalesce(cast(tc.BalanceTerminal2CustomerCard as string),''), coalesce(cast(tc.Redemption as string),''),
# MAGIC             coalesce(cast(tc.Cash2BalanceCard as string),''), coalesce(cast(tc.CashDeposits as string),''),
# MAGIC             coalesce(cast(tc.CashInCustomerCard as string),''), coalesce(cast(tc.CashCharge as string),''),
# MAGIC             coalesce(cast(tc.CashOutCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.CustomerCardBalance2Voucher as string),''), coalesce(cast(tc.Voucher2CustomerCardBalance as string),''),
# MAGIC             coalesce(cast(tc.JackPots as string),''), coalesce(cast(tc.GeneralExpense as string),''),
# MAGIC             coalesce(cast(tc.Balance2ThirdPartyClearingCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.ThirdPartyClearing2BalanceCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.CustomerCardBalance2OnlineBalanceContainer as string),''),
# MAGIC             coalesce(cast(tc.OnlineBalanceContainer2CustomerCardBalance as string),''),
# MAGIC             coalesce(cast(tc.OktopayPayment2Balance as string),''), coalesce(cast(tc.Balance2OktopayPayment as string),''),
# MAGIC             coalesce(cast(tc.TaxDeposit as string),''), coalesce(cast(tc.TaxWithdraw as string),'')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(v.siebel_id,''), coalesce(cast(v.contact_bgt_nodes_id as string),''), coalesce(cast(v.contact_src_system_id as string),''),
# MAGIC             coalesce(v.cdrid,''), coalesce(v.draw_deposit,''), coalesce(v.taxes_withdraw,''), coalesce(v.tax_deposit_id,''),
# MAGIC             coalesce(cast(v.bgt_ref_tax_id as string),''), coalesce(cast(v.bgt_ref_nodes_id as string),''),
# MAGIC             coalesce(cast(v.bgt_ref_node_types_cd as string),''), coalesce(v.bgt_ref_nodes_type,''),
# MAGIC             coalesce(cast(cast(coalesce(v.cash_in_sst, 0) as decimal(24,1)) as string),'0'), coalesce(cast(cast(coalesce(v.cash_out_sst, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(v.cash_payout_value_ticket_card as string),''), coalesce(cast(v.cash_payout_customer_card as string),''),
# MAGIC             coalesce(cast(v.io_vouchers as string),''), coalesce(cast(v.top_up_customer_cards_terminal as string),''),
# MAGIC             coalesce(cast(v.top_up_customer_cards_terminal_till as string),''), coalesce(cast(v.payout_value_and_cash_ticket as string),''),
# MAGIC             coalesce(cast(v.issue_voucher as string),''), coalesce(cast(cast(coalesce(v.discharge_cash, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(cast(coalesce(v.load_cash, 0) as decimal(24,1)) as string),'0'), coalesce(cast(v.terminal_2_shop_safe as string),''),
# MAGIC             coalesce(cast(v.shop_safe_2_terminal as string),''), coalesce(cast(v.terminal_2_shop_safe_for_terminal as string),''),
# MAGIC             coalesce(cast(v.shop_safe_2_terminal_for_terminal as string),''), coalesce(cast(v.cash_payout_vouchers as string),''),
# MAGIC             coalesce(cast(v.expired_value_tickets_source as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash as string),''), coalesce(cast(v.cash_2_balance as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash_online as string),''), coalesce(cast(v.cash_2_balance_online as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash_card as string),''), coalesce(cast(v.expired_card as string),''),
# MAGIC             coalesce(cast(v.fee_voucher_ticket_card as string),''),
# MAGIC             coalesce(cast(v.rebook_customer_card_2_online_balance_container as string),''),
# MAGIC             coalesce(cast(v.rebook_online_balance_container_2_customer_card as string),''),
# MAGIC             coalesce(cast(v.balance_terminal_2_customer_card as string),''), coalesce(cast(v.redemption as string),''),
# MAGIC             coalesce(cast(v.cash_2_balance_card as string),''), coalesce(cast(v.cash_deposits as string),''),
# MAGIC             coalesce(cast(v.cash_in_customer_card as string),''), coalesce(cast(v.cash_charge as string),''),
# MAGIC             coalesce(cast(v.cash_out_customer_card as string),''),
# MAGIC             coalesce(cast(v.customer_card_balance_2_voucher as string),''), coalesce(cast(v.voucher_2_customer_card_balance as string),''),
# MAGIC             coalesce(cast(v.jackpots as string),''), coalesce(cast(v.general_expense as string),''),
# MAGIC             coalesce(cast(v.balance_2_third_party_clearing_customer_card as string),''),
# MAGIC             coalesce(cast(v.third_party_clearing_2_balance_customer_card as string),''),
# MAGIC             coalesce(cast(v.customer_card_balance_2_online_balance_container as string),''),
# MAGIC             coalesce(cast(v.online_balance_container_2_customer_card_balance as string),''),
# MAGIC             coalesce(cast(v.oktopay_payment_2_balance as string),''), coalesce(cast(v.balance_2_oktopay_payment as string),''),
# MAGIC             coalesce(cast(v.tax_deposit as string),''), coalesce(cast(v.tax_withdraw as string),'')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC         ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC     WHERE tc.Sistema=2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC       AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC )
# MAGIC SELECT 'Victoria' AS licencia, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen=hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen!=hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Valencia
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC           SELECT 1
# MAGIC           FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC           WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC             AND tc2.Sistema = 1
# MAGIC             AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(tc.SiebelId,''), coalesce(cast(tc.ContactoNodoId as string),''), coalesce(cast(tc.ContactoNodoSistemaId as string),''),
# MAGIC             coalesce(tc.CDRID,''), coalesce(tc.DrawDeposit,''), coalesce(tc.TaxesWithdraw,''), coalesce(tc.TaxDepositId,''),
# MAGIC             coalesce(cast(tc.BgtRefTaxId as string),''), coalesce(cast(tc.BgtRefNodesNr as string),''),
# MAGIC             coalesce(cast(tc.BgtRefCodTipoNodoNr as string),''), coalesce(tc.BgtRefNodoTipo,''),
# MAGIC             coalesce(cast(cast(coalesce(tc.CashInSST, 0) as decimal(24,1)) as string),'0'), coalesce(cast(cast(coalesce(tc.CashOutSST, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(tc.CashPayoutValueTicketCard as string),''), coalesce(cast(tc.CashPayoutCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.IOvouchers as string),''), coalesce(cast(tc.TopUpCustomerCardsTerminal as string),''),
# MAGIC             coalesce(cast(tc.TopUpCustomerCardsTerminalTill as string),''), coalesce(cast(tc.PayoutValueAndCashTicket as string),''),
# MAGIC             coalesce(cast(tc.IssueVoucher as string),''), coalesce(cast(cast(coalesce(tc.DischargeCash, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(cast(coalesce(tc.LoadCash, 0) as decimal(24,1)) as string),'0'), coalesce(cast(tc.Terminal2ShopSafe as string),''),
# MAGIC             coalesce(cast(tc.ShopSafe2Terminal as string),''), coalesce(cast(tc.Terminal2ShopSafeForTerminal as string),''),
# MAGIC             coalesce(cast(tc.ShopSafe2TerminalForTerminal as string),''), coalesce(cast(tc.CashPayoutVouchers as string),''),
# MAGIC             coalesce(cast(tc.ExpiredValueTicketsSource as string),''),
# MAGIC             coalesce(cast(tc.Balance2Cash as string),''), coalesce(cast(tc.Cash2Balance as string),''),
# MAGIC             coalesce(cast(tc.Balance2CashOnline as string),''), coalesce(cast(tc.Cash2BalanceOnline as string),''),
# MAGIC             coalesce(cast(tc.Balance2CashCard as string),''), coalesce(cast(tc.ExpiredCard as string),''),
# MAGIC             coalesce(cast(tc.FeeVoucherTicketCard as string),''),
# MAGIC             coalesce(cast(tc.RebookCustomerCard2OnlineBalanceContainer as string),''),
# MAGIC             coalesce(cast(tc.RebookOnlineBalanceContainer2CustomerCard as string),''),
# MAGIC             coalesce(cast(tc.BalanceTerminal2CustomerCard as string),''), coalesce(cast(tc.Redemption as string),''),
# MAGIC             coalesce(cast(tc.Cash2BalanceCard as string),''), coalesce(cast(tc.CashDeposits as string),''),
# MAGIC             coalesce(cast(tc.CashInCustomerCard as string),''), coalesce(cast(tc.CashCharge as string),''),
# MAGIC             coalesce(cast(tc.CashOutCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.CustomerCardBalance2Voucher as string),''), coalesce(cast(tc.Voucher2CustomerCardBalance as string),''),
# MAGIC             coalesce(cast(tc.JackPots as string),''), coalesce(cast(tc.GeneralExpense as string),''),
# MAGIC             coalesce(cast(tc.Balance2ThirdPartyClearingCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.ThirdPartyClearing2BalanceCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.CustomerCardBalance2OnlineBalanceContainer as string),''),
# MAGIC             coalesce(cast(tc.OnlineBalanceContainer2CustomerCardBalance as string),''),
# MAGIC             coalesce(cast(tc.OktopayPayment2Balance as string),''), coalesce(cast(tc.Balance2OktopayPayment as string),''),
# MAGIC             coalesce(cast(tc.TaxDeposit as string),''), coalesce(cast(tc.TaxWithdraw as string),'')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(v.siebel_id,''), coalesce(cast(v.contact_bgt_nodes_id as string),''), coalesce(cast(v.contact_src_system_id as string),''),
# MAGIC             coalesce(v.cdrid,''), coalesce(v.draw_deposit,''), coalesce(v.taxes_withdraw,''), coalesce(v.tax_deposit_id,''),
# MAGIC             coalesce(cast(v.bgt_ref_tax_id as string),''), coalesce(cast(v.bgt_ref_nodes_id as string),''),
# MAGIC             coalesce(cast(v.bgt_ref_node_types_cd as string),''), coalesce(v.bgt_ref_nodes_type,''),
# MAGIC             coalesce(cast(cast(coalesce(v.cash_in_sst, 0) as decimal(24,1)) as string),'0'), coalesce(cast(cast(coalesce(v.cash_out_sst, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(v.cash_payout_value_ticket_card as string),''), coalesce(cast(v.cash_payout_customer_card as string),''),
# MAGIC             coalesce(cast(v.io_vouchers as string),''), coalesce(cast(v.top_up_customer_cards_terminal as string),''),
# MAGIC             coalesce(cast(v.top_up_customer_cards_terminal_till as string),''), coalesce(cast(v.payout_value_and_cash_ticket as string),''),
# MAGIC             coalesce(cast(v.issue_voucher as string),''), coalesce(cast(cast(coalesce(v.discharge_cash, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(cast(coalesce(v.load_cash, 0) as decimal(24,1)) as string),'0'), coalesce(cast(v.terminal_2_shop_safe as string),''),
# MAGIC             coalesce(cast(v.shop_safe_2_terminal as string),''), coalesce(cast(v.terminal_2_shop_safe_for_terminal as string),''),
# MAGIC             coalesce(cast(v.shop_safe_2_terminal_for_terminal as string),''), coalesce(cast(v.cash_payout_vouchers as string),''),
# MAGIC             coalesce(cast(v.expired_value_tickets_source as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash as string),''), coalesce(cast(v.cash_2_balance as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash_online as string),''), coalesce(cast(v.cash_2_balance_online as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash_card as string),''), coalesce(cast(v.expired_card as string),''),
# MAGIC             coalesce(cast(v.fee_voucher_ticket_card as string),''),
# MAGIC             coalesce(cast(v.rebook_customer_card_2_online_balance_container as string),''),
# MAGIC             coalesce(cast(v.rebook_online_balance_container_2_customer_card as string),''),
# MAGIC             coalesce(cast(v.balance_terminal_2_customer_card as string),''), coalesce(cast(v.redemption as string),''),
# MAGIC             coalesce(cast(v.cash_2_balance_card as string),''), coalesce(cast(v.cash_deposits as string),''),
# MAGIC             coalesce(cast(v.cash_in_customer_card as string),''), coalesce(cast(v.cash_charge as string),''),
# MAGIC             coalesce(cast(v.cash_out_customer_card as string),''),
# MAGIC             coalesce(cast(v.customer_card_balance_2_voucher as string),''), coalesce(cast(v.voucher_2_customer_card_balance as string),''),
# MAGIC             coalesce(cast(v.jackpots as string),''), coalesce(cast(v.general_expense as string),''),
# MAGIC             coalesce(cast(v.balance_2_third_party_clearing_customer_card as string),''),
# MAGIC             coalesce(cast(v.third_party_clearing_2_balance_customer_card as string),''),
# MAGIC             coalesce(cast(v.customer_card_balance_2_online_balance_container as string),''),
# MAGIC             coalesce(cast(v.online_balance_container_2_customer_card_balance as string),''),
# MAGIC             coalesce(cast(v.oktopay_payment_2_balance as string),''), coalesce(cast(v.balance_2_oktopay_payment as string),''),
# MAGIC             coalesce(cast(v.tax_deposit as string),''), coalesce(cast(v.tax_withdraw as string),'')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_valencia v
# MAGIC         ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC     WHERE tc.Sistema=1
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC       AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC )
# MAGIC SELECT 'Valencia' AS licencia, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen=hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen!=hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Madrid
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3
# MAGIC       AND an.is_test = false
# MAGIC ),
# MAGIC matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(tc.SiebelId,''), coalesce(cast(tc.ContactoNodoId as string),''), coalesce(cast(tc.ContactoNodoSistemaId as string),''),
# MAGIC             coalesce(tc.CDRID,''), coalesce(tc.DrawDeposit,''), coalesce(tc.TaxesWithdraw,''), coalesce(tc.TaxDepositId,''),
# MAGIC             coalesce(cast(tc.BgtRefTaxId as string),''), coalesce(cast(tc.BgtRefNodesNr as string),''),
# MAGIC             coalesce(cast(tc.BgtRefCodTipoNodoNr as string),''), coalesce(tc.BgtRefNodoTipo,''),
# MAGIC             coalesce(cast(cast(coalesce(tc.CashInSST, 0) as decimal(24,1)) as string),'0'), coalesce(cast(cast(coalesce(tc.CashOutSST, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(tc.CashPayoutValueTicketCard as string),''), coalesce(cast(tc.CashPayoutCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.IOvouchers as string),''), coalesce(cast(tc.TopUpCustomerCardsTerminal as string),''),
# MAGIC             coalesce(cast(tc.TopUpCustomerCardsTerminalTill as string),''), coalesce(cast(tc.PayoutValueAndCashTicket as string),''),
# MAGIC             coalesce(cast(tc.IssueVoucher as string),''), coalesce(cast(cast(coalesce(tc.DischargeCash, 0) as decimal(24,1)) as string),'0'),
# MAGIC             coalesce(cast(cast(coalesce(tc.LoadCash, 0) as decimal(24,1)) as string),'0'), coalesce(cast(tc.Terminal2ShopSafe as string),''),
# MAGIC             coalesce(cast(tc.ShopSafe2Terminal as string),''), coalesce(cast(tc.Terminal2ShopSafeForTerminal as string),''),
# MAGIC             coalesce(cast(tc.ShopSafe2TerminalForTerminal as string),''), coalesce(cast(tc.CashPayoutVouchers as string),''),
# MAGIC             coalesce(cast(tc.ExpiredValueTicketsSource as string),''),
# MAGIC             coalesce(cast(tc.Balance2Cash as string),''), coalesce(cast(tc.Cash2Balance as string),''),
# MAGIC             coalesce(cast(tc.Balance2CashOnline as string),''), coalesce(cast(tc.Cash2BalanceOnline as string),''),
# MAGIC             coalesce(cast(tc.Balance2CashCard as string),''), coalesce(cast(tc.ExpiredCard as string),''),
# MAGIC             coalesce(cast(tc.FeeVoucherTicketCard as string),''),
# MAGIC             coalesce(cast(tc.RebookCustomerCard2OnlineBalanceContainer as string),''),
# MAGIC             coalesce(cast(tc.RebookOnlineBalanceContainer2CustomerCard as string),''),
# MAGIC             coalesce(cast(tc.BalanceTerminal2CustomerCard as string),''), coalesce(cast(tc.Redemption as string),''),
# MAGIC             coalesce(cast(tc.Cash2BalanceCard as string),''), coalesce(cast(tc.CashDeposits as string),''),
# MAGIC             coalesce(cast(tc.CashInCustomerCard as string),''), coalesce(cast(tc.CashCharge as string),''),
# MAGIC             coalesce(cast(tc.CashOutCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.CustomerCardBalance2Voucher as string),''), coalesce(cast(tc.Voucher2CustomerCardBalance as string),''),
# MAGIC             coalesce(cast(tc.JackPots as string),''), coalesce(cast(tc.GeneralExpense as string),''),
# MAGIC             coalesce(cast(tc.Balance2ThirdPartyClearingCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.ThirdPartyClearing2BalanceCustomerCard as string),''),
# MAGIC             coalesce(cast(tc.CustomerCardBalance2OnlineBalanceContainer as string),''),
# MAGIC             coalesce(cast(tc.OnlineBalanceContainer2CustomerCardBalance as string),''),
# MAGIC             coalesce(cast(tc.OktopayPayment2Balance as string),''), coalesce(cast(tc.Balance2OktopayPayment as string),''),
# MAGIC             coalesce(cast(tc.TaxDeposit as string),''), coalesce(cast(tc.TaxWithdraw as string),'')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(v.siebel_id,''), coalesce(cast(v.contact_bgt_nodes_id as string),''), coalesce(cast(v.contact_src_system_id as string),''),
# MAGIC             coalesce(v.cdrid,''), coalesce(v.draw_deposit,''), coalesce(v.taxes_withdraw,''), coalesce(v.tax_deposit_id,''),
# MAGIC             coalesce(cast(v.bgt_ref_tax_id as string),''), coalesce(cast(v.bgt_ref_nodes_id as string),''),
# MAGIC             coalesce(cast(v.bgt_ref_node_types_cd as string),''), coalesce(v.bgt_ref_nodes_type,''),
# MAGIC             coalesce(cast(v.cash_in_sst as string),''), coalesce(cast(v.cash_out_sst as string),''),
# MAGIC             coalesce(cast(v.cash_payout_value_ticket_card as string),''), coalesce(cast(v.cash_payout_customer_card as string),''),
# MAGIC             coalesce(cast(v.io_vouchers as string),''), coalesce(cast(v.top_up_customer_cards_terminal as string),''),
# MAGIC             coalesce(cast(v.top_up_customer_cards_terminal_till as string),''), coalesce(cast(v.payout_value_and_cash_ticket as string),''),
# MAGIC             coalesce(cast(v.issue_voucher as string),''), coalesce(cast(v.discharge_cash as string),''),
# MAGIC             coalesce(cast(v.load_cash as string),''), coalesce(cast(v.terminal_2_shop_safe as string),''),
# MAGIC             coalesce(cast(v.shop_safe_2_terminal as string),''), coalesce(cast(v.terminal_2_shop_safe_for_terminal as string),''),
# MAGIC             coalesce(cast(v.shop_safe_2_terminal_for_terminal as string),''), coalesce(cast(v.cash_payout_vouchers as string),''),
# MAGIC             coalesce(cast(v.expired_value_tickets_source as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash as string),''), coalesce(cast(v.cash_2_balance as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash_online as string),''), coalesce(cast(v.cash_2_balance_online as string),''),
# MAGIC             coalesce(cast(v.balance_2_cash_card as string),''), coalesce(cast(v.expired_card as string),''),
# MAGIC             coalesce(cast(v.fee_voucher_ticket_card as string),''),
# MAGIC             coalesce(cast(v.rebook_customer_card_2_online_balance_container as string),''),
# MAGIC             coalesce(cast(v.rebook_online_balance_container_2_customer_card as string),''),
# MAGIC             coalesce(cast(v.balance_terminal_2_customer_card as string),''), coalesce(cast(v.redemption as string),''),
# MAGIC             coalesce(cast(v.cash_2_balance_card as string),''), coalesce(cast(v.cash_deposits as string),''),
# MAGIC             coalesce(cast(v.cash_in_customer_card as string),''), coalesce(cast(v.cash_charge as string),''),
# MAGIC             coalesce(cast(v.cash_out_customer_card as string),''),
# MAGIC             coalesce(cast(v.customer_card_balance_2_voucher as string),''), coalesce(cast(v.voucher_2_customer_card_balance as string),''),
# MAGIC             coalesce(cast(v.jackpots as string),''), coalesce(cast(v.general_expense as string),''),
# MAGIC             coalesce(cast(v.balance_2_third_party_clearing_customer_card as string),''),
# MAGIC             coalesce(cast(v.third_party_clearing_2_balance_customer_card as string),''),
# MAGIC             coalesce(cast(v.customer_card_balance_2_online_balance_container as string),''),
# MAGIC             coalesce(cast(v.online_balance_container_2_customer_card_balance as string),''),
# MAGIC             coalesce(cast(v.oktopay_payment_2_balance as string),''), coalesce(cast(v.balance_2_oktopay_payment as string),''),
# MAGIC             coalesce(cast(v.tax_deposit as string),''), coalesce(cast(v.tax_withdraw as string),'')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_madrid v
# MAGIC         ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC     WHERE tc.Sistema=3
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC       AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC )
# MAGIC SELECT 'Madrid' AS licencia, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen=hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen!=hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 — Drill-down de diferencias (top métricas + detalle)

# COMMAND ----------

# DBTITLE 1,Victoria — Top métricas con diferencias
# MAGIC %sql
# MAGIC SELECT 'io_vouchers' AS metrica, SUM(CASE WHEN coalesce(cast(tc.IOvouchers as bigint),0)!=coalesce(v.io_vouchers,0) THEN 1 ELSE 0 END) AS filas_diff
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'redemption', SUM(CASE WHEN coalesce(cast(tc.Redemption as bigint),0)!=coalesce(v.redemption,0) THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'balance_terminal_2_customer_card', SUM(CASE WHEN coalesce(cast(tc.BalanceTerminal2CustomerCard as bigint),0)!=coalesce(v.balance_terminal_2_customer_card,0) THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'jackpots', SUM(CASE WHEN coalesce(cast(tc.JackPots as bigint),0)!=coalesce(v.jackpots,0) THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'general_expense', SUM(CASE WHEN coalesce(cast(tc.GeneralExpense as bigint),0)!=coalesce(v.general_expense,0) THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'customer_card_balance_2_online_balance_container', SUM(CASE WHEN coalesce(cast(tc.CustomerCardBalance2OnlineBalanceContainer as bigint),0)!=coalesce(v.customer_card_balance_2_online_balance_container,0) THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'online_balance_container_2_customer_card_balance', SUM(CASE WHEN coalesce(cast(tc.OnlineBalanceContainer2CustomerCardBalance as bigint),0)!=coalesce(v.online_balance_container_2_customer_card_balance,0) THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2 AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC ORDER BY filas_diff DESC

# COMMAND ----------

# DBTITLE 1,Victoria — Detalle filas con diferencias (muestra)
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.t_TransactionsId AS orig_Id, v.transactions_id AS dest_Id,
# MAGIC     tc.IOvouchers AS orig_IOvouchers, v.io_vouchers AS dest_io_vouchers,
# MAGIC     CASE WHEN coalesce(cast(tc.IOvouchers as bigint),0)=coalesce(v.io_vouchers,0) THEN 'OK' ELSE 'DIFF' END AS diff_io_vouchers,
# MAGIC     tc.Redemption AS orig_Redemption, v.redemption AS dest_redemption,
# MAGIC     CASE WHEN coalesce(cast(tc.Redemption as bigint),0)=coalesce(v.redemption,0) THEN 'OK' ELSE 'DIFF' END AS diff_redemption,
# MAGIC     tc.JackPots AS orig_JackPots, v.jackpots AS dest_jackpots,
# MAGIC     CASE WHEN coalesce(cast(tc.JackPots as bigint),0)=coalesce(v.jackpots,0) THEN 'OK' ELSE 'DIFF' END AS diff_jackpots,
# MAGIC     tc.GeneralExpense AS orig_GeneralExpense, v.general_expense AS dest_general_expense,
# MAGIC     CASE WHEN coalesce(cast(tc.GeneralExpense as bigint),0)=coalesce(v.general_expense,0) THEN 'OK' ELSE 'DIFF' END AS diff_general_expense,
# MAGIC     tc.CustomerCardBalance2OnlineBalanceContainer AS orig_CCBalance2Online, v.customer_card_balance_2_online_balance_container AS dest_cc_balance_2_online,
# MAGIC     CASE WHEN coalesce(cast(tc.CustomerCardBalance2OnlineBalanceContainer as bigint),0)=coalesce(v.customer_card_balance_2_online_balance_container,0) THEN 'OK' ELSE 'DIFF' END AS diff_cc_balance_2_online,
# MAGIC     tc.OnlineBalanceContainer2CustomerCardBalance AS orig_Online2CCBalance, v.online_balance_container_2_customer_card_balance AS dest_online_2_cc_balance,
# MAGIC     CASE WHEN coalesce(cast(tc.OnlineBalanceContainer2CustomerCardBalance as bigint),0)=coalesce(v.online_balance_container_2_customer_card_balance,0) THEN 'OK' ELSE 'DIFF' END AS diff_online_2_cc_balance
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC   AND (coalesce(cast(tc.IOvouchers as bigint),0)!=coalesce(v.io_vouchers,0)
# MAGIC     OR coalesce(cast(tc.Redemption as bigint),0)!=coalesce(v.redemption,0)
# MAGIC     OR coalesce(cast(tc.JackPots as bigint),0)!=coalesce(v.jackpots,0)
# MAGIC     OR coalesce(cast(tc.GeneralExpense as bigint),0)!=coalesce(v.general_expense,0)
# MAGIC     OR coalesce(cast(tc.CustomerCardBalance2OnlineBalanceContainer as bigint),0)!=coalesce(v.customer_card_balance_2_online_balance_container,0)
# MAGIC     OR coalesce(cast(tc.OnlineBalanceContainer2CustomerCardBalance as bigint),0)!=coalesce(v.online_balance_container_2_customer_card_balance,0))
# MAGIC ORDER BY tc.t_TransactionsId DESC
# MAGIC LIMIT 50

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5b — Diagnóstico de columnas NO cubiertas por el drilldown
# MAGIC
# MAGIC Columnas candidatas a causar el 35.2% de diferencias de hash restantes.

# COMMAND ----------

# DBTITLE 1,Victoria — Diagnóstico de columnas sospechosas
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC       AND EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id AND tc2.Sistema = 2 AND tc2.FechaPagoTicket < '2017-01-01')
# MAGIC )
# MAGIC SELECT 'contact_src_system_id' AS columna,
# MAGIC     SUM(CASE WHEN coalesce(cast(tc.ContactoNodoSistemaId as string),'') != coalesce(cast(v.contact_src_system_id as string),'') THEN 1 ELSE 0 END) AS filas_diff,
# MAGIC     SUM(CASE WHEN v.contact_src_system_id IS NULL THEN 1 ELSE 0 END) AS null_en_destino
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'discharge_cash',
# MAGIC     SUM(CASE WHEN coalesce(cast(cast(coalesce(tc.DischargeCash, 0) as decimal(24,1)) as string),'0') != coalesce(cast(v.discharge_cash as string),'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.discharge_cash IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'load_cash',
# MAGIC     SUM(CASE WHEN coalesce(cast(cast(coalesce(tc.LoadCash, 0) as decimal(24,1)) as string),'0') != coalesce(cast(v.load_cash as string),'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.load_cash IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'cash_in_sst',
# MAGIC     SUM(CASE WHEN coalesce(cast(cast(coalesce(tc.CashInSST, 0) as decimal(24,1)) as string),'0') != coalesce(cast(v.cash_in_sst as string),'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.cash_in_sst IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'cash_out_sst',
# MAGIC     SUM(CASE WHEN coalesce(cast(cast(coalesce(tc.CashOutSST, 0) as decimal(24,1)) as string),'0') != coalesce(cast(v.cash_out_sst as string),'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.cash_out_sst IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'siebel_id',
# MAGIC     SUM(CASE WHEN coalesce(tc.SiebelId,'') != coalesce(v.siebel_id,'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.siebel_id IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'cdrid',
# MAGIC     SUM(CASE WHEN coalesce(tc.CDRID,'') != coalesce(v.cdrid,'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.cdrid IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC UNION ALL
# MAGIC SELECT 'draw_deposit',
# MAGIC     SUM(CASE WHEN coalesce(tc.DrawDeposit,'') != coalesce(v.draw_deposit,'') THEN 1 ELSE 0 END),
# MAGIC     SUM(CASE WHEN v.draw_deposit IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     ON tc.t_TransactionsId=v.transactions_id AND tc.Sistema=v.src_system_id AND tc.a_NodesNr=v.bgt_nodes_id
# MAGIC WHERE tc.Sistema=2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')>=:FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8),'yyyyMMdd')<:FECHA_FIN
# MAGIC   AND to_date(v.transactions_creation_date)>=:FECHA_INICIO AND to_date(v.transactions_creation_date)<:FECHA_FIN
# MAGIC ORDER BY filas_diff DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 — Análisis de filas solo en destino (2.1M)
# MAGIC
# MAGIC Caracterización de las filas que existen en destino pero no en `stg.TransaccionesShop`.

# COMMAND ----------

# DBTITLE 1,Victoria — Distribución por año-mes de solo_en_destino
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC       AND EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id AND tc2.Sistema = 2 AND tc2.FechaPagoTicket < '2017-01-01')
# MAGIC )
# MAGIC SELECT
# MAGIC     date_format(v.transactions_creation_date, 'yyyy-MM') AS year_month,
# MAGIC     COUNT(1) AS cnt
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC WHERE to_date(v.transactions_creation_date) >= :FECHA_INICIO
# MAGIC   AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.a_NodesNr = vn2.bgt_nodes_id
# MAGIC     WHERE tc.t_TransactionsId = v.transactions_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.a_NodesNr = v.bgt_nodes_id
# MAGIC       AND tc.Sistema = 2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC   )
# MAGIC GROUP BY date_format(v.transactions_creation_date, 'yyyy-MM')
# MAGIC ORDER BY year_month

# COMMAND ----------

# DBTITLE 1,Victoria — Muestra de solo_en_destino (100 filas) con detalle de métricas
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC       AND EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id AND tc2.Sistema = 2 AND tc2.FechaPagoTicket < '2017-01-01')
# MAGIC )
# MAGIC SELECT
# MAGIC     v.transactions_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bgt_nodes_id,
# MAGIC     to_date(v.transactions_creation_date) AS fecha,
# MAGIC     v.bgt_node_type_name,
# MAGIC     v.product_cd,
# MAGIC     v.subproduct_cd,
# MAGIC     v.io_vouchers, v.balance_terminal_2_customer_card, v.redemption,
# MAGIC     v.general_expense, v.jackpots,
# MAGIC     v.cash_in_sst, v.cash_out_sst, v.discharge_cash, v.load_cash
# MAGIC FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC WHERE to_date(v.transactions_creation_date) >= :FECHA_INICIO
# MAGIC   AND to_date(v.transactions_creation_date) < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.a_NodesNr = vn2.bgt_nodes_id
# MAGIC     WHERE tc.t_TransactionsId = v.transactions_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.a_NodesNr = v.bgt_nodes_id
# MAGIC       AND tc.Sistema = 2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC   )
# MAGIC LIMIT 100

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 — Diagnóstico de solo_en_origen (2.35M)
# MAGIC
# MAGIC ¿Están estos PKs en el source `silver_bgt` o los filtra el `!= 0`?

# COMMAND ----------

# DBTITLE 1,Victoria — ¿PKs perdidos existen en silver_bgt?
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC       AND EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id AND tc2.Sistema = 2 AND tc2.FechaPagoTicket < '2017-01-01')
# MAGIC ),
# MAGIC missing AS (
# MAGIC     SELECT tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC       AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC       AND NOT EXISTS (
# MAGIC         SELECT 1 FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC         WHERE v.transactions_id = tc.t_TransactionsId AND v.src_system_id = tc.Sistema AND v.bgt_nodes_id = tc.a_NodesNr
# MAGIC       )
# MAGIC     LIMIT 100
# MAGIC )
# MAGIC SELECT
# MAGIC     m.t_TransactionsId, m.Sistema, m.a_NodesNr,
# MAGIC     CASE WHEN t.t_TransactionsId IS NOT NULL THEN 'SI' ELSE 'NO' END AS existe_en_silver_bgt
# MAGIC FROM missing m
# MAGIC LEFT JOIN qa_silver_bgt_victoria.victoria_paymentservice.transactions t
# MAGIC     ON m.t_TransactionsId = t.t_TransactionsId

# COMMAND ----------

# DBTITLE 1,Victoria — Métricas de los solo_en_origen en stg (muestra 10)
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC       AND EXISTS (SELECT 1 FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id AND tc2.Sistema = 2 AND tc2.FechaPagoTicket < '2017-01-01')
# MAGIC )
# MAGIC SELECT
# MAGIC     tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr,
# MAGIC     to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') AS fecha,
# MAGIC     tc.DischargeCash, tc.LoadCash, tc.CashInSST, tc.CashOutSST,
# MAGIC     tc.IOvouchers, tc.GeneralExpense, tc.JackPots,
# MAGIC     tc.Terminal2ShopSafe, tc.PayoutValueAndCashTicket
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop tc
# MAGIC INNER JOIN valid_nodes vn ON tc.a_NodesNr = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 2
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') >= :FECHA_INICIO
# MAGIC   AND to_date(substring(cast(tc.DiaHoraCreacionTransaccion as string), 1, 8), 'yyyyMMdd') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1 FROM qa_silver_staging.bgt.bgt_sports_shop_transactions_victoria v
# MAGIC     WHERE v.transactions_id = tc.t_TransactionsId AND v.src_system_id = tc.Sistema AND v.bgt_nodes_id = tc.a_NodesNr
# MAGIC   )
# MAGIC LIMIT 10
