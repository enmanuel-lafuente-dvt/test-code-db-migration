# QA BGT Sports Shop Ticket Transactions — Generación de notebook QA

> **Objetivo**: cuando una IA lea este `.md`, debe generar `qa_bgt_sports_shop_ticket_transactions.py` completo, preguntando al usuario solo lo que aquí falte.

---

## 1. Tabla destino

- `bgt_sports_shop_ticket_transactions_{LICENSE}` (Victoria = sistema 2, Valencia = 1, Madrid = 3)
- Catálogo QA esperado: `qa_silver_staging.bgt`
- **4 PKs**: `transactions_id`, `src_system_id`, `bgt_nodes_id`, `bet_ticket_id` (⚠️ esta es la única tabla de las 3 con 4 PKs)

---

## 2. Origen LHF

- **Tabla esperada**: `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop` (la misma que para las otras 2 tablas del ETL `bgt_sports_shop.py`; preguntar al usuario para confirmar)
- **Fecha**: `DiaHoraCreacionTransaccion` (INT `YYYYMMDDHH`)
- **Sistema**: `Sistema` (STRING `'1'`,`'2'`,`'3'` → requiere `CAST AS INT`)

### Destino por licencia

| Licencia | Tabla |
|---|---|
| Victoria | `qa_silver_staging.bgt.bgt_sports_shop_ticket_transactions_victoria` |
| Valencia | `qa_silver_staging.bgt.bgt_sports_shop_ticket_transactions_valencia` |
| Madrid | `qa_silver_staging.bgt.bgt_sports_shop_ticket_transactions_madrid` |

### Tablas de nodos

- Destino: `qa_silver_staging.bgt.active_nodes_bgt`
- Origen LHF: `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos`

---

## 3. Join (4 campos — incluye bet_ticket_id)

```sql
tc.t_TransactionsId = v.transactions_id
AND CAST(tc.Sistema AS INT) = v.src_system_id
AND tc.a_NodesNr = v.bgt_nodes_id
AND tc.t_BetTicketsNr = v.bet_ticket_id
```

---

## 4. Métricas (32 campos numéricos)

Estos son los nombres en **destino**. La IA debe preguntar al usuario los nombres equivalentes en LHF.

| # | Destino | Posible LHF |
|---|---|---|
| 1 | `io_bets_tickets` | `IOBetsTickets` |
| 2 | `bet_payouts` | `BetPayouts` |
| 3 | `storno_payouts` | `StornoPayouts` |
| 4 | `paid_out_tax_2` | `PaidOutTax2` |
| 5 | `paid_out_tax_1` | `PaidOutTax1` |
| 6 | `bet_ticket_2_cash` | `BetTicket2Cash` |
| 7 | `claimed_payout_destination_won_amount_for_payout` | `ClaimedPayoutDestinationWonAmountForPayout` |
| 8 | `claimed_payout_destination_storno_amount_for_payout` | `ClaimedPayoutDestinationStornoAmountForPayout` |
| 9 | `claimed_payout_destination_balance` | `ClaimedPayoutDestinationBalance` |
| 10 | `claimed_payout_destination_tac_cash_purse` | `ClaimedPayoutDestinationTacCashPurse` |
| 11 | `claimed_payout_destination_open_value_ticket` | `ClaimedPayoutDestinationOpenValueTicket` |
| 12 | `claimed_payout_destination_open_cash_tickets` | `ClaimedPayoutDestinationOpenCashTickets` |
| 13 | `claimed_payout_destination_pending_payouts_halcash` | `ClaimedPayoutDestinationPendingPayoutsHalcash` |
| 14 | `claimed_payout_destination_pending_bank_transfer` | `ClaimedPayoutDestinationPendingBankTransfer` |
| 15 | `claimed_payout_destination_customer_cards` | `ClaimedPayoutDestinationCustomerCards` |
| 16 | `expired_winnings_stornos_source` | `ExpiredWinningsStornosSource` |
| 17 | `claimed_bet_payout_customer_card_old` | `ClaimedBetPayoutCustomerCardOld` |
| 18 | `claimed_bet_payout_customer_card` | `ClaimedBetPayoutCustomerCard` |
| 19 | `place_bet_2_okto_balance` | `PlaceBet2OktoBalance` |
| 20 | `bet_ticket_2_okto_balance` | `BetTicket2OktoBalance` |
| 21 | `bets_paid_in_cash` | `BetsPaidInCash` |
| 22 | `credit_ticket_paid_in_cash` | `CreditTicketPaidInCash` |
| 23 | `cash_ticket_paid_in_cash` | `CashTicketPaidInCash` |
| 24 | `roll_back_bets_paid_in_cash` | `RollBackBetsPaidInCash` |
| 25 | `cash_payout` | `CashPayout` |
| 26 | `bets_paid_by_value_ticket_card` | `BetsPaidByValueTicketCard` |
| 27 | `bets_paid_by_customer_card` | `BetsPaidByCustomerCard` |
| 28 | `storno_payouts_on_terminal_balance` | `StornoPayoutsOnTerminalBalance` |
| 29 | `io_bet_ticket_2_cash` | `IOBetTicket2Cash` |
| 30 | `winnings_2_customers_card` | `Winnings2CustomersCard` |
| 31 | `roll_back_winnings_2_customers_card` | `RollBackWinnings2CustomersCard` |
| 32 | `winnings_2_value_ticket_card` | `Winnings2ValueTicketCard` |

---

## 5. Filtro IS NOT NULL del ETL

El ETL descarta filas con TODAS las métricas NULL. El QA debe aplicar este filtro en las queries de origen (con los nombres de LHF que confirme el usuario):

```sql
AND (
    io_bets_tickets IS NOT NULL OR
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
    bet_ticket_2_okto_balance IS NOT NULL
)
```

---

## 6. Filtro valid_nodes

- **Victoria/Valencia**: `active_nodes_bgt` con `is_test=false` + `EXISTS vticketscabecera_all_history WHERE FechaPagoTicket < '2017-01-01'`
- **Madrid**: solo `is_test=false`

---

## 7. Batching mensual obligatorio

```
Para cada mes (48 meses para 2022-2025):
  1. CREATE TABLE etl.temp_lhf_qa_sports_shop_ticket_{YYYYMM} FROM LHF (solo WHERE fecha)
  2. Para cada licencia → 6 pruebas QA:
     1. Volumetría (con pct_solo_orig, pct_solo_dest, join con 4 PKs)
     1b. Volumetría temporal
     1c. Muestras temporales
     2. Sumatorios (32 campos, con pct_diff)
     2b. Muestras descuadre
     3. PKs duplicadas (sobre las 4 PKs)
     4/4b. Solo origen por nodo + muestra
     5/5b. Solo destino por nodo + muestra
  3. reporte.cerrar_intervalo()
  4. DROP TABLE temp
  5. spark.catalog.clearCache() + time.sleep(SLEEP_SECONDS)
Nodos TEST (prueba 6): una vez por mes, las 3 licencias juntas
```

---

## 8. Parametrización

```python
PKs = ["transactions_id", "src_system_id", "bgt_nodes_id", "bet_ticket_id"]
SLEEP_SECONDS = 60
FI_GLOBAL = "2022-01-01"
FF_GLOBAL = "2025-12-31"
_BASE_PATH = "/Workspace/.../qa_migration/staging/bgt/sports_shop_ticket/"
_CKPT_PATH = f"{_BASE_PATH}/checkpoint.pkl"
```

---

## 9. Preguntas obligatorias al usuario

1. ¿La tabla origen es `TransaccionesShop`?
2. Dame el mapeo exacto de nombres de columna LHF → destino para las 32 métricas
3. ¿`qa_silver_staging` o `pr_silver_staging`?
4. ¿Rango de fechas? (por defecto 2022-2025)
5. ¿`SLEEP_SECONDS`? (por defecto 60)
6. ¿El filtro `valid_nodes` se mantiene como en `qa_bgt_sports_shop_transactions.py`?
7. ¿Confirmas que esta tabla tiene 4 PKs (incluye `bet_ticket_id`)?

---

## 10. Ficheros de referencia obligatorios

| Fichero | Para qué |
|---|---|
| `qa_migration/staging/bgt/sports_shop_transactions/qa_bgt_sports_shop_transactions.py` | **Plantilla exacta a seguir** |
| `qa_migration/qa_html_report_utils.py` | API `QaHtmlReport` |
| `src/python/silver_staging/bgt/bgt_sports_shop/bgt_sports_shop.py` | ETL líneas 1596-1797 |
| `qa_migration/generate-etl-validation.md` | Convenciones QA |