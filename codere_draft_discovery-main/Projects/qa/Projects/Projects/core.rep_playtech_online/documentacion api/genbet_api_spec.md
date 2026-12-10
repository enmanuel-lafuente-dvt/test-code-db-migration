# Referencia de Endpoints API Genbet — Usados en Playtech Online

**Última actualización:** 2026-05-14  
**Origen:** GenBet External Reporting Interface v1.1.0 (Playtech).  
**Scope:** Solo los endpoints y parámetros que actualmente consumimos en `core.rep_playtech_online`. Para la especificación completa y legada del proveedor, consultar el archivo `genbet_api_spec.txt.deprecated`.

---

## Convenciones

- **Bronze**: `bronze_playtech.genbet_api.<tabla>`
- **Silver**: `silver_playtech.genbet.<tabla>`
- **Period type**: `daily` (día completo) o `hourly` (hora a hora).
- **Filtro fecha**: indica el parámetro de fecha que el wrapper envía a la API. Todos usan `date_op` (o su variante) = `between`, salvo `ResettledBets` que usa `eq`.

---

## 1. BetPlacedSummaryRpt

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `placed_bets` |
| **Tabla Silver** | `placed_bets` |
| **Period type** | `hourly` |
| **LST_KEY** | `betslip_id, bet_id, leg_no, part_no` |
| **Incremental field** | `placed_at` |
| **Parámetros fijos** | `casino_identifier=""`, `is_test_cust=""`, `format=csv`, `show_date_sec=Y`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2`, `date_t1`, `date_t2` |

**Notas:**
- Cada fila del CSV es una **selección** (hijo de una apuesta padre). Una treble genera 3 filas con el mismo `bet_id`.
- El motor envía el rango horario cerrado `[HH:00, HH:59:59]`.

---

## 2. BetSettledSummaryRpt

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `settled_bets` |
| **Tabla Silver** | `settled_bets` |
| **Period type** | `hourly` |
| **LST_KEY** | `bet_id, leg_no, part_no` |
| **Incremental field** | `date` |
| **Parámetros fijos** | `casino_identifier=""`, `is_test_cust=""`, `format=csv`, `show_date_sec=Y`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2`, `date_t1`, `date_t2` |

**Notas:**
- El campo incremental en bronze se llama `date` (fecha de asentamiento), pero en silver se renombra a `settled_at`.
- Incluye campos de *cash out* (`cash_out_stk`, `cash_out_ret`) y devoluciones por tipo (`cash_rfd`, `bonus_bal_rfd`, `token_rfd`).

---

## 3. BetPlacedFeedCostRpt

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `placed_bets_feed` |
| **Tabla Silver** | `placed_bets_feed` |
| **Period type** | `hourly` |
| **LST_KEY** | `betslip_id, bet_id, leg_no, part_no` |
| **Incremental field** | `placed_at` |
| **Parámetros fijos** | `casino_identifier=""`, `is_test_cust=""`, `format=csv`, `show_date_sec=Y`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2`, `date_t1`, `date_t2` |

**Notas:**
- Similar a `BetPlacedSummaryRpt` pero con información adicional de *feeds* de coste: `managing_feed`, `price_feeds`.

---

## 4. CustomerRpt

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `customer` |
| **Tabla Silver** | `customer` |
| **Period type** | `daily` |
| **LST_KEY** | `cust_id` |
| **Incremental field** | `creation_date` |
| **Parámetros fijos** | `casino_name=""`, `cust_id=""`, `cust_name=""`, `is_test_cust=""`, `format=csv`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2` |

**Notas:**
- Devuelve el listado completo de clientes con sus límites y segmentos. A diferencia de `CustRateChange`, no tiene histórico de cambios.

---

## 5. CampaignsRpt

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `campaigns` |
| **Tabla Silver** | `campaigns` |
| **Period type** | `daily` |
| **LST_KEY** | `camp_id` |
| **Incremental field** | `camp_start` |
| **Parámetros fijos** | `is_inplay=""`, `format=csv`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2` |

---

## 6. CustRateChange

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `custratechange` |
| **Tabla Silver** | `custratechange` |
| **Period type** | `daily` |
| **LST_KEY** | `username, rating_type, cust_segment_name` |
| **Incremental field** | `last_updated` |
| **Parámetros fijos** | `cust_id=""`, `casino_name=""`, `cust_segment_id=""`, `cust_group_id=""`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2` |

**Notas:**
- Reporte histórico de cambios de rating/límites por cliente. La PK compuesta (`username, rating_type, cust_segment_name`) refleja que un mismo cliente puede tener múltiples registros con distintos tipos de rating.
- Existe un proceso silver adicional (`cust_rate_change_segmentos.py`) que cruza estos datos con Dynamics para generar `silver_playtech.genbet.cust_rate_change_segmentos`.

---

## 7. EvSettledSummaryRpt

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `event_settled` |
| **Tabla Silver** | `event_settled` |
| **Period type** | `daily` |
| **LST_KEY** | `ev_id, settled_at, is_inplay, start_time, end_time, sb_type_id, sb_class_id, sport_code, view_id` |
| **Incremental field** | `settled_at` |
| **Parámetros fijos** | `is_inplay=""`, `format=csv`, `date_op=between` |
| **Filtro fecha** | `date_d1`, `date_d2` |

**Notas:**
- Es el único endpoint con una PK compuesta de 9 campos. Agrupa métricas por evento asentado (stake, win, refunds, profit) en lugar de por apuesta individual.

---

## 8. ResettledBets

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `resettled_bets` |
| **Tabla Silver** | `resettled_bets` |
| **Period type** | `daily` |
| **LST_KEY** | `cust_id, bet_id` |
| **Incremental field** | `placed_at` |
| **Parámetros fijos** | `changed_result=""`, `is_inplay=""`, `limit=10000`, `resettled_unsettle_operation=""`, `settled_status=""`, `format=csv`, `date_op=eq` |
| **Filtro fecha** | `date_d1`, `date_d2` |

**Notas:**
- `date_op = eq` (igualdad exacta) en lugar de `between`. Esto implica que cada día de ejecución recupera **solo** las apuestas cuya fecha de colocación (`placed_at`) coincida exactamente con ese día.
- El parámetro `limit=10000` establece un tope de registros por petición.
- En silver (`resettled_bets.py`), después del `main_standard_process`, se lanza automáticamente el notebook `split_resettled_bets.py` para desglosar/aplanar registros complejos.

---

## 9. SearchBonuses

| Atributo | Valor |
|---|---|
| **Tabla Bronze** | `bonus` (compartida por 5 wrappers) |
| **Tabla Silver** | `bonus` |
| **Period type** | `daily` |
| **LST_KEY** | `bonus_id` |
| **Parámetros fijos** | `is_test_cust=""`, `ccy_displayed=C`, `format=csv` |

Este endpoint se consume con **5 filtros de fecha distintos**, cada uno gestionado por un wrapper independiente con su propio checkpoint:

| Wrapper | Campo incremental | Filtro `date_op_*` | Parámetros de fecha |
|---|---|---|---|
| `bonus_awarded.py` | `date_awarded` | `date_op_awarded = between` | `date_d1_awarded`, `date_d2_awarded` |
| `bonus_completed.py` | `date_completed` | `date_op_completed = between` | `date_d1_completed`, `date_d2_completed` |
| `bonus_expiry.py` | `date_expired` | `date_op_bonus_expiry = between` | `date_d1_bonus_expiry`, `date_d2_bonus_expiry` |
| `bonus_optin.py` | `date_optin` | `date_op_opt_in = between` | `date_d1_opt_in`, `date_d2_opt_in` |
| `bonus_started.py` | `date_started` | `date_op_started_triggers = between` | `date_d1_started_triggers`, `date_d2_started_triggers` |

**Notas:**
- Los 5 wrappers apuntan a la **misma tabla bronze** (`bronze_playtech.genbet_api.bonus`). Cada uno inserta con `append` y aplica su propio checkpoint.
- El campo `status` del CSV indica el estado del bono (`Active`, `Canceled`, `Expired`, `Pending`, `Redeemed`). Las variantes de fecha (`date_awarded`, `date_completed`, etc.) son simplemente distintas ventanas temporales sobre el mismo universo de bonos.
- En silver, los 6 wrappers (`bonus.py` + 5 variantes) aplican el mismo `BONUS_MAPPING` y escriben en `silver_playtech.genbet.bonus`.

---

## Resumen visual

```
BetPlacedSummaryRpt      →  bronze.genbet_api.placed_bets       →  silver.genbet.placed_bets
BetSettledSummaryRpt     →  bronze.genbet_api.settled_bets      →  silver.genbet.settled_bets
BetPlacedFeedCostRpt     →  bronze.genbet_api.placed_bets_feed  →  silver.genbet.placed_bets_feed
CustomerRpt              →  bronze.genbet_api.customer          →  silver.genbet.customer
CampaignsRpt             →  bronze.genbet_api.campaigns         →  silver.genbet.campaigns
CustRateChange           →  bronze.genbet_api.custratechange    →  silver.genbet.custratechange
EvSettledSummaryRpt      →  bronze.genbet_api.event_settled     →  silver.genbet.event_settled
ResettledBets            →  bronze.genbet_api.resettled_bets    →  silver.genbet.resettled_bets
SearchBonuses (x5)       →  bronze.genbet_api.bonus             →  silver.genbet.bonus
```
