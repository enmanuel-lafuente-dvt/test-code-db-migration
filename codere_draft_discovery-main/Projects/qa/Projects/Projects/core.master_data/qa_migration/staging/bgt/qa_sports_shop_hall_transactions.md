# QA BGT Sports Shop Hall Transactions — Guía de generación para IA

> **Objetivo**: cuando una IA lea este fichero, debe ser capaz de generar el notebook `qa_bgt_sports_shop_hall_transactions.py` completo, haciendo al usuario las preguntas necesarias para rellenar los huecos que no están en este documento.

---

## 1. Contexto del ETL

El ETL `src/python/silver_staging/bgt/bgt_sports_shop/bgt_sports_shop.py` genera **3 tablas destino** a partir de un mismo pipeline base (`step_1` → `step_3_final`). Este documento cubre solo la **tabla 1**:

- **Nombre tabla destino**: `bgt_sports_shop_hall_transactions_{LICENSE}` (ej: `bgt_sports_shop_hall_transactions_victoria`)
- **Catálogo destino**: `{CATALOG_PREFIX}silver_staging` (producción) / `qa_silver_staging` (QA)
- **Esquema destino**: `bgt`
- **Keys de merge en el ETL**: `["transactions_id", "src_system_id", "bgt_nodes_id"]`
- **Qué contiene**: Traspasos de caja fuerte (safe-to-safe), transferencias bancarias, halcash, abanca, gastos generales, over/short bookings. Son ~30 métricas de tipo "hall" (sala).

---

## 2. Tablas origen y destino para el QA

### Origen (LHF)

El QA debe preguntar al usuario: **"¿Cuál es la tabla origen en LHF para `bgt_sports_shop_hall_transactions`?"**

Pista: el ETL de `bgt_sports_shop` usa `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop` como origen común para la tabla 3 (`bgt_sports_shop_transactions`). Las 3 tablas comparten `step_1` → `step_3_final`, por lo que es muy probable que el origen LHF para las 3 sea **la misma tabla** `TransaccionesShop`. La IA debe confirmarlo con el usuario.

- **Nombre esperado (a confirmar)**: `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.TransaccionesShop`
- **Formato de fecha**: `DiaHoraCreacionTransaccion` (INT, formato `YYYYMMDDHH`)
- **Campo de sistema**: `Sistema` (STRING con valores `'1'`, `'2'`, `'3'` — requiere CAST a INT para joins)

### Destino (Silver Staging)

El QA debe preguntar al usuario: **"¿Las tablas de destino están en `qa_silver_staging` o en `pr_silver_staging`?"**

- **Catálogo esperado (a confirmar)**: `qa_silver_staging`
- **Tablas por licencia**:
  - Victoria: `qa_silver_staging.bgt.bgt_sports_shop_hall_transactions_victoria`
  - Valencia: `qa_silver_staging.bgt.bgt_sports_shop_hall_transactions_valencia`
  - Madrid: `qa_silver_staging.bgt.bgt_sports_shop_hall_transactions_madrid`

### Tabla de nodos activos

- **Destino**: `qa_silver_staging.bgt.active_nodes_bgt`
- **Origen (LHF)**: `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos`

---

## 3. Primary Keys (PKs) para el QA

```
transactions_id, src_system_id, bgt_nodes_id
```

- `transactions_id` = `t_TransactionsId` en LHF
- `src_system_id` = `Sistema` en LHF (CAST a INT)
- `bgt_nodes_id` = `a_NodesNr` en LHF

---

## 4. Métricas numéricas — mapeo de campos

Estas son las métricas que aparecen en la query final del ETL (`DST_TABLE_1`). El QA debe comparar cada una entre origen (LHF) y destino (Silver Staging). La IA debe preguntar al usuario si los nombres de campo en LHF coinciden con estos o si tienen otro nombre.

| # | Métrica en destino | Código ETL (en la query final) | Posible nombre en LHF (a confirmar) | Tipo en ETL |
|---|---|---|---|---|
| 1 | `shop_safe_2_shop_sec_safe` | `a_accountNamesNr=44 AND t_TransactionTypesNr=77` | `ShopSafe2ShopSecSafe` | `SUM(Amount)` |
| 2 | `shop_sec_safe_2_shop_safe` | `a_accountNamesNr=44 AND t_TransactionTypesNr=78` | `ShopSecSafe2ShopSafe` | `SUM(Amount)` |
| 3 | `over_short_bookings` | `a_accountNamesNr=34` | `OverShortBookings` | `SUM(Amount)` |
| 4 | `general_expense` | `a_accountNamesNr=45` | `GeneralExpense` | `SUM(Amount) * (-1)` |
| 5 | `shop_safe_2_bank` | `a_accountNamesNr=42 AND t_TransactionTypesNr=75` | `ShopSafe2Bank` | `SUM(Amount)` |
| 6 | `bank_2_shop_safe` | `a_accountNamesNr=42 AND t_TransactionTypesNr=76` | `Bank2ShopSafe` | `SUM(Amount) * (-1)` |
| 7 | `shop_safe_2_central_bank` | `a_accountNamesNr=42 AND t_TransactionTypesNr=81` | `ShopSafe2CentralBank` | `SUM(Amount)` |
| 8 | `central_bank_2_shop_safe` | `a_accountNamesNr=42 AND t_TransactionTypesNr=82` | `CentralBank2ShopSafe` | `SUM(Amount) * (-1)` |
| 9 | `shop_sec_safe_2_shop_safe_mex` | `a_accountNamesNr=44` | `ShopSecSafe2ShopSafeMex` | `SUM(Amount) * (-1)` |
| 10 | `pending_bank_transfers` | `a_accountNamesNr=31 AND t_TransactionTypesNr IN (42,47,48,1018,1020,1021) AND NodoTipo='LicenciaFolder'` | `PendingBankTransfers` | `SUM(Amount)` |
| 11 | `io_bank_transfers` | `a_accountNamesNr=33 AND t_TransactionTypesNr=43 AND NodoTipo='LicenciaFolder'` | `IOBankTransfers` | `SUM(Amount)` |
| 12 | `payed_out_bank_transfers` | `a_accountNamesNr=32 AND t_TransactionTypesNr IN (45,1019) AND NodoTipo='LicenciaFolder'` | `PayedOutBankTransfers` | `SUM(Amount)` |
| 13 | `payout_bank_transfer` | `a_accountNamesNr=32 AND t_TransactionTypesNr IN (44,45,1019) AND NodoTipo='LicenciaFolder'` | `PayoutBankTransfer` | `SUM(Amount)` |
| 14 | `rebooked_bank_transfer` | `a_accountNamesNr=32 AND t_TransactionTypesNr IN (45,1019) AND NodoTipo='LicenciaFolder'` | `RebookedBankTransfer` | `SUM(Amount)` |
| 15 | `bank_transfer_fees` | `a_accountNamesNr=35 AND NodoTipo='LicenciaFolder'` | `BankTransferFees` | `SUM(Amount)` |
| 16 | `pending_payout_halcash` | `a_accountNamesNr=1020 AND t_TransactionTypesNr IN (42,47,48,1018,1020,1021) AND NodoTipo='LicenciaFolder'` | `PendingPayoutHalcash` | `SUM(Amount)` |
| 17 | `io_payout_halcash` | `a_accountNamesNr=1022 AND t_TransactionTypesNr=43 AND NodoTipo='LicenciaFolder'` | `IOPayoutHalcash` | `SUM(Amount)` |
| 18 | `payed_out_payout_halcash` | `a_accountNamesNr=1021 AND t_TransactionTypesNr IN (45,1019) AND NodoTipo='LicenciaFolder'` | `PayedOutPayoutHalcash` | `SUM(Amount)` |
| 19 | `payout_halcash` | `a_accountNamesNr=1021 AND t_TransactionTypesNr IN (44,45,1019) AND NodoTipo='LicenciaFolder'` | `PayoutHalcash` | `SUM(Amount)` |
| 20 | `rebook_halcash` | `a_accountNamesNr=1021 AND t_TransactionTypesNr IN (45,1019) AND NodoTipo='LicenciaFolder'` | `RebookHalcash` | `SUM(Amount) * (-1)` |
| 21 | `halcash_fees` | `a_accountNamesNr=1023 AND NodoTipo='LicenciaFolder'` | `HalcashFees` | `SUM(Amount)` |
| 22 | `rebooked_pending_halcash_payments` | `a_accountNamesNr=1020 AND t_TransactionTypesNr IN (47,1020) AND NodoTipo='LicenciaFolder'` | `RebookedPendingHalcashPayments` | `SUM(Amount) * (-1)` |
| 23 | `rebooked_pending_bank_transfers` | `a_accountNamesNr=31 AND t_TransactionTypesNr IN (47,1020) AND NodoTipo='LicenciaFolder'` | `RebookedPendingBankTransfers` | `SUM(Amount) * (-1)` |
| 24 | `promotional_vouchers` | `CAST(NULL AS BIGINT)` — siempre NULL (México/Panamá) | `PromotionalVouchers` | NULL |
| 25 | `promotional_tax` | `CAST(NULL AS BIGINT)` — siempre NULL (México/Panamá) | `PromotionalTax` | NULL |
| 26 | `payout_paper_bet_ticket_2_online_user_balance` | `a_accountNamesNr=1 AND t_TransactionTypesNr IN (160,161) AND NodoTipo='Rebook'` | `PayoutPaperBetTicket2OnlineUserBalance` | `SUM(Amount)` |
| 27 | `pending_payout_abanca` | `a_accountNamesNr=4101 AND t_TransactionTypesNr=1018 AND NodoTipo='LicenciaFolder'` | `PendingPayoutAbanca` | `SUM(Amount) * (-1)` |
| 28 | `payout_abanca` | `a_accountNamesNr=4103 AND t_TransactionTypesNr=44 AND NodoTipo='LicenciaFolder'` | `PayoutAbanca` | `SUM(Amount)` |
| 29 | `rebook_abanca` | `a_accountNamesNr=4103 AND t_TransactionTypesNr IN (45,1019) AND NodoTipo='LicenciaFolder'` | `RebookAbanca` | `SUM(Amount) * (-1)` |
| 30 | `abanca_fees` | `a_accountNamesNr=4102 AND NodoTipo='LicenciaFolder'` | `AbancaFees` | `SUM(Amount)` |
| 31 | `pending_payout_abanca_num` | `a_accountNamesNr=4101 AND t_TransactionTypesNr=1018 AND NodoTipo='LicenciaFolder'` | `PendingPayoutAbancaNum` | `SUM(1)` — contador, no importe |
| 32 | `payout_abanca_num` | `a_accountNamesNr=4103 AND t_TransactionTypesNr=44 AND NodoTipo='LicenciaFolder'` | `PayoutAbancaNum` | `SUM(1)` — contador |
| 33 | `rebook_abanca_num` | `a_accountNamesNr=4103 AND t_TransactionTypesNr IN (45,1019) AND NodoTipo='LicenciaFolder'` | `RebookAbancaNum` | `SUM(1)` — contador |
| 34 | `abanca_fees_num` | `a_accountNamesNr=4102 AND NodoTipo='LicenciaFolder'` | `AbancaFeesNum` | `SUM(1)` — contador |

> **IMPORTANTE**: Los nombres de campo en LHF (`TransaccionesShop`) NO coinciden necesariamente con los nombres de destino. La IA debe preguntar al usuario: **"¿Me puedes dar el mapeo exacto de nombres de columna entre `TransaccionesShop` (LHF) y `bgt_sports_shop_hall_transactions` (Silver)?"**. Si el usuario no tiene el mapeo, usar los nombres de destino como nombres probables en LHF.

---

## 5. Columnas no comparables (derivadas en destino)

Estas columnas NO se comparan en el QA porque las calcula el ETL a partir de timezone y offset:

- `country`
- `time_zone`
- `offset_business_time`
- `transactions_creation_date`
- `transactions_local_creation_date`
- `transactions_local_business_creation_date`
- `transactions_local_creation_date_hour`

---

## 6. Filtros especiales que el QA debe replicar

### 6.1 Filtro de métricas no nulas (patrón del ETL)

El ETL tiene un `WHERE` externo que descarta filas donde TODAS las métricas son NULL. Esto significa que en LHF hay transacciones con todas las métricas a cero que **no se migran**. El QA DEBE replicar este filtro en las queries sobre la tabla origen (LHF) para no obtener falsos descuadres.

El filtro debe contener exactamente las 30 condiciones de la sección 4, pegadas con `OR` en el orden en que aparecen en el ETL:

```sql
AND (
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
```

Pero ojo: en LHF los nombres de campo son distintos (usar los que el usuario confirme). La IA debe construir este filtro dinámicamente con los nombres de LHF.

### 6.2 Filtro de nodos válidos (`valid_nodes`)

Igual que en el QA de `bgt_sports_shop_transactions`:

- **Victoria y Valencia**: nodos en `active_nodes_bgt` con `is_test=false` Y que tengan tickets históricos con `FechaPagoTicket < '2017-01-01'` en `vticketscabecera_all_history`
- **Madrid**: solo `is_test=false` (sin el filtro adicional de tickets históricos)

Este filtro NO se aplica en la extracción LHF (para no ralentizar SQL Server), sino en las queries QA sobre la tabla temporal dentro de Databricks.

---

## 7. Estrategia de batching mensual

**OBLIGATORIO**: el QA debe procesar los datos **mes a mes**, no por años. El flujo es:

```
Para cada mes (ej: 2022-01-01 → 2022-02-01):
  │
  ├─ 1. CREATE OR REPLACE TABLE {catalog}.etl.temp_lhf_qa_sports_shop_hall_{YYYY_MM}
  │     extrayendo SOLO por rango de fechas (SIN filtros adicionales)
  │     desde la tabla LHF. Esto minimiza la carga sobre SQL Server.
  │
  ├─ 2. Para cada licencia (Victoria, Valencia, Madrid):
  │     │
  │     ├─ Ejecutar 6 pruebas QA:
  │     │   1. Volumetría (con pct_solo_orig y pct_solo_dest)
  │     │   1b. Volumetría temporal por año/mes
  │     │   1c. Muestras temporales solo origen/destino
  │     │   2. Sumatorios numéricos (con pct_diff)
  │     │   2b. Muestras por campo con descuadre
  │     │   3. PKs duplicadas
  │     │   4/4b. Solo en origen por nodo + muestra
  │     │   5/5b. Solo en destino por nodo + muestra
  │     │
  │     └─ Los filtros (valid_nodes + métricas != 0) se aplican
  │        en las queries QA dentro de Databricks
  │
  ├─ 3. reporte.cerrar_intervalo() → checkpoint del MES
  ├─ 4. DROP TABLE temp
  ├─ 5. spark.catalog.clearCache()
  └─ 6. time.sleep(SLEEP_SECONDS)  ← 60s por defecto, parametrizable
```

**Intervalos**: generados con `generate_monthly_intervals(FI_GLOBAL, FF_GLOBAL)`. Para 2022-01-01 a 2025-12-31 produce **48 meses**.

---

## 8. Pruebas QA requeridas

Cada prueba debe registrarse en el `QaHtmlReport` usando la API:

| # | Prueba | Método `reporte.add_*` |
|---|---|---|
| 1 | Volumetría | `add_volumetria(lic, df)` |
| 1b | Volumetría temporal | `add_vol_temporal(lic, df_vt)` |
| 1c | Muestras temporales origen | `add_vt_muestras_orig(lic, df)` |
| 1c | Muestras temporales destino | `add_vt_muestras_dest(lic, df)` |
| 2 | Sumatorios numéricos | `add_sumarios(lic, df)` |
| 2b | Muestras descuadre | `add_sumario_muestra(lic, campo, df)` |
| 3 | PKs duplicadas | `add_duplicados(lic, df)` |
| 4 | Solo origen por nodo | `add_nodos_solo_orig(lic, df)` |
| 4b | Muestra solo origen | `add_muestra_orig(lic, df)` |
| 5 | Solo destino por nodo | `add_nodos_solo_dest(lic, df)` |
| 5b | Muestra solo destino | `add_muestra_dest(lic, df)` |
| 6 | Nodos TEST | `add_nodos_test(df)` |

---

## 9. Porcentajes en resultados

- **Volumetría**: añadir columnas `pct_solo_orig` y `pct_solo_dest` = porcentaje de registros solo en origen/destino respecto al total
- **Sumatorios**: añadir columna `pct_diff` = porcentaje de diferencia respecto al valor de origen

---

## 10. Join entre origen (LHF) y destino (Silver)

```sql
tc.t_TransactionsId = v.transactions_id
AND CAST(tc.Sistema AS INT) = v.src_system_id
AND tc.a_NodesNr = v.bgt_nodes_id
```

**IMPORTANTE**: `Sistema` en LHF es STRING (`'1'`, `'2'`, `'3'`). `src_system_id` en destino es INT. Usar siempre `CAST(tc.Sistema AS INT)` — Spark SQL no castea implícitamente en `NOT EXISTS`.

---

## 11. Convenciones de la query de volumetría

Usar el patrón `NOT EXISTS` sin filtro de fecha del lado contrario (patrón correcto documentado en `generate-etl-validation.md`):

```sql
-- Origen
so AS (SELECT COUNT(*) c FROM {temp_table} tc ... WHERE ... 
       AND NOT EXISTS (SELECT 1 FROM {t} v WHERE {_join}))
-- Destino  
sd AS (SELECT COUNT(*) c FROM {t} v WHERE ...
       AND NOT EXISTS (SELECT 1 FROM {temp_table} tc ... WHERE {_join} AND tc.Sistema='{s}'))
```

---

## 12. Dependencias del notebook

El notebook generado debe empezar con:

```python
# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils
```

Y usar `import time`, `from datetime import datetime as _dt`, `from dateutil.relativedelta import relativedelta`.

---

## 13. Ficheros de referencia obligatorios

La IA debe leer estos ficheros ANTES de generar cualquier código:

| Fichero | Propósito |
|---|---|
| `qa_migration/staging/bgt/sports_shop_transactions/qa_bgt_sports_shop_transactions.py` | **Plantilla principal** — el QA ya generado para la tabla 3. Seguir exactamente la misma estructura. |
| `qa_migration/qa_html_report_utils.py` | API de `QaHtmlReport` |
| `src/python/silver_staging/bgt/bgt_sports_shop/bgt_sports_shop.py` | ETL completo (líneas 1356-1517 para hall_transactions) |
| `qa_migration/generate-etl-validation.md` | Convenciones y quirks conocidos |

---

## 14. Preguntas que la IA DEBE hacer al usuario

Antes de generar el notebook, la IA debe preguntar obligatoriamente:

1. **"¿Cuál es la tabla origen en LHF para `bgt_sports_shop_hall_transactions`?"**
   - ¿Es `TransaccionesShop` o es otra tabla?
   - Si es `TransaccionesShop`, ¿la misma que para `bgt_sports_shop_transactions`?

2. **"¿Puedes confirmarme el mapeo de nombres de columna entre LHF y la tabla destino?"**
   - Los nombres en LHF (`TransaccionesShop`) ¿coinciden con los nombres de destino (ej: `shop_safe_2_shop_sec_safe`) o son distintos?
   - Si son distintos, pídeme la lista completa de equivalencias para las 30 métricas.

3. **"¿Las tablas de destino están en `qa_silver_staging` o en `pr_silver_staging`?"**
   - Producción: `pr_silver_staging.bgt.bgt_sports_shop_hall_transactions_{licencia}`
   - QA: `qa_silver_staging.bgt.bgt_sports_shop_hall_transactions_{licencia}`

4. **"¿Rango de fechas a validar?"**
   - ¿2022-01-01 a 2025-12-31, u otro rango?

5. **"¿Parámetros de ejecución?"**
   - `SLEEP_SECONDS` (descanso entre meses, por defecto 60)
   - `_BASE_PATH` para checkpoint y HTML

6. **"¿El filtro de nodos válidos (`valid_nodes`) se mantiene igual?"**
   - Victoria/Valencia: `is_test=false` + tickets históricos `< 2017-01-01`
   - Madrid: solo `is_test=false`

7. **"¿Hay alguna métrica que NO esté en LHF (como `promotional_vouchers` que siempre es NULL en España)?"**
   - Si hay métricas que no existen en LHF, ¿las omitimos del QA o las comparamos contra NULL/0?

---

## 15. Estructura exacta del notebook generado

```
# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

## ⚙️ Configuración
   - SLEEP_SECONDS, FI_GLOBAL, FF_GLOBAL
   - licencias (3)
   - T_ORIG (confirmado por usuario), T_NODOS, T_NODOS_ORIG
   - mapeo_origen_destino (confirmado por usuario)
   - _CAMPO_SQL (lista de tuplas para sumatorios)
   - ORIGIN_METRICS_FILTER (construido con nombres LHF)
   - generate_monthly_intervals()
   - QaHtmlReport inicializado

## 🧹 Limpieza de tablas temporales huérfanas

## 🔄 Bucle mensual
   for (fi, ff) in intervalos:
       if checkpoint → skip
       1. CREATE TABLE temp_lhf_qa_sports_shop_hall_{YYYYMM}
       2. for licencia in licencias:
           6 pruebas QA
       3. reporte.cerrar_intervalo()
       4. DROP TABLE temp
       5. clearCache() + sleep()

## 📄 Generar HTML
   reporte.guardar() + reporte.previsualizar()
```

---

## 16. Notas adicionales

- **Licencias**: Victoria (sistema=2), Valencia (sistema=1), Madrid (sistema=3)
- **Formato de fecha LHF**: `DiaHoraCreacionTransaccion` es INT `YYYYMMDDHH` → se convierte: `int(fi.replace('-', '')) * 100`
- **Formato de fecha destino**: `transactions_creation_date` es TIMESTAMP → se filtra con `to_date(v.transactions_creation_date)`
- **No usar `a_NodesNr` como clave de join adicional** — el merge del ETL solo usa las 3 PKs listadas en la sección 3
- **Siempre incluir `ROUND(..., 2)` en sumas y `ROUND(..., 4)` en porcentajes**
- **Las queries de sumatorios deben hacerse solo sobre PKs coincidentes** (INNER JOIN entre origen y destino), no sobre el total