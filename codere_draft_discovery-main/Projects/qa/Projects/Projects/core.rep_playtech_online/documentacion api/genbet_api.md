# Guía Técnica — Ingesta API Genbet (Bronze / Silver)

**Última actualización:** 2026-05-14  
**Repo:** `core.rep_playtech_online`  
**Scope:** `src/python/aadd/bronze/genbet_api/*` y `src/python/aadd/silver/genbet_api/*`

---

## 1. Arquitectura

La ingesta se compone de dos capas:

- **Bronze (`genbet_api`)**: notebooks *launcher* que llaman al motor genérico `main_api_ingestion.py`. Reciben CSV desde la API REST de Genbet, aplican schema tipado y guardan en `bronze_playtech.genbet_api.*`.
- **Silver (`genbet`)**: notebooks *transform* que leen desde bronze, aplican un `FIELD_MAPPING`, y escriben en `silver_playtech.genbet.*` mediante `main_standard_process`.

```
Genbet API REST  →  bronze/genbet_api/<wrapper>.py  →  main_api_ingestion.py  →  bronze_playtech.genbet_api.*
                                                                              ↓
                                                                    silver/genbet_api/<wrapper>.py
                                                                              ↓
                                                                  silver_playtech.genbet.*
```

---

## 2. Motor `main_api_ingestion.py`

Notebook genérico que procesa la petición a la API, descarga CSV, aplica schema y escribe incrementalmente.

### 2.1 Widgets que acepta el motor

| Widget | Requerido | Descripción |
|---|---|---|
| `API_ENDPOINT` | Sí | Nombre del endpoint Genbet (ej: `BetPlacedSummaryRpt`) |
| `API_PARAMS_JSON` | No (default `{}`) | Parámetros fijos del endpoint en JSON |
| `DST_CATALOG` | Sí | Catálogo destino (ej: `bronze_playtech`) |
| `DST_SCHEMA` | Sí | Esquema destino (ej: `genbet_api`) |
| `DST_TABLE` | Sí | Tabla destino |
| `SCHEMA_CHECKPOINT` | Sí | Esquema donde vive la tabla de control (ej: `config`) |
| `PERIOD_TYPE` | Sí | `daily` o `hourly` |
| `MODE` | No (default `Incremental`) | `Incremental` o `ByDate` |
| `DATE_INI` | Condicional | Inicio del rango (`YYYY-MM-DD` o `YYYY-MM-DD HH:MM`) |
| `DATE_FIN` | Condicional | Fin del rango (`YYYY-MM-DD` o `YYYY-MM-DD HH:MM`) |
| `PARAM_NAME_DATE_START` | Sí | Nombre del parámetro de fecha inicio en la API |
| `PARAM_NAME_DATE_END` | Sí para `daily` | Nombre del parámetro de fecha fin en la API |
| `PARAM_NAME_TIME_START` | No | Nombre del parámetro de hora inicio (usado en `hourly`) |
| `PARAM_NAME_TIME_END` | No | Nombre del parámetro de hora fin (usado en `hourly`) |
| `INCREMENTAL_FIELD` | Sí | Campo usado para el checkpoint (ej: `placed_at`) |
| `LST_KEY` | Sí | Claves primarias de la tabla destino (JSON list) |
| `APPLY_SCHEMA` | No (default `false`) | `true` para aplicar schema tipado antes de escribir en bronze |
| `BRONZE_SCHEMA_JSON` | No | Lista de tuplas `(campo, tipo)` si `APPLY_SCHEMA=true` |
| `API_URL` | Sí | URL base de la API |
| `API_USERNAME` | Sí | Usuario de la API |
| `API_PASSWORD` | Sí | Contraseña de la API |

### 2.2 Modes de ejecución

#### `Incremental`
1. Lee el checkpoint (`MAX(last_data_date)`) de `{DST_CATALOG}.{SCHEMA_CHECKPOINT}.load_checkpoint` para `{DST_SCHEMA}.{DST_TABLE}`.
2. Genera los periodos pendientes desde `checkpoint + 1 unidad` hasta `ahora`.
3. Si no existe checkpoint, usa `DATE_INI` (o `hoy` si está vacío).

#### `ByDate`
1. Ignora el checkpoint.
2. Procesa el rango exacto indicado por `DATE_INI` y `DATE_FIN`.
3. Requerido para reprocesos manuales.

### 2.3 Periodos

- **`daily`**: itera día a día. Pasa a la API `date_d1 = date_d2 = YYYY-MM-DD`.
- **`hourly`**: itera hora a hora. Pasa a la API `date_d1 = date_d2 = YYYY-MM-DD` y `date_t1 = HH:00`, `date_t2 = HH:59:59`. El rango es **cerrado por minuto y segundo** para evitar solapamientos entre horas.

### 2.4 Schema tipado en Bronze

Todos los wrappers actuales usan `APPLY_SCHEMA = "true"` y pasan `BRONZE_SCHEMA_JSON` reutilizando el mapping de silver definido en `constants_mapping_genbet.py`.

Ejemplo (extraído de `bet_settled_summary.py`):

```python
BRONZE_SCHEMA = BET_SETTLED_SUMMARY_MAPPING  # lista de (bronze_field, silver_field, type)
arguments = {
    ...
    "APPLY_SCHEMA": "true",
    "BRONZE_SCHEMA_JSON": json.dumps([(b, t) for b, s, t in BRONZE_SCHEMA]),
}
```

Esto fuerza los tipos de los campos CSV **antes** de la escritura en bronze, evitando que PySpark infiera todo como `string`.

### 2.5 Retry y manejo de errores

- Cada periodo tiene **3 reintentos** con backoff exponencial (`2, 4, 8` segundos).
- Si la API devuelve CSV vacío (`"El CSV descargado no contiene datos"`), se marca como procesado y avanza el checkpoint.
- Si falla tras 3 intentos, se bloquea el checkpoint para los periodos posteriores y el proceso finaliza con error.

### 2.6 Cleanup de archivos temporales

Al finalizar, el motor elimina CSVs del volume con antigüedad mayor a `CLEANUP_DAYS` (definido en `constants`).

```
/Volumes/{DST_CATALOG}/genbet_api/tmp_genbet_external_report/{DST_TABLE}/YYYY/MM/DD/
```

---

## 3. Tabla Maestra de Wrappers (Bronze)

| Wrapper | API Endpoint | Tabla Bronze | Tabla Silver | Period Type | LST_KEY (Bronze) | Incremental Field | Filtro Fecha API |
|---|---|---|---|---|---|---|---|
| `bet_placed_feed.py` | `BetPlacedFeedCostRpt` | `placed_bets_feed` | `placed_bets_feed` | `hourly` | `betslip_id, bet_id, leg_no, part_no` | `placed_at` | `date_d1/d2 + date_t1/t2` |
| `bet_placed_summary.py` | `BetPlacedSummaryRpt` | `placed_bets` | `placed_bets` | `hourly` | `betslip_id, bet_id, leg_no, part_no` | `placed_at` | `date_d1/d2 + date_t1/t2` |
| `bet_settled_summary.py` | `BetSettledSummaryRpt` | `settled_bets` | `settled_bets` | `hourly` | `bet_id, leg_no, part_no` | `date` | `date_d1/d2 + date_t1/t2` |
| `bonus_awarded.py` | `SearchBonuses` | `bonus`¹ | `bonus` | `daily` | `bonus_id` | `date_awarded` | `date_d1/d2_awarded` |
| `bonus_completed.py` | `SearchBonuses` | `bonus`¹ | `bonus` | `daily` | `bonus_id` | `date_completed` | `date_d1/d2_completed` |
| `bonus_expiry.py` | `SearchBonuses` | `bonus`¹ | `bonus` | `daily` | `bonus_id` | `date_expired` | `date_d1/d2_bonus_expiry` |
| `bonus_optin.py` | `SearchBonuses` | `bonus`¹ | `bonus` | `daily` | `bonus_id` | `date_optin` | `date_d1/d2_opt_in` |
| `bonus_started.py` | `SearchBonuses` | `bonus`¹ | `bonus` | `daily` | `bonus_id` | `date_started` | `date_d1/d2_started_triggers` |
| `campaigns.py` | `CampaignsRpt` | `campaigns` | `campaigns` | `daily` | `camp_id` | `camp_start` | `date_d1/d2` |
| `cust_rate_change.py` | `CustRateChange` | `custratechange` | `custratechange` | `daily` | `username, rating_type, cust_segment_name` | `last_updated` | `date_d1/d2` |
| `customer.py` | `CustomerRpt` | `customer` | `customer` | `daily` | `cust_id` | `creation_date` | `date_d1/d2` |
| `event_settled.py` | `EvSettledSummaryRpt` | `event_settled` | `event_settled` | `daily` | `ev_id, settled_at, is_inplay, start_time, end_time, sb_type_id, sb_class_id, sport_code, view_id` | `settled_at` | `date_d1/d2` |
| `resettled_bets.py` | `ResettledBets` | `resettled_bets` | `resettled_bets` | `daily` | `cust_id, bet_id` | `placed_at` | `date_d1/d2` (date_op=eq) |

> **¹ Nota:** Los 5 wrappers de bonus apuntan al **mismo endpoint** `SearchBonuses` pero con **filtros de fecha distintos** (`date_op_awarded`, `date_op_completed`, etc.). Cada uno opera su propio checkpoint independiente sobre `bronze_playtech.genbet_api.bonus`.

---

## 4. Silver / genbet_api

La mayoría de los wrappers de silver son estándar: leen de `bronze_playtech.genbet_api.*`, aplican `FIELD_MAPPING` desde `constants_mapping_genbet.py` y escriben en `silver_playtech.genbet.*` llamando a `main_standard_process`.

### 4.1 Wrappers estándar

| Wrapper | Tabla Silver | Mapping usado |
|---|---|---|
| `placed_bets.py` | `placed_bets` | `BET_PLACED_SUMMARY_MAPPING` |
| `placed_bets_feed.py` | `placed_bets_feed` | `BET_PLACED_FEED_MAPPING` |
| `settled_bets.py` | `settled_bets` | `BET_SETTLED_SUMMARY_MAPPING` |
| `bonus.py` (y variantes) | `bonus` | `BONUS_MAPPING` |
| `campaigns.py` | `campaigns` | `CAMPAIGNS_MAPPING` |
| `cust_rate_change.py` | `custratechange` | `CUST_RATE_CHANGE_MAPPING` |
| `customer.py` | `customer` | `CUSTOMER_RPT_MAPPING` |
| `event_settled.py` | `event_settled` | `EVENT_SETTLED_MAPPING` |
| `resettled_bets.py` | `resettled_bets` | `RESETTLED_BETS_MAPPING` |

### 4.2 Wrappers especiales (no estándar)

| Wrapper | Descripción |
|---|---|
| `cust_rate_change_segmentos.py` | Lógica propia: lee de `silver_playtech.genbet.custratechange` y `silver_dynamics.codereid_playtechmx.contactsplaytechsiebel`, pivotear segmentos y hace merge custom. No usa `main_standard_process`. |
| `settled_bets_two_fields.py` | Proceso auxiliar: actualiza campos calculados en `silver_playtech.genbet.settled_bets` leyendo de tablas silver existentes. Sin `FIELD_MAPPING` ni motor estándar. |
| `split_resettled_bets.py` | Lógica propia: lee de `silver_playtech.genbet.resettled_bets`, hace split y merge custom con `MERGE_KEYS`. |

---

## 5. Ejemplos de ejecución

### Reproceso diario (ByDate)
```
MODE   = ByDate
DATE_INI = 2025-01-17
DATE_FIN = 2025-01-20
```
Procesa del 17 al 20 de enero, día a día.

### Reproceso horario (ByDate)
```
MODE   = ByDate
DATE_INI = 2025-01-20 08:00
DATE_FIN = 2025-01-20 12:00
```
Procesa las horas 08:00, 09:00, 10:00, 11:00 y 12:00.

### Carga incremental automática
```
MODE = Incremental
```
Procesa desde el último checkpoint hasta ahora. Si no hay checkpoint, empieza desde `DATE_INI` (o hoy).

---

## 6. Recomendaciones prácticas

- **Reprocesos:** usa siempre `ByDate` con `DATE_INI` + `DATE_FIN` para tener control total del rango.
- **Primera carga:** indica `DATE_INI` explícito incluso en `Incremental`, para evitar que el checkpoint empiece desde "hoy".
- **Bonus:** dado que 5 wrappers escriben en la misma tabla `bonus`, si reprocesas uno, considera si los demás también necesitan realinearse para evitar agujeros temporales.
- **Hourly:** el motor usa rangos **cerrados** `[HH:00, HH:59:59]`. No hay solapamiento entre horas consecutivas.
- **ResettledBets:** usa `date_op = eq` (igualdad), no `between`. Esto significa que en modo incremental solo recupera el día exacto del checkpoint, no un rango. Revisa si el comportamiento esperado es realmente incremental por día o si necesita ajuste.
