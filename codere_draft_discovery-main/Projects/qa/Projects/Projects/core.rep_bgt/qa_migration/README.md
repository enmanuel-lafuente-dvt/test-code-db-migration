# Suite ALL — Certificación de Calidad BGT (`all/`)

> **Última actualización:** 2026-04-20

Notebooks Databricks para certificar la integridad de datos del proyecto de migración SSIS → Databricks (BGT). Compara **SQL Server origen** frente a **Silver Databricks** y proporciona herramientas de diagnóstico, auditoría de PKs y sincronización entre entornos QA ↔ PRD.

---

## ⚠️ AVISO IMPORTANTE — Esta suite trabaja sobre Silver unificado QA ∪ PRD

**El catálogo Silver que consultan los notebooks de volumetría y comparación NO es ni QA solo ni PRD solo.**

Es una **vista lógica unificada** construida en tiempo de ejecución que:

1. Lee `qa_silver_bgt_{dominio}` y `pr_silver_bgt_{dominio}` simultáneamente.
2. Hace `UNION ALL` de ambas ramas con una columna de prioridad (`_prio`).
3. Deduplica por PK con `ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC)`.
4. **PRD siempre gana** cuando el mismo PK existe en los dos catálogos.

Esto significa que los conteos que verás en los informes HTML y CSV representan el **mejor escenario posible**: la unión deduplicada de todo lo que existe entre QA y PRD. Si hay datos en QA que no están en PRD (o viceversa), ambos se cuentan una única vez.

> Si necesitas analizar solo QA o solo PRD, consulta la sección [Adaptar para un único entorno](#adaptar-para-un-único-entorno) al final de este documento.

---

## Índice

1. [Arquitectura de entornos](#1-arquitectura-de-entornos)
2. [Cómo funciona el Silver Unificado](#2-cómo-funciona-el-silver-unificado)
3. [Scripts — descripción detallada](#3-scripts--descripción-detallada)
4. [Flujo de ejecución típico](#4-flujo-de-ejecución-típico)
5. [Artefactos generados](#5-artefactos-generados)
6. [Operaciones de sincronización entre entornos](#6-operaciones-de-sincronización-entre-entornos)
7. [Qué NO hace esta suite](#7-qué-no-hace-esta-suite)
8. [Adaptar para un único entorno](#8-adaptar-para-un-único-entorno)

---

## 1. Arquitectura de entornos

### Dominios

| Dominio | Descripción |
|---|---|
| `madrid` | Entorno Madrid |
| `valencia` | Entorno Valencia |
| `victoria` | Entorno Victoria |

El dominio se pasa siempre como widget `dominio` en Databricks.

### Servicios por dominio (5 por dominio)

| Servicio interno | Patrón de secret en `dbx-core-sc` |
|---|---|
| `bettingservice` | `sql-connectionString-bgt-{dominio}-BettingService` |
| `paymentservice` | `sql-connectionString-bgt-{dominio}-PaymentService` |
| `bonusservice` | `sql-connectionString-bgt-{dominio}-BonusService` |
| `generalservice` | `sql-connectionString-bgt-{dominio}-GeneralService` |
| `userservice` | `sql-connectionString-bgt-{dominio}-UserService` |

### Catálogos Unity Catalog

| Entorno | Silver | Bronze |
|---|---|---|
| QA | `qa_silver_bgt_{dominio}.{dominio}_{servicio}.{tabla}` | `bronze_bgt_{dominio}.{dominio}_{servicio}.{tabla}` |
| PRD | `pr_silver_bgt_{dominio}.{dominio}_{servicio}.{tabla}` | `pr_bronze_bgt_{dominio}.{dominio}_{servicio}.{tabla}` |

> El cluster de QA tiene **solo lectura** sobre `pr_silver_bgt_{dominio}`. Los notebooks de esta suite no escriben en PRD, salvo `11_all_merge_qa_prd.py` que inserta PKs faltantes, y `13_all_merge_bronze_qa_to_prd.py` que consolida Bronze.

### Ruta de artefactos

Todos los CSV, HTML y JSON generados por esta suite se guardan bajo:

```
/Workspace/Users/gonzalo.perales@codere.com/QA - BGT/
```

Los ficheros usan el prefijo `{dominio}_all_*` para no colisionar con las suites `full/` e `incremental/`.

### Fecha de corte global (`END_DATE`)

La suite ALL usa un corte fijo `WHERE campo_fecha < '2026-04-01'` para todas las tablas con fecha. Esto significa que los datos del día `2026-04-01` en adelante **no se incluyen** en ninguna comparación. La constante `END_DATE = "2026-04-01"` está definida en los scripts `01`, `02`, `04`, `07`.

---

## 2. Cómo funciona el Silver Unificado

La lógica de unificación está centralizada en `00_all_shared.py`. Se construye como una CTE Spark SQL con cuatro partes:

```
WITH
  qa_raw   AS (SELECT _pk, [_dt,] * FROM qa_silver_bgt_... WHERE [_dt < END_DATE]),
  pr_raw   AS (SELECT _pk, [_dt,] * FROM pr_silver_bgt_... WHERE [_dt < END_DATE]),
  unioned  AS (
    SELECT *, 1 AS _prio FROM qa_raw   -- QA tiene prioridad baja
    UNION ALL
    SELECT *, 0 AS _prio FROM pr_raw   -- PRD tiene prioridad alta (gana)
  ),
  deduped  AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
    FROM unioned
  )
SELECT ... FROM deduped WHERE _rn = 1
```

**Tablas con fecha (`has_date = True`):** filtro `campo_fecha < END_DATE` en ambas ramas antes del UNION ALL. La volumetría agrupa por `YEAR(_dt), MONTH(_dt), DAY(_dt)` y cuenta PKs únicos.

**Tablas sin fecha (`has_date = False`):** no hay filtro de fecha. La volumetría devuelve `COUNT(_pk)` sobre `deduped`, equivalente al número de PKs únicos entre los dos catálogos.

**Caso borde:** si el mismo PK existe en QA y PRD con fechas distintas, la fila conservada (y su fecha para la agrupación diaria) es la de PRD.

### Tablas mapeadas (33 en total)

| Servicio | Tablas con fecha | Tablas sin fecha |
|---|---|---|
| BettingService | 11 | 2 (`_BetProductSubTypes`, `_BetProductTypes`) |
| PaymentService | 2 | 3 (`Accounts`, `Currencies`, `_TransactionTypes`) |
| BonusService | 2 | 1 (`_BonusTypes`) |
| GeneralService | 2 | 0 |
| UserService | 4 | 6 |

> `DictionaryEntries` y `DictionaryResources` aparecen tanto en GeneralService como en UserService. Son bases de datos distintas; el campo `servicio` en los CSV las diferencia.

---

## 3. Scripts — descripción detallada

### `00_all_shared.py` — Librería base compartida

**Entorno:** no aplica directamente (no se ejecuta solo)
**Uso:** `%run ./00_all_shared` desde cualquier otro notebook de esta carpeta. `DOMINIO` debe estar definido antes del `%run`.

Contiene exclusivamente definiciones — no ejecuta nada al importarse:

| Símbolo | Descripción |
|---|---|
| `SERVICE_KEY_MAP`, `get_conn_str` | Conexión JDBC a SQL Server por dominio/servicio |
| `query_jdbc(dominio, service, sql)` | JDBC → pandas DataFrame |
| `query_jdbc_spark(dominio, service, sql)` | JDBC → Spark DataFrame (para tablas con JOIN) |
| `sr(dominio, service, table)` | Referencia con backticks a tabla Silver **QA** |
| `silver_tbl(dominio, service, table)` | Nombre completo Silver QA sin backticks |
| `silver_tbl_pr(dominio, service, table)` | Nombre completo Silver **PRD** sin backticks |
| `silver_from_pr(dominio, silver_from_qa)` | Reemplaza prefijo QA por PRD en la cadena `silver_from` |
| `get_catalog(dominio)` | Devuelve dict con las 33 tablas: PKs, campos de fecha, `sql_from`, `silver_from` |
| `build_sql_volumetria_queries(dominio, end_date)` | Lista de queries COUNT para SQL Server |
| `build_silver_unified_volumetria_queries(dominio, end_date)` | Lista de queries Spark SQL con CTEs QA∪PRD + dedup + agregación |
| `build_silver_unified_with_clause(dominio, cfg, end_date)` | CTE hasta `deduped` para reutilizar en debug y hash compare |
| `build_sql_full_row_jdbc_query(cfg, lo, hi)` | `SELECT *` SQL Server con ventana `[lo, hi)` |
| `build_silver_unified_full_rows_sql(dominio, cfg, lo, hi)` | Spark SQL filas completas QA∪PRD para hash compare |
| `sql_from_has_join(cfg)` | `True` si `sql_from` contiene `JOIN` (para decidir si aplica federación) |

---

### `01_sqlserver_volumetria.py` — Volumetría SQL Server

**Entorno:** SQL Server (JDBC) — **solo lectura**
**Propósito:** Extrae recuentos de registros por tabla/año/mes desde SQL Server para las 33 tablas del catálogo. Guarda el CSV de volumetría origen que sirve de base para los informes HTML.

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio a analizar |
| `delay_segundos` | `300` | Pausa entre tablas (SQL Server es sensible a carga) |
| `reset` | `No` | `Si` → borra CSV y checkpoint; empieza desde cero |

**Salidas:**
- `{dominio}_all_sqlserver_volumetria.csv` — volumetría diaria (o global para tablas sin fecha)
- `{dominio}_all_sqlserver_checkpoint.json` — checkpoint por `cat_key` para reanudar si cae

**Nota:** el proceso es reanudable. Si cae a mitad, volver a lanzar con `reset=No` y saltará las tablas ya completadas.

---

### `02_silver_volumetria.py` — Volumetría Silver unificado

**Entorno:** Silver QA ∪ PRD (Spark SQL — **solo lectura**)
**Propósito:** Extrae recuentos de registros desde el Silver unificado deduplicado (QA + PRD). Complemento obligatorio de `01` para poder generar el informe HTML con `03`.

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio a analizar |

**Salidas:**
- `{dominio}_all_silver_volumetria.csv` — volumetría del Silver QA∪PRD por tabla/año/mes

**Nota:** no tiene checkpoint. Si falla una tabla, relanzar corrigiendo permisos o errores. Si ninguna tabla devuelve filas, el notebook lanza error explícito.

---

### `03_html_report.py` — Informe HTML comparativo

**Entorno:** lee CSVs locales — **sin acceso a catálogos**
**Propósito:** Cruza los CSV de `01`/`07` y `02`/`07`, calcula diferencias y genera un informe HTML interactivo con semáforos OK/PARCIAL/FALLO para presentar al cliente.

**Requiere:** que existan `{dominio}_all_sqlserver_volumetria.csv` y `{dominio}_all_silver_volumetria.csv` (producidos por `01`+`02` o por `07`).

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio a analizar |

**Lógica del informe:**
1. **Exclusión del último día por tabla:** para cada `(servicio, tabla)` con fecha se elimina el día calendario más reciente del dataset antes de calcular métricas. Evita ruido por cargas parciales en el día en curso.
2. **Semáforo global:** se calcula sobre totales agregados del periodo (no sobre el peor día individual).
3. **Detalle interactivo:** árbol `<details>` HTML: año → mes → tabla de días con semáforo por fila.
4. **Gráfico Chart.js:** barras mensuales SQL Server vs Silver QA∪PRD.

**Salidas:**
- `{dominio}_all_qa_report.html`

---

### `04_debug_tabla.py` — Debug de una tabla concreta por mes

**Entorno:** SQL Server (JDBC) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Diagnóstico profundo de una tabla/año/mes específico cuando el informe HTML muestra discrepancias. **Solo aplica a tablas con campo de fecha** (`has_date = True`).

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `victoria` | Dominio |
| `servicio` | `bettingservice` | Servicio |
| `tabla` | `BetLegs` | Nombre de la tabla |
| `año` | `2026` | Año a analizar |
| `mes` | `2` | Mes (número) |

**Niveles de diagnóstico:**
- **Nivel C:** total registros SQL vs Silver, min/max fecha en ambos lados.
- **Nivel A:** desglose hora a hora — detecta desfases de timezone entre origen y Databricks.
- **Nivel B:** cruce de PKs — IDs solo en SQL Server, IDs solo en Silver (límite 500.000 registros).

**Nota:** el Silver aquí también usa la CTE unificada `build_silver_unified_with_clause`. Las diferencias que veas son diferencias respecto al conjunto QA∪PRD, no respecto a un solo entorno.

---

### `05_query_adhoc_sqlserver.py` — Consultas libres adhoc

**Entorno:** SQL Server (JDBC) + Silver QA (Spark) + Silver PRD (Spark) — **solo lectura**
**Propósito:** Consola de exploración libre. Expone tres funciones helper listas para usar en una celda vacía.

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `victoria` | Dominio |
| `servicio` | `bettingservice` | Servicio |

**Funciones disponibles tras ejecutar el notebook:**

```python
sql("SELECT TOP 10 * FROM [dbo].[BetTickets] WITH(NOLOCK)")   # → pandas, vía JDBC
silver_qa("SELECT * FROM qa_silver_bgt_victoria...")           # → pandas, Spark SQL
silver_pr("SELECT * FROM pr_silver_bgt_victoria...")           # → pandas, Spark SQL
```

---

### `06_row_hash_compare.py` — Comparación fila a fila por hash (ventanas configurables)

**Entorno:** SQL Server (JDBC o Lakehouse Federation) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Certificación de **contenido** fila a fila: calcula un hash SHA-256 por fila en SQL Server y en Silver QA∪PRD y detecta casos donde los conteos cuadran pero los valores difieren. Complementa la volumetría con evidencia de payload.

**Requiere:** CSV de volumetría SQL Server (`01` o `07`) para clasificar cada tabla como SMALL o LARGE y decidir la ventana temporal.

**Estrategia de ventana:**

| Clasificación | Condición | Ventana SQL aplicada |
|---|---|---|
| SMALL | `total_registros <= threshold_rows` | `[win_small_lo, win_small_hi)` |
| LARGE | `total_registros > threshold_rows` | `[win_large_lo, win_large_hi)` |
| NO_DATE_SMALL / NO_DATE_LARGE | Tablas sin fecha | Sin filtro de fecha; escaneo completo |

**Widgets principales:** `dominio`, `run_id` (auto = timestamp), `reset`, `threshold_rows` (10M), `win_small_lo/hi`, `win_large_lo/hi`, `sample_fraction` (1.0 = sin muestreo), `excluded_cols`, `use_federation`, `fed_catalog`, `verbosity`, `delay_segundos`.

**Salidas** (por corrida en `hash_compare_runs/{run_id}/`):

| Fichero | Contenido |
|---|---|
| `manifest.json` | Parámetros, tiempos, contadores finales (ok/no_ok/errors) |
| `CHECKPOINT.json` | `cat_key` completadas; reanudable con `reset=No` |
| `summary.csv` | Una fila por tabla: ventana, conteos, estado |
| `column_diffs.csv` | Frecuencia de diferencias por columna |
| `examples.jsonl` | Filas inconsistentes con pares valor origen/Silver |
| `README.md` | Resumen legible + volcado de `summary.csv` |

**Nota:** el proceso es reanudable por corrida (`run_id`). Un mismo `run_id` retoma desde el checkpoint de esa corrida.

---

### `06_02_row_hash_compare_chunked.py` — Hash compare por chunks diarios

**Entorno:** SQL Server (JDBC) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Variante de `06` orientada a producciones largas. En lugar de ventanas configuradas manualmente, **planifica un chunk por día** usando los CSV de volumetría (`01`/`07`): la unión de días presentes en SQL y Silver define el plan de ejecución. Para tablas grandes aplica muestreo determinista por PK.

**Diferencia clave respecto a `06`:**
- `06` → ventana única configurable (SMALL/LARGE) — más rápido para análisis puntuales.
- `06_02` → un chunk por día, planificado automáticamente — más granular, mejor para auditorías exhaustivas.

**Requiere:** CSV de volumetría SQL Server (`01` o `07`) y CSV de volumetría Silver (`02` o `07`).

**Widgets principales:** `dominio`, `run_id`, `reset`, `end_date`, `full_threshold_rows`, `sample_mod`, `sample_thr_large`, `excluded_cols`, `vol_sql_csv`, `vol_silver_csv`, `verbosity`, `delay_segundos`.

---

### `07_sql_dbx_volumetria.py` — Volumetría SQL Server + Silver en foto simultánea

**Entorno:** SQL Server (JDBC) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Alternativa a ejecutar `01` y `02` por separado. Por cada tabla lanza primero SQL Server y **de inmediato** (sin delay intermedio) la query Silver, minimizando el desfase temporal entre las dos lecturas. Escribe los **mismos CSV** que `01` y `02` — `03` no distingue el origen.

**Cuándo usar `07` en lugar de `01`+`02`:**
- Cuando se sospecha que los datos cambian entre la ejecución de `01` y `02` (entorno con carga incremental activa).
- Cuando se quiere garantizar que SQL y Silver se leen lo más cerca posible en el tiempo para cada tabla.

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `delay_segundos` | `300` | Pausa tras completar el par SQL+Silver de cada tabla |
| `reset` | `No` | `Si` → borra ambos CSV y el checkpoint `07` |

**Salidas:**
- `{dominio}_all_sqlserver_volumetria.csv` — mismos CSV que `01`
- `{dominio}_all_silver_volumetria.csv` — mismos CSV que `02`
- `{dominio}_all_07_checkpoint.json` — estados por `cat_key`: `sql_done` (falta Silver) o `done` (par completo)

> ⚠️ No mezclar una corrida a medias de `01` con `07` sin `reset=Si`. El checkpoint de `07` es independiente del de `01`, pero ambos escriben en el mismo CSV SQL, lo que provocaría filas duplicadas.

---

### `08_all_pk_gap_report.py` — Informe HTML de PKs discrepantes (detallado)

**Entorno:** SQL Server (JDBC) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Amplía el informe de `03` con **muestras de PKs concretos** que explican cada discrepancia. Para cada fila diaria (o fila sin fecha) con estado PARCIAL o FALLO, lanza un anti-join Spark + consulta JDBC y muestra hasta N IDs presentes solo en SQL y solo en Silver.

**Requiere:** CSVs de volumetría (`01`/`07` y `02`/`07`).

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `max_ids` | `10` | Máx. PKs de ejemplo por lado y por día |
| `delay_segundos` | `2` | Pausa tras cada consulta JDBC |

**Salidas:**
- `{dominio}_all_pk_gap_report.html`

**Advertencia de rendimiento:** hace **1 consulta JDBC por cada día con discrepancia** en las 33 tablas. En dominios con muchas discrepancias puede tardar horas.

---

### `09_all_pk_gap_light.py` — Informe HTML de PKs discrepantes (ligero)

**Entorno:** SQL Server (JDBC) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Versión optimizada de `08`. Por tabla afectada hace **como máximo 2 consultas JDBC**: elige un día representativo al azar entre los días donde SQL > Silver (si los hay) y otro entre los días donde Silver > SQL (si los hay). Mucho más rápido que `08` para una visión diagnóstica rápida.

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `max_ids` | `10` | Máx. PKs de ejemplo por lado y por muestra |
| `delay_segundos` | `2` | Pausa tras cada JDBC |
| `random_seed` | `` | Semilla para reproducibilidad (vacío = aleatorio cada corrida) |

**Salidas:**
- `{dominio}_all_pk_gap_light_report.html`

---

### `10_all_pk_audit.py` — Auditoría PK (versión operativa recomendada)

**Entorno:** SQL Server (JDBC) + Silver QA ∪ PRD (Spark) — **solo lectura**
**Propósito:** Versión operativa acordada para auditorías de PKs. Mismo criterio que `09` (máx. 2 muestras por tabla, día de mayor `abs_diff`) pero con mejoras de trazabilidad: el día analizado se resalta en el HTML, el SQL usa `SELECT PK` sin `DISTINCT` (más fiel al origen), y genera un CSV de trazabilidad append para dejar registro histórico de cada ejecución.

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `max_ids` | `10` | Máx. IDs de ejemplo por lado y muestra |
| `delay_segundos` | `2` | Pausa tras cada JDBC |
| `guardar_csv` | `Si` | `Si` → append a CSV de trazabilidad |
| `verbose` | `Si` | `Si` → logs detallados |

**Salidas:**
- `{dominio}_all_pk_audit_report.html`
- `{dominio}_all_pk_audit_trazabilidad.csv` (append — log histórico de muestras)

**¿Cuándo usar 08 vs 09 vs 10?**

| Script | Uso recomendado |
|---|---|
| `08` | Diagnóstico exhaustivo: quieres ver TODOS los días con discrepancia (puede tardar mucho) |
| `09` | Exploración rápida: quieres una muestra representativa por tabla en minutos |
| `10` | Auditoría operativa: quieres trazabilidad persistente y el HTML más informativo |

---

## 4. Flujo de ejecución típico

### Opción A — Lecturas separadas (más sencillo)

```
[01_sqlserver_volumetria]  →  {dominio}_all_sqlserver_volumetria.csv
         +
[02_silver_volumetria]     →  {dominio}_all_silver_volumetria.csv
                                       ↓
[03_html_report]           →  {dominio}_all_qa_report.html
```

### Opción B — Foto simultánea por tabla (mínimo desfase temporal)

```
[07_sql_dbx_volumetria]    →  ambos CSV anteriores (intercalados tabla a tabla)
                                       ↓
[03_html_report]           →  {dominio}_all_qa_report.html
```

### Herramientas opcionales (tras tener los CSV de volumetría)

```
[04_debug_tabla]           →  drill-down tabla/año/mes (Niveles C, A, B)
[05_query_adhoc_sqlserver] →  exploración libre SQL Server / Silver QA / Silver PRD

[08_all_pk_gap_report]     →  {dominio}_all_pk_gap_report.html       (exhaustivo)
[09_all_pk_gap_light]      →  {dominio}_all_pk_gap_light_report.html (rápido)
[10_all_pk_audit]          →  {dominio}_all_pk_audit_report.html     (operativo)

[06_row_hash_compare]      →  hash_compare_runs/{run_id}/            (contenido fila a fila)
  ↑ requiere CSV SQL de 01 o 07

[06_02_row_hash_compare_chunked]  →  idem, por chunks diarios
  ↑ requiere ambos CSV de volumetría
```

---

## 5. Artefactos generados

Todos en `/Workspace/Users/gonzalo.perales@codere.com/QA - BGT/`:

| Fichero | Productor | Descripción |
|---|---|---|
| `{dominio}_all_sqlserver_volumetria.csv` | `01` o `07` | Volumetría diaria SQL Server |
| `{dominio}_all_sqlserver_checkpoint.json` | `01` | Lista de `cat_key` completadas (reanudable) |
| `{dominio}_all_07_checkpoint.json` | `07` | Estado por `cat_key`: `sql_done` / `done` |
| `{dominio}_all_silver_volumetria.csv` | `02` o `07` | Volumetría Silver QA∪PRD deduplicado |
| `{dominio}_all_qa_report.html` | `03` | Informe HTML comparativo (sin el último día por tabla) |
| `{dominio}_all_pk_gap_report.html` | `08` | PKs discrepantes por día — análisis exhaustivo |
| `{dominio}_all_pk_gap_light_report.html` | `09` | PKs discrepantes por tabla — análisis rápido |
| `{dominio}_all_pk_audit_report.html` | `10` | Auditoría PK con día analizado resaltado |
| `{dominio}_all_pk_audit_trazabilidad.csv` | `10` | Log append de muestras de auditoría |
| `hash_compare_runs/{run_id}/manifest.json` | `06` | Metadatos de la corrida de hash |
| `hash_compare_runs/{run_id}/CHECKPOINT.json` | `06` | Estado por tabla (reanudable) |
| `hash_compare_runs/{run_id}/summary.csv` | `06` | Resumen por tabla: ventana, conteos, estado |
| `hash_compare_runs/{run_id}/column_diffs.csv` | `06` | Diffs por columna: frecuencia y ejemplos |
| `hash_compare_runs/{run_id}/examples.jsonl` | `06` | Filas inconsistentes con valores |
| `hash_compare_runs/{run_id}/README.md` | `06` | Resumen legible de la corrida |
| `{dominio}_merge_report.html` | `11` | Informe del merge QA→PRD |
| `{dominio}_merge_overlap_diffs.csv` | `11` | PKs en overlap con valores distintos (máx. 200/tabla) |
| `{dominio}_merge_checkpoint.json` | `11` | Referencias a backups del run (para limpieza posterior) |
| `{dominio}_sync_report.html` | `12` | Informe del sync PRD→QA |
| `{dominio}_bronze_merge_report.html` | `13` | Informe del merge Bronze QA→PRD |
| `{dominio}_bronze_merge_checkpoint.json` | `13` | Referencias a backups Bronze del run |

---

## 6. Operaciones de sincronización entre entornos

> ⚠️ **ATENCIÓN — Estas operaciones son DESTRUCTIVAS o modifican datos en producción. Leer completamente antes de ejecutar. Siempre ejecutar primero con `confirmar=No` para revisar el análisis.**

### `11_all_merge_qa_prd.py` — Merge QA Silver → PRD Silver

**Dirección:** QA → PRD
**Objetivo:** Consolidar la base histórica de QA en PRD. Inserta en PRD los PKs que solo existen en QA. Los PKs que ya están en PRD no se modifican (PRD gana).

**Fases:**

| Fase | Cuándo corre | Acción |
|---|---|---|
| 1. ANÁLISIS | Siempre (incluso con `confirmar=No`) | Cuenta PKs solo-QA, solo-PRD, overlap, overlap con diffs (hash SHA-256). **Solo lectura.** |
| 2. BACKUP | Solo si `confirmar=Si` | `DEEP CLONE QA → qa_silver.{schema}.backup_qa_{tabla}` + `DEEP CLONE PRD → qa_silver.{schema}.backup_pr_{tabla}` |
| 3. MERGE | Solo si `confirmar=Si` | `MERGE INTO pr_ref USING qa_only WHEN NOT MATCHED THEN INSERT *` |
| 4. VALIDACIÓN | Solo si `confirmar=Si` | count_pr_post == count_pr_pre + only_qa, unicidad PK, anti-joins pre/post |
| 5. INFORME | Siempre | HTML + CSV diffs (opcional) + checkpoint JSON |

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `confirmar` | `No` | `Si` → ejecuta fases 2-5 |
| `modo` | `Completo` | `Solo Merge (retomar checkpoint)` → omite análisis, retoma desde backups existentes |
| `guardar_csv` | `Si` | Exporta CSV con PKs en overlap con valores distintos |
| `borrar_backups` | `No` | `Si` → **SOLO limpieza**: DROP tablas backup + borra checkpoint (no hace merge) |
| `delay_segundos` | `3` | Pausa entre tablas |
| `excluded_cols` | `process_date` | Columnas excluidas del hash de comparación |

---

### `12_all_sync_prd_to_qa.py` — Sync PRD Silver → QA Silver

**Dirección:** PRD → QA (dirección inversa a `11`)
**Objetivo:** Reemplazar QA con los datos de PRD. Útil para alinear QA con el estado más reciente del incremental de producción. Tras este script, QA tiene exactamente lo mismo que PRD.

**Fases:**

| Fase | Cuándo corre | Acción |
|---|---|---|
| 1. ANÁLISIS | Siempre | Count PRD y QA por tabla, delta PRD−QA. **Solo lectura.** |
| 2. SYNC tablas | Solo si `confirmar=Si` | `CREATE OR REPLACE TABLE qa_ref DEEP CLONE pr_ref` para las 33 tablas |
| 2b. SYNC checkpoint | Solo si `confirmar=Si` | DEEP CLONE `config.load_checkpoint` PRD→QA (y Bronze si existe) |
| 3. VALIDACIÓN | Solo si `confirmar=Si` | count_qa_post == count_pr por tabla |
| 4. INFORME | Siempre | HTML con KPIs, análisis pre-sync, resultado y validaciones |

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `confirmar` | `No` | `Si` → ejecuta fases 2-4 |
| `delay_segundos` | `3` | Pausa entre tablas |

**Notas:**
- Las tablas `backup_qa_*` / `backup_pr_*` creadas por `11` se preservan — no están en el catálogo de 33 y no se iteran.
- Si el checkpoint PRD (`pr_silver.config.load_checkpoint`) no existe, la fase 2b se omite con aviso.
- Un delta negativo en el análisis (QA tenía más filas que PRD) es válido y no bloquea el sync: se sobreescribe igualmente.

---

### `13_all_merge_bronze_qa_to_prd.py` — Merge Bronze QA → Bronze PRD

**Dirección:** Bronze QA → Bronze PRD
**Objetivo:** Consolidar Bronze entre entornos. A diferencia del merge Silver (`11`), Bronze **no tiene PK única global** → el merge es un **append puro** sin deduplicación. Genera backups DEEP CLONE en ambos lados antes de escribir.

**Fases:**

| Fase | Cuándo corre | Acción |
|---|---|---|
| 1. ANÁLISIS | Siempre | Count QA y PRD por tabla. **Solo lectura.** |
| 2. BACKUP | Solo si `confirmar=Si` | DEEP CLONE qa_bronze → backup_qa_{tabla} y pr_bronze → backup_pr_{tabla} (ambos en `qa_bronze_bgt`) |
| 3. CONSOLIDAR | Solo si `confirmar=Si` | `INSERT INTO pr_bronze SELECT * FROM qa_bronze` (si PRD no existe: `CREATE TABLE AS SELECT`) |
| 4. SINCRONIZAR | Solo si `confirmar=Si` | `CREATE OR REPLACE TABLE qa_bronze DEEP CLONE pr_bronze` (QA queda igual que PRD post-merge) |
| 5. VALIDACIÓN | Solo si `confirmar=Si` | count_pr_post == count_qa_post == count_pr_pre + count_qa |
| 6. INFORME | Siempre | HTML + checkpoint JSON |

**Widgets:**

| Widget | Default | Descripción |
|---|---|---|
| `dominio` | `valencia` | Dominio |
| `confirmar` | `No` | `Si` → ejecuta fases 2-6 |
| `borrar_backups` | `No` | `Si` → **SOLO limpieza**: DROP backups + borra checkpoint |
| `delay_segundos` | `3` | Pausa entre tablas |

---

## 7. Qué NO hace esta suite

- **No implementa Update_Log ni bounds incrementales.** Para eso usar `incremental/`.
- **No reprocesa ni reinserta registros faltantes.** Para eso usar `06_reprocesar_registros_faltantes.py` o `06_03_spark_version.py` en la raíz / `full/`.
- **No elimina registros sobrantes.** Para eso usar `07_eliminar_registros_sobrantes.py`.
- **No lee Bronze** en los notebooks de volumetría (01–10). Solo `13` toca Bronze.
- **No sustituye la suite `incremental/`** cuando se necesiten informes acotados a ventana dinámica.
- **`06_row_hash_compare`** es solo comparación de lectura — detecta diffs pero NO los corrige.

---

## 8. Adaptar para un único entorno

> Esta sección es para alguien que quiera usar la suite analizando **solo QA** o **solo PRD** en lugar del Silver unificado QA∪PRD.

La suite está diseñada y optimizada para el Silver unificado. Adaptarla para un único entorno requiere modificaciones manuales en varios puntos. **No es recomendable sin entender bien el impacto.**

### Si quieres analizar solo Silver QA

1. **`00_all_shared.py`** — `build_silver_unified_volumetria_queries`: eliminar la rama `pr_raw`, el `UNION ALL` y el `ROW_NUMBER`; sustituir `deduped` por `qa_raw` directamente.
2. **`00_all_shared.py`** — `build_silver_unified_with_clause`: misma simplificación (CTE única sin dedup).
3. **`00_all_shared.py`** — `build_silver_unified_full_rows_sql`: igual, suprimir rama PRD.
4. **`04_debug_tabla.py`** — el `WITH` de los Niveles C/A/B usa `build_silver_unified_with_clause`; si cambias la función, el debug cambia automáticamente.
5. **`03_html_report.py`** — cambiar la etiqueta `silver_unified_count` a `silver_qa_count` en el merge y en el HTML para no confundir al lector.
6. **`END_DATE`** — no necesita cambiar; el filtro `< '2026-04-01'` sigue siendo válido.
7. **`06_row_hash_compare.py`** y **`06_02`** — `build_silver_unified_full_rows_sql` es la fuente Silver; si la cambias en el shared, estos scripts se adaptan automáticamente.

### Si quieres analizar solo Silver PRD

1. Pasos 1-3 de arriba, pero usando `pr_raw` (con `silver_from_pr`) como CTE única en lugar de `qa_raw`.
2. Verificar permisos: el cluster desde el que corres debe tener acceso de lectura a `pr_silver_bgt_{dominio}`. Desde el workspace QA ya existe este acceso en solo lectura; desde un workspace PRD no habría problema.
3. `END_DATE` — puede no ser la fecha correcta para PRD si el incremental ya tiene datos más allá de `2026-04-01`. Revisar y actualizar la constante.

### Alternativa recomendada

Si el objetivo es analizar solo QA, considera usar la suite **`full/`** (mismas 33 tablas, shared module `00_qa_shared.py`, sin acceso a PRD). Si el objetivo es analizar solo PRD, considera la suite **`incremental/`** (con bounds dinámicos).
