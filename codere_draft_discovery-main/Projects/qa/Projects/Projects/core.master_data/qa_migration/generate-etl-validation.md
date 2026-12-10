---
description: Genera notebook de validación y debug manual de descuadres para un ETL de Databricks
---

# Workflow: Generar validación de ETL BGT

## Contexto del proyecto

Este proyecto migra datos de apuestas deportivas de **LHF (SQL Server)** a **Databricks Silver Staging**.
El proceso ETL escrito en Python/Databricks genera tablas intermedias `etl.aux_{DST_TABLE}_{step}` que luego se ensamblan en la tabla final.

El QA compara campo a campo entre:
- **Origen**: `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera` (LHF)
- **Destino**: `pr_silver_staging.bgt.bgt_sport_bet_ticket_{LICENSE}`

### Estructura de ficheros relevante

```
core.master_data/
├── src/python/silver_staging/bgt/
│   ├── bgt_sport_bet_ticket.py           ← ETL tickets (Databricks notebook)
│   └── bgt_sport_bet_transaction.py      ← ETL transactions (Databricks notebook)
├── qa_migration/
│   ├── qa_html_report_utils.py           ← Clase QaHtmlReport para HTML
│   ├── generate-etl-validation.md        ← Este fichero
│   └── staging/bgt/
│       ├── sport_bet_tickets/
│       │   ├── qa_bgt_bet_tickets.py     ← QA HTML report tickets
│       │   └── debug_numeric_fields.py   ← Debug manual tickets (referencia principal)
│       └── sport_bet_transactions/
│           ├── qa_bgt_bet_transactions.py ← QA HTML report transactions
│           └── debug_bet_transactions.py  ← Debug manual transactions (segunda referencia)
```

### Convenciones de nombrado

- Tablas ETL intermedias: `{DST_CATALOG}.etl.aux_{DST_TABLE}_{step_name}`
- `DST_TABLE` = `bgt_sport_bet_ticket_{LICENSE}` (ej: `bgt_sport_bet_ticket_madrid`)
- `T_SRC` = `pr_silver_bgt_{LICENSE}.{LICENSE}_bettingservice`
- Licencias: `victoria` (sistema=2), `valencia` (sistema=1), `madrid` (sistema=3)

---

## Input esperado del usuario

El usuario te pasará **uno o varios ficheros `.py`** en formato Databricks notebook que implementan un ETL. Pueden ser:
- Un único fichero completo (como `bgt_sport_bet_ticket.py`)
- Una carpeta con múltiples bloques `.py` que se ejecutan en orden

---

## Pasos del workflow

### 1. Leer y analizar el ETL

Lee el/los ficheros `.py` del ETL y extrae:

**1.1 Mapeo de campos origen → destino**
Busca el ensamblado final (`final_query` o `CREATE OR REPLACE TABLE ... final AS SELECT ...`) e identifica:
- Nombre del campo en destino (ej: `bet_ticket_number_selections`)
- De dónde viene (ej: `sltv.Selecciones` → tabla intermedia `selecciones_ticket`)
- Si tiene COALESCE/CASE WHEN → documéntalo como lógica de transformación

Ejemplo de mapeo esperado:
```
bet_ticket_x               ← iv.bet_ticket_x           (first_step)
bet_ticket_number_selections ← sltv.Selecciones         (selecciones_ticket)
bet_ticket_number_live     ← sltv.NumIsLive             (selecciones_ticket)
bet_ticket_number_not_live ← sltv.NumIsNotLive          (selecciones_ticket)
bet_ticket_number_lines    ← nlv.NumLineas              (num_lineas)
bet_ticket_number_sports   ← COALESCE(sptv.NumberSports,0) (sports_ticket)
```

**1.2 Por cada tabla intermedia, extrae:**
- Nombre del step (ej: `selecciones_ticket`)
- Tablas fuente involucradas (ej: `betticketadditionalinfos`, `sports_bgt_mapping`)
- Tipo de JOIN usado (INNER/LEFT) y clave de join
- Condiciones especiales (WHERE, filtros, ROW_NUMBER, etc.)
- Posibles causas de NULL o error (INNER JOIN que filtra → campo NULL en destino)

**1.3 Identifica quirks conocidos:**
- Campo `X`: LHF aplica fallback `CASE WHEN be_X=0 AND bd_X_Value!=0 THEN bd_X_Value`. Busca si el ETL lo aplica o no.
- INNER JOIN con tablas de mapping → posible filtrado silencioso de registros.
- `ROW_NUMBER()` en deduplicación → puede inflar o deflactar conteos.

---

### 2. Generar `debug_{nombre_tabla}.py`

Crea un fichero Python en formato Databricks notebook (con `# COMMAND ----------`) en la misma carpeta que el QA notebook.

**Antes de generarlo, lee `debug_numeric_fields.py` como plantilla de estilo.**

**Estructura obligatoria:**

```
# Databricks notebook source
# MAGIC %md  (título + tabla de campos cubiertos con su ETL step)

## ⚙️ Configuración
   LICENSE, SISTEMA, TICKET_ID  ← el usuario ya tiene los IDs que descuadran
   T_ORIG, T_DEST, T_ETL, T_SRC, T_MAP (si aplica)

## Por cada campo / grupo de campos con lógica propia → una sección ##
   Encabezado: "Campo X — ETL: `nombre_query` → `tabla_fuente` + JOIN `tabla_mapping`"
   Celda 1: consulta sobre tabla ETL intermedia para ese TICKET_ID
   Celda 2: consulta sobre tabla(s) fuente para ese TICKET_ID (dato crudo)
   Celda 3 (si aplica): consulta sobre tabla de mapping/catálogo para ese TICKET_ID

## 🔎 Ticket completo al final
   Ticket completo en origen (SELECT *)
   Ticket completo en destino (SELECT *)
   Todas las tablas ETL intermedias de un vistazo (una display por step)
```

**Reglas de estilo:**
- `TICKET_ID` se define en la celda de configuración — NO se redefine en cada sección
- No hay resúmenes globales ni búsquedas de "top tickets con diferencia" — el usuario ya sabe qué IDs investigar
- Cada celda de query termina con `.display()`
- El encabezado `# MAGIC %md` de cada sección menciona explícitamente el nombre de la query en el ETL (`first_step`, `SeleccionesTicket_query`, etc.) y la causa habitual de descuadre en un comentario inline
- Comentarios inline breves en el código explican qué implica cada resultado (ej: `# NULL → sport no catalogado`)

---

### 3. Adaptar `qa_{nombre}.py` para el HTML report

Lee el fichero `qa_bgt_bet_tickets.py` existente e identifica:
- El diccionario `_CAMPO_SQL` con los campos numéricos y sus nombres origen/destino
- La query principal `WITH m AS (...)` de sumatorios
- La query de muestras de descuadre

Si el ETL tiene campos nuevos que no están en `_CAMPO_SQL`, añádelos:
```python
"NombreCampoOrigen": ("NombreCampoOrigen", "nombre_campo_destino"),
```

Y añade la correspondiente línea en la query `WITH m AS (...)`:
```sql
CAST(tc.NombreCampoOrigen AS DECIMAL(38,6)) oN, CAST(v.nombre_campo_destino AS DECIMAL(38,6)) dN,
```
Y el `UNION ALL SELECT` correspondiente al final.

---

### 4. Output final esperado

Genera estos dos ficheros/modificaciones:

| Fichero | Ubicación | Propósito |
|---|---|---|
| `debug_{nombre_tabla}.py` | `qa_migration/staging/.../` | Debug manual interactivo, celda a celda |
| (modificación) `qa_{nombre}.py` | mismo directorio | Integración en HTML report automático |

---

## Quirks y errores conocidos por ETL

### `bgt_sports_bet_transactions`

**Join key correcto para QA**: únicamente `(t_TransactionsId, Sistema)` → `(transactions_id, src_system_id)`.
NO usar `a_NodesNr`, `CodProducto` ni `CodSubProducto` como claves de join porque:
- `subproduct_cd` en destino = `j_BalanceParam2` de `journalentries`, **no** `CodSubProducto` de `transaccionesps`. Son campos de naturaleza distinta y nunca coinciden en un join directo.
- El merge del ETL usa solo `["transactions_id", "src_system_id"]` — el join del QA debe alinearse con eso.

**Type mismatch `Sistema` vs `src_system_id`**: en `transaccionesps`, `Sistema` es **STRING** (`'1'`, `'2'`, `'3'`). En la tabla destino, `src_system_id` es **INT**. En joins correlacionados (`NOT EXISTS`) Spark SQL puede no castear implícitamente. Usar siempre `CAST(tc.Sistema AS INT) = v.src_system_id` en el `_join`.

**Origen del ETL ≠ origen del QA**:
- El QA compara `transaccionesps` (LHF raw) con la tabla destino silver_staging.
- El ETL lee de `silver_bgt_{LICENSE}.{LICENSE}_paymentservice.transactions` (intermedio), no de `transaccionesps` directamente.
- El ETL aplica filtros que reducen el volumen: `j.j_StatusNr = 100001`, `a.a_AccountNamesNr IN (3,4,9,10,23,11,25,2705,2704,102,105)`, `n.bgt_node_types_cd <> 102`, `n.is_test = false`. Los registros filtrados **no aparecerán en destino** y son descuadres esperados, no bugs.

**Desfase de fechas entre origen y destino**: `DiaHoraCreacionTransaccion` (origen, formato `YYYYMMDDHH` INT) y `transactions_local_creation_date` (destino, DATE) no son equivalentes exactos por conversión de zona horaria y offset de jornada de negocio (`offset_business_time`). Registros cerca del cambio de año/mes pueden caer en periodos distintos en cada lado.

---

### Patrón correcto para la query de volumetría

**❌ Patrón incorrecto** (produce falsos descuadres por desfase de fechas):
```sql
m AS (SELECT COUNT(*) c FROM T_ORIG tc
      INNER JOIN DST v ON {_join}
      WHERE {_orig_date} AND {_dest_date})   -- doble filtro: registros con fecha ligeramente distinta quedan fuera del match
SELECT orig - match solo_orig, dest - match solo_dest FROM o, d, m
```

**✅ Patrón correcto** (`NOT EXISTS` sin filtro de fecha del lado contrario):
```sql
so AS (SELECT COUNT(*) c FROM T_ORIG tc
       WHERE {_orig_date}
         AND NOT EXISTS (SELECT 1 FROM DST v WHERE {_join})),          -- sin _dest_date
sd AS (SELECT COUNT(*) c FROM DST v
       WHERE {_dest_date}
         AND NOT EXISTS (SELECT 1 FROM T_ORIG tc WHERE {_join} AND tc.Sistema='{s}')),  -- sin _orig_date
SELECT orig, dest, orig-so.c match, so.c solo_orig, sd.c solo_dest FROM o, d, so, sd
```

Este mismo criterio aplica a los `NOT EXISTS` de los tests de nodos (4, 4b, 5, 5b): el subquery de existencia **no debe llevar filtro de fecha del lado contrario**.

---

## Ejemplos de referencia

Lee siempre estos ficheros antes de generar cualquier cosa para mantener consistencia de estilo:

| Rol | Fichero |
|---|---|
| **Plantilla debug (principal)** | `qa_migration/staging/bgt/sport_bet_tickets/debug_numeric_fields.py` |
| **Segunda referencia debug** | `qa_migration/staging/bgt/sport_bet_transactions/debug_bet_transactions.py` |
| **Plantilla QA HTML (tickets)** | `qa_migration/staging/bgt/sport_bet_tickets/qa_bgt_bet_tickets.py` |
| **Segunda referencia QA HTML** | `qa_migration/staging/bgt/sport_bet_transactions/qa_bgt_bet_transactions.py` |
| **ETL tickets** | `src/python/silver_staging/bgt/bgt_sport_bet_ticket.py` |
| **Utils HTML** | `qa_migration/qa_html_report_utils.py` |
