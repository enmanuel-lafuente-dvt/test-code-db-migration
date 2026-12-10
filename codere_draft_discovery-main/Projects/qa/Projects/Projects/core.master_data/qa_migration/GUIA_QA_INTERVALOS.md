# Guía: Cambio de intervalos anuales a mensuales + pausa entre intervalos en scripts QA

> **Propósito:** Cualquier IA que lea este documento debe ser capaz de aplicar tres grupos de cambios a cualquier script QA de migración que use el patrón de `intervalos` anuales con `QaHtmlReport`:
> 1. **Convertir la generación de intervalos de anual a mensual** para reducir la carga por query.
> 2. **Añadir una pausa configurable** después de cada intervalo para dejar descansar el cluster de Databricks y el servidor SQL Server origen.
> 3. **Optimizar las queries** mediante tablas temporales mensuales en Delta y combinación de queries duplicadas.

---

## 1. Razonamiento técnico

### 1.1. Por qué mensual en vez de anual

Los scripts QA ejecutan 6+ queries pesadas por intervalo (volumetría con LEFT ANTI JOIN, sumatorios, hash comparativo SHA-256 sobre todos los campos mapeados, etc.). Cuando el intervalo es anual, cada query procesa **un año entero de datos** de golpe. Esto satura:

- **El servidor SQL Server origen (LHF)** — las queries `LEFT ANTI JOIN` y `NOT EXISTS` contra tablas LHF son muy costosas a nivel de I/O y CPU.
- **El cluster de Databricks** — los joins y agregaciones sobre volúmenes anuales pueden causar spills a disco y timeouts.

Con intervalos mensuales, cada iteración del `for` procesa **un solo mes**. Las queries son mucho más ligeras, el servidor respira entre iteraciones (especialmente con la pausa), y si el notebook cae a mitad de la ejecución, el checkpoint ya tiene guardados los meses completados.

### 1.2. Por qué la pausa

La infraestructura de origen (SQL Server LHF) y en ocasiones el propio cluster de Databricks tienen recursos limitados. Ejecutar 50+ intervalos mensuales sin pausa puede saturarlos igual que los intervalos anuales. La pausa de 60s (configurable) después de cada intervalo da tiempo a que:

- Se liberen conexiones del pool de SQL Server.
- Se libere memoria cache del cluster.
- El checkpoint se persista correctamente (la pausa va **después** de `cerrar_intervalo()`, que es donde se guarda el `.pkl`).

### 1.3. Por qué la pausa va después del checkpoint

El método `cerrar_intervalo()` de `QaHtmlReport` llama internamente a `_save_checkpoint()`, que serializa el estado con `pickle` y lo escribe a disco. La pausa se inserta **después** de `cerrar_intervalo()`, por lo que si el notebook cae durante la pausa, el intervalo ya está persistido. Al relanzar, el `for` detecta el intervalo en `get_completed_intervals()` y lo salta.

### 1.4. Por qué tablas temporales en Delta

Sin tablas temporales, cada una de las 10+ queries del intervalo escanea las tablas origen y destino completas con el mismo filtro de fecha. Eso significa **20+ viajes a SQL Server** por intervalo, cada uno con un scan completo de la tabla LHF.

Con tablas temporales, al inicio de cada intervalo se hace **un único `CREATE OR REPLACE TABLE`** por tabla que copia el mes de datos a una tabla Delta en Databricks. Todas las queries posteriores trabajan sobre esas tablas locales. Beneficios:

- **Una sola lectura a SQL Server** por tabla por intervalo (en vez de 10+).
- Los joins y agregaciones se hacen en Delta (local a Databricks), sin I/O remoto.
- El `LEFT ANTI JOIN` y `NOT EXISTS` operan sobre un volumen mucho menor.
- Al final del intervalo se hace `DROP TABLE IF EXISTS` para no acumular basura.

### 1.5. Por qué combinar las queries 6 y 6b

Las queries 6 (hash comparativo agregado) y 6b (muestra de tickets con hash distinto) calculan **exactamente el mismo SHA-256** sobre los mismos campos y las mismas filas. Sin optimización, Spark calcula los hashes dos veces. Con la optimización:

1. Se materializa el DataFrame con los hashes una sola vez y se registra como `v_matched`.
2. La query 6 hace un agregado sobre `v_matched`.
3. La query 6b filtra `v_matched` por `hash_origen != hash_destino`.
4. Se hace `unpersist()` al final para liberar memoria.

---

## 2. Patrón genérico

Cualquier script QA de migración en este repositorio sigue esta estructura:

```
1. Configuración (T_ORIG, T_DEST, PKs, FI_GLOBAL, FF_GLOBAL, _BASE_PATH, _PAUSA_SEG)
2. Generación de intervalos  ← CAMBIO 1: anual → mensual
3. Configuración de checkpoint (QaHtmlReport.from_checkpoint / set_checkpoint)
4. Bucle for sobre intervalos:
   a. Saltar si ya completado
   b. Materializar tablas temporales Delta  ← CAMBIO 3: CREATE OR REPLACE TABLE
   c. Queries de validación sobre tablas temporales (volumetría, sumatorios, duplicados, nodos, hash)
   d. Combinar queries 6+6b con temp view  ← CAMBIO 4: evitar recalcular SHA-256
   e. reporte.cerrar_intervalo()  ← CAMBIO 2: añadir pausa después
   f. DROP TABLE de las tablas temporales  ← CAMBIO 5: limpieza
5. Guardar y previsualizar informe HTML
```

### 2.1. Identificar el bloque a cambiar

El bloque de generación de intervalos anuales tiene esta forma característica:

```python
intervalos = []
for y in range(int(FI_GLOBAL[:4]), int(FF_GLOBAL[:4]) + 1):
    start = f"{y}-01-01"
    end   = f"{y + 1}-01-01"
    if end > FF_GLOBAL:
        end = FF_GLOBAL
    if start < FF_GLOBAL:
        intervalos.append((start, end))
```

**Señales para identificarlo:**
- Variable `intervalos` asignada con `= []`
- Bucle `for y in range(...)` que extrae los 4 primeros caracteres de `FI_GLOBAL` y `FF_GLOBAL` (el año)
- Construcción de strings `f"{y}-01-01"` y `f"{y + 1}-01-01"`
- Condiciones `if end > FF_GLOBAL` y `if start < FF_GLOBAL`

### 2.2. Identificar dónde insertar la pausa

Buscar la línea `reporte.cerrar_intervalo()` que está **dentro del bucle `for`** (no confundir con otras llamadas a métodos de `reporte`). Es la última línea del cuerpo del `for`, justo antes del cierre del bloque o del `# COMMAND ----------` que separa la sección de pruebas de la sección de generación del informe.

### 2.3. Identificar las queries que usan {T_ORIG} y {T_DEST}

Todas las queries dentro del `for` usan `{T_ORIG}` y `{T_DEST}` como nombres de tabla. Hay que reemplazarlas por las variables `{_T_ORIG_TMP}` y `{_T_DEST_TMP}` que apuntan a las tablas temporales. Buscar todas las ocurrencias de `{T_ORIG}` y `{T_DEST}` dentro del `for` y reemplazarlas.

### 2.4. Identificar las queries 6 y 6b (hash comparativo)

Buscar dos bloques `spark.sql(f"""` consecutivos que:
- Calculan `sha2(concat_ws('|', ...), 256)` sobre los mismos campos.
- Hacen `INNER JOIN` entre origen y destino con el mismo `_join`.
- La primera (query 6) hace un `COUNT`/`SUM` agregado.
- La segunda (query 6b) selecciona filas individuales con `WHERE hash_origen != hash_destino`.

Ambas comparten la CTE `matched` con el mismo cálculo de hash. Ese es el bloque a combinar.

---

## 3. Cambios exactos (before/after)

### 3.1. CAMBIO 1: Intervalos anuales → mensuales

#### BEFORE (anual)

```python
intervalos = []
for y in range(int(FI_GLOBAL[:4]), int(FF_GLOBAL[:4]) + 1):
    start = f"{y}-01-01"
    end   = f"{y + 1}-01-01"
    if end > FF_GLOBAL:
        end = FF_GLOBAL
    if start < FF_GLOBAL:
        intervalos.append((start, end))
```

#### AFTER (mensual)

```python
from datetime import datetime as _dt

intervalos = []
_start = _dt.strptime(FI_GLOBAL, '%Y-%m-%d')
_end   = _dt.strptime(FF_GLOBAL, '%Y-%m-%d')
_cur   = _start.replace(day=1)
while _cur < _end:
    _next = _cur.replace(year=_cur.year + 1, month=1) if _cur.month == 12 else _cur.replace(month=_cur.month + 1)
    _fi = max(_cur, _start).strftime('%Y-%m-%d')
    _ff = min(_next, _end).strftime('%Y-%m-%d')
    intervalos.append((_fi, _ff))
    _cur = _next
```

#### Cómo funciona el código mensual

1. Parsea `FI_GLOBAL` y `FF_GLOBAL` como fechas (`_start`, `_end`).
2. Empieza en el primer día del mes de `FI_GLOBAL` (`_cur = _start.replace(day=1)`).
3. Avanza mes a mes: si es diciembre, salta a enero del año siguiente; si no, incrementa el mes.
4. El primer intervalo respeta `FI_GLOBAL` real (ej: `2022-02-10 → 2022-03-01`, no `2022-02-01`).
5. El último intervalo se trunca a `FF_GLOBAL` (ej: `2026-06-01 → 2026-06-20`).
6. Cada tupla `(fi, ff)` se añade a `intervalos` con el mismo formato que el código anual: strings `'YYYY-MM-DD'`.

### 3.2. CAMBIO 2: Añadir variable de pausa configurable

#### BEFORE (sin variable de pausa)

La sección de configuración del script NO tiene ninguna variable de pausa.

#### AFTER

Añadir la variable `_PAUSA_SEG` en la sección de configuración, junto a `FI_GLOBAL` / `FF_GLOBAL` / `_BASE_PATH`:

```python
FI_GLOBAL  = "2022-02-10"
FF_GLOBAL  = "2026-06-20"
_BASE_PATH = "/Workspace/Users/..."
_PAUSA_SEG = 60
```

### 3.3. CAMBIO 3: Insertar la pausa después de cerrar_intervalo

#### BEFORE

```python
    reporte.cerrar_intervalo()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML
```

#### AFTER

```python
    reporte.cerrar_intervalo()
    print(f"    ⏸️ Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    time.sleep(_PAUSA_SEG)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML
```

**Notas:**
- `time` es un módulo de la librería estándar de Python, no requiere import en Databricks notebooks (ya está disponible en el entorno).
- El `print` usa f-string con `_PAUSA_SEG` para que el log muestre la duración real.
- La pausa va **después** de `cerrar_intervalo()`, nunca antes.

### 3.4. CAMBIO 4: Tablas temporales mensuales en Delta

#### BEFORE (queries directas a SQL Server)

El bucle `for` empieza directamente con las variables de fecha y las queries usan `{T_ORIG}` y `{T_DEST}`:

```python
for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Intervalo {fi} → {ff} ya completado — saltando")
        continue
    print(f"\n{'='*70}\nINTERVALO: {fi} → {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    _orig_date = f"o.{LHF_DATE_COL} >= '{fi}' AND o.{LHF_DATE_COL} < '{ff}'"
    _dest_date = f"d.{DEST_DATE_COL} >= '{fi}' AND d.{DEST_DATE_COL} < '{ff}'"
    # ... queries usan {T_ORIG} y {T_DEST} directamente ...
```

#### AFTER (tablas temporales + queries sobre Delta)

```python
spark.sql("CREATE SCHEMA IF NOT EXISTS qa_silver_staging.etl")

for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Intervalo {fi} → {ff} ya completado — saltando")
        continue
    print(f"\n{'='*70}\nINTERVALO: {fi} → {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    _ym = fi[:7].replace("-", "_")
    _T_ORIG_TMP = f"qa_silver_staging.etl.qa_<nombre_tabla>_lhf_{_ym}"
    _T_DEST_TMP = f"qa_silver_staging.etl.qa_<nombre_tabla>_dbx_{_ym}"
    print(f"    Materializando tablas temporales...")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_ORIG_TMP} AS SELECT * FROM {T_ORIG} WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_DEST_TMP} AS SELECT * FROM {T_DEST} WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'")

    _orig_date = f"o.{LHF_DATE_COL} >= '{fi}' AND o.{LHF_DATE_COL} < '{ff}'"
    _dest_date = f"d.{DEST_DATE_COL} >= '{fi}' AND d.{DEST_DATE_COL} < '{ff}'"
    # ... queries usan {_T_ORIG_TMP} y {_T_DEST_TMP} ...
```

**Reglas para el nombre de la tabla temporal:**
- Schema fijo: `qa_silver_staging.etl`
- Formato: `qa_<nombre_tabla>_lhf_<YYYY_MM>` para origen, `qa_<nombre_tabla>_dbx_<YYYY_MM>` para destino
- `_ym` se extrae de `fi[:7].replace("-", "_")` (ej: `2022-02-10` → `2022_02`)
- El prefijo `qa_` es fijo. Si se necesita cambiar el entorno, se modifica manualmente.

#### Reemplazo masivo de {T_ORIG} y {T_DEST}

Dentro del bucle `for`, **todas** las ocurrencias de `{T_ORIG}` deben reemplazarse por `{_T_ORIG_TMP}` y todas las de `{T_DEST}` por `{_T_DEST_TMP}`. Esto se puede hacer con `replace_all` en un edit.

**Importante:** El `replace_all` solo debe afectar al contenido del `for`. Las variables `T_ORIG` y `T_DEST` originales se mantienen en la sección de configuración y se usan en el `CREATE OR REPLACE TABLE`.

### 3.5. CAMBIO 5: Combinar queries 6 y 6b (hash comparativo)

#### BEFORE (dos queries separadas que recalculan SHA-256)

```python
    # --- 6. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
    print("    6. Hash comparativo")
    _hash_origen_expr = ",\n                        ".join([
        f"coalesce(cast(o.`{lhf_col}` as string), '')" for lhf_col, _ in CAMPOS_HASH
    ])
    _hash_dest_expr = ",\n                        ".join([
        f"coalesce(cast(d.`{dest_col}` as string), '')" for _, dest_col in CAMPOS_HASH
    ])

    df6 = spark.sql(f"""
        WITH matched AS (
            SELECT
                sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
                sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
            FROM {_T_ORIG_TMP} o
            INNER JOIN {_T_DEST_TMP} d ON {_join}
            WHERE {_orig_date} AND {_dest_date}
        )
        SELECT '{_LIC}' licencia, '{fi}' fi, '{ff}' ff,
               COUNT(1) total_pks,
               SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
               SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto,
               ROUND(SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(1), 0), 2) pct_discrepancia
        FROM matched""")
    display(df6)
    reporte.add_hash(_LIC, df6)

    # --- 6b. MUESTRA TICKETS CON HASH DISTINTO (max 50) ---
    print("    6b. Muestra tickets hash distinto")
    df6b = spark.sql(f"""
        WITH matched AS (
            SELECT o.{PK_ORIG} id_ticket,
                   o.CustBetId,
                   o.Username,
                   sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
                   sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
            FROM {_T_ORIG_TMP} o
            INNER JOIN {_T_DEST_TMP} d ON {_join}
            WHERE {_orig_date} AND {_dest_date}
        )
        SELECT id_ticket, CustBetId, Username, hash_origen, hash_destino
        FROM matched
        WHERE hash_origen != hash_destino
        ORDER BY id_ticket
        LIMIT 50""")
    display(df6b)
    reporte.add_hash_muestra(_LIC, df6b)
```

#### AFTER (una sola materialización + temp view reutilizada)

```python
    # --- 6. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
    print("    6. Hash comparativo")
    _hash_origen_expr = ",\n                        ".join([
        f"coalesce(cast(o.`{lhf_col}` as string), '')" for lhf_col, _ in CAMPOS_HASH
    ])
    _hash_dest_expr = ",\n                        ".join([
        f"coalesce(cast(d.`{dest_col}` as string), '')" for _, dest_col in CAMPOS_HASH
    ])

    df6_matched = spark.sql(f"""
        SELECT o.{PK_ORIG} id_ticket,
               o.CustBetId,
               o.Username,
               sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
               sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
        FROM {_T_ORIG_TMP} o
        INNER JOIN {_T_DEST_TMP} d ON {_join}
        WHERE {_orig_date} AND {_dest_date}
    """)
    df6_matched.cache()
    df6_matched.createOrReplaceTempView("v_matched")

    df6 = spark.sql(f"""
        SELECT '{_LIC}' licencia, '{fi}' fi, '{ff}' ff,
               COUNT(1) total_pks,
               SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
               SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto,
               ROUND(SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(1), 0), 2) pct_discrepancia
        FROM v_matched""")
    display(df6)
    reporte.add_hash(_LIC, df6)

    # --- 6b. MUESTRA TICKETS CON HASH DISTINTO (max 50) ---
    print("    6b. Muestra tickets hash distinto")
    df6b = spark.sql("""
        SELECT id_ticket, CustBetId, Username, hash_origen, hash_destino
        FROM v_matched
        WHERE hash_origen != hash_destino
        ORDER BY id_ticket
        LIMIT 50""")
    display(df6b)
    reporte.add_hash_muestra(_LIC, df6b)
    df6_matched.unpersist()
```

**Notas:**
- Los campos `id_ticket`, `CustBetId`, `Username` pueden variar según el script. En leg_tickets son `IdTicket`, `BetSlipId`, `LegNumber`, `PartNumber`, `CustBetId`, `Username`.
- La temp view `v_matched` es local a la sesión de Spark, no persiste entre intervalos.
- `df6_matched.cache()` materializa el DataFrame en memoria. `df6_matched.unpersist()` lo libera después de usarlo.
- Si el script tiene `pct_discrepancia` en la query 6, mantenerlo en el AFTER.

### 3.6. CAMBIO 6: DROP TABLE al final del intervalo

#### BEFORE

```python
    reporte.cerrar_intervalo()
    print(f"    ⏸️ Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    time.sleep(_PAUSA_SEG)
```

#### AFTER

```python
    reporte.cerrar_intervalo()
    print(f"    ⏸️ Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    time.sleep(_PAUSA_SEG)
    spark.sql(f"DROP TABLE IF EXISTS {_T_ORIG_TMP}")
    spark.sql(f"DROP TABLE IF EXISTS {_T_DEST_TMP}")
```

El `DROP TABLE` va **después** de la pausa, para que las tablas temporales estén disponibles durante todo el intervalo (incluyendo el checkpoint). El orden es: cerrar_intervalo → pausa → DROP.

---

## 4. Gestión de checkpoints

### 4.1. El problema al cambiar de anual a mensual

El sistema de checkpoint guarda los intervalos completados como tuplas `(fi, ff)` en un archivo `.pkl`. Al cambiar de anual a mensual:

- Los intervalos anteriores eran tuplas como `("2022-01-01", "2023-01-01")` (anuales).
- Los nuevos intervalos son tuplas como `("2022-02-10", "2022-03-01")` (mensuales).
- **Las tuplas no coinciden**, así que `get_completed_intervals()` no encontrará coincidencias y **todos los intervalos se re-ejecutarán** desde cero.

### 4.2. Solución: borrar el checkpoint anterior

Antes de relanzar el notebook con los cambios aplicados, borrar el archivo `.pkl` del checkpoint. El path del checkpoint se define con:

```python
_CKPT_PATH = f"{_BASE_PATH}/checkpoint_<nombre_tabla>.pkl"
```

Opciones para borrarlo:

**Opción A — Desde una celda del notebook Databricks:**
```python
import os
if os.path.exists(_CKPT_PATH):
    os.remove(_CKPT_PATH)
    print(f"Checkpoint eliminado: {_CKPT_PATH}")
```

**Opción B — Usando el método de QaHtmlReport:**
```python
reporte.reset_checkpoint(_CKPT_PATH)
```

**Opción C — Manualmente desde el filesystem:**
Borrar el archivo `.pkl` directamente del Workspace/DBFS.

### 4.3. Comportamiento del checkpoint durante la ejecución

El método `cerrar_intervalo()` de `QaHtmlReport` guarda el checkpoint **al final de cada intervalo**, no al final del notebook:

```python
def cerrar_intervalo(self):
    self._sections.append((self._cur_fi, self._cur_ff, list(self._cur_blocks)))
    self._completed_intervals.add((self._cur_fi, self._cur_ff))
    self._cur_blocks = []
    if self._ckpt_path:
        self._save_checkpoint()
```

Esto significa que:
- Si el notebook cae en el mes 7, los meses 1-6 ya están guardados en el `.pkl`.
- Al relanzar, `from_checkpoint()` carga los intervalos completados y el `for` los salta automáticamente.
- La pausa de 60s se inserta **después** del guardado, por lo que un crash durante la pausa no pierde datos.

---

## 5. Checklist paso a paso para aplicar los cambios

Aplicar estos pasos en orden a cualquier script QA que use el patrón de intervalos anuales:

- [ ] **Paso 1:** Localizar el bloque de generación de intervalos anuales (buscar `for y in range(int(FI_GLOBAL[:4])`).
- [ ] **Paso 2:** Reemplazar el bloque anual por el bloque mensual (sección 3.1 AFTER).
- [ ] **Paso 3:** Localizar la sección de configuración donde se definen `FI_GLOBAL`, `FF_GLOBAL`, `_BASE_PATH`.
- [ ] **Paso 4:** Añadir la variable `_PAUSA_SEG = 60` en esa sección (sección 3.2 AFTER).
- [ ] **Paso 5:** Añadir `spark.sql("CREATE SCHEMA IF NOT EXISTS qa_silver_staging.etl")` antes del bucle `for` (sección 3.4 AFTER).
- [ ] **Paso 6:** Dentro del `for`, después de `reporte.add_intervalo_inicio(fi, ff)`, añadir la materialización de tablas temporales (sección 3.4 AFTER).
- [ ] **Paso 7:** Reemplazar todas las ocurrencias de `{T_ORIG}` por `{_T_ORIG_TMP}` y `{T_DEST}` por `{_T_DEST_TMP}` dentro del `for` (sección 3.4).
- [ ] **Paso 8:** Combinar las queries 6 y 6b en una sola materialización con temp view `v_matched` (sección 3.5 AFTER).
- [ ] **Paso 9:** Localizar la línea `reporte.cerrar_intervalo()` dentro del bucle `for`.
- [ ] **Paso 10:** Insertar el `print` + `time.sleep(_PAUSA_SEG)` + `DROP TABLE` inmediatamente después (sección 3.3 + 3.6 AFTER).
- [ ] **Paso 11:** Verificar que `time.sleep` no se inserta en ningún otro sitio (solo después de `cerrar_intervalo()` dentro del `for`).
- [ ] **Paso 12:** Borrar el checkpoint `.pkl` anterior (sección 4.2).
- [ ] **Paso 13:** Ejecutar el notebook y verificar que el log muestra los intervalos mensuales, la materialización de tablas temporales y las pausas.

---

## 6. Scripts donde ya se ha aplicado

| Script | Ruta | Intervalos mensuales | Pausa | Tablas temporales | Query 6+6b combinada | Fecha aplicación |
|--------|------|----------------------|-------|-------------------|---------------------|------------------|
| qa_playtech_sport_bet_tickets_mx.py | `qa_migration/staging/playtech/playtech_sport_bet_tickets/` | ✅ | ✅ | ✅ | ✅ | 2026-07-09 |
| qa_playtech_sport_bet_leg_tickets_mx.py | `qa_migration/staging/playtech/playtech_sport_bet_leg_tickets/` | ✅ | ✅ | ✅ | ✅ | 2026-07-09 |
| qa_playtech_sport_bet_transactions_mx.py | `qa_migration/staging/playtech/playtech_sport_bet_transactions/` | ✅ | ✅ | ✅ | ✅ | 2026-07-09 |
| qa_bgt_sports_bet_leg_tickets.py | `qa_migration/staging/bgt/sport_bet_leg_tickets/` | ✅ | ✅ | ✅ | ✅ | 2026-07-10 |
| qa_bgt_sports_bet_leg_transactions.py | `qa_migration/staging/bgt/sport_bet_leg_transactions/` | ✅ | ✅ | ✅ | ✅ | 2026-07-10 (+ fix: comparación contra tabla ESPERADA en vez de LHF) |

---

## 7. Ejemplo de impacto

Con `FI_GLOBAL = "2022-02-10"` y `FF_GLOBAL = "2026-06-20"`:

| Modo | Nº intervalos | Volumen por query | Lecturas a SQL Server por intervalo | Tiempo total estimado (con pausa 60s) |
|------|---------------|-------------------|--------------------------------------|---------------------------------------|
| Anual, sin optimizar | 5 | ~1 año completo | 20+ (una por query) | ~0 min extra |
| Mensual, sin optimizar | ~53 | ~1 mes | 20+ (una por query) | ~53 min extra (pausas) |
| Mensual, optimizado | ~53 | ~1 mes | **2** (una por tabla temporal) | ~53 min extra (pausas) |

El tiempo total es mayor por las pausas, pero cada query individual es mucho más ligera y el servidor no se satura. Con las tablas temporales, además, SQL Server solo se golpea **2 veces por intervalo** (una para origen, una para destino) en vez de 20+. El trade-off es deliberado: priorizar estabilidad sobre velocidad.
