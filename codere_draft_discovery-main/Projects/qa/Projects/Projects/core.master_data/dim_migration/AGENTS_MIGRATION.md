# Contexto de Migración: LHF → Databricks

## 1. Propósito del Proyecto

`core.master_data` es el repositorio de migración de datos del dominio de negocio de Codere. Contiene:

- **Scripts de migración ONE-TIME** (`dim_migration/`): Migran datos desde Lakehouse Federation (LHF) a Databricks.
- **Scripts ETL incrementales** (`src/python/gold_products/`): Procesos que se ejecutan de forma recurrente para mantener las tablas Gold actualizadas.
- **Tablas de referencia**: `dim_mapping.md` con el mapeo detallado campo a campo entre origen y destino.

### Arquitectura

```
LHF (Lakehouse Federation)          Databricks
─────────────────────               ──────────────
pr_lhf_*.dimensiones.*    →  gold_products.*
pr_lhf_esazstgaadd_*.dimensiones.*  →  gold_products.*
```

Las tablas destino se organizan en schemas:
- `gold_products.sportbook` — dimensiones y hechos de apuestas deportivas
- `gold_products.online` — dimensiones de canal online
- `gold_products.statics` — dimensiones estaticas

---

## 2. Estructura del Repositorio

```
core.master_data/
├── dim_migration/
│   ├── dimension_mapping.md          ← Mapeo maestro campo a campo (35 tablas)
│   └── migration_XX_<tabla>.py       ← Scripts de migración ONE-TIME
├── src/python/
│   ├── constants.py                  ← Constantes compartidas (ENV, CATALOG_PREFIX, paths)
│   ├── gold_products/
│   │   ├── dim/                      ← Dimensiones Gold (raíz + subcarpetas)
│   │   │   ├── online/               ← Dimensiones schema online
│   │   │   └── statics/              ← Dimensiones estáticas
│   │   └── fact/                     ← Tablas hecho
│   └── silver_staging/               ← Capa intermedia de staging
├── config/
├── resources/
├── workflows/
└── README.md
```

---

## 3. Catálogos LHF (Lakehouse Federation)

### Catálogo 1: `pr_lhf_bitabular_database_windows_net_coderebi`

| Tabla Origen | Tabla Destino | Schema | Estado | Archivo .py |
|---|---|---|---|---|
| `dimensiones.geografia` | `dim_geography` | sportbook | ✅ | `migration_01_geography.py` |
| `dimensiones.partner` | `dim_license` | sportbook | ✅ | `migration_02_license.py` |
| `dimensiones.sala` | `dim_hall` | sportbook | ✅ | `migration_03_hall.py` |
| `dimensiones.sistema` | `dim_systems` | sportbook | ✅ | `migration_04_systems.py` |
| `dimensiones.terminal` | `dim_terminals` | sportbook | ✅ | `migration_05_terminals.py` |
| `dimensiones.Contacto` | `dim_customer` | online | ✅ | `migration_06_customer.py` |
| `dimensiones.ContactosMexos` | `dim_customer_mexos` | online | ✅ | `migration_07_customer_mexos.py` |
| `dimensiones.gestoronline` | `dim_managers_online` | online | ✅ | `migration_09_managers_online.py` |
| `dimensiones.juegosslots` | `dim_casino_games` | online | ✅ | `migration_10_casino_games.py` |
| `dimensiones.MedioCobro` | `dim_withdraw_method` | online | ✅ | `migration_11_withdraw_method.py` |
| `dimensiones.MedioDeposito` | `dim_deposit_method` | online | ✅ | `migration_12_deposit_method.py` |
| `dimensiones.Producto` | `dim_bet_feed` | online | ✅ | `migration_13_bet_feed.py` |
| `dimensiones.ProveedorDinero` | `dim_payment_provider` | online | ✅ | `migration_14_payment_provider.py` |
| `dimensiones.ProveedorSlots` | `dim_casino_game_providers` | online | ✅ | `migration_15_casino_game_providers.py` |
| `dimensiones.sociedad` | `dim_partnership` | sportbook | ✅ | `migration_16_partnership.py` |
| `dimensiones.socio` | `dim_thirdparties` | sportbook | ✅ | `migration_17_thirdparties.py` |
| `dimensiones.nodos` | `dim_nodes` | sportbook | ✅ | `migration_18_nodes.py` |
| `dimensiones.estadocobrodeposito` | `dim_transaction_status` | statics | ✅ | `migration_19_transaction_status.py` |
| `dimensiones.dispositivoonline` | `dim_online_device` | statics | ✅ | `migration_20_online_device.py` |
| `dimensiones.usuarioris` | `dim_ris_users` | sportbook | ✅ | `migration_21_ris_users.py` |
| `dimensiones.promocion` | `dim_promotion` | sportbook | ✅ | `migration_22_promotion.py` |
| `[Anotaciones GenBet]` | `annotations_genbet` | sportbook | ✅ | `migration_23_annotations_genbet.py` |
| `dimensiones.tarjeta` | `dim_customercard` | sportbook | ✅ | `migration_24_customercard.py` |
| `nodo_tarjeta` | `aux_node_customercard` | sportbook | ✅ | `migration_25_aux_node_customercard.py` |
| `stg.segmentostraderssalas` | `segment_traders_hall` | sportbook | ✅ | `migration_26_segment_traders_hall.py` |

### Catálogo 2: `pr_lhf_esazstgaadd_coderepbs_stg`

| Tabla Origen | Tabla Destino | Schema | Estado | Archivo .py |
|---|---|---|---|---|
| `dimensiones.games` | `dim_games` | sportbook | ✅ | `migration_27_games.py` |
| `dimensiones.grupomercado` | `dim_group_market` | sportbook | ✅ | `migration_28_group_market.py` |
| `dimensiones.resultados` | `dim_results` | sportbook | ✅ | `migration_29_results.py` |
| `dimensiones.ligas` | `dim_league` | sportbook | ✅ | `migration_30_league.py` |
| `dimensiones.deportes` | `dim_sports` | sportbook | ✅ | `migration_31_sports.py` |
| `dimensiones.deportes_eventos` | `dim_sports_event` | sportbook | ✅ | `migration_32_sports_event.py` |
| `dimensiones.eventos_resultados` | `dim_events_results` | sportbook | ✅ | `migration_33_events_results.py` |
| `dimensiones.eventos` | `dim_events` | sportbook | ✅ | `migration_34_events.py` |
| `dimensiones.paises` | `dim_country` | sportbook | ✅ | `migration_35_country.py` |
| `dimensiones.grupospais` | `dim_group_country` | sportbook | ✅ | `migration_37_group_country.py` |

> **Nota:** `dim_sports` (online) en `gold_products.online` usa `silver_staging.bgt.sports_bgt_mapping` como origen. Es un proceso incremental diferente, no una migracion LHF.

---

## 4. ¿Qué es `dimension_mapping.md`?

Es el archivo maestro que documenta el mapeo detallado **campo por campo** entre las tablas origen en LHF y las tablas destino en Databricks.

Cada sección del archivo contiene:
- **Tabla Origen (Legacy):** Tabla completa en LHF (catalogo.schema.tabla)
- **Tabla Destino (Nuevo):** Tabla destino en Databricks
- **Campo Origen:** Campo en la tabla LHF
- **Campo Destino:** Campo en la tabla destino
- **Notas:** Observaciones sobre transformaciones, eliminaciones, duplicados, etc.

### Reglas de mapeo importantes

| Regla | Descripción |
|---|---|
| `FechaUtcCarga` | Se mapea a `fecha_utc_carga` (se mantiene el campo original) |
| `HASH_CODE_TYPE1` | Se mapea a `hash_code` (sustituido por common library en algunos casos) |
| `insert_date` / `update_date` | Se añaden automáticamente por `add_audit_columns()` de common library |
| `—` con nota **ELIMINAR** | Campo no se migra, debe eliminarse del dataframe |
| **Duplicado** | Dos campos origen mapean al mismo campo destino |

---

## 5. Patrón de Migración

Cada script de migración (`migration_XX_<tabla>.py`) sigue este patrón. El ejemplo de referencia es `migration_11_withdraw_method.py`.

### Estructura del notebook

| Celda | Contenido |
|---|---|
| Header | Descripción del mapeo, origen, destino, tipo, merge keys |
| Includes | Imports necesarios |
| Constants | `# MAGIC %run` para cargar constantes compartidas |
| Parameters | SRC, DST, COLUMN_MAPPING, LST_KEY |
| Logs | Configuración de logs |
| CELL 1 | Leer datos desde LHF + display de muestra |
| CELL 2 | Crear tabla destino si no existe |
| CELL 3 | Mapear columnas con COLUMN_MAPPING + type cast |
| CELL 3.5 | **Eliminar campos marcados como ELIMINAR** (comentado) |
| CELL 4 | INSERT directo preservando IDs originales |
| CELL 6 | Validación post-migración |

### Snippet 1: Column Mapping

```python
# Mapeo: {campo_origen_LHF: (campo_destino, tipo_cast)}
COLUMN_MAPPING = {
    "IdMedioCobro":        ("id_withdraw_method",      "bigint"),
    "MedioCobroDynId":     ("src_withdraw_method_id",  "string"),
    "MedioCobroValue":     ("cod_withdraw_method",     "int"),
    "MedioCobroDesc":      ("withdraw_method",         "string"),
    "SourceCode":          ("source_code",             "int"),
}
```

### Snippet 2: Crear tabla destino

```python
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DST_FULL} (
        id_withdraw_method BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
        src_withdraw_method_id STRING,
        cod_withdraw_method INT,
        withdraw_method STRING,
        source_code INT,
        hashcode STRING,
        insert_date TIMESTAMP,
        update_date TIMESTAMP
    )
    USING DELTA
    CLUSTER BY AUTO
    TBLPROPERTIES (
        delta.enableChangeDataFeed = false,
        delta.autoOptimize.optimizeWrite = true,
        delta.autoOptimize.autoCompact = true
    )
""")
```

### Snippet 3: Mapear columnas y type cast

```python
df_mapped = df_source
for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
    df_mapped = df_mapped.withColumn(dst_col, col(src_col).cast(dtype))

dst_columns = [v[0] for v in COLUMN_MAPPING.values()]
df_final = df_mapped.select(dst_columns)
```

### Snippet 4: Eliminar campos marcados como ELIMINAR (COMENTADO por defecto)

```python
# # COMMAND ----------
# # MAGIC %md
# # MAGIC ## CELL 3.5: Eliminar campos marcados como "ELIMINAR" en el mapping
# #
# # # DESCOMENTAR solo cuando se quiera ejecutar la eliminación real
# # # (por defecto se deja comentado para pruebas)
# # df_final = df_final.drop(
# #     "contacto_id",
# #     "audit_insert_utc_date",
# #     "insert_date",
# #     "update_date",
# #     "update_utc_date"
# # )
```

> **IMPORTANTE:** Esta celda se deja **comentada por defecto** para que al lanzar la migración para pruebas no se eliminen campos. Se debe descomentar solo cuando se quiera ejecutar la eliminación real.

### Snippet 5: INSERT directo (no MERGE)

```python
# Se usa INSERT ... WHERE NOT EXISTS en lugar de MERGE porque Delta
# no permite UPDATE sobre columnas IDENTITY.
# Esto preserva los IDs originales de LHF y solo inserta
# registros nuevos (los que no existen con las mismas merge keys).

df_audit = functions_delta.add_audit_columns(spark, df_final)
df_audit.createOrReplaceTempView("src_migration")

if count_source > 0:
    where_clause = " AND ".join([f"t.{k} = s.{k}" for k in LST_KEY])
    insert_cols = ", ".join(df_audit.columns)

    spark.sql(f"""
        INSERT INTO {DST_FULL} ({insert_cols})
        SELECT s.*
        FROM src_migration s
        WHERE NOT EXISTS (
            SELECT 1
            FROM {DST_FULL} t
            WHERE {where_clause}
        )
    """)
```

### Snippet 6: Validación post-migración

```python
log.info("=== POST-MIGRATION VALIDATION ===")

df_target = spark.table(DST_FULL)
count_target = df_target.count()
log.info(f"Total records in {DST_FULL}: {count_target}")

# --- VALIDACIÓN 1: Spot-check campo por campo ---
log.info("--- Spot-check: verificando mapeo campo por campo ---")
sample_row = df_source.limit(1).collect()[0]
key_conditions = []
for key_dst in LST_KEY:
    src_key = [k for k, (d, _) in COLUMN_MAPPING.items() if d == key_dst][0]
    key_conditions.append(f"{key_dst} = {repr(sample_row[src_key])}")
sample_dst = spark.sql(f"SELECT * FROM {DST_FULL} WHERE {' AND '.join(key_conditions)} LIMIT 1")
if sample_dst.count() > 0:
    dst_row = sample_dst.collect()[0]
    log.info("Spot-check: registro encontrado en destino. Comparando campos:")
    all_ok = True
    for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
        src_val = sample_row[src_col]
        dst_val = dst_row[dst_col]
        match = str(src_val) == str(dst_val)
        status = "✅" if match else "❌"
        if not match:
            all_ok = False
        log.info(f"  {status} {src_col} -> {dst_col}: src={src_val}, dst={dst_val}")
    if all_ok:
        log.info("✅ Spot-check: TODOS los campos coinciden")
    else:
        log.warning("⚠️ Spot-check: HAY discrepancias en el mapeo")
else:
    log.warning("⚠️ Spot-check: No se encontró el registro de muestra en destino")

# --- VALIDACIÓN 2: Duplicados en merge keys ---
log.info("--- Validación de duplicados en merge keys ---")
dupes = df_target.groupBy(LST_KEY).count().filter("count > 1")
dupes_count = dupes.count()
if dupes_count > 0:
    log.warning(f"⚠️ Se encontraron {dupes_count} duplicados en merge keys {LST_KEY}")
    display(dupes.limit(10))
else:
    log.info("✅ No hay duplicados en merge keys")

# --- VALIDACIÓN 3: Nulos por columna ---
log.info("--- Validación de nulos por columna ---")
for column in df_target.columns:
    null_count = df_target.filter(col(column).isNull()).count()
    pct = round(null_count / count_target * 100, 2) if count_target > 0 else 0
    if null_count > 0:
        log.info(f"  ⚠️ {column}: {null_count}/{count_target} nulos ({pct}%)")
    else:
        log.info(f"  ✅ {column}: 0 nulos")
```

---

## 6. Referencia Rápida

| Archivo | Propósito |
|---|---|
| `dim_migration/dimension_mapping.md` | Mapeo maestro campo a campo (35 tablas, migracion vs incremental) |
| `dim_migration/migration_11_withdraw_method.py` | Ejemplo de referencia del patron de migracion ONE-TIME |
| `src/python/constants.py` | Constantes compartidas (ENV, CATALOG_PREFIX, paths) |
| `src/python/gold_products/dim/` | Scripts ETL incrementales existentes |
| `utils.functions_delta.add_audit_columns()` | Agrega `hashcode`, `insert_date`, `update_date` automáticamente |
