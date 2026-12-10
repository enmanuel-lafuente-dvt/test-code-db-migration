# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.ProveedorSlots` (LHF) vs `dim_casino_game_providers` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_casino_game_providers`, teniendo en cuenta
# MAGIC que el proceso incremental (`dim_casino_gameproviders.py`) **no lee de LHF**: reconstruye
# MAGIC la tabla desde Dynamics (CDRID + CABA) y hace `MERGE` usando `src_game_provider_id` como
# MAGIC clave — NO `id_game_provider`. Por tanto no hay garantía de correspondencia 1:1 vía el
# MAGIC surrogado salvo en los registros que el incremental nunca ha tocado.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 0. Filas especiales manuales (`0`, `-1`, `-2`) insertadas directamente por el incremental
# MAGIC 1. Correspondencia de `id_game_provider` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en claves
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Trazabilidad de reconciliados y altas nuevas frente a Dynamics (CDRID + CABA)
# MAGIC 6. Comparativa "blanda" de reconciliados vs LHF
# MAGIC 7. Duplicados por clave de negocio normalizada (`src_game_provider_id`) — detección de
# MAGIC    colisiones por sensibilidad a mayúsculas/minúsculas entre LHF y Dynamics
# MAGIC 8. Counts agregados por `status` y por `source_code`
# MAGIC 9. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes:**
# MAGIC - `fecha_utc_carga` solo existe en el esquema de la migración; el incremental no la crea
# MAGIC   ni la puebla nunca. Se excluye del hash de contenido y se trata como columna asimétrica.
# MAGIC - Las filas `id_game_provider IN (0, -1, -2)` (`DESCONOCIDO`, `GreenPlay`, `Playtech`) las
# MAGIC   inserta el propio incremental de forma manual y no proceden de LHF — se excluyen de toda
# MAGIC   comparación 1:1 y se validan aparte en la sección 0.
# MAGIC - La clave de negocio real que usa el `MERGE` del incremental es `src_game_provider_id`
# MAGIC   (GUID). En la revisión de notebooks se identificó riesgo de sensibilidad a mayúsculas/
# MAGIC   minúsculas entre el valor tal cual viene de LHF (`ProveedorJuegosDynId`) y el valor que
# MAGIC   trae Dynamics (`cdr_gameProviderId`) — la sección 7 lo comprueba explícitamente.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import col, upper, trim, coalesce, lit, concat_ws, sha2, count, when
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros de configuración

# COMMAND ----------

# Tabla origen (LHF)
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.ProveedorSlots"

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.online.dim_casino_game_providers"

# Fuentes Dynamics que usa dim_casino_gameproviders.py
TABLE_CDRID_GAMEPROVIDER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gameproviderbase"
TABLE_CABA_GAMEPROVIDER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_gameproviderbase"

# Clave de comparación (surrogado)
KEY = "id_game_provider"

# Filas especiales que inserta el incremental manualmente, no proceden de LHF
SPECIAL_IDS = [0, -1, -2]
SPECIAL_LABELS = {0: "DESCONOCIDO", -1: "GreenPlay", -2: "Playtech"}

# Mapeo LHF -> destino, igual que en migration_15_casino_game_providers.py
COLUMN_MAPPING = {
    "CodEstado":            ("cod_status",            "string"),
    "ProveedorJuegosDynId": ("src_game_provider_id",  "string"),
    "NombreProveedor":      ("game_provider",         "string"),
    "IdProveedorJuegos":    ("id_game_provider",      "bigint"),
    "SourceCode":           ("source_code",           "int"),
    "Estado":               ("status",                "string"),
    "FechaUtcCarga":        ("fecha_utc_carga",       "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental
HASH_COLS_UNTOUCHED = [
    "src_game_provider_id", "game_provider", "cod_status", "status", "source_code",
]

# Mismo subconjunto para la comparativa blanda en reconciliados
SOFT_COMPARE_COLS = HASH_COLS_UNTOUCHED

# Columnas que solo pueblan uno de los dos procesos (asimetría conocida)
ASYMMETRIC_COLS = ["fecha_utc_carga"]

VALIDATION_TS = datetime.now()

print(f"Origen          : {SRC_FULL}")
print(f"Destino         : {DST_FULL}")
print(f"Origen Dynamics : {TABLE_CDRID_GAMEPROVIDER} + {TABLE_CABA_GAMEPROVIDER}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))


def row_hash(df, columns, alias):
    normalized = [norm(col(c)) for c in columns]
    return df.withColumn(alias, sha2(concat_ws("|", *normalized), 256))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Filas especiales manuales (0, -1, -2)
# MAGIC
# MAGIC Las inserta el propio `dim_casino_gameproviders.py` si no existen todavía, y no vienen
# MAGIC de LHF. Aquí solo se comprueba que existan y con qué contenido, y si por casualidad LHF
# MAGIC también trae un `IdProveedorJuegos` en ese mismo rango (lo que indicaría un solapamiento
# MAGIC entre el ID preservado por la migración y el ID manual del incremental).

# COMMAND ----------

df_dst_full_raw = spark.table(DST_FULL)

df_special_dst = df_dst_full_raw.filter(col(KEY).isin(SPECIAL_IDS)).select(
    KEY, "src_game_provider_id", "game_provider", "cod_status", "status", "source_code"
)
print("Contenido actual de las filas especiales en destino:")
display(df_special_dst.orderBy(KEY))

cnt_special_present = df_special_dst.select(KEY).distinct().count()
print(f"Filas especiales presentes en destino: {cnt_special_present} / {len(SPECIAL_IDS)}")

df_special_in_src = spark.table(SRC_FULL).filter(col("IdProveedorJuegos").isin(SPECIAL_IDS))
cnt_special_in_src = df_special_in_src.count()
print(f"IDs {SPECIAL_IDS} también presentes en LHF (solapamiento potencial): {cnt_special_in_src}")
if cnt_special_in_src > 0:
    display(df_special_in_src.select("IdProveedorJuegos", "NombreProveedor", "Estado"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Carga y mapeo de LHF (origen)

# COMMAND ----------

df_src_raw = spark.table(SRC_FULL)

df_expected = df_src_raw
for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
    df_expected = df_expected.withColumn(dst_col, col(src_col).cast(dtype))

mapped_cols = [v[0] for v in COLUMN_MAPPING.values()]
df_expected = df_expected.select(mapped_cols)
df_expected = df_expected.filter(~col(KEY).isin(SPECIAL_IDS))
df_expected = row_hash(df_expected, HASH_COLS_UNTOUCHED, "hash_untouched")
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados, excl. filas especiales): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC Se separa `dim_casino_game_providers` (excluidas las filas especiales) en tres grupos
# MAGIC frente al origen LHF:
# MAGIC - **untouched**: `id_game_provider` viene de la migración y `insert_date == update_date`
# MAGIC   (el `MERGE` del incremental no lo ha vuelto a tocar desde que se insertó).
# MAGIC - **reconciled**: `id_game_provider` viene de la migración pero `update_date > insert_date`
# MAGIC   (el `MERGE`, vía `src_game_provider_id`, encontró y actualizó ese registro).
# MAGIC - **new**: `id_game_provider` NO existe en el origen LHF (alta pura del incremental,
# MAGIC   proveedor visto en Dynamics que no estaba en la foto de LHF).

# COMMAND ----------

df_dst_raw = df_dst_full_raw.filter(~col(KEY).isin(SPECIAL_IDS))
df_dst_raw = row_hash(df_dst_raw, HASH_COLS_UNTOUCHED, "hash_untouched")
df_dst_raw.cache()

total_dst = df_dst_raw.count()

df_dst_migrated = df_dst_raw.join(df_expected.select(KEY), on=KEY, how="inner")
df_dst_new = df_dst_raw.join(df_expected.select(KEY), on=KEY, how="left_anti")

df_dst_untouched = df_dst_migrated.filter(col("update_date") == col("insert_date"))
df_dst_reconciled = df_dst_migrated.filter(col("update_date") > col("insert_date"))

cnt_untouched = df_dst_untouched.count()
cnt_reconciled = df_dst_reconciled.count()
cnt_new = df_dst_new.count()

print(f"Total registros destino (excl. filas especiales)          : {total_dst}")
print(f"  - Migrados, nunca tocados por incremental      : {cnt_untouched}")
print(f"  - Migrados, reconciliados por incremental      : {cnt_reconciled}")
print(f"  - Altas nuevas (no vienen de la migración LHF) : {cnt_new}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Correspondencia de IDs, duplicados y nulos

# COMMAND ----------

df_ids_missing_in_dst = df_expected.select(KEY).distinct().join(
    df_dst_raw.select(KEY).distinct(), on=KEY, how="left_anti"
)
cnt_ids_missing_in_dst = df_ids_missing_in_dst.count()
print(f"IDs en LHF que faltan en destino: {cnt_ids_missing_in_dst}")
display(df_ids_missing_in_dst.limit(1000))

df_dup_src = df_expected.groupBy(KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst_raw.groupBy(KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
cnt_dup_src = df_dup_src.count()
cnt_dup_dst = df_dup_dst.count()
print(f"IDs duplicados en LHF     : {cnt_dup_src}")
print(f"IDs duplicados en destino : {cnt_dup_dst}")
if cnt_dup_src > 0:
    display(df_dup_src)
if cnt_dup_dst > 0:
    display(df_dup_dst)

cnt_null_ids_dst = df_dst_raw.filter(col(KEY).isNull()).count()
print(f"IDs nulos en destino: {cnt_null_ids_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Integridad de valores — hash exacto (solo registros NUNCA tocados)
# MAGIC
# MAGIC Única comparación 1:1 estricta contra LHF: si un registro migrado no ha sido tocado por
# MAGIC el incremental, su contenido debe ser idéntico byte a byte (excluyendo `fecha_utc_carga`,
# MAGIC que no existe en destino).

# COMMAND ----------

df_compare_untouched = df_expected.select(KEY, "hash_untouched").join(
    df_dst_untouched.select(KEY, col("hash_untouched").alias("hash_dst")),
    on=KEY, how="inner",
)

df_mismatch_untouched = df_compare_untouched.filter(col("hash_untouched") != col("hash_dst"))
cnt_mismatch_untouched = df_mismatch_untouched.count()
cnt_match_untouched = cnt_untouched - cnt_mismatch_untouched

print(f"Registros 'untouched' con hash idéntico a LHF   : {cnt_match_untouched} / {cnt_untouched}")
print(f"Registros 'untouched' con contenido distinto    : {cnt_mismatch_untouched}")
if cnt_mismatch_untouched > 0:
    display(df_mismatch_untouched.select(KEY))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Trazabilidad de reconciliados y altas nuevas frente a Dynamics (CDRID + CABA)
# MAGIC
# MAGIC Todo registro reconciliado o de alta nueva debe tener su `src_game_provider_id` presente
# MAGIC en la unión de las dos fuentes que consulta `dim_casino_gameproviders.py`.

# COMMAND ----------

df_touched_by_incremental = df_dst_reconciled.unionByName(df_dst_new)
cnt_touched_by_incremental = cnt_reconciled + cnt_new

if cnt_touched_by_incremental == 0:
    print("No hay registros reconciliados ni altas nuevas que validar todavía.")
    cnt_orphan_touched = 0
else:
    df_dynamics_ids = (
        spark.table(TABLE_CDRID_GAMEPROVIDER).select(upper(trim(col("cdr_gameProviderId"))).alias("src_game_provider_id"))
        .unionByName(
            spark.table(TABLE_CABA_GAMEPROVIDER).select(upper(trim(col("cdr_gameProviderId"))).alias("src_game_provider_id"))
        )
        .distinct()
    )

    df_touched_norm = df_touched_by_incremental.select(
        KEY, upper(trim(col("src_game_provider_id"))).alias("src_game_provider_id")
    )

    df_orphan_touched = df_touched_norm.join(df_dynamics_ids, on="src_game_provider_id", how="left_anti")
    cnt_orphan_touched = df_orphan_touched.count()

    print(f"Reconciliados + altas nuevas sin match en Dynamics: {cnt_orphan_touched} / {cnt_touched_by_incremental}")
    if cnt_orphan_touched > 0:
        display(df_orphan_touched.select(KEY, "src_game_provider_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Comparativa "blanda" de reconciliados vs LHF
# MAGIC
# MAGIC Diferencias aquí no son necesariamente un error: pueden reflejar cambios reales en
# MAGIC Dynamics desde que se tomó la foto de LHF. Se informa campo a campo, no se marca como KO.

# COMMAND ----------

if cnt_reconciled == 0:
    print("No hay registros reconciliados que comparar todavía.")
    soft_diff_counts = {}
else:
    df_expected_r = df_expected.select(KEY, *SOFT_COMPARE_COLS)
    df_dst_r = df_dst_reconciled.select(KEY, *SOFT_COMPARE_COLS)

    soft_diff_counts = {}
    for c in SOFT_COMPARE_COLS:
        diff_cnt = (
            df_expected_r.select(KEY, norm(col(c)).alias("v_src"))
            .join(df_dst_r.select(KEY, norm(col(c)).alias("v_dst")), on=KEY, how="inner")
            .filter(col("v_src") != col("v_dst"))
            .count()
        )
        soft_diff_counts[c] = diff_cnt
        print(f"  - {c}: {diff_cnt} diferencias / {cnt_reconciled} reconciliados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Duplicados por clave de negocio normalizada (`src_game_provider_id`)
# MAGIC
# MAGIC Comprobación específica del riesgo detectado en la revisión de notebooks: si LHF guarda
# MAGIC el GUID en un case distinto al de Dynamics, el `MERGE` del incremental (que compara por
# MAGIC igualdad de string) no reconocería la fila migrada como existente y crearía una fila
# MAGIC **duplicada** con un `id_game_provider` autogenerado nuevo para el mismo proveedor real.
# MAGIC Se detecta buscando, sobre la clave normalizada (mayúsculas + trim), grupos con más de un
# MAGIC `id_game_provider` distinto en destino.

# COMMAND ----------

df_dst_norm_key = df_dst_raw.withColumn("norm_key", upper(trim(col("src_game_provider_id"))))

df_business_key_dup_ids = (
    df_dst_norm_key.groupBy("norm_key")
    .agg(count("*").alias("cnt"))
    .filter(col("cnt") > 1)
)

cnt_business_key_dups = df_business_key_dup_ids.count()
print(f"Claves de negocio (src_game_provider_id normalizado) con más de un id_game_provider en destino: {cnt_business_key_dups}")

if cnt_business_key_dups > 0:
    df_business_key_dup_detail = (
        df_dst_norm_key.join(df_business_key_dup_ids.select("norm_key"), on="norm_key", how="inner")
        .select("norm_key", KEY, "src_game_provider_id", "game_provider", "insert_date", "update_date")
        .orderBy("norm_key", KEY)
    )
    print("Posible confirmación del bug de sensibilidad a mayúsculas/minúsculas (ver nota de cabecera):")
    display(df_business_key_dup_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Counts agregados por `status` y por `source_code`

# COMMAND ----------

df_src_by_status = df_expected.groupBy("status").agg(count("*").alias("cnt_src"))
df_dst_by_status = df_dst_raw.groupBy("status").agg(count("*").alias("cnt_dst"))

df_status_compare = (
    df_src_by_status.join(df_dst_by_status, on="status", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_status_diffs = df_status_compare.filter(col("diff") != 0).count()
print(f"Valores de status con diferencias de conteo: {cnt_status_diffs}")
display(df_status_compare)

df_dst_by_source_code = df_dst_raw.groupBy("source_code").agg(count("*").alias("cnt_dst"))
print("Distribución en destino por source_code (informativo, LHF no distingue CDRID/CABA):")
display(df_dst_by_source_code.orderBy("source_code"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (altas nuevas, reconciliación).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino (excl. filas especiales)", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados reconciliados por incremental", str(cnt_reconciled), "INFO"),
    ("Altas nuevas (no vienen de LHF)", str(cnt_new), "INFO"),
    ("Filas especiales (0/-1/-2) presentes en destino", f"{cnt_special_present}/{len(SPECIAL_IDS)}",
        "OK" if cnt_special_present == len(SPECIAL_IDS) else "REVISAR"),
    ("Solapamiento de IDs especiales con LHF", str(cnt_special_in_src),
        "OK" if cnt_special_in_src == 0 else "REVISAR"),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Trazabilidad reconciliados + altas nuevas vs Dynamics",
        f"{cnt_touched_by_incremental - cnt_orphan_touched}/{cnt_touched_by_incremental}" if cnt_touched_by_incremental > 0 else "N/A",
        "OK" if cnt_orphan_touched == 0 else "KO"),
    ("Duplicados por clave de negocio normalizada (case-sensitivity)", str(cnt_business_key_dups),
        "OK" if cnt_business_key_dups == 0 else "KO"),
    ("Diferencias 'blandas' en reconciliados vs LHF", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Valores de status con diferencias de conteo", str(cnt_status_diffs),
        "OK" if cnt_status_diffs == 0 else "REVISAR"),
]

schema_resumen = ["validacion", "resultado", "estado"]
df_resumen = spark.createDataFrame(resumen, schema=schema_resumen) \
    .withColumn("fecha_validacion", lit(VALIDATION_TS.strftime("%Y-%m-%d %H:%M:%S"))) \
    .withColumn("tabla_origen", lit(SRC_FULL)) \
    .withColumn("tabla_destino", lit(DST_FULL))

estado_global = "OK"
if any(r[2] == "KO" for r in resumen):
    estado_global = "KO"
elif any(r[2] == "REVISAR" for r in resumen):
    estado_global = "REVISAR"

print("=" * 70)
print(f"  ESTADO GLOBAL DE LA VALIDACIÓN: {estado_global}")
print("=" * 70)

display(df_resumen.select("validacion", "resultado", "estado"))

# COMMAND ----------

print("## VALIDACIÓN COMPLETADA ##")
