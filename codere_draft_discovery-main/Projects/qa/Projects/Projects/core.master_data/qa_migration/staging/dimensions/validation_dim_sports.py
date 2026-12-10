# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.deportes` (LHF) vs `dim_sports` (Gold)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_sports`, cuyo incremental (`dim_sports.py`)
# MAGIC usa una lógica de reconciliación en 4 pasos: filas fijas, update por `id_sport`, update por
# MAGIC `txt_sports` (reutilizando el ID existente si el nombre coincide pero el ID no), e insert de
# MAGIC lo que no encaja en ninguno de los anteriores.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_sport` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en clave
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Comparativa "blanda" de campos en reconciliados vs LHF (con aviso especial sobre `txt_sports`)
# MAGIC 6. Filas fijas "Multideporte" (`id_sport=-2`) / "PlayerProps" (`id_sport=-3`)
# MAGIC 7. Counts agregados por `txt_family`
# MAGIC 8. NULLs en columnas exclusivas de LHF, por segmento
# MAGIC 9. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes:**
# MAGIC - `id_sport` **no** es una columna IDENTITY en ninguno de los dos notebooks — es un `INT`
# MAGIC   plano tomado directamente del origen (LHF vía migración, BGT vía incremental). No aplica
# MAGIC   `SYNC IDENTITY` aquí.
# MAGIC - **Riesgo conocido, no verificable solo con esta validación**: el `STEP 2` del incremental
# MAGIC   hace `MATCH` únicamente por `id_sport`, sin comprobar el nombre. Si la numeración de BGT
# MAGIC   (`dim_sport_id`) no está alineada con la de LHF (`ID_DEPORTE`), un `id_sport` coincidente
# MAGIC   por casualidad para dos deportes distintos haría que el incremental sobreescriba el
# MAGIC   nombre/tipo/familia de un deporte con los de otro. La sección 5 (`txt_sports` en
# MAGIC   reconciliados) es la señal más cercana disponible — cambios de nombre ahí merecen revisión
# MAGIC   manual, no se puede clasificar automáticamente como OK/KO.
# MAGIC - Se asume que el catálogo destino real es `gold_products` (mismo criterio que `dim_league`/
# MAGIC   `dim_results`) — pendiente de confirmación explícita para esta dimensión.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, coalesce, lit, concat_ws, sha2, count, when
)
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
SRC_FULL = "pr_lhf_esazstgaadd_coderepbs_stg.dimensiones.deportes"

# Tabla destino (Gold)
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_sports"

# Clave de comparación
KEY = "id_sport"

# IDs fijos de referencia (ver "Adding fixed data" en dim_sports.py)
FIXED_IDS = [-2, -3]

# Mapeo LHF -> destino, igual que en migration_31_sports.py (tras la limpieza del bloque roto)
COLUMN_MAPPING = {
    "ID_DEPORTE":                ("id_sport",                "int"),
    "COD_TIPO_JUEGO_CDON":       ("sport_cdon_type_code",    "string"),
    "TXT_DEPORTE":               ("txt_sports",              "string"),
    "TXT_FAMILIA":               ("txt_family",              "string"),
    "FEC_FECHA_UTC_DWH_CREATE":  ("fec_fecha_utc_dwh_create","timestamp"),
    "FEC_FECHA_UTC_DWH_UPDATE":  ("fec_fecha_utc_dwh_update","timestamp"),
    "ROW_HASH":                  ("row_hash",                "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental
# (id_sport ya se compara vía el join por KEY, no hace falta incluirlo aquí)
HASH_COLS_UNTOUCHED = [
    "sport_cdon_type_code", "txt_sports", "txt_family",
    "row_hash", "fec_fecha_utc_dwh_create", "fec_fecha_utc_dwh_update",
]

DATE_COLS = ["fec_fecha_utc_dwh_create", "fec_fecha_utc_dwh_update"]

# Campos que el incremental sí puede actualizar en un registro reconciliado (STEP 2 / STEP 3)
SOFT_COMPARE_COLS = ["sport_cdon_type_code", "txt_sports", "txt_family"]

# Columnas exclusivas de LHF/migración, sin equivalente en la lógica del incremental
ASYMMETRIC_COLS = ["row_hash", "fec_fecha_utc_dwh_create", "fec_fecha_utc_dwh_update"]

VALIDATION_TS = datetime.now()

print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto y fechas de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))

def norm_ts(c):
    """Normaliza una fecha/hora a timestamp antes de comparar como texto."""
    return upper(trim(coalesce(c.cast("timestamp").cast("string"), lit(""))))

def build_hash(df, alias):
    parts = []
    for c in HASH_COLS_UNTOUCHED:
        parts.append(norm_ts(col(c)) if c in DATE_COLS else norm(col(c)))
    return df.withColumn(alias, sha2(concat_ws("|", *parts), 256))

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
df_expected = build_hash(df_expected, "hash_untouched")
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC - **untouched**: `id_sport` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_sport` viene de la migración pero `update_date > insert_date`
# MAGIC   (tocado por `STEP 2` o `STEP 3` del incremental).
# MAGIC - **new**: `id_sport` NO existe en el origen LHF (altas del `STEP 4` o filas fijas).

# COMMAND ----------

df_dst_raw = spark.table(DST_FULL)
df_dst_raw = build_hash(df_dst_raw, "hash_untouched")
df_dst_raw.cache()

total_dst = df_dst_raw.count()

df_dst_migrated = df_dst_raw.join(df_expected.select(KEY), on=KEY, how="inner")
df_dst_new = df_dst_raw.join(df_expected.select(KEY), on=KEY, how="left_anti")

df_dst_untouched = df_dst_migrated.filter(col("update_date") == col("insert_date"))
df_dst_reconciled = df_dst_migrated.filter(col("update_date") > col("insert_date"))

cnt_untouched = df_dst_untouched.count()
cnt_reconciled = df_dst_reconciled.count()
cnt_new = df_dst_new.count()

print(f"Total registros destino                          : {total_dst}")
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
# MAGIC ## 5. Comparativa "blanda" de reconciliados vs LHF
# MAGIC
# MAGIC ⚠️ Un cambio en `txt_sports` aquí **no se puede clasificar automáticamente** como rename
# MAGIC legítimo o como síntoma del riesgo de colisión de `id_sport` descrito en la cabecera. Si el
# MAGIC conteo es alto o los nombres que cambian no parecen variantes del mismo deporte, revisar
# MAGIC manualmente antes de asumir que es un REVISAR benigno.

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

    if soft_diff_counts.get("txt_sports", 0) > 0:
        df_name_changes = (
            df_expected.select(KEY, col("txt_sports").alias("txt_sports_lhf"))
            .join(df_dst_reconciled.select(KEY, col("txt_sports").alias("txt_sports_dst")), on=KEY, how="inner")
            .filter(norm(col("txt_sports_lhf")) != norm(col("txt_sports_dst")))
        )
        print("Detalle de cambios de nombre en reconciliados (revisar manualmente):")
        display(df_name_changes.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Filas fijas "Multideporte" (-2) / "PlayerProps" (-3)

# COMMAND ----------

for fixed_id in FIXED_IDS:
    cnt = df_dst_raw.filter(col(KEY) == lit(fixed_id)).count()
    print(f"Fila fija id_sport={fixed_id}: {cnt} ocurrencia(s) en destino (esperado: 1)")

df_lhf_fixed_conflict = df_expected.filter(col(KEY).isin(FIXED_IDS))
cnt_lhf_fixed_conflict = df_lhf_fixed_conflict.count()
print(f"Filas en LHF con id_sport en {FIXED_IDS} (posible conflicto): {cnt_lhf_fixed_conflict}")
if cnt_lhf_fixed_conflict > 0:
    display(df_lhf_fixed_conflict.select(KEY, "txt_sports"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Counts agregados por `txt_family`

# COMMAND ----------

df_src_by_family = df_expected.groupBy("txt_family").agg(count("*").alias("cnt_src"))
df_dst_by_family = df_dst_raw.groupBy("txt_family").agg(count("*").alias("cnt_dst"))

df_family_compare = (
    df_src_by_family.join(df_dst_by_family, on="txt_family", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_family_diffs = df_family_compare.filter(col("diff") != 0).count()
print(f"Valores de txt_family con diferencias de conteo: {cnt_family_diffs}")
display(df_family_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. NULLs en columnas exclusivas de LHF, por segmento

# COMMAND ----------

df_dst_flagged = (
    df_dst_raw
    .join(df_dst_untouched.select(KEY).withColumn("origin", lit("untouched")), on=KEY, how="left")
    .join(df_dst_reconciled.select(KEY).withColumn("origin2", lit("reconciled")), on=KEY, how="left")
    .withColumn("origin", coalesce(col("origin"), col("origin2"), lit("new")))
    .drop("origin2")
)

agg_exprs = [count(when(col(c).isNull(), 1)).alias(f"{c}_nulls") for c in ASYMMETRIC_COLS] + \
            [count(lit(1)).alias("total_rows")]

df_null_report = df_dst_flagged.groupBy("origin").agg(*agg_exprs).orderBy("origin")
display(df_null_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño, o que requieren revisión manual
# MAGIC   (cambios de nombre en reconciliados — ver sección 5).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0
cnt_fixed_missing_or_dup = sum(1 for fixed_id in FIXED_IDS if df_dst_raw.filter(col(KEY) == lit(fixed_id)).count() != 1)

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados reconciliados por incremental", str(cnt_reconciled), "INFO"),
    ("Altas nuevas (no vienen de LHF)", str(cnt_new), "INFO"),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Diferencias 'blandas' en reconciliados vs LHF (total)", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Cambios de txt_sports en reconciliados (revisar manualmente, posible colisión de ID)", str(soft_diff_counts.get("txt_sports", 0)) if soft_diff_counts else "0",
        "OK" if soft_diff_counts.get("txt_sports", 0) == 0 else "REVISAR"),
    ("Filas fijas ausentes o duplicadas (Multideporte / PlayerProps)", str(cnt_fixed_missing_or_dup),
        "OK" if cnt_fixed_missing_or_dup == 0 else "KO"),
    ("Filas en LHF con id_sport en rango de las fijas (-2/-3)", str(cnt_lhf_fixed_conflict),
        "OK" if cnt_lhf_fixed_conflict == 0 else "KO"),
    ("Valores de txt_family con diferencias de conteo", str(cnt_family_diffs),
        "OK" if cnt_family_diffs == 0 else "REVISAR"),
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
