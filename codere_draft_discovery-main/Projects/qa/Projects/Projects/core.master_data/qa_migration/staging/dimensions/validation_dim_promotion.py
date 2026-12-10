# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.promocion` (LHF) vs `dim_promotion` (Gold)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_promotion`, tras corregir el mismatch de
# MAGIC nombre de columna (`bonus_type` → `bonus_type_id`), el tipo de `src_promotion_id`
# MAGIC (INTEGER → STRING) y el código muerto que impedía insertar las filas fijas
# MAGIC "Sin Promoción" / "RETO CODERE".
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_promotion` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en clave
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Comparativa "blanda" de campos en reconciliados vs LHF
# MAGIC 6. Filas fijas "Sin Promoción" / "RETO CODERE" — existencia y no-duplicidad
# MAGIC 7. Consistencia de numeración de `id_system` entre LHF y el incremental
# MAGIC 8. Counts agregados por `id_system` y `cod_bonus_type`
# MAGIC 9. NULLs en columnas exclusivas de LHF, por segmento
# MAGIC 10. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes:**
# MAGIC - `amount`: la migración preserva `DECIMAL(23,10)`, el incremental calcula `DECIMAL(19,2)`.
# MAGIC   Se normaliza a `DECIMAL(19,2)` antes de comparar (`norm_amount()`) para no generar falsos
# MAGIC   mismatches por precisión — si la migración trajera valores con más de 2 decimales
# MAGIC   significativos, esta normalización los ocultaría; no se ha detectado ese caso pero queda
# MAGIC   anotado como asunción.
# MAGIC - `id_system`: la migración preserva el `IdSistema` original de LHF; el incremental fuerza
# MAGIC   constantes fijas por venue (`1=Valencia, 2=Victoria, 3=Madrid`). Se asume que ambas
# MAGIC   numeraciones coinciden — la sección 7 lo comprueba explícitamente en vez de darlo por hecho.
# MAGIC - Filas fijas "Sin Promoción"/"RETO CODERE": **confirmado con datos reales de LHF** que ya
# MAGIC   existen en `dimensiones.promocion` con `IdPromocion = 0` y `-1` respectivamente, e
# MAGIC   `IdSistema`/`PromocionId` NULL. Por eso el incremental NO debe intentar recrearlas (su
# MAGIC   código muerto original se dejó así a propósito, no se reactiva) — un `MERGE` sobre claves
# MAGIC   NULL nunca hace match y las duplicaría en cada ejecución. Este notebook comprueba su
# MAGIC   presencia por `id_promotion`, no por la clave de negocio del incremental.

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
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.promocion"

# Tabla destino (Gold) - alimentada por migración + incremental
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_promotion"

# Clave de comparación
KEY = "id_promotion"

# IDs reales confirmados desde LHF para las dos filas fijas. IdSistema/PromocionId
# son NULL en origen para ambas, así que no sirven como clave de negocio -- se usa
# id_promotion directamente (0 = "Sin Promoción", -1 = "RETO CODERE").
FIXED_IDS = [0, -1]

# Mapeo LHF -> destino, igual que en migration_22_promotion.py (tras el fix de nombre)
COLUMN_MAPPING = {
    "IdPromocion":        ("id_promotion",       "bigint"),
    "IdSistema":          ("id_system",           "int"),
    "PromocionId":        ("src_promotion_id",    "string"),
    "NombrePromocion":    ("promotion_name",      "string"),
    "CodMoneda":          ("cod_currency",        "string"),
    "importe":            ("amount",              "decimal(23,10)"),
    "FechaInicio":        ("date_start",          "timestamp"),
    "FechaFin":           ("date_end",            "timestamp"),
    "PromocionSubKey":    ("promocion_subkey",    "bigint"),
    "HASH_CODE_TYPE1":    ("hash_code_type1",     "string"),
    "AuditInsertUtcDate": ("audit_insert_date",   "timestamp"),
    "AuditUpdateUtcDate": ("audit_update_date",   "timestamp"),
    "bo_BonusTypeNr":     ("bonus_type_id",       "int"),
    "BonusTypeKey":       ("cod_bonus_type",      "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental.
HASH_COLS_UNTOUCHED = [
    "id_system", "src_promotion_id", "promotion_name", "cod_currency", "amount",
    "date_start", "date_end", "bonus_type_id", "cod_bonus_type",
    "promocion_subkey", "hash_code_type1", "audit_insert_date", "audit_update_date",
]

# Campos de fecha que requieren norm_ts en vez de norm
DATE_COLS = ["date_start", "date_end", "audit_insert_date", "audit_update_date"]
# Campos de importe que requieren normalización de precisión
AMOUNT_COLS = ["amount"]

# Campos "conceptualmente equivalentes" para la comparativa blanda en reconciliados.
# Se excluyen id_system/src_promotion_id (clave del MERGE) y los exclusivos de LHF.
SOFT_COMPARE_COLS = [
    "promotion_name", "cod_currency", "amount", "date_start", "date_end",
    "bonus_type_id", "cod_bonus_type",
]

# Columnas exclusivas de LHF/migración, sin equivalente en la lógica del incremental
ASYMMETRIC_COLS = ["promocion_subkey", "hash_code_type1", "audit_insert_date", "audit_update_date"]

VALIDATION_TS = datetime.now()

print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto, fechas e importes de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))

def norm_ts(c):
    """Normaliza una fecha/hora a timestamp antes de comparar como texto."""
    return upper(trim(coalesce(c.cast("timestamp").cast("string"), lit(""))))

def norm_amount(c):
    """Normaliza un importe a la precisión más baja común (DECIMAL(19,2), la del
    incremental) para no generar falsos mismatches por precisión de origen."""
    return upper(trim(coalesce(c.cast("decimal(19,2)").cast("string"), lit(""))))

def build_hash(df, alias):
    parts = []
    for c in HASH_COLS_UNTOUCHED:
        if c in DATE_COLS:
            parts.append(norm_ts(col(c)))
        elif c in AMOUNT_COLS:
            parts.append(norm_amount(col(c)))
        else:
            parts.append(norm(col(c)))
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
# MAGIC - **untouched**: `id_promotion` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_promotion` viene de la migración pero `update_date > insert_date`.
# MAGIC - **new**: `id_promotion` NO existe en el origen LHF (alta nueva del incremental, incluye
# MAGIC   las filas fijas "Sin Promoción"/"RETO CODERE").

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
# MAGIC Diferencias aquí no son necesariamente un error: reflejan actualizaciones reales desde
# MAGIC staging BGT posteriores a la foto de LHF.

# COMMAND ----------

if cnt_reconciled == 0:
    print("No hay registros reconciliados que comparar todavía.")
    soft_diff_counts = {}
else:
    df_expected_r = df_expected.select(KEY, *SOFT_COMPARE_COLS)
    df_dst_r = df_dst_reconciled.select(KEY, *SOFT_COMPARE_COLS)

    soft_diff_counts = {}
    for c in SOFT_COMPARE_COLS:
        if c in DATE_COLS:
            norm_fn = norm_ts
        elif c in AMOUNT_COLS:
            norm_fn = norm_amount
        else:
            norm_fn = norm
        diff_cnt = (
            df_expected_r.select(KEY, norm_fn(col(c)).alias("v_src"))
            .join(df_dst_r.select(KEY, norm_fn(col(c)).alias("v_dst")), on=KEY, how="inner")
            .filter(col("v_src") != col("v_dst"))
            .count()
        )
        soft_diff_counts[c] = diff_cnt
        print(f"  - {c}: {diff_cnt} diferencias / {cnt_reconciled} reconciliados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Filas fijas "Sin Promoción" / "RETO CODERE"
# MAGIC
# MAGIC Ya confirmadas como nativas de LHF (`IdPromocion = 0` y `-1`). Se comprueba que existan
# MAGIC exactamente una vez cada una en destino (por `id_promotion`, la única clave fiable ya que
# MAGIC `id_system`/`src_promotion_id` son NULL para ambas) y que la migración haya preservado su
# MAGIC contenido literal (incluyendo el espacio inicial de " Sin Promoción").

# COMMAND ----------

for fixed_id in FIXED_IDS:
    cnt = df_dst_raw.filter(col(KEY) == lit(fixed_id)).count()
    print(f"Fila fija id_promotion={fixed_id}: {cnt} ocurrencia(s) en destino (esperado: 1)")

df_lhf_fixed_check = df_expected.filter(col(KEY).isin(FIXED_IDS))
cnt_lhf_fixed_check = df_lhf_fixed_check.count()
print(f"Filas fijas presentes en LHF (esperado {len(FIXED_IDS)}): {cnt_lhf_fixed_check}")
display(df_lhf_fixed_check.select(KEY, "id_system", "src_promotion_id", "promotion_name", "cod_currency"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Consistencia de numeración de `id_system`
# MAGIC
# MAGIC LHF preserva su propio `IdSistema`; el incremental fuerza `1=Valencia, 2=Victoria,
# MAGIC 3=Madrid`. Si las distribuciones no se solapan de forma razonable, la asunción de
# MAGIC numeración compartida (nota de cabecera) sería incorrecta.

# COMMAND ----------

df_id_system_src = df_expected.groupBy("id_system").agg(count("*").alias("cnt_src")).orderBy("id_system")
df_id_system_dst_new = df_dst_new.groupBy("id_system").agg(count("*").alias("cnt_new_dst")).orderBy("id_system")

print("Distribución de id_system en LHF (migrado):")
display(df_id_system_src)
print("Distribución de id_system en altas nuevas del incremental (no vienen de LHF):")
display(df_id_system_dst_new)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Counts agregados
# MAGIC
# MAGIC ### 8.1 Por `id_system`

# COMMAND ----------

df_src_by_system = df_expected.groupBy("id_system").agg(count("*").alias("cnt_src"))
df_dst_by_system = df_dst_raw.groupBy("id_system").agg(count("*").alias("cnt_dst"))

df_system_compare = (
    df_src_by_system.join(df_dst_by_system, on="id_system", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_system_diffs = df_system_compare.filter(col("diff") != 0).count()
print(f"Valores de id_system con diferencias de conteo: {cnt_system_diffs}")
display(df_system_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 Por `cod_bonus_type`

# COMMAND ----------

df_src_by_bonus = df_expected.groupBy("cod_bonus_type").agg(count("*").alias("cnt_src"))
df_dst_by_bonus = df_dst_raw.groupBy("cod_bonus_type").agg(count("*").alias("cnt_dst"))

df_bonus_compare = (
    df_src_by_bonus.join(df_dst_by_bonus, on="cod_bonus_type", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_bonus_diffs = df_bonus_compare.filter(col("diff") != 0).count()
print(f"Valores de cod_bonus_type con diferencias de conteo: {cnt_bonus_diffs}")
display(df_bonus_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. NULLs en columnas exclusivas de LHF, por segmento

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
# MAGIC ## 10. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (reconciliación, altas nuevas).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0
cnt_fixed_missing_or_dup = sum(
    1 for fixed_id in FIXED_IDS
    if df_dst_raw.filter(col(KEY) == lit(fixed_id)).count() != 1
)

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
    ("Diferencias 'blandas' en reconciliados vs LHF", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Filas fijas ausentes o duplicadas (Sin Promoción / RETO CODERE)", str(cnt_fixed_missing_or_dup),
        "OK" if cnt_fixed_missing_or_dup == 0 else "KO"),
    ("Filas fijas encontradas en LHF (confirma id_promotion=0/-1)", f"{cnt_lhf_fixed_check}/{len(FIXED_IDS)}",
        "OK" if cnt_lhf_fixed_check == len(FIXED_IDS) else "REVISAR"),
    ("Valores de id_system con diferencias de conteo", str(cnt_system_diffs),
        "OK" if cnt_system_diffs == 0 else "REVISAR"),
    ("Valores de cod_bonus_type con diferencias de conteo", str(cnt_bonus_diffs),
        "OK" if cnt_bonus_diffs == 0 else "REVISAR"),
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
