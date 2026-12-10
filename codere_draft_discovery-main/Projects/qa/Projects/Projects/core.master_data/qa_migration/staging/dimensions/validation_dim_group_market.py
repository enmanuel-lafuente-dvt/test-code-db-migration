# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.grupomercado` (LHF) vs `dim_group_market` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_group_market`, teniendo en cuenta que
# MAGIC el proceso incremental (`dim_group_market.py`) **no lee de LHF**: reconstruye la
# MAGIC dimensión desde `silver_area.traders.group_market` y hace `MERGE` por la clave de
# MAGIC negocio `group_market` (nombre), no por `id_group_market`.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_group_market` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en claves
# MAGIC 3. Segmentación de destino: migrados intactos vs migrados tocados por el incremental vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados intactos
# MAGIC 5. Comparativa "blanda" de campos en migrados tocados por el incremental
# MAGIC 6. Riesgo de duplicación por sensibilidad a mayúsculas en `group_market` (clave del MERGE)
# MAGIC 7. NULLs en columnas asimétricas (`dwh_insert_date`, `dwh_update_date`, `hashcode`), por segmento
# MAGIC 8. Counts agregados por `group_market`
# MAGIC 9. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño / asunciones (a confirmar si algo no cuadra con los resultados):**
# MAGIC - El orden de ejecución es siempre migración → incremental (confirmado), y la
# MAGIC   migración aplica `ALTER TABLE ... SYNC IDENTITY` tras el INSERT. Por eso, para
# MAGIC   registros migrados y no tocados por el incremental, `id_group_market` debe
# MAGIC   coincidir 1:1 con `ID_GRUPO_MERCADO` de LHF.
# MAGIC - `hashcode` se excluye de la comparación de contenido: es metadato de proceso
# MAGIC   (además, `functions_delta.add_audit_columns` podría recalcularlo en ambos
# MAGIC   notebooks con lógica distinta a la del `ROW_HASH` de LHF).
# MAGIC - `dwh_insert_date` / `dwh_update_date` (auditoría propia de LHF, mapeadas solo en
# MAGIC   la migración) se esperan **NULL** en cualquier fila creada o tocada por el
# MAGIC   incremental, tal y como se confirmó — se tratan como columnas asimétricas, no
# MAGIC   como mismatch de contenido.
# MAGIC - La fila fija `"Grupo Mercado Desconocido"` la inyecta el incremental en cada
# MAGIC   ejecución. Si LHF no tiene una fila equivalente con el mismo texto exacto,
# MAGIC   aparecerá como alta nueva (REVISAR), no como error.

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

# Tabla origen (LHF) — mismo catálogo que migration_28_group_market.py
SRC_FULL = "pr_lhf_esazstgaadd_coderepbs_stg.dimensiones.grupomercado"

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_group_market"

# Clave de comparación 1:1 (válida solo para registros migrados, ver notas de cabecera)
KEY_SRC = "ID_GRUPO_MERCADO"
KEY_DST = "id_group_market"

# Mapeo LHF -> destino, igual que en migration_28_group_market.py
COLUMN_MAPPING = {
    "ID_GRUPO_MERCADO":               ("id_group_market",  "bigint"),
    "TXT_NOMBRE_GRUPO_MERCADO":       ("group_market",      "string"),
    "TXT_NOMBRE_GRUPO_MERCADO_CORTO": ("short_name",        "string"),
    "FEC_AUDIT_INSERT":               ("dwh_insert_date",   "string"),
    "FEC_AUDIT_UPDATE":               ("dwh_update_date",   "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental
HASH_COLS_UNTOUCHED = ["group_market", "short_name", "dwh_insert_date", "dwh_update_date"]

# Campos "conceptualmente equivalentes" para la comparativa blanda en tocados por
# incremental (sin dwh_insert_date/dwh_update_date, que se esperan NULL ahí)
SOFT_COMPARE_COLS = ["group_market", "short_name"]

# Columnas que solo pueblan la migración (asimetría conocida y esperada)
ASYMMETRIC_COLS = ["dwh_insert_date", "dwh_update_date", "hashcode"]

VALIDATION_TS = datetime.now()

print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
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
# MAGIC ## 1. Carga y mapeo de LHF (origen)

# COMMAND ----------

df_src_raw = spark.table(SRC_FULL)

df_expected = df_src_raw
for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
    df_expected = df_expected.withColumn(dst_col, col(src_col).cast(dtype))

mapped_cols = [v[0] for v in COLUMN_MAPPING.values()]
df_expected = df_expected.select(mapped_cols)
df_expected = row_hash(df_expected, HASH_COLS_UNTOUCHED, "hash_untouched")
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC Se separa `dim_group_market` en tres grupos frente al origen LHF:
# MAGIC - **untouched**: `id_group_market` viene de la migración y `insert_date == update_date`
# MAGIC   (nunca fue tocado por `dim_group_market.py`).
# MAGIC - **reconciled**: `id_group_market` viene de la migración pero `update_date > insert_date`
# MAGIC   (el incremental hizo `MERGE` sobre ese `group_market` y actualizó la fila).
# MAGIC - **new**: `id_group_market` NO existe en el origen LHF (alta pura del incremental,
# MAGIC   incluye la fila fija "Grupo Mercado Desconocido" si LHF no tiene una equivalente).

# COMMAND ----------

df_dst_raw = spark.table(DST_FULL)
df_dst_raw = row_hash(df_dst_raw, HASH_COLS_UNTOUCHED, "hash_untouched")
df_dst_raw.cache()

total_dst = df_dst_raw.count()

df_dst_migrated = df_dst_raw.join(df_expected.select(KEY_DST), on=KEY_DST, how="inner")
df_dst_new = df_dst_raw.join(df_expected.select(KEY_DST), on=KEY_DST, how="left_anti")

df_dst_untouched = df_dst_migrated.filter(col("update_date") == col("insert_date"))
df_dst_reconciled = df_dst_migrated.filter(col("update_date") > col("insert_date"))

cnt_untouched = df_dst_untouched.count()
cnt_reconciled = df_dst_reconciled.count()
cnt_new = df_dst_new.count()

print(f"Total registros destino                          : {total_dst}")
print(f"  - Migrados, nunca tocados por incremental       : {cnt_untouched}")
print(f"  - Migrados, tocados (MERGE) por incremental     : {cnt_reconciled}")
print(f"  - Altas nuevas (no vienen de la migración LHF)  : {cnt_new}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Correspondencia de IDs, duplicados y nulos

# COMMAND ----------

df_ids_missing_in_dst = df_expected.select(KEY_DST).distinct().join(
    df_dst_raw.select(KEY_DST).distinct(), on=KEY_DST, how="left_anti"
)
cnt_ids_missing_in_dst = df_ids_missing_in_dst.count()
print(f"IDs en LHF que faltan en destino: {cnt_ids_missing_in_dst}")
display(df_ids_missing_in_dst.limit(1000))

df_dup_src = df_expected.groupBy(KEY_DST).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst_raw.groupBy(KEY_DST).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
cnt_dup_src = df_dup_src.count()
cnt_dup_dst = df_dup_dst.count()
print(f"IDs duplicados en LHF     : {cnt_dup_src}")
print(f"IDs duplicados en destino : {cnt_dup_dst}")
if cnt_dup_src > 0:
    display(df_dup_src)
if cnt_dup_dst > 0:
    display(df_dup_dst)

cnt_null_ids_dst = df_dst_raw.filter(col(KEY_DST).isNull()).count()
print(f"IDs nulos en destino: {cnt_null_ids_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Integridad de valores — hash exacto (solo registros NUNCA tocados)
# MAGIC
# MAGIC Única comparación 1:1 estricta contra LHF: si un registro migrado no ha sido
# MAGIC tocado por el incremental, su contenido debe ser idéntico byte a byte.

# COMMAND ----------

df_compare_untouched = df_expected.select(KEY_DST, "hash_untouched").join(
    df_dst_untouched.select(KEY_DST, col("hash_untouched").alias("hash_dst")),
    on=KEY_DST, how="inner",
)

df_mismatch_untouched = df_compare_untouched.filter(col("hash_untouched") != col("hash_dst"))
cnt_mismatch_untouched = df_mismatch_untouched.count()
cnt_match_untouched = cnt_untouched - cnt_mismatch_untouched

print(f"Registros 'untouched' con hash idéntico a LHF : {cnt_match_untouched} / {cnt_untouched}")
print(f"Registros 'untouched' con contenido distinto  : {cnt_mismatch_untouched}")

if cnt_mismatch_untouched > 0:
    df_mismatch_keys = df_mismatch_untouched.select(col(KEY_DST).alias("mismatch_key"))

    df_mismatch_detail = (
        df_src_raw.alias("s")
        .join(
            df_dst_raw.alias("d"),
            col(f"s.{KEY_SRC}") == col(f"d.{KEY_DST}"),
            "inner",
        )
        .join(df_mismatch_keys, col(f"s.{KEY_SRC}") == col("mismatch_key"), "inner")
        .select(
            col(f"s.{KEY_SRC}").alias("id_group_market"),
            col("s.TXT_NOMBRE_GRUPO_MERCADO").alias("src_group_market"), col("d.group_market").alias("dst_group_market"),
            col("s.TXT_NOMBRE_GRUPO_MERCADO_CORTO").alias("src_short_name"), col("d.short_name").alias("dst_short_name"),
            col("s.FEC_AUDIT_INSERT").alias("src_dwh_insert_date"), col("d.dwh_insert_date").alias("dst_dwh_insert_date"),
            col("s.FEC_AUDIT_UPDATE").alias("src_dwh_update_date"), col("d.dwh_update_date").alias("dst_dwh_update_date"),
        )
    )
    display(df_mismatch_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Comparativa "blanda" de registros tocados por el incremental vs LHF
# MAGIC
# MAGIC Diferencias aquí no son necesariamente un error: el incremental hace `MERGE` por
# MAGIC `group_market` y puede haber refrescado `short_name` desde `silver_area` con un
# MAGIC valor distinto al que tenía LHF en el momento de la migración. Se informa campo a
# MAGIC campo para dar visibilidad, no se marca como KO.

# COMMAND ----------

if cnt_reconciled == 0:
    print("No hay registros tocados por el incremental que comparar todavía.")
    soft_diff_counts = {}
else:
    df_expected_r = df_expected.select(KEY_DST, *SOFT_COMPARE_COLS)
    df_dst_r = df_dst_reconciled.select(KEY_DST, *SOFT_COMPARE_COLS)

    soft_diff_counts = {}
    for c in SOFT_COMPARE_COLS:
        diff_cnt = (
            df_expected_r.select(KEY_DST, norm(col(c)).alias("v_src"))
            .join(df_dst_r.select(KEY_DST, norm(col(c)).alias("v_dst")), on=KEY_DST, how="inner")
            .filter(col("v_src") != col("v_dst"))
            .count()
        )
        soft_diff_counts[c] = diff_cnt
        print(f"  - {c}: {diff_cnt} diferencias / {cnt_reconciled} tocados por incremental")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Riesgo de duplicación por sensibilidad a mayúsculas en `group_market`
# MAGIC
# MAGIC El `MERGE` del incremental usa `group_market` (nombre) como clave. Si un nombre
# MAGIC existe en LHF y en `silver_area` pero con distinta capitalización o espacios, el
# MAGIC `MERGE` no lo reconocerá como el mismo registro y lo duplicará como alta nueva en
# MAGIC vez de actualizar el existente. Esta sección cruza las altas nuevas (sección 2)
# MAGIC contra LHF por nombre **normalizado** para detectar ese patrón.

# COMMAND ----------

df_new_norm = df_dst_new.select(
    col(KEY_DST).alias("id_group_market_new"),
    col("group_market").alias("group_market_new"),
    norm(col("group_market")).alias("group_market_norm"),
)
df_expected_norm = df_expected.select(
    col("group_market").alias("group_market_lhf"),
    norm(col("group_market")).alias("group_market_norm"),
)

df_case_mismatch = df_new_norm.join(df_expected_norm, on="group_market_norm", how="inner")
cnt_case_mismatch = df_case_mismatch.count()

print(f"Altas nuevas cuyo nombre normalizado SÍ existe en LHF (posible duplicado por mayúsculas/espacios): {cnt_case_mismatch}")
if cnt_case_mismatch > 0:
    display(df_case_mismatch.select("id_group_market_new", "group_market_new", "group_market_lhf").limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. NULLs en columnas asimétricas, por segmento

# COMMAND ----------

df_dst_flagged = (
    df_dst_raw
    .join(df_dst_untouched.select(KEY_DST).withColumn("origin", lit("untouched")), on=KEY_DST, how="left")
    .join(df_dst_reconciled.select(KEY_DST).withColumn("origin2", lit("reconciled")), on=KEY_DST, how="left")
    .withColumn("origin", coalesce(col("origin"), col("origin2"), lit("new")))
    .drop("origin2")
)

agg_exprs = [count(when(col(c).isNull(), 1)).alias(f"{c}_nulls") for c in ASYMMETRIC_COLS] + \
            [count(lit(1)).alias("total_rows")]

df_null_report = df_dst_flagged.groupBy("origin").agg(*agg_exprs).orderBy("origin")
display(df_null_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Counts agregados por `group_market`
# MAGIC
# MAGIC Comparación por nombre normalizado (no por ID), ya que es la clave real del
# MAGIC proceso incremental.

# COMMAND ----------

df_src_by_name = df_expected.select(norm(col("group_market")).alias("group_market_norm")).groupBy(
    "group_market_norm"
).agg(count("*").alias("cnt_src"))

df_dst_by_name = df_dst_raw.select(norm(col("group_market")).alias("group_market_norm")).groupBy(
    "group_market_norm"
).agg(count("*").alias("cnt_dst"))

df_name_compare = (
    df_src_by_name.join(df_dst_by_name, on="group_market_norm", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)

cnt_name_diffs = df_name_compare.filter(col("diff") != 0).count()
print(f"Valores de group_market (normalizado) con diferencias de conteo: {cnt_name_diffs}")
display(df_name_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (MERGE por nombre, altas nuevas,
# MAGIC   columnas asimétricas de auditoría LHF).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados tocados (MERGE) por incremental", str(cnt_reconciled), "INFO"),
    ("Altas nuevas (no vienen de LHF)", str(cnt_new), "INFO"),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Diferencias 'blandas' en tocados por incremental vs LHF", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Altas nuevas con nombre normalizado ya existente en LHF (posible duplicado)", str(cnt_case_mismatch),
        "OK" if cnt_case_mismatch == 0 else "KO"),
    ("Valores de group_market con diferencias de conteo", str(cnt_name_diffs),
        "OK" if cnt_name_diffs == 0 else "REVISAR"),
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
