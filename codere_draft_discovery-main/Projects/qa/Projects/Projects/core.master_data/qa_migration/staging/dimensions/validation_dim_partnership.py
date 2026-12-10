# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.sociedad` (LHF) vs `dim_partnership` (Gold)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_partnership`, teniendo en cuenta que el
# MAGIC proceso incremental (`dim_partnership.py`) puede haber **reconciliado** (actualizado) filas
# MAGIC migradas si su clave de negocio coincide con datos recién calculados desde Dynamics, y que
# MAGIC además marca bajas (`delete_date`) mediante un `MERGE` independiente que **no** actualiza
# MAGIC `update_date`.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_partnership` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en clave
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados (excl. `delete_date`)
# MAGIC 5. Comparativa "blanda" de campos en reconciliados vs LHF (excl. `delete_date`)
# MAGIC 6. Consistencia de `delete_date` — sección dedicada, independiente de la segmentación anterior
# MAGIC 7. Fila "Desconocido" — comprobación de duplicidad entre migración e incremental
# MAGIC 8. Counts agregados por `system` y `status`
# MAGIC 9. NULLs en columnas exclusivas de LHF, por segmento
# MAGIC 10. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes:**
# MAGIC - `id_license` / `id_thirdparties`: la migración los copia directamente del `IdPartner`/`IdSocio`
# MAGIC   de LHF (mismo espacio de IDs que usa `dim_license`/`dim_thirdparties`, que también preservan
# MAGIC   sus IDs originales de LHF 1:1). El incremental, en cambio, los resuelve mediante `JOIN` contra
# MAGIC   `dim_license`/`dim_thirdparties` por `src_license_id`/`src_thirdparties_id`. Si ambas cadenas
# MAGIC   preservan los IDs correctamente, deberían coincidir — este notebook lo comprueba dentro del
# MAGIC   hash de `untouched`, no lo asume.
# MAGIC - `delete_date` se excluye del hash de integridad y de la comparativa blanda estándar: el paso
# MAGIC   de bajas del incremental lo actualiza con un `MERGE` que **no** toca `update_date`, así que la
# MAGIC   segmentación untouched/reconciled no lo detectaría correctamente. Se valida en la sección 6
# MAGIC   con lógica propia.
# MAGIC - `src_partnership_id`: confirmado que en LHF (`SociedadDynId`) ya viene en mayúsculas, igual que
# MAGIC   `UPPER(a.AccountId)` en el incremental — no debería haber riesgo de duplicación por case en la
# MAGIC   clave del `MERGE`. Se comprueba igualmente vía `norm()` en todas las comparaciones por robustez.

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
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.sociedad"

# Tabla destino (Gold) - alimentada por migración + incremental
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_partnership"

# Clave de comparación
KEY = "id_partnership"

# GUID fijo de "Desconocido" que ambos procesos pueden inyectar de forma independiente
UNKNOWN_ID = "00000000-0000-0000-0000-000000000000"

# Mapeo LHF -> destino, igual que en migration_16_partnership.py (tras el fix de tipos)
COLUMN_MAPPING = {
    "NumeroCuenta":       ("account_number",         "string"),
    "CodEstado":          ("cod_status",             "int"),
    "FechaEliminado":     ("delete_date",            "timestamp"),
    "FechaUtcCarga":      ("fecha_utc_carga",        "string"),
    "IdPartner":          ("id_license",             "bigint"),
    "IdSociedad":         ("id_partnership",         "bigint"),
    "IdSistema":          ("id_system",              "int"),
    "IdSocio":            ("id_thirdparties",        "bigint"),
    "HASH_CODE_TYPE1":    ("hash_code_type1",        "string"),
    "PartnerDynId":       ("src_license_id",         "string"),
    "SociedadDynId":      ("src_partnership_id",     "string"),
    "SociedadNombre":     ("partnership",            "string"),
    "Estado":             ("status",                 "string"),
    "Sistema":            ("system",                 "string"),
    "SocioDynId":         ("src_thirdparties_id",    "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental.
# delete_date se excluye deliberadamente (ver nota de diseño en la cabecera).
HASH_COLS_UNTOUCHED = [
    "account_number", "cod_status", "id_license", "id_system", "id_thirdparties",
    "hash_code_type1", "src_license_id", "src_partnership_id", "partnership",
    "status", "system", "src_thirdparties_id", "fecha_utc_carga",
]

# Campos "conceptualmente equivalentes" para la comparativa blanda en reconciliados.
# Se excluyen src_partnership_id/partnership (clave del MERGE, no cambian por construcción)
# y delete_date (tratado aparte en la sección 6).
SOFT_COMPARE_COLS = [
    "account_number", "cod_status", "id_license", "id_system",
    "id_thirdparties", "src_license_id", "status", "system", "src_thirdparties_id",
]

# Columnas exclusivas de LHF/migración, sin equivalente en la lógica del incremental
ASYMMETRIC_COLS = ["hash_code_type1", "fecha_utc_carga"]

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
    """Normaliza una fecha/hora a timestamp antes de comparar como texto, para no
    generar falsos mismatches por formato."""
    return upper(trim(coalesce(c.cast("timestamp").cast("string"), lit(""))))

def build_hash(df, alias):
    """Hash de contenido sobre HASH_COLS_UNTOUCHED (delete_date excluido a propósito)."""
    parts = [norm(col(c)) for c in HASH_COLS_UNTOUCHED]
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
# MAGIC Se separa `dim_partnership` en tres grupos frente al origen LHF:
# MAGIC - **untouched**: `id_partnership` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_partnership` viene de la migración pero `update_date > insert_date`
# MAGIC   (el incremental encontró su clave de negocio y actualizó campos de contenido).
# MAGIC - **new**: `id_partnership` NO existe en el origen LHF (alta pura del incremental).
# MAGIC
# MAGIC Nota: esta segmentación se basa en `insert_date`/`update_date`, que **no** se ve afectada
# MAGIC por cambios exclusivos de `delete_date` (ver sección 6).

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
# MAGIC
# MAGIC Comparación 1:1 estricta contra LHF (excluye `delete_date`, ver sección 6). Incluye
# MAGIC `id_license`/`id_thirdparties` — si el espacio de IDs de `dim_license`/`dim_thirdparties`
# MAGIC no coincide 1:1 con LHF, aparecería aquí como mismatch.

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
# MAGIC Dynamics (cambios de status, cuenta, sistema, etc.) posteriores a la foto de LHF.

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
# MAGIC ## 6. Consistencia de `delete_date`
# MAGIC
# MAGIC Sección independiente de la segmentación anterior. El incremental solo puede escribir
# MAGIC `delete_date` cuando estaba `NULL` en destino (`condition="target.delete_date IS NULL"`),
# MAGIC así que si LHF ya traía una fecha de baja, debe permanecer intacta pase lo que pase.
# MAGIC
# MAGIC Categorías:
# MAGIC - **ambos NULL**: nunca dado de baja. OK.
# MAGIC - **ambos con fecha, coinciden**: baja histórica preservada intacta. OK.
# MAGIC - **LHF con fecha, destino NULL**: se ha perdido una fecha de baja histórica. KO.
# MAGIC - **LHF con fecha, destino con fecha distinta**: el incremental tocó un campo que no debía
# MAGIC   (violación de la condición `IS NULL`). KO.
# MAGIC - **LHF NULL, destino con fecha**: baja detectada por el incremental tras la foto de LHF.
# MAGIC   Esperado por diseño. REVISAR (no es la fecha real de baja en Dynamics, es el momento en
# MAGIC   que corrió el incremental — asimetría conocida, no se corrige aquí).

# COMMAND ----------

df_delete_compare = (
    df_expected.select(KEY, norm_ts(col("delete_date")).alias("delete_src"))
    .join(
        df_dst_migrated.select(KEY, norm_ts(col("delete_date")).alias("delete_dst")),
        on=KEY, how="inner",
    )
    .withColumn("src_is_null", col("delete_src") == lit(""))
    .withColumn("dst_is_null", col("delete_dst") == lit(""))
)

cnt_delete_both_null = df_delete_compare.filter(col("src_is_null") & col("dst_is_null")).count()
cnt_delete_match = df_delete_compare.filter(
    (~col("src_is_null")) & (~col("dst_is_null")) & (col("delete_src") == col("delete_dst"))
).count()
cnt_delete_lost = df_delete_compare.filter((~col("src_is_null")) & col("dst_is_null")).count()
cnt_delete_overwritten = df_delete_compare.filter(
    (~col("src_is_null")) & (~col("dst_is_null")) & (col("delete_src") != col("delete_dst"))
).count()
cnt_delete_new_by_incremental = df_delete_compare.filter(col("src_is_null") & (~col("dst_is_null"))).count()

print(f"Ambos sin fecha de baja                              : {cnt_delete_both_null}")
print(f"Fecha de baja histórica preservada intacta           : {cnt_delete_match}")
print(f"Fecha de baja histórica PERDIDA (LHF sí, destino no) : {cnt_delete_lost}")
print(f"Fecha de baja histórica SOBREESCRITA (viola IS NULL) : {cnt_delete_overwritten}")
print(f"Baja detectada por incremental tras la foto de LHF   : {cnt_delete_new_by_incremental}")

if cnt_delete_lost > 0:
    display(df_delete_compare.filter((~col("src_is_null")) & col("dst_is_null")).select(KEY))
if cnt_delete_overwritten > 0:
    display(df_delete_compare.filter(
        (~col("src_is_null")) & (~col("dst_is_null")) & (col("delete_src") != col("delete_dst"))
    ).select(KEY))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Fila "Desconocido" — comprobación de duplicidad
# MAGIC
# MAGIC La migración copia lo que traiga LHF; el incremental inyecta su propia fila fija en cada
# MAGIC ejecución (protegida solo por el `MERGE` en `src_partnership_id`+`partnership`). Si LHF
# MAGIC también trae una fila "Desconocido" propia con un `id_partnership` distinto, tendríamos dos
# MAGIC filas conceptualmente iguales en destino.

# COMMAND ----------

df_unknown_src = df_expected.filter(
    (norm(col("src_partnership_id")) == lit(UNKNOWN_ID)) | (norm(col("system")) == lit("DESCONOCIDO"))
)
df_unknown_dst = df_dst_raw.filter(
    (norm(col("src_partnership_id")) == lit(UNKNOWN_ID)) | (norm(col("system")) == lit("DESCONOCIDO"))
)

cnt_unknown_src = df_unknown_src.count()
cnt_unknown_dst = df_unknown_dst.count()

print(f"Filas 'Desconocido' en LHF     : {cnt_unknown_src}")
print(f"Filas 'Desconocido' en destino : {cnt_unknown_dst}")
display(df_unknown_src.select(KEY, "src_partnership_id", "partnership", "system"))
display(df_unknown_dst.select(KEY, "src_partnership_id", "partnership", "system"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Counts agregados
# MAGIC
# MAGIC ### 8.1 Por `system`

# COMMAND ----------

df_src_by_system = df_expected.groupBy("system").agg(count("*").alias("cnt_src"))
df_dst_by_system = df_dst_raw.groupBy("system").agg(count("*").alias("cnt_dst"))

df_system_compare = (
    df_src_by_system.join(df_dst_by_system, on="system", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_system_diffs = df_system_compare.filter(col("diff") != 0).count()
print(f"Valores de system con diferencias de conteo: {cnt_system_diffs}")
display(df_system_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 Por `status`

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
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (reconciliación, altas nuevas, bajas detectadas post-LHF).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0
cnt_unknown_diff = abs(cnt_unknown_src - cnt_unknown_dst)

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
    ("Integridad hash — registros NO tocados (excl. delete_date)", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Diferencias 'blandas' en reconciliados vs LHF", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Fechas de baja históricas perdidas (delete_date LHF -> NULL en destino)", str(cnt_delete_lost),
        "OK" if cnt_delete_lost == 0 else "KO"),
    ("Fechas de baja históricas sobreescritas indebidamente", str(cnt_delete_overwritten),
        "OK" if cnt_delete_overwritten == 0 else "KO"),
    ("Bajas detectadas por incremental tras la foto de LHF", str(cnt_delete_new_by_incremental),
        "OK" if cnt_delete_new_by_incremental == 0 else "REVISAR"),
    ("Diferencia en filas 'Desconocido' (LHF vs destino)", f"{cnt_unknown_src} vs {cnt_unknown_dst}",
        "OK" if cnt_unknown_diff == 0 and cnt_unknown_dst <= 1 else "REVISAR"),
    ("Valores de system con diferencias de conteo", str(cnt_system_diffs),
        "OK" if cnt_system_diffs == 0 else "REVISAR"),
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

