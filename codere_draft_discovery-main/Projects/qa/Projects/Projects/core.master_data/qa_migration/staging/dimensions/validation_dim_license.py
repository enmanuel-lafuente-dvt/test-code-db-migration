# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.partner` (LHF) vs `dim_license` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_license`, teniendo en cuenta que el
# MAGIC proceso incremental (`dim_license.py`) puede haber **reconciliado** registros
# MAGIC migrados con datos frescos de Dynamics — en cuyo caso NO deben coincidir 1:1 con LHF.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_license` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en claves
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Trazabilidad de registros reconciliados frente al origen Dynamics de `dim_license.py`
# MAGIC 6. Comparativa "blanda" de campos conceptualmente equivalentes en reconciliados vs LHF
# MAGIC 7. Counts agregados por país y por `id_system`
# MAGIC 8. NULLs en columnas asimétricas entre migración e incremental, por segmento
# MAGIC 9. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Nota de diseño importante:** `id_system` se calcula de forma distinta en cada
# MAGIC proceso — en la migración es el `IdSistema` crudo de LHF; en `dim_license.py` es una
# MAGIC reclasificación a 4 valores (0/1/2/3) según el GUID de sistema en Dynamics. Por eso
# MAGIC este campo se excluye de las comparaciones de contenido en registros reconciliados:
# MAGIC una diferencia ahí es **esperada**, no un error.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, coalesce, lit, concat_ws, sha2, count, when
)
from datetime import datetime

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros de configuración

# COMMAND ----------

# Tabla origen (LHF)
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.partner"

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_license"

# Origen incremental (Dynamics, el que usa dim_license.py)
SILVER_DYNAMIC_CATALOG = f"{CATALOG_PREFIX}silver_dynamics"

# Clave de comparación
KEY = "id_license"

# Mapeo LHF -> destino, igual que en migration_02_license.py
COLUMN_MAPPING = {
    "PaisCodISO2":         ("cod_country_iso_2",        "string"),
    "MonedaCodISO":        ("cod_currency_iso",         "string"),
    "CodEstado":           ("cod_status",               "int"),
    "Pais":                ("country",                  "string"),
    "HASH_CODE_TYPE1":     ("hash_code_type1",          "string"),
    "IdPartner":           ("id_license",               "bigint"),
    "IdSistema":           ("id_system",                "int"),
    "FechaUtcCarga":       ("fecha_utc_carga",          "string"),
    "IsOnline":            ("is_online",                "int"),
    "PartnerDynId":        ("src_license_id",           "string"),
    "PartnerNombre":       ("license",                  "string"),
    "PartnerNodoId":       ("license_node_id",          "int"),
    "PaisCodISON":         ("num_country_iso",          "bigint"),
    "MonedaCodISON":       ("num_currency_iso",         "int"),
    "CodSociedadSAP":      ("partnership_sap_code",     "string"),
    "SociedadSAPNombre":   ("partnership_sap",          "string"),
    "Estado":              ("status",                   "string"),
    "Sistema":             ("system",                   "string"),
}

# Campos presentes en ambos lados y comparables por hash cuando el registro
# NO ha sido tocado por el incremental (incluye id_system: en un registro
# intacto, el valor cargado por la migracion es literalmente el mismo).
HASH_COLS_UNTOUCHED = [
    "id_system", "system", "src_license_id", "license", "cod_status", "status",
    "license_node_id", "partnership_sap_code", "partnership_sap", "is_online",
    "country", "cod_country_iso_2", "num_country_iso", "cod_currency_iso", "num_currency_iso",
]

# Campos "conceptualmente equivalentes" para la comparativa blanda en
# reconciliados: mismo subconjunto SIN id_system (se excluye a proposito,
# ver nota de diseño arriba).
SOFT_COMPARE_COLS = [c for c in HASH_COLS_UNTOUCHED if c != "id_system"]

# Columnas que solo pueblan uno de los dos procesos (asimetria conocida)
ASYMMETRIC_COLS = ["cod_country", "time_zone", "hash_code_type1", "fecha_utc_carga"]

VALIDATION_TS = datetime.now()

print(f"Origen         : {SRC_FULL}")
print(f"Destino        : {DST_FULL}")
print(f"Origen Dynamics: {SILVER_DYNAMIC_CATALOG}.css.iav_partner")
print(f"Fecha de ejecución: {VALIDATION_TS}")


# Fila fija "Desconocido" que AMBOS notebooks inyectan de forma independiente
# (migration_02_license.py la trae de LHF, dim_license.py la genera ella misma).

UNKNOWN_SRC_LICENSE_ID = "00000000-0000-0000-0000-000000000000"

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
df_expected = df_expected.filter(
    upper(trim(coalesce(col("src_license_id").cast("string"), lit("")))) != UNKNOWN_SRC_LICENSE_ID
)
df_expected = row_hash(df_expected, HASH_COLS_UNTOUCHED, "hash_untouched")
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados, excl. fila DESCONOCIDO): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC Se separa `dim_license` en tres grupos frente al origen LHF:
# MAGIC - **untouched**: `id_license` viene de la migración y `insert_date == update_date`
# MAGIC   (nunca fue tocado por `dim_license.py`).
# MAGIC - **reconciled**: `id_license` viene de la migración pero `update_date > insert_date`
# MAGIC   (el incremental lo actualizó posteriormente).
# MAGIC - **new**: `id_license` NO existe en el origen LHF (alta pura del incremental).

# COMMAND ----------

df_dst_raw = spark.table(DST_FULL)
df_dst_raw = df_dst_raw.filter(
    upper(trim(coalesce(col("src_license_id").cast("string"), lit("")))) != UNKNOWN_SRC_LICENSE_ID
)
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

print(f"Total registros destino (excl. fila DESCONOCIDO)               : {total_dst}")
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
# MAGIC Esta es la única comparación 1:1 estricta contra LHF: si un registro migrado
# MAGIC no ha sido tocado por el incremental, su contenido debe ser idéntico byte a byte.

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
# MAGIC ## 5. Trazabilidad de registros reconciliados frente a Dynamics
# MAGIC
# MAGIC Todo registro reconciliado por `dim_license.py` debe tener su
# MAGIC `src_license_id`/`license` presentes en el origen que ese notebook consulta.

# COMMAND ----------

if cnt_reconciled == 0:
    print("No hay registros reconciliados que validar todavía.")
    cnt_orphan_reconciled = 0
else:
    df_dynamics_partner = spark.sql(f"""
        SELECT DISTINCT
            UPPER(prtnr.iav_partnerid) AS src_license_id,
            prtnr.iav_name AS license
        FROM {SILVER_DYNAMIC_CATALOG}.css.iav_partner AS prtnr
    """)

    df_reconciled_norm = df_dst_reconciled.select(
        KEY,
        upper(trim(col("src_license_id"))).alias("src_license_id"),
        trim(col("license")).alias("license"),
    )

    df_orphan_reconciled = df_reconciled_norm.join(
        df_dynamics_partner, on=["src_license_id", "license"], how="left_anti"
    )
    cnt_orphan_reconciled = df_orphan_reconciled.count()

    print(f"Registros reconciliados sin match en Dynamics: {cnt_orphan_reconciled} / {cnt_reconciled}")
    if cnt_orphan_reconciled > 0:
        display(df_orphan_reconciled.select(KEY))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Comparativa "blanda" de reconciliados vs LHF (sin `id_system`)
# MAGIC
# MAGIC Diferencias aquí no son necesariamente un error: pueden reflejar cambios reales
# MAGIC en Dynamics desde que se tomó la foto de LHF. Se informa campo a campo para
# MAGIC dar visibilidad, no se marca como KO.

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
# MAGIC ## 7. Counts agregados por país y por `id_system`
# MAGIC
# MAGIC Recordatorio: `id_system` se recalcula distinto en cada proceso (ver nota de
# MAGIC diseño al inicio), así que diferencias aquí son esperables para registros
# MAGIC reconciliados y no deben interpretarse como error de carga.

# COMMAND ----------

df_src_by_country = df_expected.groupBy("country").agg(count("*").alias("cnt_src"))
df_dst_by_country = df_dst_raw.groupBy("country").agg(count("*").alias("cnt_dst"))

df_country_compare = (
    df_src_by_country.join(df_dst_by_country, on="country", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_country_diffs = df_country_compare.filter(col("diff") != 0).count()
print(f"Países con diferencias de conteo: {cnt_country_diffs}")
display(df_country_compare)

df_src_by_system = df_expected.groupBy("id_system").agg(count("*").alias("cnt_src"))
df_dst_by_system = df_dst_raw.groupBy("id_system").agg(count("*").alias("cnt_dst"))
df_system_compare = (
    df_src_by_system.join(df_dst_by_system, on="id_system", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .orderBy("id_system")
)
print("Distribución por id_system (informativo, no comparable 1:1 por el recalculo):")
display(df_system_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. NULLs en columnas asimétricas, por segmento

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
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (reconciliación, recalculo de campos).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0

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
    ("Trazabilidad reconciliados vs Dynamics", f"{cnt_reconciled - cnt_orphan_reconciled}/{cnt_reconciled}" if cnt_reconciled > 0 else "N/A",
        "OK" if cnt_orphan_reconciled == 0 else "KO"),
    ("Diferencias 'blandas' en reconciliados vs LHF (excl. id_system)", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Países con diferencias de conteo", str(cnt_country_diffs),
        "OK" if cnt_country_diffs == 0 else "REVISAR"),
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
