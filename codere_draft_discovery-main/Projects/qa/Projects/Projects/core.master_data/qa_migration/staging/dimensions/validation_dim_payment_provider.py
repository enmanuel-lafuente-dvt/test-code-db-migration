# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.ProveedorDinero` (LHF) vs `dim_payment_provider` (Gold)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_payment_provider`.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_payment_provider` entre ambas tablas (faltantes)
# MAGIC 2. Duplicados / nulos en clave
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados actualizados por el incremental vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — sobre migrados nunca tocados
# MAGIC 5. **Duplicidad de negocio por fuente** (mismo proveedor con más de un `id_payment_provider`)
# MAGIC 6. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Nota de diseño importante — riesgo de duplicación conocido:** la clave del `MERGE` del
# MAGIC incremental (`dim_payment_provider.py`) es `(src_payment_provider_id, source_code)`. La
# MAGIC migración no puebla `source_code` (queda `NULL` en todas las filas migradas), mientras que
# MAGIC el incremental siempre calcula `source_code = 2` (CDRID) o `5` (CABA). Como resultado, el
# MAGIC `MERGE` no reconoce ninguna fila migrada como "existente" y crea un alta nueva (con
# MAGIC `id_payment_provider` autogenerado) para cada proveedor que ya venía de LHF y también
# MAGIC aparece en CDRID/CABA — duplicando el proveedor de forma permanente tras el primer run
# MAGIC incremental. La única excepción es `DESCONOCIDO` (`id_payment_provider = 0`), que el propio
# MAGIC incremental comprueba explícitamente antes de insertar. La Sección 5 de este notebook
# MAGIC detecta este patrón explícitamente.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, coalesce, lit, concat_ws, sha2, count, when, collect_set, first, countDistinct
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
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.ProveedorDinero"

# Tabla destino (Gold: migración + incremental sobre la misma tabla)
DST_FULL = f"{CATALOG_PREFIX}gold_products.online.dim_payment_provider"

# Clave de comparación
KEY = "id_payment_provider"

# Mapeo LHF -> destino, igual que en migration_14_payment_provider.py (con payment_provider
# ya corregido a INT, ver conversación previa)
COLUMN_MAPPING = {
    "IdProveedorDinero":     ("id_payment_provider",     "bigint"),
    "ProveedorDineroDynId":  ("src_payment_provider_id", "string"),
    "ProveedorDineroDesc":   ("cod_payment_provider",    "string"),
    "ProveedorDineroValue":  ("payment_provider",        "int"),
    "FechaUtcCarga":         ("fecha_utc_carga",         "timestamp"),
    "HASH_CODE_TYPE1":       ("hash_code_type1",         "string"),
}

# Campos presentes en ambos lados y comparables por hash cuando el registro
# NO ha sido tocado por el incremental.
HASH_COLS_UNTOUCHED = ["src_payment_provider_id", "cod_payment_provider", "payment_provider"]

# Columnas asimétricas: propias de LHF (no las escribe el incremental) o propias
# del incremental (no las puebla la migración, ver nota de diseño arriba).
ASYMMETRIC_COLS = ["fecha_utc_carga", "hash_code_type1", "hashcode", "source_code"]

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
# MAGIC - **untouched**: `id_payment_provider` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_payment_provider` viene de la migración pero `update_date > insert_date`.
# MAGIC   Dado el problema de clave descrito arriba, se espera que este grupo esté vacío hoy.
# MAGIC - **new**: `id_payment_provider` NO existe en el origen LHF (alta del incremental — puede
# MAGIC   incluir tanto proveedores realmente nuevos como duplicados de proveedores ya migrados,
# MAGIC   ver Sección 5).

# COMMAND ----------

df_dst_raw = spark.table(DST_FULL)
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

print(f"Total registros destino                          : {total_dst}")
print(f"  - Migrados, nunca tocados por incremental       : {cnt_untouched}")
print(f"  - Migrados, actualizados por incremental        : {cnt_reconciled}")
print(f"  - Altas del incremental (nuevas o duplicadas)   : {cnt_new}")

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

print(f"Registros 'untouched' con hash idéntico a LHF : {cnt_match_untouched} / {cnt_untouched}")
print(f"Registros 'untouched' con contenido distinto  : {cnt_mismatch_untouched}")
if cnt_mismatch_untouched > 0:
    display(df_mismatch_untouched.select(KEY))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Duplicidad de negocio por fuente
# MAGIC
# MAGIC Detecta si un mismo proveedor (`src_payment_provider_id`) aparece en destino con más de
# MAGIC un `id_payment_provider` — el síntoma esperado del problema de clave descrito en la
# MAGIC cabecera. `cod_payment_provider` (nombre del proveedor) se incluye solo para dar contexto;
# MAGIC no es un dato sensible, es un catálogo de negocio.

# COMMAND ----------

df_business_dup = (
    df_dst_raw
    .groupBy("src_payment_provider_id")
    .agg(
        countDistinct(col(KEY)).alias("cnt_ids"),
        collect_set(col("id_payment_provider")).alias("ids"),
        collect_set(col("source_code")).alias("source_codes"),
        first("cod_payment_provider").alias("cod_payment_provider"),
    )
    .filter(col("cnt_ids") > 1)
)

cnt_business_dup = df_business_dup.count()
print(f"Proveedores con más de un id_payment_provider en destino: {cnt_business_dup}")
display(df_business_dup)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (altas nuevas realmente nuevas).
# MAGIC - **KO**: hay incidencias que requieren investigación — incluye la duplicidad de negocio
# MAGIC   de la Sección 5, tratada como incidencia real y no como diferencia esperada.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados actualizados por incremental", str(cnt_reconciled), "INFO"),
    ("Altas del incremental (nuevas o duplicadas)", str(cnt_new), "INFO"),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Proveedores duplicados por fuente (bug de clave del merge)", str(cnt_business_dup),
        "OK" if cnt_business_dup == 0 else "KO"),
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
