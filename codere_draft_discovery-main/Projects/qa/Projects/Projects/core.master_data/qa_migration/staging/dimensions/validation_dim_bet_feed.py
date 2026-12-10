# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.Producto` (LHF) vs `dim_bet_feed` (Gold)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_bet_feed`, tras alinear `cod_product`/
# MAGIC `cod_subproduct` a STRING en ambos notebooks.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_product` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en clave (por `id_product` y por la clave de negocio `cod_product`+
# MAGIC    `cod_subproduct`)
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs migrados reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Comparativa "blanda" de campos en reconciliados vs LHF
# MAGIC 6. Filas fijas "DESCONOCIDO" (`id_product=0`) / "PlayerProps" (`id_product=-1`)
# MAGIC 7. `subproduct_group` por segmento — columna 100% derivada, sin equivalente en LHF
# MAGIC 8. Counts agregados por `subproduct_group`
# MAGIC 9. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes:**
# MAGIC - `subproduct_group` es una traducción derivada (~30 valores de sistema a 4 categorías)
# MAGIC   calculada únicamente por el incremental — no existe en LHF. Se espera NULL en filas
# MAGIC   `untouched`, poblado en `reconciled`/`new`.
# MAGIC - Las filas fijas `id_product=0`/`-1` se insertan en el incremental solo si no existen ya
# MAGIC   (comprobación directa por `id_product`, no por clave de negocio) — si LHF ya trae
# MAGIC   contenido para esos IDs, el contenido de LHF prevalece silenciosamente y el valor de
# MAGIC   fallback del incremental nunca se aplica. Esto se reporta como REVISAR si difiere, no KO,
# MAGIC   porque es el comportamiento esperado del diseño actual.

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
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.Producto"

# Tabla destino (Gold)
DST_FULL = f"{CATALOG_PREFIX}gold_products.online.dim_bet_feed"

# Clave de comparación
KEY = "id_product"

# Clave de negocio del MERGE del incremental
BUSINESS_KEY = ["cod_product", "cod_subproduct"]

# ¿Se ha ejecutado la migración antes de esta corrida del incremental? Si es False (solo
# incremental), id_product lo asigna la IDENTITY sin relación con IdProducto de LHF —
# comparar por id_product haría que casi todo pareciera "nuevo". En ese caso se compara
# por natural_key (misma clave de negocio que usa el MERGE del incremental, normalizada).
MIGRATION_EXECUTED = True  # cambiar a False para validar el escenario "solo incremental"

# Clave natural, construida a partir de BUSINESS_KEY, normalizada (ver build_natural_key)
NATURAL_KEY_COL = "natural_key"

# Clave efectivamente usada para el join LHF-destino en el resto del notebook
COMPARE_KEY = KEY if MIGRATION_EXECUTED else NATURAL_KEY_COL

# IDs fijos de referencia
FIXED_IDS = {0: "DESCONOCIDO", -1: "PlayerProps"}

# Mapeo LHF -> destino, igual que en migration_13_bet_feed.py
COLUMN_MAPPING = {
    "CodProducto":       ("cod_product",       "string"),
    "CodSubproducto":    ("cod_subproduct",     "string"),
    "IdProducto":        ("id_product",         "bigint"),
    "DescProducto":      ("product",            "string"),
    "DescSubproducto":   ("subproduct",         "string"),
    "HASH_CODE_TYPE1":   ("hash_code_type1",    "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental
# (subproduct_group excluido: no existe en LHF)
HASH_COLS_UNTOUCHED = ["cod_product", "cod_subproduct", "product", "subproduct", "hash_code_type1"]

# Campos que el incremental puede actualizar en un registro reconciliado.
# Se excluye la clave de negocio (cod_product/cod_subproduct) y hash_code_type1 (LHF-only).
SOFT_COMPARE_COLS = ["product", "subproduct"]

# Columnas exclusivas de LHF/migración, sin equivalente en el incremental
ASYMMETRIC_COLS = ["hash_code_type1"]

VALIDATION_TS = datetime.now()

print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")
print(f"MIGRATION_EXECUTED : {MIGRATION_EXECUTED}  (clave de comparación: {COMPARE_KEY})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))

def build_hash(df, alias):
    parts = [norm(col(c)) for c in HASH_COLS_UNTOUCHED]
    return df.withColumn(alias, sha2(concat_ws("|", *parts), 256))

def build_natural_key(cod_product_col="cod_product", cod_subproduct_col="cod_subproduct"):
    return concat_ws("|", norm(col(cod_product_col)), norm(col(cod_subproduct_col)))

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
df_expected = df_expected.withColumn(NATURAL_KEY_COL, build_natural_key())
df_expected = build_hash(df_expected, "hash_untouched")
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC - **untouched**: `id_product` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_product` viene de la migración pero `update_date > insert_date`.
# MAGIC - **new**: `id_product` NO existe en el origen LHF (altas nuevas del incremental).

# COMMAND ----------

df_dst_raw = spark.table(DST_FULL)
df_dst_raw = df_dst_raw.withColumn(NATURAL_KEY_COL, build_natural_key())
df_dst_raw = spark.table(DST_FULL)
df_dst_raw = df_dst_raw.withColumn(NATURAL_KEY_COL, build_natural_key())

# Si la tabla la creó solo el incremental (dim_bet_feed.py), no existe hash_code_type1
# (esa columna solo la declara migration_13_bet_feed.py). Se trata como NULL para poder
# construir el hash sin fallar — como hash_code_type1 ya está en ASYMMETRIC_COLS/es
# LHF-only, esto no falsea la comparación: simplemente esas filas nunca podrán tener
# hash_untouched == al de LHF si algún día se compara (cosa que solo pasa con
# MIGRATION_EXECUTED=True, donde la tabla sí la crea la migración y la columna existe).
missing_dst_cols = [c for c in HASH_COLS_UNTOUCHED if c not in df_dst_raw.columns]
if missing_dst_cols:
    print(f"AVISO: columnas ausentes en {DST_FULL} (se tratan como NULL): {missing_dst_cols}")
    for c in missing_dst_cols:
        df_dst_raw = df_dst_raw.withColumn(c, lit(None).cast("string"))

df_dst_raw = build_hash(df_dst_raw, "hash_untouched")
df_dst_raw.cache()

total_dst = df_dst_raw.count()

df_dst_migrated = df_dst_raw.join(df_expected.select(COMPARE_KEY).distinct(), on=COMPARE_KEY, how="inner")
df_dst_new = df_dst_raw.join(df_expected.select(COMPARE_KEY).distinct(), on=COMPARE_KEY, how="left_anti")

if MIGRATION_EXECUTED:
    df_dst_untouched = df_dst_migrated.filter(col("update_date") == col("insert_date"))
    df_dst_reconciled = df_dst_migrated.filter(col("update_date") > col("insert_date"))
else:
    # Sin migración previa no existe el segmento "nunca tocado": todo lo que hay en destino
    # lo generó el incremental desde BetResults. El match por natural_key se trata en bloque
    # como "reconciliado" para las comparativas de contenido de las secciones 5 y 7.
    df_dst_untouched = df_dst_migrated.filter(lit(False))
    df_dst_reconciled = df_dst_migrated

cnt_untouched = df_dst_untouched.count()
cnt_reconciled = df_dst_reconciled.count()
cnt_new = df_dst_new.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Correspondencia de IDs, duplicados y nulos

# COMMAND ----------

df_ids_missing_in_dst = df_expected.select(COMPARE_KEY).distinct().join(
    df_dst_raw.select(COMPARE_KEY).distinct(), on=COMPARE_KEY, how="left_anti"
)
cnt_ids_missing_in_dst = df_ids_missing_in_dst.count()
print(f"Claves de LHF que faltan en destino ({COMPARE_KEY}): {cnt_ids_missing_in_dst}")
if not MIGRATION_EXECUTED:
    print("MIGRATION_EXECUTED=False: puede haber productos/subproductos de LHF sin match si no")
    print("aparecen en BetResults de los 3 sistemas — un valor >0 aquí no es necesariamente KO.")
display(df_ids_missing_in_dst.limit(1000))

df_dup_src = df_expected.groupBy(KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst_raw.groupBy(KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
cnt_dup_src = df_dup_src.count()
cnt_dup_dst = df_dup_dst.count()
print(f"IDs duplicados en LHF (por id_product)     : {cnt_dup_src}")
print(f"IDs duplicados en destino (por id_product) : {cnt_dup_dst}")
if cnt_dup_src > 0:
    display(df_dup_src)
if cnt_dup_dst > 0:
    display(df_dup_dst)

cnt_null_ids_dst = df_dst_raw.filter(col(KEY).isNull()).count()
print(f"IDs nulos en destino: {cnt_null_ids_dst}")

df_dup_business_key_dst = df_dst_raw.groupBy(*BUSINESS_KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
cnt_dup_business_key_dst = df_dup_business_key_dst.count()
print(f"Combinaciones cod_product/cod_subproduct duplicadas en destino: {cnt_dup_business_key_dst}")
if cnt_dup_business_key_dst > 0:
    display(df_dup_business_key_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Integridad de valores — hash exacto (solo registros NUNCA tocados)

# COMMAND ----------

if cnt_untouched == 0:
    print("Sin registros 'nunca tocados' que comparar (esperado si MIGRATION_EXECUTED=False).")
    cnt_match_untouched = 0
    cnt_mismatch_untouched = 0
else:
    df_compare_untouched = df_expected.select(COMPARE_KEY, "hash_untouched").join(
        df_dst_untouched.select(COMPARE_KEY, col("hash_untouched").alias("hash_dst")),
        on=COMPARE_KEY, how="inner",
    )
    df_mismatch_untouched = df_compare_untouched.filter(col("hash_untouched") != col("hash_dst"))
    cnt_mismatch_untouched = df_mismatch_untouched.count()
    cnt_match_untouched = cnt_untouched - cnt_mismatch_untouched
    print(f"Registros 'untouched' con hash idéntico a LHF   : {cnt_match_untouched} / {cnt_untouched}")
    print(f"Registros 'untouched' con contenido distinto    : {cnt_mismatch_untouched}")
    if cnt_mismatch_untouched > 0:
        display(df_mismatch_untouched.select(COMPARE_KEY))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Comparativa "blanda" de reconciliados vs LHF

# COMMAND ----------

if cnt_reconciled == 0:
    print("No hay registros reconciliados que comparar todavía.")
    soft_diff_counts = {}
else:
    # Las filas fijas (DESCONOCIDO/PlayerProps) se validan aparte en la Sección 6, con su propia
    # lógica de "contenido esperado". Si LHF trae por casualidad una fila con la misma clave de
    # negocio (p.ej. cod_product=-1, cod_subproduct=-1 con descripción distinta), no debe contarse
    # aquí como una discrepancia de reconciliación.
    fixed_natural_keys = [f"{str(k).upper()}|{str(k).upper()}" for k in FIXED_IDS]
    
    df_expected_r = df_expected.select(COMPARE_KEY, *SOFT_COMPARE_COLS)
    df_dst_r = df_dst_reconciled.select(COMPARE_KEY, *SOFT_COMPARE_COLS)

    soft_diff_counts = {}
    for c in SOFT_COMPARE_COLS:
        diff_cnt = (
            df_expected_r.select(COMPARE_KEY, norm(col(c)).alias("v_src"))
            .join(df_dst_r.select(COMPARE_KEY, norm(col(c)).alias("v_dst")), on=COMPARE_KEY, how="inner")
            .filter(col("v_src") != col("v_dst"))
            .count()
        )
        soft_diff_counts[c] = diff_cnt
        print(f"  - {c}: {diff_cnt} diferencias / {cnt_reconciled} reconciliados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Filas fijas "DESCONOCIDO" / "PlayerProps"

# COMMAND ----------

cnt_fixed_content_diff = 0
for fixed_id, expected_name in FIXED_IDS.items():
    cnt = df_dst_raw.filter(col(KEY) == lit(fixed_id)).count()
    print(f"Fila fija id_product={fixed_id}: {cnt} ocurrencia(s) en destino (esperado: 1)")

    row = df_dst_raw.filter(col(KEY) == lit(fixed_id)).select("cod_product", "cod_subproduct", "subproduct", "product").limit(1).collect()
    if row:
        r = row[0]
        is_fallback_content = (
            str(r["cod_product"]) == str(fixed_id)
            and str(r["cod_subproduct"]) == str(fixed_id)
            and (r["subproduct"] or "").upper() == expected_name.upper()
        )
        print(f"  Contenido actual: cod_product={r['cod_product']}, cod_subproduct={r['cod_subproduct']}, subproduct={r['subproduct']}, product={r['product']}")
        print(f"  ¿Coincide con el fallback del incremental ({expected_name})?: {is_fallback_content}")
        if not is_fallback_content:
            cnt_fixed_content_diff += 1

df_lhf_fixed_conflict = df_expected.filter(col(KEY).isin(list(FIXED_IDS.keys())))
cnt_lhf_fixed_conflict = df_lhf_fixed_conflict.count()
print(f"\nFilas en LHF con id_product en {list(FIXED_IDS.keys())}: {cnt_lhf_fixed_conflict}")
if cnt_lhf_fixed_conflict > 0:
    display(df_lhf_fixed_conflict.select(KEY, "cod_product", "cod_subproduct", "product", "subproduct"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. `subproduct_group` por segmento
# MAGIC
# MAGIC Columna 100% derivada, sin equivalente en LHF. Se espera NULL en `untouched`, poblada en
# MAGIC `reconciled`/`new`. Un NULL en `reconciled`/`new` sería una incidencia real (el incremental
# MAGIC debería haberla calculado siempre).

# COMMAND ----------

df_dst_flagged = (
    df_dst_raw
    .join(df_dst_untouched.select(COMPARE_KEY).withColumn("origin", lit("untouched")), on=COMPARE_KEY, how="left")
    .join(df_dst_reconciled.select(COMPARE_KEY).withColumn("origin2", lit("reconciled")), on=COMPARE_KEY, how="left")
    .withColumn("origin", coalesce(col("origin"), col("origin2"), lit("new")))
    .drop("origin2")
)

df_subgroup_report = (
    df_dst_flagged.groupBy("origin")
    .agg(
        count(when(col("subproduct_group").isNull(), 1)).alias("subproduct_group_nulls"),
        count(lit(1)).alias("total_rows"),
    )
    .orderBy("origin")
)
display(df_subgroup_report)

cnt_subgroup_null_unexpected = df_dst_flagged.filter(
    (col("origin") != "untouched") & col("subproduct_group").isNull()
).count()
print(f"Filas reconciled/new con subproduct_group NULL (inesperado): {cnt_subgroup_null_unexpected}")

# Columnas exclusivas de LHF, por segmento (patrón habitual)
agg_exprs = [count(when(col(c).isNull(), 1)).alias(f"{c}_nulls") for c in ASYMMETRIC_COLS] + \
            [count(lit(1)).alias("total_rows")]
df_null_report = df_dst_flagged.groupBy("origin").agg(*agg_exprs).orderBy("origin")
display(df_null_report)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Counts agregados por `subproduct_group`

# COMMAND ----------

df_group_counts = df_dst_raw.groupBy("subproduct_group").agg(count("*").alias("cnt")).orderBy(col("cnt").desc())
display(df_group_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (reconciliación, altas nuevas,
# MAGIC   contenido de filas fijas heredado de LHF en vez del fallback del incremental).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0
cnt_fixed_missing_or_dup = sum(1 for fixed_id in FIXED_IDS if df_dst_raw.filter(col(KEY) == lit(fixed_id)).count() != 1)

resumen = [
    ("MIGRATION_EXECUTED", str(MIGRATION_EXECUTED), "INFO"),
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados reconciliados por incremental", str(cnt_reconciled), "INFO"),
    ("Altas nuevas (no vienen de LHF)", str(cnt_new), "INFO"),
    (f"IDs de LHF faltantes en destino ({COMPARE_KEY})", str(cnt_ids_missing_in_dst),
        ("OK" if cnt_ids_missing_in_dst == 0 else "KO") if MIGRATION_EXECUTED
        else ("OK" if cnt_ids_missing_in_dst == 0 else "INFO")),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino (id_product)", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("Combinaciones cod_product/cod_subproduct duplicadas en destino", str(cnt_dup_business_key_dst),
        "OK" if cnt_dup_business_key_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados",
        f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)" if cnt_untouched > 0 else "N/A (MIGRATION_EXECUTED=False)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Diferencias 'blandas' en reconciliados vs LHF", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Filas fijas ausentes o duplicadas (DESCONOCIDO / PlayerProps)", str(cnt_fixed_missing_or_dup),
        "OK" if cnt_fixed_missing_or_dup == 0 else "KO"),
    ("Contenido de filas fijas no coincide con el fallback del incremental (viene de LHF)", str(cnt_fixed_content_diff),
        "OK" if cnt_fixed_content_diff == 0 else "REVISAR"),
    ("subproduct_group NULL en reconciled/new (inesperado)", str(cnt_subgroup_null_unexpected),
        "OK" if cnt_subgroup_null_unexpected == 0 else "KO"),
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

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     IdProducto,
# MAGIC     CodProducto,
# MAGIC     CodSubproducto,
# MAGIC     DescProducto,
# MAGIC     DescSubproducto,
# MAGIC     HASH_CODE_TYPE1
# MAGIC FROM pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.Producto
# MAGIC WHERE (CodProducto, CodSubproducto) IN (
# MAGIC     SELECT CodProducto, CodSubproducto
# MAGIC     FROM pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.Producto
# MAGIC     GROUP BY CodProducto, CodSubproducto
# MAGIC     HAVING COUNT(*) > 1
# MAGIC )
# MAGIC ORDER BY CodProducto, CodSubproducto, IdProducto
