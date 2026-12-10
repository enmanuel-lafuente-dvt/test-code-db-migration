# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.rangocantidadesjugadas` (LHF) vs `dim_range_amount_placed_bet` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la fuente origen (LHF)
# MAGIC y la tabla incremental gold, para dar visibilidad al negocio sobre la calidad del proceso.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_range_amount_placed_bet` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Igualdad de contenido mediante hash (registros que coinciden exactamente)
# MAGIC 3. Registros con mismo ID pero contenido distinto (mismatches)
# MAGIC 4. Duplicados / nulos en claves
# MAGIC 5. Counts agregados por `range_amount_placed_bet_desc`
# MAGIC 6. Resumen ejecutivo final con estado OK / KO
# MAGIC
# MAGIC **Nota importante:** el destino tiene 10 tramos (`id` 0-9) frente a los 11 de LHF
# MAGIC (`id` 0-10). El incremental fusionó los tramos LHF `5` (ENTRE 10 Y 20) y `6` (ENTRE 20
# MAGIC Y 50) en un único tramo `ENTRE 10 Y 50`, desplazando en -1 todos los IDs siguientes
# MAGIC (LHF `7..10` -> destino `6..9`). Por diseño, esto genera de forma **esperada**:
# MAGIC - id `6` de LHF como "faltante" en destino (absorbido dentro del id `5`)
# MAGIC - mismatch de contenido en el id `5` (rango ampliado)
# MAGIC - mismatch de contenido en los ids `7`, `8`, `9`, `10` de LHF frente a sus
# MAGIC   equivalentes desplazados (`6`, `7`, `8`, `9`) en destino, ya que la comparación
# MAGIC   aquí sigue siendo estrictamente por igualdad de `id`, no por rango.
# MAGIC
# MAGIC Estas incidencias deben interpretarse a la luz de este desfase conocido antes de
# MAGIC escalarlas como error de carga.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, coalesce, lit, concat_ws, sha2, count
)
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ###Constants

# COMMAND ----------

# MAGIC %run ../../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros de configuración

# COMMAND ----------

# Tabla origen (LHF)
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.rangocantidadesjugadas"

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_range_amount_placed_bet"

# Clave de comparación
KEY_SRC = "IdRangoCantidadesJugadas"
KEY_DST = "id_range_amount_placed_bet"

# Tabla opcional donde guardar el histórico de resultados de validación (auditoría)
SAVE_RESULTS = True
RESULTS_TABLE = f"{CATALOG_PREFIX}gold_products.sportbook.validation_log_dim_range_amount_placed_bet"

VALIDATION_TS = datetime.now()

print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto y campos numéricos de forma robusta
# MAGIC
# MAGIC Los importes se normalizan a `decimal(18,2)` y los céntimos a `bigint` antes de
# MAGIC convertir a texto, para evitar falsos mismatches por formato (p.ej. LHF guarda los
# MAGIC céntimos como `4999.000` y destino como entero `4999`, mismo valor distinta forma).

# COMMAND ----------

def norm(c):
    """Normaliza un campo string para comparación: mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))

def norm_amount(c):
    """Normaliza un importe monetario a decimal(18,2) antes de comparar como texto."""
    return upper(trim(coalesce(c.cast("decimal(18,2)").cast("string"), lit(""))))

def norm_cent(c):
    """Normaliza un valor en céntimos (entero) antes de comparar como texto."""
    return upper(trim(coalesce(c.cast("bigint").cast("string"), lit(""))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Carga de tablas y hash por registro

# COMMAND ----------

df_src_raw = spark.table(SRC_FULL)
df_dst_raw = spark.table(DST_FULL)

df_src = df_src_raw.select(
    col(KEY_SRC).alias("id_range_amount_placed_bet"),
    col("RangoInicial").alias("init_range_amount"),
    col("RangoFinal").alias("end_range_amount"),
    col("RangoInicialCentimo").alias("init_range_amount_cent"),
    col("RangoFinalCentimo").alias("end_range_amount_cent"),
    col("RangoCantidadesJugadasDesc").alias("range_amount_placed_bet_desc"),
).withColumn(
    "row_hash",
    sha2(
        concat_ws(
            "|",
            col("id_range_amount_placed_bet").cast("string"),
            norm_amount(col("init_range_amount")),
            norm_amount(col("end_range_amount")),
            norm_cent(col("init_range_amount_cent")),
            norm_cent(col("end_range_amount_cent")),
            norm(col("range_amount_placed_bet_desc")),
        ),
        256,
    ),
)

df_dst = df_dst_raw.select(
    col("id_range_amount_placed_bet"),
    col("init_range_amount"),
    col("end_range_amount"),
    col("init_range_amount_cent"),
    col("end_range_amount_cent"),
    col("range_amount_placed_bet_desc"),
).withColumn(
    "row_hash",
    sha2(
        concat_ws(
            "|",
            col("id_range_amount_placed_bet").cast("string"),
            norm_amount(col("init_range_amount")),
            norm_amount(col("end_range_amount")),
            norm_cent(col("init_range_amount_cent")),
            norm_cent(col("end_range_amount_cent")),
            norm(col("range_amount_placed_bet_desc")),
        ),
        256,
    ),
)

df_src.cache()
df_dst.cache()

total_src = df_src.count()
total_dst = df_dst.count()

print(f"Total registros origen (LHF) : {total_src}")
print(f"Total registros destino      : {total_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Correspondencia de IDs
# MAGIC
# MAGIC ### 2.1 IDs en LHF que NO existen en destino (faltan por cargar)

# COMMAND ----------

df_ids_missing_in_dst = df_src.select("id_range_amount_placed_bet").distinct().join(
    df_dst.select("id_range_amount_placed_bet").distinct(),
    on="id_range_amount_placed_bet",
    how="left_anti",
)

cnt_ids_missing_in_dst = df_ids_missing_in_dst.count()
print(f"IDs en LHF que faltan en destino: {cnt_ids_missing_in_dst}")
display(df_ids_missing_in_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 IDs en destino que NO existen en LHF (altas vía incremental)

# COMMAND ----------

df_ids_new_in_dst = df_dst.select("id_range_amount_placed_bet").distinct().join(
    df_src.select("id_range_amount_placed_bet").distinct(),
    on="id_range_amount_placed_bet",
    how="left_anti",
)

cnt_ids_new_in_dst = df_ids_new_in_dst.count()
print(f"IDs en destino que NO están en LHF (nuevos vía incremental): {cnt_ids_new_in_dst}")
display(df_ids_new_in_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 IDs duplicados en cada tabla (deberían ser 0 en ambas)

# COMMAND ----------

df_dup_src = df_src.groupBy("id_range_amount_placed_bet").agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst.groupBy("id_range_amount_placed_bet").agg(count("*").alias("cnt")).filter(col("cnt") > 1)

cnt_dup_src = df_dup_src.count()
cnt_dup_dst = df_dup_dst.count()

print(f"IDs duplicados en LHF     : {cnt_dup_src}")
print(f"IDs duplicados en destino : {cnt_dup_dst}")

if cnt_dup_src > 0:
    display(df_dup_src)
if cnt_dup_dst > 0:
    display(df_dup_dst)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.4 IDs nulos en destino (no debería haber ninguno)

# COMMAND ----------

cnt_null_ids_dst = df_dst.filter(col("id_range_amount_placed_bet").isNull()).count()
print(f"IDs nulos en destino: {cnt_null_ids_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Comparación de contenido mediante hash
# MAGIC
# MAGIC ### 3.1 Registros que coinciden exactamente (mismo ID, mismo contenido)

# COMMAND ----------

df_matched = df_src.select("id_range_amount_placed_bet", "row_hash").join(
    df_dst.select("id_range_amount_placed_bet", "row_hash"),
    on=["id_range_amount_placed_bet", "row_hash"],
    how="inner",
)

cnt_matched = df_matched.count()
print(f"Registros que coinciden exactamente (ID + contenido): {cnt_matched}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 Registros con mismo ID pero contenido distinto (mismatch)
# MAGIC
# MAGIC Recordatorio: por el desfase de IDs documentado al inicio, se esperan mismatches
# MAGIC en los ids `5`, `7`, `8`, `9`, `10` de LHF — no son necesariamente un error.

# COMMAND ----------

df_mismatch_ids = (
    df_src.select("id_range_amount_placed_bet", col("row_hash").alias("hash_src"))
    .join(
        df_dst.select("id_range_amount_placed_bet", col("row_hash").alias("hash_dst")),
        on="id_range_amount_placed_bet",
        how="inner",
    )
    .filter(col("hash_src") != col("hash_dst"))
)

cnt_mismatch = df_mismatch_ids.count()
print(f"Registros con mismo ID pero contenido distinto: {cnt_mismatch}")

if cnt_mismatch > 0:
    df_mismatch_keys = df_mismatch_ids.select(col("id_range_amount_placed_bet").alias("mismatch_key"))

    df_mismatch_detail = (
        df_src_raw.alias("s")
        .join(
            df_dst_raw.alias("d"),
            col(f"s.{KEY_SRC}") == col(f"d.{KEY_DST}"),
            "inner",
        )
        .join(df_mismatch_keys, col(f"s.{KEY_SRC}") == col("mismatch_key"), "inner")
        .select(
            col(f"s.{KEY_SRC}").alias("id_range_amount_placed_bet"),
            col("s.RangoInicial").alias("src_init_range_amount"), col("d.init_range_amount").alias("dst_init_range_amount"),
            col("s.RangoFinal").alias("src_end_range_amount"), col("d.end_range_amount").alias("dst_end_range_amount"),
            col("s.RangoInicialCentimo").alias("src_init_range_amount_cent"), col("d.init_range_amount_cent").alias("dst_init_range_amount_cent"),
            col("s.RangoFinalCentimo").alias("src_end_range_amount_cent"), col("d.end_range_amount_cent").alias("dst_end_range_amount_cent"),
            col("s.RangoCantidadesJugadasDesc").alias("src_range_amount_placed_bet_desc"), col("d.range_amount_placed_bet_desc").alias("dst_range_amount_placed_bet_desc"),
        )
    )
    display(df_mismatch_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Counts agregados por `range_amount_placed_bet_desc`

# COMMAND ----------

df_src_by_desc = df_src.groupBy("range_amount_placed_bet_desc").agg(count("*").alias("cnt_src"))
df_dst_by_desc = df_dst.groupBy("range_amount_placed_bet_desc").agg(count("*").alias("cnt_dst"))

df_desc_compare = (
    df_src_by_desc.join(df_dst_by_desc, on="range_amount_placed_bet_desc", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)

cnt_desc_diffs = df_desc_compare.filter(col("diff") != 0).count()
print(f"Valores de range_amount_placed_bet_desc con diferencias de conteo: {cnt_desc_diffs}")
display(df_desc_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Resumen ejecutivo
# MAGIC
# MAGIC Tabla final con el estado de cada validación, pensada para compartir con negocio / dirección.
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias pero pueden ser esperadas (desfase de IDs conocido, altas nuevas vía incremental).
# MAGIC - **KO**: hay incidencias que requieren investigación.
# MAGIC
# MAGIC Dado el desfase de IDs documentado, los indicadores de "IDs faltantes" y
# MAGIC "mismatches" de esta dimensión concreta deben leerse junto con la nota del
# MAGIC encabezado antes de tratarlos como incidencia real.

# COMMAND ----------

pct_matched = round((cnt_matched / total_src) * 100, 2) if total_src > 0 else 0.0

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino", str(total_dst), "INFO"),
    ("Registros coincidentes (ID + contenido)", f"{cnt_matched} ({pct_matched}% del origen)",
        "OK" if pct_matched == 100.0 else ("REVISAR" if pct_matched >= 95 else "KO")),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "REVISAR"),
    ("IDs nuevos en destino (altas incrementales, no en LHF)", str(cnt_ids_new_in_dst),
        "OK" if cnt_ids_new_in_dst == 0 else "REVISAR"),
    ("Registros con mismo ID pero contenido distinto", str(cnt_mismatch),
        "OK" if cnt_mismatch == 0 else "REVISAR"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Valores de range_amount_placed_bet_desc con diferencias de conteo", str(cnt_desc_diffs),
        "OK" if cnt_desc_diffs == 0 else "REVISAR"),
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

