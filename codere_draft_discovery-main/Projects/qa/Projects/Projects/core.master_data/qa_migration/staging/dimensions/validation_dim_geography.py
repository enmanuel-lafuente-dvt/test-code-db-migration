# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.geografia` (LHF) vs `dim_geography` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la fuente origen (LHF)
# MAGIC y la tabla incremental gold, para dar visibilidad al negocio sobre la calidad del proceso.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de `id_geography` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Igualdad de contenido mediante hash (registros que coinciden exactamente)
# MAGIC 3. Registros con mismo ID pero contenido distinto (mismatches)
# MAGIC 4. Registros nuevos en destino que no existen en origen (altas vía incremental)
# MAGIC 5. Counts agregados por país y por ciudad
# MAGIC 6. Duplicados / nulos en claves
# MAGIC 7. Resumen ejecutivo final con estado OK / KO

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, coalesce, lit, concat_ws, sha2, count, countDistinct
)
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ###Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros de configuración

# COMMAND ----------

# Tabla origen (LHF)
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.geografia"
 
# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_geography"
 
# Clave de comparación
KEY_SRC = "IdGeografia"
KEY_DST = "id_geography"
 
# Fila fija de "desconocido" que se excluye de las comparaciones 1:1 con LHF
UNKNOWN_SRC_CITY_ID = "00000000-0000-0000-0000-000000000000"
 
# Tabla opcional donde guardar el histórico de resultados de validación (auditoría)
SAVE_RESULTS = True
RESULTS_TABLE = f"{CATALOG_PREFIX}gold_products.sportbook.validation_log_dim_geography"
 
VALIDATION_TS = datetime.now()
 
print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo string para comparación: mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Carga de tablas y hash por registro
# MAGIC
# MAGIC Se genera un hash (`sha2`) sobre los campos comunes normalizados, para poder comparar
# MAGIC contenido sin falsos negativos por mayúsculas, espacios o nulos.
# MAGIC `is_deleted` se excluye del hash por tener distinto tipo histórico (boolean/int) entre procesos;
# MAGIC se valida aparte si es necesario.

# COMMAND ----------

df_src_raw = spark.table(SRC_FULL)
df_dst_raw = spark.table(DST_FULL)

df_src = df_src_raw.filter(
    coalesce(col("IdCiudad"), lit("")) != UNKNOWN_SRC_CITY_ID
).select(
    col(KEY_SRC).alias("id_geography"),
    col("Pais").alias("country"),
    col("ComunidadAutonoma").alias("region"),
    col("Provincia").alias("province"),
    col("Ciudad").alias("city"),
    col("IdCiudad").alias("src_city_id"),
    col("IdProvincia").alias("src_province_id"),
    col("IdRegion").alias("src_region_id"),
    col("IdPais").alias("src_country_id"),
).withColumn(
    "row_hash",
    sha2(
        concat_ws(
            "|",
            col("id_geography").cast("string"),
            norm(col("country")),
            norm(col("region")),
            norm(col("province")),
            norm(col("city")),
            norm(col("src_city_id")),
            norm(col("src_province_id")),
            norm(col("src_region_id")),
            norm(col("src_country_id")),
        ),
        256,
    ),
)

df_dst = df_dst_raw.filter(
    coalesce(col("src_city_id"), lit("")) != UNKNOWN_SRC_CITY_ID
).select(
    col("id_geography"),
    col("country"),
    col("region"),
    col("province"),
    col("city"),
    col("src_city_id"),
    col("src_province_id"),
    col("src_region_id"),
    col("src_country_id"),
).withColumn(
    "row_hash",
    sha2(
        concat_ws(
            "|",
            col("id_geography").cast("string"),
            norm(col("country")),
            norm(col("region")),
            norm(col("province")),
            norm(col("city")),
            norm(col("src_city_id")),
            norm(col("src_province_id")),
            norm(col("src_region_id")),
            norm(col("src_country_id")),
        ),
        256,
    ),
)

df_src.cache()
df_dst.cache()

total_src = df_src.count()
total_dst = df_dst.count()

print(f"Total registros origen (LHF)      : {total_src}")
print(f"Total registros destino (excl. fila DESCONOCIDO): {total_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Correspondencia de IDs
# MAGIC
# MAGIC ### 2.1 IDs en LHF que NO existen en destino (faltan por cargar)

# COMMAND ----------

df_ids_missing_in_dst = df_src.select("id_geography").distinct().join(
    df_dst.select("id_geography").distinct(),
    on="id_geography",
    how="left_anti",
)

cnt_ids_missing_in_dst = df_ids_missing_in_dst.count()
print(f"IDs en LHF que faltan en destino: {cnt_ids_missing_in_dst}")
display(df_ids_missing_in_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 IDs en destino que NO existen en LHF (altas nuevas vía incremental)
# MAGIC
# MAGIC Esperado si el proceso incremental de `dim_geography.py` ha creado registros nuevos
# MAGIC (ciudades/países nuevos) que aún no están en la foto de LHF.

# COMMAND ----------

df_ids_new_in_dst = df_dst.select("id_geography").distinct().join(
    df_src.select("id_geography").distinct(),
    on="id_geography",
    how="left_anti",
)

cnt_ids_new_in_dst = df_ids_new_in_dst.count()
print(f"IDs en destino que NO están en LHF (nuevos vía incremental): {cnt_ids_new_in_dst}")
display(df_ids_new_in_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 IDs duplicados en cada tabla (deberían ser 0 en ambas)

# COMMAND ----------

df_dup_src = df_src.groupBy("id_geography").agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst.groupBy("id_geography").agg(count("*").alias("cnt")).filter(col("cnt") > 1)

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

cnt_null_ids_dst = df_dst.filter(col("id_geography").isNull()).count()
print(f"IDs nulos en destino: {cnt_null_ids_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Comparación de contenido mediante hash
# MAGIC
# MAGIC ### 3.1 Registros que coinciden exactamente (mismo ID, mismo contenido)

# COMMAND ----------

df_matched = df_src.select("id_geography", "row_hash").join(
    df_dst.select("id_geography", "row_hash"),
    on=["id_geography", "row_hash"],
    how="inner",
)

cnt_matched = df_matched.count()
print(f"Registros que coinciden exactamente (ID + contenido): {cnt_matched}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 Registros con mismo ID pero contenido distinto (mismatch)
# MAGIC
# MAGIC Indica que algún campo cambió entre LHF y el proceso incremental (posibles errores
# MAGIC de cast, mapeo o actualizaciones no propagadas).

# COMMAND ----------

df_mismatch_ids = (
    df_src.select("id_geography", col("row_hash").alias("hash_src"))
    .join(
        df_dst.select("id_geography", col("row_hash").alias("hash_dst")),
        on="id_geography",
        how="inner",
    )
    .filter(col("hash_src") != col("hash_dst"))
)

cnt_mismatch = df_mismatch_ids.count()
print(f"Registros con mismo ID pero contenido distinto: {cnt_mismatch}")

if cnt_mismatch > 0:
    df_mismatch_detail = (
        df_src_raw.alias("s")
        .join(
            df_dst_raw.alias("d"),
            col(f"s.{KEY_SRC}") == col(f"d.{KEY_DST}"),
            "inner",
        )
        .join(df_mismatch_ids.select("id_geography"), col(f"s.{KEY_SRC}") == col("d.id_geography"), "inner")
        .select(
            col(f"s.{KEY_SRC}").alias("id_geography"),
            col("s.Pais").alias("src_country"), col("d.country").alias("dst_country"),
            col("s.ComunidadAutonoma").alias("src_region"), col("d.region").alias("dst_region"),
            col("s.Provincia").alias("src_province"), col("d.province").alias("dst_province"),
            col("s.Ciudad").alias("src_city"), col("d.city").alias("dst_city"),
            col("s.IdCiudad").alias("src_city_id"), col("d.src_city_id").alias("dst_city_id"),
        )
    )
    display(df_mismatch_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Counts agregados por país

# COMMAND ----------

df_src_by_country = df_src.groupBy("country").agg(count("*").alias("cnt_src"))
df_dst_by_country = df_dst.groupBy("country").agg(count("*").alias("cnt_dst"))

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Counts agregados por ciudad (país + ciudad)

# COMMAND ----------

df_src_by_city = df_src.groupBy("country", "city").agg(count("*").alias("cnt_src"))
df_dst_by_city = df_dst.groupBy("country", "city").agg(count("*").alias("cnt_dst"))

df_city_compare = (
    df_src_by_city.join(df_dst_by_city, on=["country", "city"], how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)

cnt_city_diffs = df_city_compare.filter(col("diff") != 0).count()
print(f"Ciudades con diferencias de conteo: {cnt_city_diffs}")
display(df_city_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Resumen ejecutivo
# MAGIC
# MAGIC Tabla final con el estado de cada validación, pensada para compartir con negocio / dirección.
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias pero pueden ser esperadas (altas nuevas vía incremental).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_matched = round((cnt_matched / total_src) * 100, 2) if total_src > 0 else 0.0

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino (excl. DESCONOCIDO)", str(total_dst), "INFO"),
    ("Registros coincidentes (ID + contenido)", f"{cnt_matched} ({pct_matched}% del origen)",
        "OK" if pct_matched == 100.0 else ("REVISAR" if pct_matched >= 95 else "KO")),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs nuevos en destino (altas incrementales, no en LHF)", str(cnt_ids_new_in_dst),
        "OK" if cnt_ids_new_in_dst == 0 else "REVISAR"),
    ("Registros con mismo ID pero contenido distinto", str(cnt_mismatch),
        "OK" if cnt_mismatch == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Países con diferencias de conteo", str(cnt_country_diffs),
        "OK" if cnt_country_diffs == 0 else "REVISAR"),
    ("Ciudades con diferencias de conteo", str(cnt_city_diffs),
        "OK" if cnt_city_diffs == 0 else "REVISAR"),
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
