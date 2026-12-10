# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionCustom` vs `custom_mapping`
# MAGIC
# MAGIC Notebook para validar que los datos hardcodeados (+ los insertados dinámicamente
# MAGIC desde las tablas de tickets BGT) en `custom_mapping` reproducen fielmente el
# MAGIC contenido de la tabla de referencia `TraduccionCustom`.
# MAGIC
# MAGIC **Nota importante sobre esta tabla:** a diferencia de otras tablas estáticas ya
# MAGIC validadas, `custom_mapping` **no es puramente estática**: el notebook que la genera
# MAGIC hace un `INSERT` de los `custom_id` nuevos detectados en las tablas de tickets
# MAGIC (con `custom_code`, `custom_description` y `hash_code` a `NULL`) y un `MERGE` que
# MAGIC actualiza `custom_name` cuando cambia. Por tanto:
# MAGIC - Es **esperado** encontrar registros solo en destino (los `custom_id` nuevos, con
# MAGIC   campos a `NULL`) — no es necesariamente un error.
# MAGIC - Es **esperado** que `custom_name` pueda diferir si el proceso dinámico ya
# MAGIC   actualizó el nombre y la referencia estática aún no.
# MAGIC - `custom_code` y `custom_description` deberían **coincidir siempre** para los
# MAGIC   `custom_id` que ya existían de origen (no dinámicos); si difieren o hay `NULL`
# MAGIC   inesperado, sí es una discrepancia real a revisar.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

# 0) Parámetros y lectura de las dos fuentes


from pyspark.sql import functions as F

MAPPING_TABLE = f"{CATALOG_PREFIX}silver_staging.bgt.custom_mapping"
TRADUCCION_TABLE = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.traduccioncustom"

KEY = "CustomId"

# Columnas comparables (nombre homogeneizado -> columna en cada fuente)
COMPARE_COLS = [
    "CustomName",
    "CustomCode",
    "CustomDescription",
    "HASH_CODE",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas
#
#  `custom_mapping` se renombra para que coincida 1 a 1 con `TraduccionCustom`.


df_map_raw = spark.table(MAPPING_TABLE)

df_map = (
    df_map_raw
    .withColumnRenamed("custom_id", "CustomId")
    .withColumnRenamed("custom_name", "CustomName")
    .withColumnRenamed("custom_code", "CustomCode")
    .withColumnRenamed("custom_description", "CustomDescription")
    .withColumnRenamed("hash_code", "HASH_CODE")
)

df_trad = spark.table(TRADUCCION_TABLE)

print(f"custom_mapping    -> filas: {df_map.count()}, columnas: {df_map.columns}")
print(f"traduccioncustom  -> filas: {df_trad.count()}, columnas: {df_trad.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_map.select(F.lit("custom_mapping").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_trad.select(F.lit("traduccioncustom").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Duplicados de clave dentro de cada fuente (control de integridad)


df_dup_map = df_map.groupBy(KEY).count().filter("count > 1")
df_dup_trad = df_trad.groupBy(KEY).count().filter("count > 1")

print(f"Duplicados en custom_mapping: {df_dup_map.count()}")
display(df_dup_map)

print(f"Duplicados en traduccioncustom: {df_dup_trad.count()}")
display(df_dup_trad)

# COMMAND ----------

# 4) Claves presentes en `traduccioncustom` pero NO en `custom_mapping`

df_only_in_trad = df_trad.join(df_map.select(KEY), on=KEY, how="left_anti").orderBy(KEY)

print(f"Registros solo en traduccioncustom: {df_only_in_trad.count()}")
display(df_only_in_trad)

# COMMAND ----------

# 5) Claves presentes en `custom_mapping` pero NO en `traduccioncustom`
#
#  ESPERADO: aquí aparecerán los `custom_id` insertados dinámicamente desde las tablas de tickets BGT que aún no están en la referencia estática. 
#  Se muestran por separado los que tienen campos NULL (candidatos a "nuevos dinámicos") de los que no (posible desincronización real a investigar).

df_only_in_map = df_map.join(df_trad.select(KEY), on=KEY, how="left_anti").orderBy(KEY)

print(f"Registros solo en custom_mapping: {df_only_in_map.count()}")
display(df_only_in_map)

df_only_in_map_dinamicos = df_only_in_map.filter(
    F.col("CustomCode").isNull() & F.col("CustomDescription").isNull() & F.col("HASH_CODE").isNull()
)
df_only_in_map_sospechosos = df_only_in_map.subtract(df_only_in_map_dinamicos)

print(f"  - de los cuales, con pinta de 'nuevo dinámico' (code/description/hash NULL): {df_only_in_map_dinamicos.count()}")
print(f"  - de los cuales, sospechosos (con campos no-NULL pero sin match en referencia): {df_only_in_map_sospechosos.count()}")
display(df_only_in_map_sospechosos)

# COMMAND ----------

# 6) Discrepancias campo a campo en las claves comunes

df_common = df_map.alias("m").join(df_trad.alias("t"), on=KEY, how="inner")

diff_dfs = []
for col in COMPARE_COLS:
    col_m = F.col(f"m.{col}")
    col_t = F.col(f"t.{col}")
    df_diff_col = (
        df_common
        .filter(~(col_m.eqNullSafe(col_t)))
        .select(
            F.col(f"m.{KEY}").alias(KEY),
            F.lit(col).alias("campo"),
            col_m.cast("string").alias("valor_mapping"),
            col_t.cast("string").alias("valor_traduccion"),
        )
    )
    diff_dfs.append(df_diff_col)

df_diffs = diff_dfs[0]
for d in diff_dfs[1:]:
    df_diffs = df_diffs.unionByName(d)

df_diffs = df_diffs.orderBy(KEY, "campo")

print(f"Total de discrepancias campo a campo: {df_diffs.count()}")
display(df_diffs)

# COMMAND ----------

# 6.1) Desglose de discrepancias: `CustomName` (esperable si el MERGE ya actualizó el nombre)
#      vs resto de campos (CustomCode/CustomDescription/HASH_CODE — NO esperable, revisar)


df_diffs_name = df_diffs.filter(F.col("campo") == "CustomName")
df_diffs_otros = df_diffs.filter(F.col("campo") != "CustomName")

print(f"Discrepancias en CustomName (posible actualización dinámica, informativo): {df_diffs_name.count()}")
display(df_diffs_name)

print(f"Discrepancias en CustomCode / CustomDescription / HASH_CODE (NO esperado, revisar): {df_diffs_otros.count()}")
display(df_diffs_otros)

# COMMAND ----------

# 7) Comparación de esquemas

cols_map = set(df_map_raw.columns) - {
    "custom_id", "custom_name", "custom_code", "custom_description", "hash_code",
}  # columnas "extra" no mapeadas a traduccioncustom
cols_trad = set(df_trad.columns)
cols_map_mapeadas = set(COMPARE_COLS) | {KEY}

print(f"Columnas de custom_mapping SIN equivalente en traduccioncustom: {sorted(cols_map)}")
print(f"Columnas de traduccioncustom SIN equivalente en custom_mapping: {sorted(cols_trad - cols_map_mapeadas)}")

# COMMAND ----------

# 8) Resumen ejecutivo 

n_map = df_map.count()
n_trad = df_trad.count()
n_only_trad = df_only_in_trad.count()
n_only_map = df_only_in_map.count()
n_only_map_dinamicos = df_only_in_map_dinamicos.count()
n_only_map_sospechosos = df_only_in_map_sospechosos.count()
n_diff_rows = df_diffs.select(KEY).distinct().count()
n_diff_fields = df_diffs.count()
n_diff_name = df_diffs_name.count()
n_diff_otros = df_diffs_otros.count()

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en custom_mapping     : {n_map}")
print(f"- Filas en traduccioncustom   : {n_trad}")
print(f"- Registros SOLO en traduccioncustom (deberían ser 0): {n_only_trad}")
print(f"- Registros SOLO en custom_mapping (total)           : {n_only_map}")
print(f"    - con pinta de nuevo dinámico (esperado)          : {n_only_map_dinamicos}")
print(f"    - sospechosos (revisar)                          : {n_only_map_sospechosos}")
print(f"- Registros con al menos un campo distinto           : {n_diff_rows}")
print(f"- Total de discrepancias campo a campo               : {n_diff_fields}")
print(f"    - solo CustomName (posible update dinámico)      : {n_diff_name}")
print(f"    - CustomCode/CustomDescription/HASH_CODE (revisar): {n_diff_otros}")
print("=" * 70)
