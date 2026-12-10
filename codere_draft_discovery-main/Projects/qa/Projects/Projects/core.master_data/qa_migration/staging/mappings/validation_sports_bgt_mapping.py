# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC
# MAGIC # Cotejo `sports_bgt_mapping` vs `TraduccionSports`
# MAGIC
# MAGIC Notebook para validar que los datos hardcodeados en `sports_bgt_mapping` reproducen fielmente el contenido de la tabla de referencia `TraduccionSports`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##Validation

# COMMAND ----------

# 0) Parámetros y lectura de las dos fuentes
 

from pyspark.sql import functions as F
 
MAPPING_TABLE = f"{CATALOG_PREFIX}silver_staging.bgt.sports_bgt_mapping"
TRADUCCION_TABLE = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.traduccionsports"
 
KEY = "SportId"
 
# Columnas comparables (nombre homogeneizado -> columna en cada fuente)
COMPARE_COLS = [
    "SportName",
    "SportCode",
    "SportDescription",
    "HASH_CODE",
    "CodigoTipoJuegoCDON",
    "SportCodePlaytech",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas
# 
#  `sports_bgt_mapping` se renombra para que coincida 1 a 1 con `TraduccionSports`.
#  La columna `familia` no tiene equivalente en origen, así que se conserva aparte.
 

df_map_raw = spark.table(MAPPING_TABLE)
 
df_map = (
    df_map_raw
    .withColumnRenamed("sport_bgt_code", "SportId")
    .withColumnRenamed("sport_bgt_name", "SportName")
    .withColumnRenamed("dim_sport_id", "SportCode")
    .withColumnRenamed("dim_sport_name", "SportDescription")
    .withColumnRenamed("hash_code", "HASH_CODE")
    .withColumnRenamed("sport_cdon_type_code", "CodigoTipoJuegoCDON")
    .withColumnRenamed("sport_playtech_code", "SportCodePlaytech")
)
 
df_trad = spark.table(TRADUCCION_TABLE)
 
print(f"sports_bgt_mapping -> filas: {df_map.count()}, columnas: {df_map.columns}")
print(f"traduccionsports   -> filas: {df_trad.count()}, columnas: {df_trad.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente
 

df_counts = (
    df_map.select(F.lit("sports_bgt_mapping").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_trad.select(F.lit("traduccionsports").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Duplicados de clave dentro de cada fuente (control de integridad)
 

df_dup_map = df_map.groupBy(KEY).count().filter("count > 1")
df_dup_trad = df_trad.groupBy(KEY).count().filter("count > 1")
 
print(f"Duplicados en sports_bgt_mapping: {df_dup_map.count()}")
display(df_dup_map)
 
print(f"Duplicados en traduccionsports: {df_dup_trad.count()}")
display(df_dup_trad)

# COMMAND ----------

# 4) Claves presentes en `traduccionsports` pero NO en `sports_bgt_mapping`
 

df_only_in_trad = df_trad.join(df_map.select(KEY), on=KEY, how="left_anti").orderBy(KEY)
 
print(f"Registros solo en traduccionsports: {df_only_in_trad.count()}")
display(df_only_in_trad)

# COMMAND ----------

# 5) Claves presentes en `sports_bgt_mapping` pero NO en `traduccionsports`
 

df_only_in_map = df_map.join(df_trad.select(KEY), on=KEY, how="left_anti").orderBy(KEY)
 
print(f"Registros solo en sports_bgt_mapping: {df_only_in_map.count()}")
display(df_only_in_map)

# COMMAND ----------

# 6) Discrepancias campo a campo en las claves comunes
# 
#  Se hace un join por `SportId` y se compara cada columna de `COMPARE_COLS`.
#  El resultado es una tabla "larga" (una fila por campo distinto) fácil de leer y filtrar.
 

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

# 7) Comparación de esquemas
# 
#  Columnas presentes en una fuente y no en la otra (más allá del renombrado ya aplicado).
 

cols_map = set(df_map_raw.columns) - {
    "sport_bgt_code", "sport_bgt_name", "dim_sport_id", "dim_sport_name",
    "hash_code", "sport_cdon_type_code", "sport_playtech_code",
}  # columnas "extra" no mapeadas a traduccionsports
cols_trad = set(df_trad.columns)
cols_map_mapeadas = set(COMPARE_COLS) | {KEY}
 
print(f"Columnas de sports_bgt_mapping SIN equivalente en traduccionsports: {sorted(cols_map)}")
print(f"Columnas de traduccionsports SIN equivalente en sports_bgt_mapping: {sorted(cols_trad - cols_map_mapeadas)}")
 

# COMMAND ----------

# 8) Resumen ejecutivo (generado automáticamente)
 
n_map = df_map.count()
n_trad = df_trad.count()
n_only_trad = df_only_in_trad.count()
n_only_map = df_only_in_map.count()
n_diff_rows = df_diffs.select(KEY).distinct().count()
n_diff_fields = df_diffs.count()
 
print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en sports_bgt_mapping : {n_map}")
print(f"- Filas en traduccionsports   : {n_trad}")
print(f"- Registros SOLO en traduccionsports (faltan en mapping): {n_only_trad}")
print(f"- Registros SOLO en sports_bgt_mapping (sobran vs origen): {n_only_map}")
print(f"- Registros con al menos un campo distinto: {n_diff_rows}")
print(f"- Total de discrepancias campo a campo: {n_diff_fields}")
print("=" * 70)
