# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionCodigoTarjetas` vs `clients_cards_country_code_numbers`
# MAGIC
# MAGIC Notebook para validar que los datos hardcodeados en `clients_cards_country_code_numbers`
# MAGIC reproducen fielmente el contenido de la tabla de referencia `TraduccionCodigoTarjetas`.
# MAGIC
# MAGIC **Nota sobre la clave de comparación:** la tabla de referencia tiene una PK surrogate
# MAGIC (`IdTraduccionCodigoTarjetas`) que no existe en la tabla desarrollada. La clave natural
# MAGIC de negocio usada aquí es la combinación **(CountryCode, RegionCode)**, ya que `RegionCode`
# MAGIC se repite entre países (p. ej. `00` para Mexico y Panama) pero es único dentro de cada país.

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

TRADUCCION_TABLE = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.traduccioncodigotarjetas"
MAPPING_TABLE = f"{CATALOG_PREFIX}silver_staging.bgt.clients_cards_country_code_numbers"

# Clave compuesta: RegionCode se repite entre países (00 para Mexico y Panama),
# por lo que la clave real de comparación es (CountryCode, RegionCode)
KEY = ["CountryCode", "RegionCode"]

# Columnas comparables (nombre homogeneizado -> columna en cada fuente)
COMPARE_COLS = [
    "SistemaId",
    "CountryName",
    "RegionName",
    "NodoRootId",
    "CountryLen",
    "RegionLen",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas
#
#  `clients_cards_country_code_numbers` se renombra para que coincida 1 a 1 con `TraduccionCodigoTarjetas`.


df_map_raw = spark.table(MAPPING_TABLE)

df_map = (
    df_map_raw
    .withColumnRenamed("system_id", "SistemaId")
    .withColumnRenamed("countrycode", "CountryCode")
    .withColumnRenamed("countryname", "CountryName")
    .withColumnRenamed("regioncode", "RegionCode")
    .withColumnRenamed("regionname", "RegionName")
    .withColumnRenamed("node_root_bgt_id", "NodoRootId")
    .withColumnRenamed("countrylen", "CountryLen")
    .withColumnRenamed("regionlen", "RegionLen")
)

df_trad = spark.table(TRADUCCION_TABLE)

print(f"clients_cards_country_code_numbers -> filas: {df_map.count()}, columnas: {df_map.columns}")
print(f"traduccioncodigotarjetas           -> filas: {df_trad.count()}, columnas: {df_trad.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_map.select(F.lit("clients_cards_country_code_numbers").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_trad.select(F.lit("traduccioncodigotarjetas").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Duplicados de clave compuesta dentro de cada fuente (control de integridad)


df_dup_map = df_map.groupBy(*KEY).count().filter("count > 1")
df_dup_trad = df_trad.groupBy(*KEY).count().filter("count > 1")

print(f"Duplicados de clave compuesta en clients_cards_country_code_numbers: {df_dup_map.count()}")
display(df_dup_map)

print(f"Duplicados de clave compuesta en traduccioncodigotarjetas: {df_dup_trad.count()}")
display(df_dup_trad)

# COMMAND ----------

# 4) Claves presentes en `traduccioncodigotarjetas` pero NO en `clients_cards_country_code_numbers`


df_only_in_trad = df_trad.join(df_map.select(*KEY), on=KEY, how="left_anti").orderBy(*KEY)

print(f"Registros solo en traduccioncodigotarjetas: {df_only_in_trad.count()}")
display(df_only_in_trad)

# COMMAND ----------

# 5) Claves presentes en `clients_cards_country_code_numbers` pero NO en `traduccioncodigotarjetas`


df_only_in_map = df_map.join(df_trad.select(*KEY), on=KEY, how="left_anti").orderBy(*KEY)

print(f"Registros solo en clients_cards_country_code_numbers: {df_only_in_map.count()}")
display(df_only_in_map)

# COMMAND ----------

# 6) Discrepancias campo a campo en las claves comunes
#
#  Se hace un join por (CountryCode, RegionCode) y se compara cada columna de `COMPARE_COLS`.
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
            F.col("m.CountryCode").alias("CountryCode"),
            F.col("m.RegionCode").alias("RegionCode"),
            F.lit(col).alias("campo"),
            col_m.cast("string").alias("valor_mapping"),
            col_t.cast("string").alias("valor_traduccion"),
        )
    )
    diff_dfs.append(df_diff_col)

df_diffs = diff_dfs[0]
for d in diff_dfs[1:]:
    df_diffs = df_diffs.unionByName(d)

df_diffs = df_diffs.orderBy("CountryCode", "RegionCode", "campo")

print(f"Total de discrepancias campo a campo: {df_diffs.count()}")
display(df_diffs)

# COMMAND ----------

# 7) Comparación de esquemas
#
#  Columnas presentes en una fuente y no en la otra (más allá del renombrado ya aplicado).


cols_map = set(df_map_raw.columns) - {
    "system_id", "countrycode", "countryname", "regioncode",
    "regionname", "node_root_bgt_id", "countrylen", "regionlen",
}  # columnas "extra" no mapeadas a traduccioncodigotarjetas
cols_trad = set(df_trad.columns)
cols_map_mapeadas = set(COMPARE_COLS) | set(KEY)

print(f"Columnas de clients_cards_country_code_numbers SIN equivalente en traduccioncodigotarjetas: {sorted(cols_map)}")
print(f"Columnas de traduccioncodigotarjetas SIN equivalente en clients_cards_country_code_numbers: {sorted(cols_trad - cols_map_mapeadas - {'IdTraduccionCodigoTarjetas'})}")

# COMMAND ----------

# 8) Resumen ejecutivo (generado automáticamente)

n_map = df_map.count()
n_trad = df_trad.count()
n_only_trad = df_only_in_trad.count()
n_only_map = df_only_in_map.count()
n_diff_rows = df_diffs.select("CountryCode", "RegionCode").distinct().count()
n_diff_fields = df_diffs.count()
contenido_ok = (n_only_trad == 0) and (n_only_map == 0) and (n_diff_fields == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en clients_cards_country_code_numbers : {n_map}")
print(f"- Filas en traduccioncodigotarjetas            : {n_trad}")
print(f"- Registros SOLO en traduccioncodigotarjetas (faltan en mapping): {n_only_trad}")
print(f"- Registros SOLO en clients_cards_country_code_numbers (sobran vs origen): {n_only_map}")
print(f"- Registros con al menos un campo distinto: {n_diff_rows}")
print(f"- Total de discrepancias campo a campo: {n_diff_fields}")
print("-" * 70)
print(f"¿Coinciden ambas tablas totalmente?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
