# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionSports` vs `playtech_sports_mapping_mx`
# MAGIC
# MAGIC Notebook en PySpark para validar que los datos de la tabla origen
# MAGIC `qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traduccionsports`
# MAGIC están **contenidos** en la tabla de referencia
# MAGIC `qa_silver_staging.playtech.playtech_sports_mapping_mx`.
# MAGIC
# MAGIC **Nota sobre la clave de comparación:** `dim_sport_id` (equivalente a `SportCode`)
# MAGIC NO es único en `playtech_sports_mapping_mx` — un mismo `dim_sport_id` puede tener
# MAGIC varios `sport_playtech_code` distintos (p. ej. `1` -> `BASK` "Baloncesto" y
# MAGIC `1` -> `BSK3` "Baloncesto 3x3"). Por eso la clave real de comparación es la
# MAGIC combinación **(SportCode, SportCodePlaytech)**.

# COMMAND ----------

# MAGIC %md
# MAGIC ##Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

# 0) Parámetros y lectura de las dos fuentes


from pyspark.sql import functions as F

ORIGEN_TABLE = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traduccionsports"
DESTINO_TABLE = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sports_mapping_mx"

# Clave compuesta: un SportCode puede tener varios SportCodePlaytech asociados
KEY = ["SportCode", "SportCodePlaytech"]

# Columnas comparables (nombre homogeneizado -> columna en cada fuente)
COMPARE_COLS = [
    "SportDescription",
    "SportIdBgt_genbet",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas
#
#  `playtech_sports_mapping_mx` se renombra para que coincida 1 a 1 con `TraduccionSports`.


df_dest_raw = spark.table(DESTINO_TABLE)

df_dest = (
    df_dest_raw
    .withColumnRenamed("dim_sport_id", "SportCode")
    .withColumnRenamed("dim_sport_name", "SportDescription")
    .withColumnRenamed("sport_playtech_code", "SportCodePlaytech")
    .withColumnRenamed("sport_playtech_genbet_code", "SportIdBgt_genbet")
)

df_orig = spark.table(ORIGEN_TABLE)

print(f"traduccionsports (origen)            -> filas: {df_orig.count()}, columnas: {df_orig.columns}")
print(f"playtech_sports_mapping_mx (destino) -> filas: {df_dest.count()}, columnas: {df_dest.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_orig.select(F.lit("traduccionsports").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_dest.select(F.lit("playtech_sports_mapping_mx").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Duplicados de clave compuesta dentro de cada fuente (control de integridad)
#
#  Se valida sobre (SportCode, SportCodePlaytech). Duplicados de solo SportCode
#  son esperados en destino (multi-mapping); duplicados de la clave compuesta NO.


df_dup_orig = df_orig.groupBy(*KEY).count().filter("count > 1")
df_dup_dest = df_dest.groupBy(*KEY).count().filter("count > 1")

print(f"Duplicados de clave compuesta en traduccionsports: {df_dup_orig.count()}")
display(df_dup_orig)

print(f"Duplicados de clave compuesta en playtech_sports_mapping_mx: {df_dup_dest.count()}")
display(df_dup_dest)

# COMMAND ----------

# 3.1) Informativo: cuántos SportCode tienen más de un SportCodePlaytech en destino
#      (esto es esperado y no es un error, solo contexto)


df_multi_playtech = (
    df_dest.groupBy("SportCode")
    .agg(F.countDistinct("SportCodePlaytech").alias("num_codigos_playtech"))
    .filter("num_codigos_playtech > 1")
)

print(f"SportCode con múltiples SportCodePlaytech en destino: {df_multi_playtech.count()}")
display(df_multi_playtech)

# COMMAND ----------

# 4) Claves (SportCode, SportCodePlaytech) presentes en `traduccionsports` (origen) pero NO en `playtech_sports_mapping_mx` (destino)

df_only_in_orig = df_orig.join(df_dest.select(*KEY), on=KEY, how="left_anti").orderBy(*KEY)

print(f"Registros de traduccionsports SIN correspondencia en playtech_sports_mapping_mx: {df_only_in_orig.count()}")
display(df_only_in_orig)

# COMMAND ----------

# 5) Claves presentes en `playtech_sports_mapping_mx` (destino) pero NO en `traduccionsports` (origen)

df_only_in_dest = df_dest.join(df_orig.select(*KEY), on=KEY, how="left_anti").orderBy(*KEY)

print(f"Registros de playtech_sports_mapping_mx SIN correspondencia en traduccionsports (informativo): {df_only_in_dest.count()}")
display(df_only_in_dest)

# COMMAND ----------

# 6) Discrepancias campo a campo en las claves comunes

df_common = df_orig.alias("o").join(df_dest.alias("d"), on=KEY, how="inner")

diff_dfs = []
for col in COMPARE_COLS:
    col_o = F.col(f"o.{col}")
    col_d = F.col(f"d.{col}")
    df_diff_col = (
        df_common
        .filter(~(col_o.eqNullSafe(col_d)))
        .select(
            F.col(f"o.SportCode").alias("SportCode"),
            F.col(f"o.SportCodePlaytech").alias("SportCodePlaytech"),
            F.lit(col).alias("campo"),
            col_o.cast("string").alias("valor_origen"),
            col_d.cast("string").alias("valor_destino"),
        )
    )
    diff_dfs.append(df_diff_col)

df_diffs = diff_dfs[0]
for d in diff_dfs[1:]:
    df_diffs = df_diffs.unionByName(d)

df_diffs = df_diffs.orderBy("SportCode", "SportCodePlaytech", "campo")

print(f"Total de discrepancias campo a campo: {df_diffs.count()}")
display(df_diffs)

# COMMAND ----------

# 7) Comparación de esquemas

cols_dest = set(df_dest_raw.columns) - {
    "dim_sport_id", "dim_sport_name", "sport_playtech_code", "sport_playtech_genbet_code",
}  # columnas "extra" en destino no mapeadas a traduccionsports
cols_orig = set(df_orig.columns)
cols_mapeadas = set(COMPARE_COLS) | set(KEY)

print(f"Columnas de playtech_sports_mapping_mx SIN equivalente en traduccionsports: {sorted(cols_dest)}")
print(f"Columnas de traduccionsports SIN equivalente en playtech_sports_mapping_mx: {sorted(cols_orig - cols_mapeadas)}")

# COMMAND ----------

# 8) Resumen ejecutivo (generado automáticamente)

n_orig = df_orig.count()
n_dest = df_dest.count()
n_only_orig = df_only_in_orig.count()
n_only_dest = df_only_in_dest.count()
n_diff_rows = df_diffs.select("SportCode", "SportCodePlaytech").distinct().count()
n_diff_fields = df_diffs.count()
contenido_ok = (n_only_orig == 0) and (n_diff_fields == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en traduccionsports (origen)             : {n_orig}")
print(f"- Filas en playtech_sports_mapping_mx (destino)  : {n_dest}")
print(f"- Registros de origen SIN correspondencia en destino (deben ser 0): {n_only_orig}")
print(f"- Registros SOLO en destino (informativo, superset esperado)     : {n_only_dest}")
print(f"- Registros comunes con al menos un campo distinto               : {n_diff_rows}")
print(f"- Total de discrepancias campo a campo                           : {n_diff_fields}")
print("-" * 70)
print(f"¿Origen contenido correctamente en destino?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
