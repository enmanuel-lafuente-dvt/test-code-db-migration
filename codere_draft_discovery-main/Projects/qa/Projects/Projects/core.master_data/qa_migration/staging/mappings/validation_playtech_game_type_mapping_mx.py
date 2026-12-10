# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionGameTypes` vs `playtech_game_type_mapping_mx`
# MAGIC
# MAGIC Notebook en PySpark para validar que los datos de la tabla de referencia `qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traducciongametypes`
# MAGIC están **contenidos** en la tabla de desarrollada `xx_silver_staging.playtech.playtech_game_type_mapping_mx`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ##Validation

# COMMAND ----------

# 0) Parámetros y lectura de las dos fuentes


from pyspark.sql import functions as F

ORIGEN_TABLE = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traducciongametypes"
DESTINO_TABLE = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_game_type_mapping_mx"

# Todas las columnas forman la "clave" de la regla de mapeo; no hay columnas adicionales que comparar campo a campo.
ALL_COLS = [
    "game_type_code",
    "sport_gebet_code",
    "market_gebet_code",
    "market_group_name",
]

STRING_COLS_TO_TRIM = [
    "sport_gebet_code",
    "market_gebet_code",
    "market_group_name",
]
 
 
def trim_string_cols(df):
    for c in STRING_COLS_TO_TRIM:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas


df_orig_raw = spark.table(ORIGEN_TABLE)
 
df_orig = (
    df_orig_raw
    .withColumnRenamed("CodGameTypes", "game_type_code")
    .withColumnRenamed("CodDeporteGB", "sport_gebet_code")
    .withColumnRenamed("CodMercadoGB", "market_gebet_code")
    .withColumnRenamed("GrupoMercado", "market_group_name")
    .select(*ALL_COLS)
)
df_orig = trim_string_cols(df_orig)
 
df_dest = spark.table(DESTINO_TABLE).select(*ALL_COLS)
df_dest = trim_string_cols(df_dest)
 
print(f"traducciongametypes (origen)             -> filas: {df_orig.count()}, columnas: {df_orig.columns}")
print(f"playtech_game_type_mapping_mx (destino)  -> filas: {df_dest.count()}, columnas: {df_dest.columns}")
 

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_orig.select(F.lit("traducciongametypes").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_dest.select(F.lit("playtech_game_type_mapping_mx").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Filas duplicadas dentro de cada fuente (control de integridad)


df_dup_orig = df_orig.groupBy(*ALL_COLS).count().filter("count > 1")
df_dup_dest = df_dest.groupBy(*ALL_COLS).count().filter("count > 1")

print(f"Filas duplicadas en traducciongametypes: {df_dup_orig.count()}")
display(df_dup_orig)

print(f"Filas duplicadas en playtech_game_type_mapping_mx: {df_dup_dest.count()}")
display(df_dup_dest)

# COMMAND ----------

# 4) Filas presentes en `traducciongametypes` (origen) pero NO en `playtech_game_type_mapping_mx` (destino)


df_only_in_orig = df_orig.exceptAll(df_dest).orderBy(*ALL_COLS)

print(f"Reglas de traducciongametypes SIN correspondencia en playtech_game_type_mapping_mx: {df_only_in_orig.count()}")
display(df_only_in_orig)

# COMMAND ----------

# 5) Filas presentes en `playtech_game_type_mapping_mx` (destino) pero NO en `traducciongametypes` (origen)

df_only_in_dest = df_dest.exceptAll(df_orig).orderBy(*ALL_COLS)

print(f"Reglas de playtech_game_type_mapping_mx SIN correspondencia en traducciongametypes (informativo): {df_only_in_dest.count()}")
display(df_only_in_dest)

# COMMAND ----------

# 5.1) Detección de posibles errores de transcripción

NON_KEY_FOR_TYPO_CHECK = ["sport_gebet_code", "market_gebet_code", "market_group_name"]

df_posibles_typos = (
    df_only_in_orig.alias("o")
    .join(
        df_only_in_dest.alias("d"),
        on=[F.col(f"o.{c}").eqNullSafe(F.col(f"d.{c}")) for c in NON_KEY_FOR_TYPO_CHECK],
        how="inner",
    )
    .select(
        F.col("o.game_type_code").alias("game_type_code_origen"),
        F.col("d.game_type_code").alias("game_type_code_destino"),
        F.col("o.sport_gebet_code"),
        F.col("o.market_gebet_code"),
        F.col("o.market_group_name"),
    )
)

print(f"Posibles errores de transcripción de game_type_code detectados: {df_posibles_typos.count()}")
display(df_posibles_typos)

# COMMAND ----------

# 6) Resumen ejecutivo (generado automáticamente)

n_orig = df_orig.count()
n_dest = df_dest.count()
n_only_orig = df_only_in_orig.count()
n_only_dest = df_only_in_dest.count()
n_typos = df_posibles_typos.count()
contenido_ok = (n_only_orig == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en traducciongametypes (origen)                          : {n_orig}")
print(f"- Filas en playtech_game_type_mapping_mx (destino)               : {n_dest}")
print(f"- Reglas de origen SIN correspondencia en destino (deben ser 0)  : {n_only_orig}")
print(f"- Reglas SOLO en destino (esperado 0 en este caso, ver notas)    : {n_only_dest}")
print(f"- Posibles errores de transcripción detectados                  : {n_typos}")
print("-" * 70)
print(f"¿Origen contenido correctamente en destino?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
