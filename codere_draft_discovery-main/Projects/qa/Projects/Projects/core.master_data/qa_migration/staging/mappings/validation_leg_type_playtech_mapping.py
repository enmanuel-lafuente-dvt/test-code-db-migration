# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionTipoPata` vs `playtech_leg_type_mapping_mx`
# MAGIC
# MAGIC Notebook en PySpark para validar que los datos de la tabla de referencia `qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traducciontipopata` están **contenidos** en la tabla de referencia `xx_silver_staging.playtech.playtech_leg_type_mapping_mx`.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##Contants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation

# COMMAND ----------

# 0) Parámetros y lectura de las dos fuentes


from pyspark.sql import functions as F

ORIGEN_TABLE = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traducciontipopata"
DESTINO_TABLE = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_leg_type_mapping_mx"

# Todas las columnas forman la "clave" de la regla de mapeo
ALL_COLS = [
    "leg_sort",
    "ew_sort",
    "seln_sort",
    "leg_type_code",
    "is_combined",
    "leg_type_name",
]

# leg_sort, ew_sort y seln_sort ya se llaman igual en origen; solo hace falta renombrar tres columnas.
# Formato: {"nombre_en_origen": "nombre_destino"}
RENAME_MAP = {
    "CodTipoPata": "leg_type_code",
    "Combinada": "is_combined",
    "TipoPata": "leg_type_name",
}

# Columnas a las que aplicamos TRIM antes de comparar, para que# espacios en blanco al inicio/final no generen falsos "sin correspondencia".
# leg_type_code e is_combined son numericos, no aplica.
STRING_COLS_TO_TRIM = [
    "leg_sort",
    "ew_sort",
    "seln_sort",
    "leg_type_name",
]


def trim_string_cols(df):
    for c in STRING_COLS_TO_TRIM:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas


df_orig_raw = spark.table(ORIGEN_TABLE)

df_orig = df_orig_raw
for origen_col, destino_col in RENAME_MAP.items():
    df_orig = df_orig.withColumnRenamed(origen_col, destino_col)
df_orig = df_orig.select(*ALL_COLS)
df_orig = trim_string_cols(df_orig)

df_dest = spark.table(DESTINO_TABLE).select(*ALL_COLS)
df_dest = trim_string_cols(df_dest)

print(f"traducciontipopata (origen)          -> filas: {df_orig.count()}, columnas: {df_orig.columns}")
print(f"playtech_leg_type_mapping_mx (destino) -> filas: {df_dest.count()}, columnas: {df_dest.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_orig.select(F.lit("traducciontipopata").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_dest.select(F.lit("playtech_leg_type_mapping_mx").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Filas duplicadas dentro de cada fuente (control de integridad)


df_dup_orig = df_orig.groupBy(*ALL_COLS).count().filter("count > 1")
df_dup_dest = df_dest.groupBy(*ALL_COLS).count().filter("count > 1")

print(f"Filas duplicadas en traducciontipopata: {df_dup_orig.count()}")
display(df_dup_orig)

print(f"Filas duplicadas en playtech_leg_type_mapping_mx: {df_dup_dest.count()}")
display(df_dup_dest)

# COMMAND ----------

# 4) Filas presentes en `traducciontipopata` (origen) pero NO en `playtech_leg_type_mapping_mx` (destino)


df_only_in_orig = df_orig.exceptAll(df_dest).orderBy(*ALL_COLS)

print(f"Reglas de traducciontipopata SIN correspondencia en playtech_leg_type_mapping_mx: {df_only_in_orig.count()}")
display(df_only_in_orig)

# COMMAND ----------

# 5) Filas presentes en `playtech_leg_type_mapping_mx` (destino) pero NO en `traducciontipopata` (origen) (debería salir en 0, si no los datos de referencia han cambiado y hay que modificar los datos hardcoddeados).


df_only_in_dest = df_dest.exceptAll(df_orig).orderBy(*ALL_COLS)

print(f"Reglas de playtech_leg_type_mapping_mx SIN correspondencia en traducciontipopata (informativo): {df_only_in_dest.count()}")
display(df_only_in_dest)

# COMMAND ----------

# 5.1) Detección de posibles errores de transcripción

NON_KEY_FOR_TYPO_CHECK = ["leg_sort", "ew_sort", "seln_sort", "is_combined", "leg_type_name"]

df_posibles_typos = (
    df_only_in_orig.alias("o")
    .join(
        df_only_in_dest.alias("d"),
        on=[F.col(f"o.{c}").eqNullSafe(F.col(f"d.{c}")) for c in NON_KEY_FOR_TYPO_CHECK],
        how="inner",
    )
    .select(
        F.col("o.leg_type_code").alias("leg_type_code_origen"),
        F.col("d.leg_type_code").alias("leg_type_code_destino"),
        F.col("o.leg_sort"),
        F.col("o.ew_sort"),
        F.col("o.seln_sort"),
        F.col("o.is_combined"),
        F.col("o.leg_type_name"),
    )
)

print(f"Posibles errores de transcripción de leg_type_code detectados: {df_posibles_typos.count()}")
display(df_posibles_typos)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Consideraciones
# MAGIC
# MAGIC **¿Qué significan las filas en la sección 4/5?**
# MAGIC Al ser esta tabla una copia estática (`VALUES` hardcodeado) de la tabla
# MAGIC vieja, en un escenario correcto se espera **coincidencia total** (0 en
# MAGIC ambos sentidos). Si aparecen filas, revisar primero la sección 5.1 por si
# MAGIC son errores de transcripción del código, antes de asumir que son
# MAGIC omisiones completas.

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
print(f"- Filas en traducciontipopata (origen)                           : {n_orig}")
print(f"- Filas en playtech_leg_type_mapping_mx (destino)                : {n_dest}")
print(f"- Reglas de origen SIN correspondencia en destino (deben ser 0)  : {n_only_orig}")
print(f"- Reglas SOLO en destino (esperado 0 en este caso, ver notas)    : {n_only_dest}")
print(f"- Posibles errores de transcripción detectados                  : {n_typos}")
print("-" * 70)
print(f"¿Origen contenido correctamente en destino?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
