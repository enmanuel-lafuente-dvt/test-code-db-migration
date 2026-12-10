# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionProductoFeed` vs `playtech_product_feed_mapping_mx`
# MAGIC
# MAGIC Notebook en PySpark para validar que los datos de la tabla de referencia `qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traduccionproductofeed`
# MAGIC están **contenidos** en la tabla desarrollada
# MAGIC `xx_silver_staging.playtech.playtech_product_feed_mapping_mx`.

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

ORIGEN_TABLE = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traduccionproductofeed"
DESTINO_TABLE = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_product_feed_mapping_mx"

# Todas las columnas forman la "clave" de la regla de mapeo; no hay columnas adicionales que comparar campo a campo.
ALL_COLS = [
    "product_code",
    "subproduct_code",
    "mng_feed",
    "prc_feeds",
    "is_inplay",
    "sport_code",
    "class_id",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas


df_orig_raw = spark.table(ORIGEN_TABLE)

df_orig = (
    df_orig_raw
    .withColumnRenamed("CodProducto", "product_code")
    .withColumnRenamed("CodSubproducto", "subproduct_code")
    # mng_feed, prc_feeds, is_inplay, sport_code, class_id ya coinciden de nombre
    .select(*ALL_COLS)
)

df_dest = spark.table(DESTINO_TABLE).select(*ALL_COLS)

print(f"traduccionproductofeed (origen)            -> filas: {df_orig.count()}, columnas: {df_orig.columns}")
print(f"playtech_product_feed_mapping_mx (destino) -> filas: {df_dest.count()}, columnas: {df_dest.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_orig.select(F.lit("traduccionproductofeed").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_dest.select(F.lit("playtech_product_feed_mapping_mx").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Filas duplicadas dentro de cada fuente (control de integridad)

df_dup_orig = df_orig.groupBy(*ALL_COLS).count().filter("count > 1")
df_dup_dest = df_dest.groupBy(*ALL_COLS).count().filter("count > 1")

print(f"Filas duplicadas en traduccionproductofeed: {df_dup_orig.count()}")
display(df_dup_orig)

print(f"Filas duplicadas en playtech_product_feed_mapping_mx: {df_dup_dest.count()}")
display(df_dup_dest)

# COMMAND ----------

# 4) Filas presentes en `traduccionproductofeed` (origen) pero NO en `playtech_product_feed_mapping_mx` (destino)

df_only_in_orig = df_orig.exceptAll(df_dest).orderBy(*ALL_COLS)

print(f"Reglas de traduccionproductofeed SIN correspondencia en playtech_product_feed_mapping_mx: {df_only_in_orig.count()}")
display(df_only_in_orig)

# COMMAND ----------

# 5) Filas presentes en `playtech_product_feed_mapping_mx` (destino) pero NO en `traduccionproductofeed` (origen)

df_only_in_dest = df_dest.exceptAll(df_orig).orderBy(*ALL_COLS)

print(f"Reglas de playtech_product_feed_mapping_mx SIN correspondencia en traduccionproductofeed (informativo): {df_only_in_dest.count()}")
display(df_only_in_dest)

# COMMAND ----------

# 6) Resumen ejecutivo (generado automáticamente)

n_orig = df_orig.count()
n_dest = df_dest.count()
n_only_orig = df_only_in_orig.count()
n_only_dest = df_only_in_dest.count()
contenido_ok = (n_only_orig == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en traduccionproductofeed (origen)                       : {n_orig}")
print(f"- Filas en playtech_product_feed_mapping_mx (destino)            : {n_dest}")
print(f"- Reglas de origen SIN correspondencia en destino (deben ser 0)  : {n_only_orig}")
print(f"- Reglas SOLO en destino (esperado 0 en este caso, ver notas)    : {n_only_dest}")
print("-" * 70)
print(f"¿Origen contenido correctamente en destino?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
