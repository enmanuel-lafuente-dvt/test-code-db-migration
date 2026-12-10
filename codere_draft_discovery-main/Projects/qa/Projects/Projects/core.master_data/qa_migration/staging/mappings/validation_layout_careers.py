# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionLayoutCarreras` vs `layout_careers`
# MAGIC
# MAGIC Notebook en PySpark para validar que los datos hardcodeados en `layout_careers`
# MAGIC reproducen fielmente el contenido de la tabla de referencia
# MAGIC `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.traduccionlayoutcarreras`.
# MAGIC
# MAGIC **Nota sobre la clave de comparación:** no existe una PK surrogate ni una columna
# MAGIC individual que identifique de forma única cada regla (varias filas comparten
# MAGIC `SistemaId`, `NodoRootId` y `CustomId`, y solo cambia `CodNodo`). Por eso la clave real de comparación es **la fila
# MAGIC completa**: se comparan los datasets con `exceptAll` en vez de con un `join` por clave.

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

ORIGEN_TABLE = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.traduccionlayoutcarreras"
DESTINO_TABLE = f"{CATALOG_PREFIX}silver_staging.bgt.layout_careers"

# Todas las columnas forman la "clave" de la regla de mapeo (no hay PK surrogate)
ALL_COLS = [
    "SistemaId",
    "NodoRootId",
    "CustomId",
    "CodNodo",
]

# Formato: {"nombre_en_origen": "nombre_destino"}
RENAME_MAP = {
    "src_system_id": "SistemaId",
    "node_root_bgt_id": "NodoRootId",
    "custum_id": "CustomId",
    "bgt_nodes_id": "CodNodo",
}

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas
#
#  `layout_careers` se renombra para que coincida 1 a 1 con `TraduccionLayoutCarreras`.


df_dest_raw = spark.table(DESTINO_TABLE)

df_dest = df_dest_raw
for destino_col, referencia_col in RENAME_MAP.items():
    df_dest = df_dest.withColumnRenamed(destino_col, referencia_col)
df_dest = df_dest.select(*ALL_COLS)

df_orig = spark.table(ORIGEN_TABLE).select(*ALL_COLS)

print(f"traduccionlayoutcarreras (origen)  -> filas: {df_orig.count()}, columnas: {df_orig.columns}")
print(f"layout_careers (destino)           -> filas: {df_dest.count()}, columnas: {df_dest.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_orig.select(F.lit("traduccionlayoutcarreras").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_dest.select(F.lit("layout_careers").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Filas duplicadas dentro de cada fuente (control de integridad)


df_dup_orig = df_orig.groupBy(*ALL_COLS).count().filter("count > 1")
df_dup_dest = df_dest.groupBy(*ALL_COLS).count().filter("count > 1")

print(f"Filas duplicadas en traduccionlayoutcarreras: {df_dup_orig.count()}")
display(df_dup_orig)

print(f"Filas duplicadas en layout_careers: {df_dup_dest.count()}")
display(df_dup_dest)

# COMMAND ----------

# 4) Filas presentes en `traduccionlayoutcarreras` (origen) pero NO en `layout_careers` (destino)


df_only_in_orig = df_orig.exceptAll(df_dest).orderBy(*ALL_COLS)

print(f"Reglas de traduccionlayoutcarreras SIN correspondencia en layout_careers: {df_only_in_orig.count()}")
display(df_only_in_orig)

# COMMAND ----------

# 5) Filas presentes en `layout_careers` (destino) pero NO en `traduccionlayoutcarreras` (origen)
#    (debería salir 0; si no, los datos de referencia han cambiado y hay que actualizar los datos hardcodeados en el notebook)


df_only_in_dest = df_dest.exceptAll(df_orig).orderBy(*ALL_COLS)

print(f"Reglas de layout_careers SIN correspondencia en traduccionlayoutcarreras (informativo): {df_only_in_dest.count()}")
display(df_only_in_dest)

# COMMAND ----------

# 5.1) Detección de posibles errores de transcripción

NON_KEY_FOR_TYPO_CHECK = ["SistemaId", "NodoRootId", "CustomId"]

df_posibles_typos = (
    df_only_in_orig.alias("o")
    .join(
        df_only_in_dest.alias("d"),
        on=[F.col(f"o.{c}").eqNullSafe(F.col(f"d.{c}")) for c in NON_KEY_FOR_TYPO_CHECK],
        how="inner",
    )
    .select(
        F.col("o.SistemaId"),
        F.col("o.NodoRootId"),
        F.col("o.CustomId"),
        F.col("o.CodNodo").alias("CodNodo_origen"),
        F.col("d.CodNodo").alias("CodNodo_destino"),
    )
)

print(f"Posibles errores de transcripción de CodNodo detectados: {df_posibles_typos.count()}")
display(df_posibles_typos)

# COMMAND ----------

# 6) Resumen ejecutivo (generado automáticamente)

n_orig = df_orig.count()
n_dest = df_dest.count()
n_only_orig = df_only_in_orig.count()
n_only_dest = df_only_in_dest.count()
n_typos = df_posibles_typos.count()
contenido_ok = (n_only_orig == 0) and (n_only_dest == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en traduccionlayoutcarreras (origen)                     : {n_orig}")
print(f"- Filas en layout_careers (destino)                              : {n_dest}")
print(f"- Reglas de origen SIN correspondencia en destino (deben ser 0)  : {n_only_orig}")
print(f"- Reglas SOLO en destino (deben ser 0)                           : {n_only_dest}")
print(f"- Posibles errores de transcripción detectados                   : {n_typos}")
print("-" * 70)
print(f"¿Coinciden ambas tablas totalmente?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
