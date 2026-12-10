# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `SalasFicticias` vs `fictitious_halls`
# MAGIC
# MAGIC Notebook para validar que los datos hardcodeados en `fictitious_halls`
# MAGIC reproducen fielmente el contenido de la tabla de referencia
# MAGIC `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.salasficticias`.
# MAGIC
# MAGIC **Nota sobre la clave de comparación:** `CodSociedadSAP` no es único por sí solo
# MAGIC (una misma sociedad, p. ej. `CASA`, tiene varias filas — una por cada tipo de
# MAGIC sala: Online, CAES, Pago Premios, PagoTickets). La clave real de comparación es
# MAGIC la combinación **(CodSociedadSAP, CodTipo)**.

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

TRADUCCION_TABLE = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.salasficticias"
MAPPING_TABLE = f"{CATALOG_PREFIX}silver_staging.dynamics_css.fictitious_halls"

# Clave compuesta: CodSociedadSAP se repite entre distintos tipos de sala
KEY = ["CodSociedadSAP", "CodTipo"]

# Columnas comparables (nombre homogeneizado -> columna en cada fuente)
COMPARE_COLS = [
    "IdIntegracionTercerosOnline",
    "CodigoSap",
    "CentroCosteSap",
    "SalaNombre",
    "Tipo",
    "CodNodo",
    "IdSistema",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas

df_map_raw = spark.table(MAPPING_TABLE)

df_map = (
    df_map_raw
    .withColumnRenamed("partnership_sap_code", "CodSociedadSAP")
    .withColumnRenamed("id_thirdparty_integration_online", "IdIntegracionTercerosOnline")
    .withColumnRenamed("sap_code", "CodigoSap")
    .withColumnRenamed("sap_cost_center", "CentroCosteSap")
    .withColumnRenamed("hall_name", "SalaNombre")
    .withColumnRenamed("cod_node_type", "CodTipo")
    .withColumnRenamed("type", "Tipo")
    .withColumnRenamed("node_cd", "CodNodo")
    .withColumnRenamed("id_system", "IdSistema")
)

df_trad = spark.table(TRADUCCION_TABLE)

print(f"fictitious_halls -> filas: {df_map.count()}, columnas: {df_map.columns}")
print(f"salasficticias   -> filas: {df_trad.count()}, columnas: {df_trad.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente

df_counts = (
    df_map.select(F.lit("fictitious_halls").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_trad.select(F.lit("salasficticias").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Duplicados de clave compuesta dentro de cada fuente (control de integridad)

df_dup_map = df_map.groupBy(*KEY).count().filter("count > 1")
df_dup_trad = df_trad.groupBy(*KEY).count().filter("count > 1")

print(f"Duplicados de clave compuesta en fictitious_halls: {df_dup_map.count()}")
display(df_dup_map)

print(f"Duplicados de clave compuesta en salasficticias: {df_dup_trad.count()}")
display(df_dup_trad)

# COMMAND ----------

# 4) Claves (CodSociedadSAP, CodTipo) presentes en `salasficticias` pero NO en `fictitious_halls`

df_only_in_trad = df_trad.join(df_map.select(*KEY), on=KEY, how="left_anti").orderBy(*KEY)

print(f"Registros solo en salasficticias: {df_only_in_trad.count()}")
display(df_only_in_trad)

# COMMAND ----------

# 5) Claves presentes en `fictitious_halls` pero NO en `salasficticias`

df_only_in_map = df_map.join(df_trad.select(*KEY), on=KEY, how="left_anti").orderBy(*KEY)

print(f"Registros solo en fictitious_halls: {df_only_in_map.count()}")
display(df_only_in_map)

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
            F.col("m.CodSociedadSAP").alias("CodSociedadSAP"),
            F.col("m.CodTipo").alias("CodTipo"),
            F.lit(col).alias("campo"),
            col_m.cast("string").alias("valor_mapping"),
            col_t.cast("string").alias("valor_traduccion"),
        )
    )
    diff_dfs.append(df_diff_col)

df_diffs = diff_dfs[0]
for d in diff_dfs[1:]:
    df_diffs = df_diffs.unionByName(d)

df_diffs = df_diffs.orderBy("CodSociedadSAP", "CodTipo", "campo")

print(f"Total de discrepancias campo a campo: {df_diffs.count()}")
display(df_diffs)

# COMMAND ----------

# 7) Comparación de esquemas

cols_map = set(df_map_raw.columns) - {
    "partnership_sap_code", "id_thirdparty_integration_online", "sap_code", "sap_cost_center",
    "hall_name", "cod_node_type", "type", "node_cd", "id_system",
}  # columnas "extra" no mapeadas a salasficticias
cols_trad = set(df_trad.columns)
cols_map_mapeadas = set(COMPARE_COLS) | set(KEY)

print(f"Columnas de fictitious_halls SIN equivalente en salasficticias: {sorted(cols_map)}")
print(f"Columnas de salasficticias SIN equivalente en fictitious_halls: {sorted(cols_trad - cols_map_mapeadas)}")

# COMMAND ----------

# 8) Resumen ejecutivo (generado automáticamente)

n_map = df_map.count()
n_trad = df_trad.count()
n_only_trad = df_only_in_trad.count()
n_only_map = df_only_in_map.count()
n_diff_rows = df_diffs.select("CodSociedadSAP", "CodTipo").distinct().count()
n_diff_fields = df_diffs.count()
contenido_ok = (n_only_trad == 0) and (n_only_map == 0) and (n_diff_fields == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en fictitious_halls : {n_map}")
print(f"- Filas en salasficticias   : {n_trad}")
print(f"- Registros SOLO en salasficticias (faltan en destino): {n_only_trad}")
print(f"- Registros SOLO en fictitious_halls (sobran vs origen): {n_only_map}")
print(f"- Registros con al menos un campo distinto: {n_diff_rows}")
print(f"- Total de discrepancias campo a campo: {n_diff_fields}")
print("-" * 70)
print(f"¿Coinciden ambas tablas totalmente?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
