# Databricks notebook source
# MAGIC %md
# MAGIC # autorizacion_hueco - Staging (España)
# MAGIC
# MAGIC Tabla de autorizaciones de huecos desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.hthuecoaut` (Silver).
# MAGIC 2. **Filtro:** hueid IS NOT NULL.
# MAGIC 3. **Enriquecimiento:** 
# MAGIC    - Lookup con dim_hueco para obtener id_local
# MAGIC    - Lookup con dim_tipomaquina para obtener tipo_maquina
# MAGIC    - UNION de registros con tmaid NOT NULL y tmaid IS NULL (cross join con tipomaquina 1,2)
# MAGIC 4. **Destino:** `ibm.autorizacion_hueco` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_TABLE = "hthuecoaut"

# Target/Lookups: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "autorizacion_hueco"

# Lookup Tables
LOOKUP_DIM_HUECO = "dim_hueco"
LOOKUP_DIM_TIPOMAQUINA = "dim_tipomaquina"

# Referencias completas
source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
dim_hueco_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{LOOKUP_DIM_HUECO}"
dim_tipomaquina_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{LOOKUP_DIM_TIPOMAQUINA}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen: {source_full}")
print(f"Lookup dim_hueco: {dim_hueco_full}")
print(f"Lookup dim_tipomaquina: {dim_tipomaquina_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura de Tablas

# COMMAND ----------

print("Leyendo tablas origen...")
df_hthuecoaut = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE)
df_dim_hueco = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, LOOKUP_DIM_HUECO)
df_dim_tipomaquina = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, LOOKUP_DIM_TIPOMAQUINA)

print("Aplicando filtro hueid IS NOT NULL...")
df_filtered = df_hthuecoaut.filter(F.col("hueid").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preparar Lookups

# COMMAND ----------

print("Preparando lookups...")
# Lookup dim_hueco para id_local
dim_hueco_lookup = df_dim_hueco.select(
    F.col("id_hueco").alias("lkp_id_hueco"),
    F.col("id_local").alias("lkp_id_local")
)

# Lookup dim_tipomaquina para tipo_maquina
dim_tipomaquina_lookup = df_dim_tipomaquina.select(
    F.col("id_tipomaquina").alias("lkp_id_tipomaquina"),
    F.col("tipomaquina").alias("lkp_tipomaquina")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## UNION Parte 1: tmaid NOT NULL

# COMMAND ----------

print("UNION Parte 1: Registros con tmaid NOT NULL...")
# Primera parte del UNION: tmaid IS NOT NULL
df_part1 = df_filtered.filter(F.col("tmaid").isNotNull())

# Join con dim_hueco para id_local
df_part1 = df_part1.join(
    dim_hueco_lookup,
    df_part1["hueid"] == dim_hueco_lookup["lkp_id_hueco"],
    "left"
)

# Join con dim_tipomaquina para tipo_maquina
df_part1 = df_part1.join(
    dim_tipomaquina_lookup,
    df_part1["tmaid"] == dim_tipomaquina_lookup["lkp_id_tipomaquina"],
    "left"
)

df_part1_mapped = df_part1.select(
    F.col("huaid").alias("authueid"),
    F.col("lkp_id_local").alias("id_local"),
    F.col("hueid").alias("id_hueco"),
    F.col("lkp_tipomaquina").alias("tipo_maquina"),
    F.col("huaemp").cast("short").alias("emplazamiento"),
    F.col("huanaulhe").alias("numero_autorizacion"),
    F.col("huafecini").alias("fecha_inicio"),
    F.coalesce(F.col("huafecres"), F.col("huafecfin")).alias("fecha_fin_real"),
    F.col("huafecfin").alias("fecha_fin"),
    F.col("huafecres").alias("fecha_rescision"),
    F.current_timestamp().alias("fcreacion")
)

print(f"Parte 1 registros: {df_part1_mapped.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## UNION Parte 2: tmaid IS NULL (Cross Join)

# COMMAND ----------

print("UNION Parte 2: Registros con tmaid IS NULL (cross join con tipomaquina 1,2)...")
# Segunda parte del UNION: tmaid IS NULL
df_part2 = df_filtered.filter(F.col("tmaid").isNull())

# Join con dim_hueco para id_local
df_part2 = df_part2.join(
    dim_hueco_lookup,
    df_part2["hueid"] == dim_hueco_lookup["lkp_id_hueco"],
    "left"
)

# Cross join con dim_tipomaquina (solo id_tipomaquina IN (1,2))
df_tipomaquina_filtered = df_dim_tipomaquina.filter(F.col("id_tipomaquina").isin(1, 2))
df_part2 = df_part2.crossJoin(df_tipomaquina_filtered)

df_part2_mapped = df_part2.select(
    F.col("huaid").alias("authueid"),
    F.col("lkp_id_local").alias("id_local"),
    F.col("hueid").alias("id_hueco"),
    F.col("tipomaquina").alias("tipo_maquina"),
    F.col("huaemp").cast("short").alias("emplazamiento"),
    F.col("huanaulhe").alias("numero_autorizacion"),
    F.col("huafecini").alias("fecha_inicio"),
    F.coalesce(F.col("huafecres"), F.col("huafecfin")).alias("fecha_fin_real"),
    F.col("huafecfin").alias("fecha_fin"),
    F.col("huafecres").alias("fecha_rescision"),
    F.current_timestamp().alias("fcreacion")
)

print(f"Parte 2 registros: {df_part2_mapped.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Unión y Registro Dummy

# COMMAND ----------

print("Aplicando UNION de ambas partes...")
df_mapped = df_part1_mapped.union(df_part2_mapped)

print("Generando registro dummy ID 0...")
schema = df_mapped.schema
data_dummy = [(0, 0, 0, "", 0, "", None, None, None, None, datetime.now())]
df_dummy = spark.createDataFrame(data_dummy, schema)
df_final = df_dummy.union(df_mapped)

record_count = df_final.count()
print(f"Registros totales a procesar: {record_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_final.schema,
)

print(f"Tabla destino verificada: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write - Full Load (Overwrite)

# COMMAND ----------

print(f"Escribiendo en destino (overwrite): {target_full}")

result = overwrite_table(
    df=df_final,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
)

print(f"âœ… {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")
