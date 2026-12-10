# Databricks notebook source
# MAGIC %md
# MAGIC # dim_cliente - Staging (España)
# MAGIC
# MAGIC Maestro de clientes desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.gtlocal_interloc` + `siccod.xtmotivo` (Silver).
# MAGIC 2. **Filtro:** tpcid == 11 (Clientes).
# MAGIC 3. **Enriquecimiento:** Left Join con xtmotivo para motivo_inicio y motivo_fin.
# MAGIC 4. **Destino:** `ibm.dim_cliente` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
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
SOURCE_TABLE_INTERLOC = "gtlocal_interloc"
SOURCE_TABLE_MOTIVO = "xtmotivo"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_cliente"

# Setup logger and config

# Referencias completas
source_interloc = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE_INTERLOC}"
source_motivo = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE_MOTIVO}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen Interlocutor: {source_interloc}")
print(f"Origen Motivo: {source_motivo}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura y Transformación

# COMMAND ----------

print("Leyendo tablas origen...")
df_interloc = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE_INTERLOC)
df_motivo = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE_MOTIVO)

# Filtro: solo clientes (tpcid == 11)
print("Aplicando filtro tpcid == 11...")
df_filtered = df_interloc.filter(F.col("tpcid") == 11)

# Lookup de motivos
print("Realizando Lookups...")
motivo_cols = df_motivo.select(
    F.col("motid").alias("lkp_id_motivo"),
    F.col("motdescri").alias("lkp_motivo_desc")
)

df_joined = (
    df_filtered
    .join(motivo_cols, df_filtered["motidini"] == motivo_cols["lkp_id_motivo"], "left")
    .withColumnRenamed("lkp_motivo_desc", "motivo_inicio_desc")
    .drop("lkp_id_motivo")
    .join(motivo_cols, df_filtered["motidfin"] == motivo_cols["lkp_id_motivo"], "left")
    .withColumnRenamed("lkp_motivo_desc", "motivo_fin_desc")
    .drop("lkp_id_motivo")
)

# Mapeo de columnas
print("Aplicando transformaciones...")
df_mapped = df_joined.select(
    F.col("rleid").alias("id_rellocal"),
    F.col("locid").alias("id_local"),
    F.col("intid").alias("id_interlocutor"),
    F.col("crmrleid").alias("id_interlocutor_siebel"),
    F.col("rlelikunnr").alias("deudorsap"),
    F.lit(None).cast(StringType()).alias("acreedorsap"),
    F.col("rlefecini").alias("inicio"),
    F.col("rlefecfin").alias("fin"),
    F.col("motidini").alias("id_motivo_inicio"),
    F.col("motidfin").alias("id_motivo_fin"),
    F.col("motivo_inicio_desc").alias("motivo_inicio"),
    F.col("motivo_fin_desc").alias("motivo_fin"),
    F.col("observbaja").alias("observaciones_baja"),
    F.col("tcaid").alias("situacion_local"),
    F.col("rleeoalta").alias("eo_procedencia"),
    F.col("rleeobaja").alias("eo_mejoroferta"),
    F.current_timestamp().alias("fcreacion")
)

# Registro dummy ID 0
print("Generando registro dummy ID 0...")
schema = df_mapped.schema
data_dummy = [(0, 0, 0, None, None, None, None, None, None, None, "Desconocido", "Desconocido", None, None, None, None, datetime.now())]
df_dummy = spark.createDataFrame(data_dummy, schema)
df_final = df_dummy.union(df_mapped)

record_count = df_final.count()
print(f"Registros a procesar: {record_count:,}")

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
