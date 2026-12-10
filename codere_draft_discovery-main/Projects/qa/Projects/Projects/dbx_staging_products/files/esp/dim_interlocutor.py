# Databricks notebook source
# MAGIC %md
# MAGIC # dim_interlocutor - Staging (España)
# MAGIC
# MAGIC Maestro de interlocutores desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.atinterlocutor` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo de columnas.
# MAGIC 3. **Destino:** `ibm.dim_interlocutor` (Full Load / Overwrite).
# MAGIC
# MAGIC **Columnas (23):**
# MAGIC - id_interlocutor (PK), id_interlocutor_siebel, nombre, dninif, direccion
# MAGIC - id_poblacion, telefono1, telefono2, telefono_movil, telefono_fijo
# MAGIC - email, pagina_web, tratamiento, interlocutor_sap
# MAGIC - es_cliente, es_tercero, es_participe
# MAGIC - deudor_sap, acreedor_sap, tipo_entidad_legal, nacionalidad
# MAGIC - empleado_sap, fcreacion

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F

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
SOURCE_TABLE = "atinterlocutor"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_interlocutor"

# Setup logger and config

# Referencias completas
source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen: {source_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura y Transformación

# COMMAND ----------

print("Leyendo tabla origen...")
df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE)

print("Aplicando mapeo de columnas...")
df_mapped = df_source.select(
    F.col("intid").cast("int").alias("id_interlocutor"),
    F.col("crmintid").alias("id_interlocutor_siebel"),
    F.col("intnombre").alias("nombre"),
    F.col("intdninif").alias("dninif"),
    F.trim(F.concat_ws(" ", F.col("intnomvia"), F.col("intnumvia"))).alias("direccion"),
    F.col("pobsid").cast("int").alias("id_poblacion"),
    F.col("inttelef1").alias("telefono1"),
    F.col("inttelef2").alias("telefono2"),
    F.col("inttelefm").alias("telefono_movil"),
    F.col("intteleff").alias("telefono_fijo"),
    F.col("inte_mail").alias("email"),
    F.col("intpagweb").alias("pagina_web"),
    F.col("inttratam").alias("tratamiento"),
    F.col("intsaprh").alias("interlocutor_sap"),
    F.col("intescli").alias("es_cliente"),
    F.col("intester").alias("es_tercero"),
    F.col("intespart").alias("es_participe"),
    F.col("intsapter").alias("deudor_sap"),
    F.col("intsapacre").alias("acreedor_sap"),
    F.col("intentlegal").alias("tipo_entidad_legal"),
    F.col("intnacionalidad").alias("nacionalidad"),
    F.col("codempleadosap").alias("empleado_sap"),
    F.current_timestamp().alias("fcreacion")
)

# Filtrar registros nulos en PK
print("Filtrando registros con id_interlocutor NULL...")
df_final = df_mapped.filter(F.col("id_interlocutor").isNotNull())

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
