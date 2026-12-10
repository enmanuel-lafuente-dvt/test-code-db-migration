# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_concepto (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `negociacion_concepto` en la capa de staging,
# MAGIC replicando la lógica base del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo:
# MAGIC 1. **TRUNCATE** - Vaciar tabla destino
# MAGIC 2. **Data Flow** - gtconceptos_neg + negociacion_version â†’ negociacion_concepto
# MAGIC
# MAGIC ## Origen de Datos (Silver):
# MAGIC - `gtconceptos_neg`: Conceptos de negociación (conid, negid, tilid, consitcon)
# MAGIC - `negociacion_version`: Para obtener id_cliente
# MAGIC
# MAGIC ## Transformaciones Principales:
# MAGIC - `tipo`: Mapeo de tilid a texto (Concesión, Acuerdo, Bonificación, Subvención, etc.)
# MAGIC - `situacion`: Mapeo de consitcon a texto
# MAGIC
# MAGIC ## Uso Downstream:
# MAGIC - `negociacion_concesiones`: Filtra tipo in ('Concesión', 'Acuerdo')
# MAGIC - `negociacion_derecho_no_oficial`: Filtra tilid in (39, 93)
# MAGIC
# MAGIC **DTSX Origen:** `Negociacion_modelado.dtsx`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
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
SOURCE_TABLE = "gtconceptos_neg"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "negociacion_concepto"

# Setup logger and config

# Referencias completas
source_table_conceptos = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
source_table_version = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Fuente conceptos: {source_table_conceptos}")
print(f"Fuente versión: {source_table_version}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: Crear tabla si no existe (con esquema mínimo)

# COMMAND ----------

# Crear tabla vacía con esquema mínimo si no existe
print(f"Asegurando que existe la tabla {target_table}...")

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

schema_minimo = StructType([
    StructField("id_concepto", IntegerType(), True),
    StructField("id_version", IntegerType(), True),
    StructField("tipo", StringType(), True),
    StructField("situacion", StringType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=schema_minimo)
print("âœ“ Tabla asegurada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: TRUNCATE tabla

# COMMAND ----------

# TRUNCATE tabla destino (ahora sí existe)
print(f"Truncando tabla {target_table}...")
spark.sql(f"TRUNCATE TABLE {target_table}")
print("âœ“ Tabla truncada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Data Flow - Cargar conceptos
# MAGIC 
# MAGIC ### Mapeo de tilid a tipo:
# MAGIC | tilid | tipo |
# MAGIC |-------|------|
# MAGIC | 1, 2 | Concesión |
# MAGIC | 3, 4, 5 | Acuerdo |
# MAGIC | 8 | Porcentaje Reparto |
# MAGIC | 39 | Bonificación |
# MAGIC | 93 | Subvención |
# MAGIC | 100 | Cantidad Fija |
# MAGIC | 101 | % Interconexión |
# MAGIC | 102 | D.Fija Interconexión |
# MAGIC | otros | Otro |
# MAGIC 
# MAGIC ### Mapeo de consitcon a situacion:
# MAGIC | consitcon | situacion |
# MAGIC |-----------|-----------|
# MAGIC | A | Activo |
# MAGIC | I | Inactivo |
# MAGIC | R | Rechazado |
# MAGIC | E | En evaluación |
# MAGIC | T | En tramitación |

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")
df_conceptos = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtconceptos_neg")

# Intentar leer negociacion_version para obtener id_cliente
try:
    df_version = read_catalog(spark, TARGET_CATALOG, "ibm", "negociacion_version").select(
        F.col("id_version").alias("v_negid"),
        F.col("id_cliente")
    )
    has_version = True
    print(f"âœ“ negociacion_version disponible")
except Exception as e:
    has_version = False
    print(f"âš ï¸ negociacion_version no disponible: {e}")

# COMMAND ----------

# 2.2 Transformar conceptos
print("Transformando conceptos...")

# Mapeo de tilid a tipo
df_transformed = (
    df_conceptos
    .withColumn("tipo",
        F.when(F.col("tilid").isin(1, 2), "Concesión")
        .when(F.col("tilid").isin(3, 4, 5), "Acuerdo")
        .when(F.col("tilid") == 8, "Porcentaje Reparto")
        .when(F.col("tilid") == 39, "Bonificación")
        .when(F.col("tilid") == 93, "Subvención")
        .when(F.col("tilid") == 100, "Cantidad Fija")
        .when(F.col("tilid") == 101, "% Interconexión")
        .when(F.col("tilid") == 102, "D.Fija Interconexión")
        .otherwise("Otro")
    )
    # Mapeo de consitcon a situacion
    .withColumn("situacion",
        F.when(F.col("consitcon") == "A", "Activo")
        .when(F.col("consitcon") == "I", "Inactivo")
        .when(F.col("consitcon") == "R", "Rechazado")
        .when(F.col("consitcon") == "E", "En evaluación")
        .when(F.col("consitcon") == "T", "En tramitación")
        .otherwise("Desconocido")
    )
)

# Join con negociacion_version para obtener id_cliente si está disponible
if has_version:
    df_transformed = (
        df_transformed
        .join(df_version, df_transformed["negid"] == df_version["v_negid"], "left")
        .drop("v_negid")
    )
else:
    df_transformed = df_transformed.withColumn("id_cliente", F.lit(None).cast("int"))

# Seleccionar columnas finales (cast a INT para coincidir con DDL)
df_final = df_transformed.select(
    F.col("negid").cast("int").alias("id_version"),
    F.col("conid").cast("int").alias("id_concepto"),
    F.col("tilid").cast("int").alias("id_tipo_local"),
    F.lit(None).cast("int").alias("id_local"),
    F.lit(None).cast("int").alias("id_hueco"),
    F.col("id_cliente").cast("int"),
    F.col("tipo"),
    F.col("situacion")
)

count_final = df_final.count()
print(f"Registros a insertar: {count_final}")

# COMMAND ----------

# 2.3 Insertar en tabla destino
print(f"Insertando en {target_table}...")

# La tabla ya fue asegurada al inicio con ensure_table()
df_final.write.format("delta").mode("append").saveAsTable(target_table)

print("âœ“ Datos insertados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = spark.table(target_table).count()
print(f"Registros en tabla final: {count_target}")

# Distribución por tipo
print("\nDistribución por tipo:")
spark.table(target_table).groupBy("tipo").count().orderBy("tipo").show()

# Distribución por situacion
print("\nDistribución por situacion:")
spark.table(target_table).groupBy("situacion").count().orderBy("situacion").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen
# MAGIC 
# MAGIC Este notebook carga `negociacion_concepto` que sirve como tabla base para:
# MAGIC - `negociacion_concesiones` (tipo in Concesión, Acuerdo)
# MAGIC - `negociacion_derecho_no_oficial` (tilid in 39, 93)
# MAGIC - Otros procesos derivados de negociación
