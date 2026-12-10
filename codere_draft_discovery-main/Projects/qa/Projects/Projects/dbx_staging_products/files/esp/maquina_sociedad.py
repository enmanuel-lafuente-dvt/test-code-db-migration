# Databricks notebook source
# MAGIC %md
# MAGIC # Carga: Maquina_Sociedad (Staging)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC Este notebook replica la lógica de carga de la tabla maestra `maquina_sociedad` desde el paquete SSIS **DatosMaestros.dtsx**.
# MAGIC
# MAGIC **Fuente:** `siccod.htsocimaq` (Silver Layer - histórico sociedades por máquina)
# MAGIC
# MAGIC **Tipos de Sociedad:**
# MAGIC - **FACTURACIÓN:** Sociedad que factura la máquina
# MAGIC - **PROPIETARIA:** Sociedad propietaria de la máquina
# MAGIC - **DOCUMENTAL:** Sociedad documental (puede tener errores en tabla `SociedadDocumentalError`)
# MAGIC
# MAGIC **Destino:** `bistgesp_staging.ibm.maquina_sociedad`

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, TimestampType
from datetime import datetime
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuración

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# ===================================
# Widgets de Configuración
# ===================================

from dbx_library.params import get_env
ENV = get_env()

# ===================================
# Source (Silver)
# ===================================
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_QUALIFIED = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}"

# ===================================
# Target (Staging)
# ===================================
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "maquina_sociedad"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE = f"{SOURCE_QUALIFIED}.htsocimaq"

print(f"ðŸ“… Ejecutando carga de maquina_sociedad: {datetime.now()}")
print(f"Origen: {SOURCE_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("id_maquina", IntegerType(), True),
    StructField("id_sociedad", IntegerType(), True),
    StructField("tipo", StringType(), True, {"comment": "FA=Facturación, PR=Propietaria, DO=Documental"}),
    StructField("fecha_inicio", DateType(), True),
    StructField("fecha_fin", DateType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=target_schema
)
print("Tabla asegurada.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

try:
    print("ðŸ”„ Cargando desde htsocimaq...")
    df_maquina_sociedad_stg = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "htsocimaq")
    
    # Transformaciones con nombres correctos de columna
    df_maquina_sociedad = df_maquina_sociedad_stg.select(
        col("maqid").alias("id_maquina"),
        col("socid").alias("id_sociedad"),
        col("hsmtipsoc").alias("tipo"),  # FA=Facturación, PR=Propietaria, DO=Documental
        col("hsmfecins").alias("fecha_inicio"),
        col("hsmfecret").alias("fecha_fin")
    ).withColumn("fcreacion", current_timestamp())
        
    record_count = df_maquina_sociedad.count()
    print(f"Registros a procesar: {record_count:,}")
except Exception as e:
    print(f"âŒ Error cargando maquina_sociedad: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

try:
    print(f"Escribiendo en destino: {TARGET_QUALIFIED}")
    overwrite_table(
        df=df_maquina_sociedad,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    count = spark.table(TARGET_QUALIFIED).count()
    print(f"âœ… maquina_sociedad cargada: {count:,} registros")
    
except Exception as e:
    print(f"âŒ Error escribiendo maquina_sociedad: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Validaciones

# COMMAND ----------

print("ðŸ” Validaciones:")

# Rangos de fechas inválidos
rangos_invalidos = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    WHERE fecha_inicio > fecha_fin AND fecha_fin IS NOT NULL
""")
invalid_count = rangos_invalidos.first()['count']
print(f"{'âœ…' if invalid_count == 0 else 'âŒ'} Rangos de fecha inválidos: {invalid_count}")

# Distribución por tipo de sociedad
tipos = spark.sql(f"""
    SELECT tipo, COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    GROUP BY tipo
    ORDER BY count DESC
""")
print("ðŸ“Š Distribución por tipo de sociedad:")
display(tipos)

# Sociedades vigentes actualmente
vigentes = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {TARGET_QUALIFIED}
    WHERE fecha_inicio <= current_date()
    AND (fecha_fin IS NULL OR fecha_fin >= current_date())
""")
vigentes_count = vigentes.first()['count']
print(f"ðŸ“Š Relaciones sociedad-máquina vigentes: {vigentes_count:,}")

# Top máquinas con más sociedades asignadas
top_maquinas = spark.sql(f"""
    SELECT id_maquina, COUNT(*) as num_sociedades
    FROM {TARGET_QUALIFIED}
    GROUP BY id_maquina
    ORDER BY num_sociedades DESC
    LIMIT 10
""")
print("ðŸ“Š Top 10 máquinas con más sociedades:")
display(top_maquinas)

print("âœ… Carga de maquina_sociedad completada")
