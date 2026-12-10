# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_poblacion (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la dimensión `dim_poblacion` replicando fielmente la lógica del paquete SSIS `DatosMaestros.dtsx`.
# MAGIC
# MAGIC **IMPORTANTE (MIGRACIÓN LITERAL SSIS V2):**
# MAGIC *   Este proceso es una migración 1:1 desde SSIS.
# MAGIC *   **Target:** `BIDMESP.dbo.dim_poblacion` (Replicando esquema heredado, en staging usamos `ibm`).
# MAGIC *   **Tipo Carga:** Snapshot (Overwrite).
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:**
# MAGIC     *   `siccod.xtpoblacion` (Principal)
# MAGIC     *   `siccod.xtprovincia` (Apoyo)
# MAGIC     *   `siccod.xtcomunidad` (Apoyo)
# MAGIC 2.  **Transformación:**
# MAGIC     *   **Enriquecimiento:**
# MAGIC         *   LEFT JOIN `xtpoblacion` -> `xtprovincia` (`prvid`)
# MAGIC         *   LEFT JOIN `xtprovincia` -> `xtcomunidad` (`coaid`)
# MAGIC     *   **Mapeo:**
# MAGIC         *   `ccaa` es la **descripción** (`coadescri`), no el ID.
# MAGIC     *   **Registro Dummy:** Se inserta explícitamente el registro '0' / 'No informado'.
# MAGIC 3.  **Destino:** `ibm.dim_poblacion`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from datetime import datetime

# COMMAND ----------

from dbx_library.catalog import get_catalog_name, ensure_table
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Configuración
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_poblacion"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

print(f"Origen Principal: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.xtpoblacion")
print(f"Origen Apoyo 1: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.xtprovincia")
print(f"Origen Apoyo 2: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.xtcomunidad")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("pobsid", IntegerType(), False),
    StructField("cp", StringType(), True),
    StructField("poblacion", StringType(), True),
    StructField("provincia", StringType(), True),
    StructField("ccaa", StringType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=target_schema
)
print("Tabla destino lista.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

try:
    print("Leyendo tablas origen...")
    df_p = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xtpoblacion").alias("p")
    df_pr = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xtprovincia").alias("pr")
    df_c = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xtcomunidad").alias("c")
    
    print("Iniciando transformaciones...")
    
    # Joins
    # xtpoblacion -> xtprovincia -> xtcomunidad
    df_joined = df_p.join(
        df_pr,
        F.col("p.prvid") == F.col("pr.prvid"),
        "left"
    ).join(
        df_c,
        F.col("pr.coaid") == F.col("c.coaid"),
        "left"
    )

    # Selección y Mapeo Principal
    # NOTA: Usamos p.pobcodpos para 'cp' según corrección previa
    df_main = df_joined.select(
        F.col("p.pobsid").cast("int").alias("pobsid"),
        F.col("p.pobcodpos").alias("cp"),
        F.col("p.pobpoblac").alias("poblacion"),
        F.col("pr.prvdescri").alias("provincia"),
        F.col("c.coadescri").alias("ccaa")
    )

    # Creación de Fila "No informado" (pobsid=0)
    dummy_data = [(0, "00000", "No informado", "No informado", "No informado")]
    dummy_schema = StructType([
        StructField("pobsid", IntegerType(), False),
        StructField("cp", StringType(), True),
        StructField("poblacion", StringType(), True),
        StructField("provincia", StringType(), True),
        StructField("ccaa", StringType(), True)
    ])
    df_dummy = spark.createDataFrame(dummy_data, dummy_schema)

    # Unión
    df_combined = df_main.unionByName(df_dummy)

    # Campo de Auditoría Final
    df_final = df_combined.withColumn("fcreacion", F.current_timestamp())
    
    count_transformed = df_final.count()
    print(f"Registros transformados: {count_transformed}")
    
except Exception as e:
    print(f"Error en transformaciones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

try:
    print(f"Escribiendo en {TARGET_QUALIFIED} (modo overwrite)...")
    
    overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    count_final = spark.table(TARGET_QUALIFIED).count()
    print(f"âœ… Carga completada: {count_final} registros")
    
except Exception as e:
    print(f"Error escribiendo en destino: {e}")
    raise e
