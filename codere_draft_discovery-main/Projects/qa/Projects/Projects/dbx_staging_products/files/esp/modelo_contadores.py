# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de modelo_contadores (Staging)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Fuente:** 3 tablas JOINadas (atmodelo â‹ˆ gttconmod â‹ˆ xttipocontador) + lookup xtcositgeo.
# MAGIC 2. **Transformación:** CASE elect_mecanico, CASE moneda_billete, subquery ubicacion.
# MAGIC 3. **Destino:** `ibm.modelo_contadores` (Full Load / Overwrite).
# MAGIC
# MAGIC **Proceso ETL origen (DatosMaestros.dtsx):**
# MAGIC - Data Flow 1: Lee Siccod con SQL compleja â†’ gttconmod_stg
# MAGIC - Data Flow 2: gttconmod_stg â†’ modelo_contadores

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DecimalType, TimestampType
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

from dbx_library.params import get_env
ENV = get_env()

BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "modelo_contadores"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

SOURCE_TABLE_ATMODELO = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.atmodelo"
SOURCE_TABLE_GTTCONMOD = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gttconmod"
SOURCE_TABLE_XTTIPOCONTADOR = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.xttipocontador"
SOURCE_TABLE_XTCOSITGEO = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.xtcositgeo"

print(f"Origen 1: {SOURCE_TABLE_ATMODELO}")
print(f"Origen 2: {SOURCE_TABLE_GTTCONMOD}")
print(f"Origen 3: {SOURCE_TABLE_XTTIPOCONTADOR}")
print(f"Origen 4: {SOURCE_TABLE_XTCOSITGEO}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DecimalType, TimestampType

target_schema = StructType([
    StructField("id_modelo", IntegerType(), True),
    StructField("material_sap", StringType(), True),
    StructField("modelo", StringType(), True),
    StructField("id_tipo_contador", IntegerType(), True),
    StructField("elect_mecanico", StringType(), True),
    StructField("moneda_billete", StringType(), True),
    StructField("ubicacion", StringType(), True),
    StructField("precio_moneda", DecimalType(10,4), True),
    StructField("entra_calculo", StringType(), True),
    StructField("tconmodid", IntegerType(), True),
    StructField("tcoid", IntegerType(), True),
    StructField("tmoid", IntegerType(), True),
    StructField("tconclase", StringType(), True),
    StructField("blqid", IntegerType(), True),
    StructField("borid", IntegerType(), True),
    StructField("feccrereg", TimestampType(), True),
    StructField("codusucid", StringType(), True)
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
# MAGIC # Read Source

# COMMAND ----------

try:
    print("Leyendo tablas origen...")
    df_atmodelo = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "atmodelo")
    df_gttconmod = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gttconmod")
    df_xttipocontador = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xttipocontador")
    df_xtcositgeo = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xtcositgeo")
    
    count_atmodelo = df_atmodelo.count()
    count_gttconmod = df_gttconmod.count()
    count_xttipocontador = df_xttipocontador.count()
    
    print(f"Registros - atmodelo: {count_atmodelo}, gttconmod: {count_gttconmod}, xttipocontador: {count_xttipocontador}")
    
except Exception as e:
    print(f"Error leyendo tablas origen: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformations

# COMMAND ----------

try:
    print("Aplicando transformaciones...")
    
    df_transformed = df_gttconmod.alias("g") \
        .join(df_atmodelo.alias("m"), F.col("g.tmoid") == F.col("m.tmoid"), "inner") \
        .join(df_xttipocontador.alias("x"), F.col("g.tcoid") == F.col("x.tcoid"), "inner") \
        .join(df_xtcositgeo.select(F.col("csgcodigo"), F.col("csgdescri")).alias("csg"), 
              F.col("x.tcositgeo") == F.col("csg.csgcodigo"), "left") \
        .select(
            F.col("m.tmoid").alias("id_modelo"),
            F.col("m.tmomatnr").alias("material_sap"),
            F.col("m.tmodescri").alias("modelo"),
            F.col("g.tcoid").alias("id_tipo_contador"),
            F.when(F.col("x.tcocodigo") == "M", "Mecanico").otherwise("Electronico").alias("elect_mecanico"),
            F.when(F.col("x.tcoclamon") == "M", "Moneda").otherwise("Billete").alias("moneda_billete"),
            F.col("csg.csgdescri").alias("ubicacion"),
            F.col("x.tcoprepar").alias("precio_moneda"),
            F.col("x.tcoentcal").alias("entra_calculo"),
            F.col("g.tconmodid").alias("tconmodid"),
            F.col("g.tcoid").alias("tcoid"),
            F.col("g.tmoid").alias("tmoid"),
            F.col("g.tconclase").alias("tconclase"),
            F.col("g.blqid").alias("blqid"),
            F.col("g.borid").alias("borid"),
            F.col("g.feccrereg").alias("feccrereg"),
            F.col("g.codusucid").alias("codusucid")
        ) \
        .orderBy("modelo", "tcoid")
    
    count_transformed = df_transformed.count()
    print(f"Registros transformados: {count_transformed}")
    
except Exception as e:
    print(f"Error en transformaciones: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

try:
    print(f"Escribiendo en {TARGET_QUALIFIED} (modo overwrite)...")
    
    overwrite_table(
        df=df_transformed,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    print("âœ“ Carga completada exitosamente")
    
    count_final = spark.table(TARGET_QUALIFIED).count()
    print(f"Total registros en destino: {count_final}")
    
except Exception as e:
    print(f"Error en carga: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación
# MAGIC
# MAGIC **SQL Origen (DTSX):**
# MAGIC ```sql
# MAGIC SELECT 
# MAGIC   (m.tmoid) as id_modelo, 
# MAGIC   (m.tmomatnr) as material_sap,
# MAGIC   (m.tmodescri) as modelo,
# MAGIC   (g.tcoid) as id_tipo_contador,
# MAGIC   (CASE WHEN x.tcocodigo = 'M' THEN 'Mecanico' ELSE 'Electronico' END) as elect_mecanico, 
# MAGIC   (CASE WHEN x.tcoclamon = 'M' THEN 'Moneda' ELSE 'Billete' END) as moneda_billete, 
# MAGIC   (SELECT csgdescri FROM xtcositgeo WHERE csgcodigo = x.tcositgeo) as ubicacion,
# MAGIC   (x.tcoprepar) as precio_moneda,
# MAGIC   (x.tcoentcal) as entra_calculo
# MAGIC FROM atmodelo m, gttconmod g, xttipocontador x
# MAGIC WHERE m.tmoid = g.tmoid AND g.tcoid = x.tcoid
# MAGIC ORDER BY m.tmodescri, x.tcoid
# MAGIC ```
# MAGIC
# MAGIC **17 columnas:** 9 calculadas + 8 campos auditoria gttconmod
