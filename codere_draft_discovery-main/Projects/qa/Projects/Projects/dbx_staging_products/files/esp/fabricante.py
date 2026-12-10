# Databricks notebook source
# MAGIC %md
# MAGIC # Tabla Maestra: Fabricante (UNIFICADO)
# MAGIC
# MAGIC **Fuente SSIS:** DatosMaestros.dtsx
# MAGIC
# MAGIC **Origen:** `siccod.xtfabriprovee` (Silver Layer)
# MAGIC
# MAGIC ## Nota Importante
# MAGIC Este archivo UNIFICA dos versiones anteriores:
# MAGIC - `esp/fabricante.py` (workflow nivel 0/1) 
# MAGIC - `dim_equipamiento/tablas_maestras/01_fabricante.py` (flujo equipamiento)
# MAGIC
# MAGIC Ahora ambos flujos usan este mismo código y la misma tabla sin conflictos.
# MAGIC
# MAGIC **Lógica:**
# MAGIC - Carga completa (OVERWRITE)
# MAGIC - Tabla maestra de fabricantes/proveedores con datos de contacto
# MAGIC - **Derived Column:** `direccion` = concatenación de fypnomvia + fypnumvia
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.fabricante`
# MAGIC
# MAGIC **Mapeo de Columnas:**
# MAGIC - fypid â†’ id_fabricante
# MAGIC - fypnombre â†’ fabricante
# MAGIC - fypnumreg â†’ numero_registro
# MAGIC - fypnumfis â†’ nif
# MAGIC - pobsid â†’ id_poblacion
# MAGIC - viaid â†’ id_via
# MAGIC - fypnomvia â†’ nombre_via
# MAGIC - fypnumvia â†’ numero_via
# MAGIC - blqid â†’ id_bloque
# MAGIC - borid â†’ id_borde
# MAGIC - direccion â†’ nombre_via + numero_via (computed)

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp
from pyspark.sql import functions as F
from datetime import datetime

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_TABLE = "xtfabriprovee"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "fabricante"

# Setup logger and config

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Fecha de ejecución
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha de ejecución: {fecha_ejecucion}")
print(f"País: ESP")
print(f"Env: {ENV}")
print(f"ðŸ“‚ Origen: {source_full}")
print(f"ðŸŽ¯ Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extracción y Transformación

# COMMAND ----------

print("ðŸ”„ Leyendo datos de origen...")

try:
    # Leer tabla de fabricantes/proveedores
    df_source = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE
    )
    
    # Transformación y mapeo de campos UNIFICADO (todas las columnas de ambas versiones)
    df_fabricante = df_source.select(
        # Campos comunes
        F.col("fypid").cast("int").alias("id_fabricante"),
        F.col("fypnombre").alias("fabricante"),
        F.col("fypnumreg").alias("numero_registro"),
        F.col("fypnumfis").alias("nif"),
        F.col("pobsid").cast("int").alias("id_poblacion"),
        
        # Campos de ubicación (de esp/fabricante.py original)
        F.col("viaid").cast("int").alias("id_via"),
        F.col("fypnomvia").alias("nombre_via"),
        F.col("fypnumvia").alias("numero_via"),
        F.col("blqid").cast("int").alias("id_bloque"),
        F.col("borid").cast("int").alias("id_borde")
    ).distinct()
    
    # DERIVED COLUMN: direccion (replica ambas versiones)
    # Expresión: nombre_via + numero_via (con espacio si numero_via existe)
    df_fabricante = df_fabricante.withColumn(
        "direccion",
        F.when(
            F.col("numero_via").isNull() | (F.trim(F.col("numero_via")) == ""),
            F.coalesce(F.col("nombre_via"), F.lit(""))
        ).otherwise(
            F.trim(F.concat_ws(" ", 
                F.coalesce(F.col("nombre_via"), F.lit("")),
                F.col("numero_via")
            ))
        )
    )
    
    # Agregar columnas de auditoría (de tablas_maestras version)
    df_fabricante = df_fabricante.withColumn("source_system", F.lit("SICCOD")) \
                                 .withColumn("fcreacion", F.current_timestamp()) \
                                 .withColumn("fmodificacion", F.current_timestamp())
    
    # Limpieza: trim de strings
    string_cols = ["fabricante", "numero_registro", "nif", "nombre_via", "numero_via", "direccion"]
    for col_name in string_cols:
        if col_name in df_fabricante.columns:
            df_fabricante = df_fabricante.withColumn(col_name, F.trim(F.col(col_name)))
    
    count_source = df_fabricante.count()
    print(f"âœ… Registros leídos: {count_source:,}")
    
except Exception as e:
    print(f"âŒ Error leyendo datos de origen: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga (Overwrite)

# COMMAND ----------

print("ðŸ’¾ Escribiendo en tabla destino (OVERWRITE)...")

try:
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_fabricante.schema,
    )
    
    result = overwrite_table(
        df=df_fabricante,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    count_final = spark.table(target_full).count()
    print(f"âœ… {result}")
    print(f"âœ… Carga completada: {count_final:,} registros")
    
except Exception as e:
    print(f"âŒ Error en la carga: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones

# COMMAND ----------

print("\nðŸ” Validaciones de calidad:")

df_final = spark.table(target_full)

# 1. Verificar PKs nulos
null_pks = df_final.filter(F.col("id_fabricante").isNull()).count()
print(f"{'âœ…' if null_pks == 0 else 'âŒ'} PKs nulos: {null_pks}")

# 2. Verificar duplicados
duplicados = df_final.groupBy("id_fabricante").count().filter(F.col("count") > 1).count()
print(f"{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados: {duplicados}")

# 3. Verificar nombres vacíos
vacios = df_final.filter(
    F.col("fabricante").isNull() | 
    (F.trim(F.col("fabricante")) == "")
).count()
print(f"{'âœ…' if vacios == 0 else 'âš ï¸'} Nombres vacíos/null: {vacios}")

# 4. Muestra de datos
print("\nðŸ“Š Muestra de datos:")
df_final.select(
    "id_fabricante", "fabricante", "numero_registro", "nif", 
    "direccion", "id_poblacion", "id_via"
).orderBy("id_fabricante").show(10, truncate=False)

# COMMAND ----------

print("=" * 70)
print("âœ… FABRICANTE - CARGA COMPLETADA")
print("=" * 70)
print(f"Total de registros: {count_final:,}")
print(f"Tabla: {target_full}")
print("\nðŸ“ NOTA: Este archivo unifica:")
print("   - esp/fabricante.py (nivel 0/1 workflow)")
print("   - dim_equipamiento/tablas_maestras/01_fabricante.py")
print("   Ambos flujos ahora usan la misma tabla sin conflictos.")
print("=" * 70)
