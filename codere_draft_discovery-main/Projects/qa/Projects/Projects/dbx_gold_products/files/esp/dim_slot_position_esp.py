# Databricks notebook source
# MAGIC %md
# MAGIC # dim_slot_position_esp - Huecos España
# MAGIC 
# MAGIC **Query original:** `dataset10` &nbsp;|&nbsp; **Tabla Gold:** `dim_slot_position_esp`
# MAGIC 
# MAGIC ## Descripción
# MAGIC Este informe extrae información de los huecos (posiciones de máquinas) en España,
# MAGIC incluyendo el identificador del hueco, el local y el emplazamiento.
# MAGIC 
# MAGIC ## Fuentes de datos
# MAGIC - **Principal**: `dv_silver_staging.ibm.dim_hueco`
# MAGIC 
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.dim_slot_position_esp`

# COMMAND ----------

import pyspark.sql.functions as F
from datetime import datetime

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

# Parámetros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
ENV = dbutils.widgets.get("ENV")

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_slot_position_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Dataset 10 ...")
try:
    query = f"""
    SELECT 
        id_hueco AS slot_position_id,
        id_local AS partner_id,
        emplazamiento AS slot_position_number
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_hueco
    """
    
    df_final = spark.sql(query)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

# COMMAND ----------

df_final.display()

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
    writer_options={"overwriteSchema": "true"}
)

print(f"✅ {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación Final

# COMMAND ----------

print("🔍 Validando datos guardados...")
print("-" * 60)

# Verificar que la tabla existe y tiene datos
df_validacion = spark.sql(f"SELECT * FROM {target_full}")
total_registros = df_validacion.count()

print(f"✓ Total registros en tabla: {total_registros:,}")
print("-" * 60)

# Mostrar muestra de datos
print("📊 Muestra de datos guardados:")
df_validacion.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estadísticas del Informe

# COMMAND ----------

print("📈 Estadísticas del Dataset 10")
print("=" * 60)

# Conteo de huecos por local
print("Huecos por local (Top 10):")
df_final.groupBy("partner_id").count().orderBy(F.desc("count")).limit(10).display()

# Conteo por emplazamiento
print("\nDistribución por posición:")
df_final.groupBy("slot_position_number").count().orderBy(F.desc("count")).display()

print("=" * 60)
print("✅ Dataset 10 completado exitosamente")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "slot_position_id":     "Unique identifier of the slot position (machine position within the local)",
    "partner_id":           "Local ID in SICCOD the slot position belongs to",
    "slot_position_number": "Position number of the slot within the local",
    "update_date":          "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
