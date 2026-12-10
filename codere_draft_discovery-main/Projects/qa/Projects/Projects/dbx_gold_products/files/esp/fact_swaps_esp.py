# Databricks notebook source
# MAGIC %md
# MAGIC # fct_swaps_esp - Canje de Máquinas
# MAGIC
# MAGIC **Query original:** `informe17` &nbsp;|&nbsp; **Tabla Gold:** `fact_swaps_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe extrae la información de canjes de máquinas,
# MAGIC incluyendo la máquina canjeada, la sustituta y la fecha del movimiento.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.canje_de_maquina`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.fact_swaps_esp`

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

# Parámetros del informe
FECHA_INICIO = "2023-01-01"
FECHA_FIN = ""

# Procesar fechas: si fecha_fin está vacío, usar current_date()
if not FECHA_FIN or not FECHA_FIN.strip():
    fecha_fin_sql = "current_date()"
else:
    fecha_fin_sql = f"'{FECHA_FIN}'"

fecha_inicio_sql = f"'{FECHA_INICIO}'"

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_swaps_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")
print(f"Fecha Inicio: {FECHA_INICIO}")
print(f"Fecha Fin: {FECHA_FIN if FECHA_FIN else 'current_date()'}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 17 ...")
try:
    query = f"""
    SELECT DISTINCT
        id_maquina_canje AS swap_slot_id,
        id_maquina_sus AS replacement_slot_id,
        fecha_mov_canje_h AS swap_date
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.canje_de_maquina
    WHERE fecha_mov_canje_h >= {fecha_inicio_sql}
        AND fecha_mov_canje_h < {fecha_fin_sql}
    """
    
    df_final = spark.sql(query)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")
    df_final.display()

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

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

df_validacion = spark.table(target_full)
print(f"Total registros en tabla: {df_validacion.count():,}")
print(f"Columnas: {len(df_validacion.columns)}")
print("\nEsquema de la tabla:")
df_validacion.printSchema()
df_validacion.display()

print("\n✅ Proceso completado exitosamente")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "swap_slot_id":         "ID of the swapped machine (leaving the local)",
    "replacement_slot_id":  "ID of the replacement machine (entering the local)",
    "swap_date":            "Date and time of the swap movement",
    "update_date":          "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
