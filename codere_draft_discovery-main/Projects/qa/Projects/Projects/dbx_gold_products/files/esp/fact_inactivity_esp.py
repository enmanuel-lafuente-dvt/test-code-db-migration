# Databricks notebook source
# MAGIC %md
# MAGIC # fct_inactivity_esp - Inactividad de Locales
# MAGIC 
# MAGIC **Query original:** `informe19` &nbsp;|&nbsp; **Tabla Gold:** `fact_inactivity_esp`
# MAGIC 
# MAGIC ## Descripción
# MAGIC Este informe extrae información de periodos de inactividad de locales,
# MAGIC incluyendo fechas de inicio y fin, motivo de inactividad y hueco asociado.
# MAGIC 
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.localinactividad`
# MAGIC 
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.fact_inactivity_esp`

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
FECHA_INICIO = "2025-11-01"
FECHA_FIN = datetime.now().strftime("%Y-%m-%d")

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_inactivity_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")
print(f"Fecha Inicio: {FECHA_INICIO}")
print(f"Fecha Fin: {FECHA_FIN}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 19 ...")
try:
    query = f"""
    SELECT 
        id_local AS partner_id,
        inicio AS inactivity_start_date,
        fin AS inactivity_end_date,
        Motivo AS inactivity_reason,
        id_hueco AS licensee 
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.localinactividad
    WHERE inicio >= '{FECHA_INICIO}'
        AND inicio < '{FECHA_FIN}'
    """
    
    df_final = spark.sql(query)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    total_locales = df_final.select('partner_id').distinct().count()
    
    print(f"\nRegistros a procesar: {record_count:,}")
    print(f"Locales únicos: {total_locales:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones

# COMMAND ----------

# Validación: Verificar que no hay registros con fechas nulas
registros_nulos = df_final.filter(
    (df_final.inactivity_start_date.isNull()) | 
    (df_final.partner_id.isNull())
).count()

print(f"⚠️ Registros con fechas/locales nulos: {registros_nulos}")

if registros_nulos > 0:
    print("❌ ADVERTENCIA: Se encontraron registros con datos nulos")
else:
    print("✅ No se encontraron registros con datos nulos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista Previa de Datos

# COMMAND ----------

print("📋 Primeros 20 registros:")
df_final.orderBy("inactivity_start_date").show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen por Motivo

# COMMAND ----------

print("\n📊 Distribución por Motivo de Inactividad:")
df_final.groupBy("inactivity_reason").count().orderBy("count", ascending=False).show(truncate=False)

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
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 📝 Notas de Uso
# MAGIC
# MAGIC **Parámetros configurables:**
# MAGIC - `FECHA_INICIO`: Fecha inicial del periodo (formato: YYYY-MM-DD)
# MAGIC - `FECHA_FIN`: Fecha final del periodo (formato: YYYY-MM-DD)
# MAGIC
# MAGIC **Ejecución:**
# MAGIC - Modifica las fechas en el COMMAND 3
# MAGIC - Ejecuta todos los comandos secuencialmente
# MAGIC - La tabla Gold se sobrescribe en cada ejecución (mode="overwrite")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "partner_id":           "Local ID in SICCOD",
    "inactivity_start_date": "Start date of the local inactivity period",
    "inactivity_end_date":  "End date of the local inactivity period",
    "inactivity_reason":    "Reason for the local inactivity",
    "licensee":             "ID of the slot position (machine position) associated with the inactivity",
    "update_date":          "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
