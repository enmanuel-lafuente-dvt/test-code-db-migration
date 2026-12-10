# Databricks notebook source
# MAGIC %md
# MAGIC # DV to QA - Informe 20 Sesiones
# MAGIC
# MAGIC **Origen:** `dv_gold_products.slots.dataset20_sesions`  
# MAGIC **Destino:** `qa_gold_products.slots.fact_session_esp`  
# MAGIC **Modo:** OVERWRITE (reemplazo completo)
# MAGIC
# MAGIC ## Descripción
# MAGIC Copia los datos de sesiones de interconexión desde la capa Gold (DV) 
# MAGIC a la capa QA con nombres de columnas en inglés y minúsculas.

# COMMAND ----------

from dbx_library.utils import get_spark
from pyspark.sql import functions as F

spark = get_spark()

SOURCE_TABLE = "dv_gold_products.slots.fact_session_esp"
TARGET_TABLE = "qa_gold_products.slots.fact_session_esp"

print(f"🔄 Copiando: {SOURCE_TABLE} → {TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura de datos origen

# COMMAND ----------

# Leer origen
print(f"📖 Leyendo tabla origen...")
df_source = spark.table(SOURCE_TABLE)
count_origen = df_source.count()
print(f"✅ Registros leídos: {count_origen:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preparación de datos

# COMMAND ----------

# Las columnas ya están en inglés en la tabla origen, copia directa sin renombrado
df_target = df_source

print(f"✅ Columnas a escribir: {len(df_target.columns)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escritura a QA

# COMMAND ----------

# Escribir destino
print(f"💾 Escribiendo a QA (OVERWRITE)...")
df_target.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(TARGET_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación

# COMMAND ----------

# Validar
count_destino = spark.table(TARGET_TABLE).count()
print(f"✅ Registros escritos: {count_destino:,}")

if count_origen == count_destino:
    print(f"✅ ÉXITO: Copia completada correctamente")
else:
    print(f"⚠️ Diferencia en conteos: {abs(count_origen - count_destino):,}")

# Mostrar muestra
print("\n📋 Muestra de registros en QA:")
spark.sql(f"""
    SELECT *
    FROM {TARGET_TABLE}
    LIMIT 5
""").display()
