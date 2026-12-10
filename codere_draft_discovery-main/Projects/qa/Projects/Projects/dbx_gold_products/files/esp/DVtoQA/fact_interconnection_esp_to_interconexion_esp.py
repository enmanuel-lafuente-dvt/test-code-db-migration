# Databricks notebook source
# MAGIC %md
# MAGIC # DV to QA - Informe 9 Interconexión
# MAGIC
# MAGIC **Origen:** `dv_gold_products.slots.informe9_interconexion`  
# MAGIC **Destino:** `qa_gold_products.slots.fact_interconnection_esp`  
# MAGIC **Modo:** OVERWRITE (reemplazo completo)

# COMMAND ----------

from dbx_library.utils import get_spark

spark = get_spark()

SOURCE_TABLE = "dv_gold_products.slots.fact_interconnection_esp"
TARGET_TABLE = "qa_gold_products.slots.fact_interconnection_esp"

print(f"🔄 Copiando: {SOURCE_TABLE} → {TARGET_TABLE}")

# COMMAND ----------

# Leer origen
print(f"📖 Leyendo tabla origen...")
df = spark.table(SOURCE_TABLE)
count_origen = df.count()
print(f"✅ Registros leídos: {count_origen:,}")

# Escribir destino
print(f"💾 Escribiendo a QA (OVERWRITE)...")
df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(TARGET_TABLE)

# Validar
count_destino = spark.table(TARGET_TABLE).count()
print(f"✅ Registros escritos: {count_destino:,}")

if count_origen == count_destino:
    print(f"✅ ÉXITO: Copia completada correctamente")
else:
    print(f"⚠️ Diferencia en conteos: {abs(count_origen - count_destino):,}")
