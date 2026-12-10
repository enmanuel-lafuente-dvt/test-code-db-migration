# Databricks notebook source
# MAGIC %md
# MAGIC ##Descripción del código.
# MAGIC
# MAGIC Este es un codigo simple que solamente copia y pega en la capa bronze la tabla de **tipo_maquina_mapeo** del origen **dv_lhf_pr_bistgeps** del schema **bimto**.
# MAGIC
# MAGIC Se guarda en **dv_bronze_betslots_systems** subcarpeta **betslots** con el nomnbre de **bimto_tipo_maquina_mapeo_esp**
# MAGIC
# MAGIC Es una tabla que solo se tiene que cargar una vez.
# MAGIC
# MAGIC No necesita job ni carga incremental.

# COMMAND ----------

# DBTITLE 1,Parámetros
# Tabla origen
source_table = "dv_lhf_pr_bistgesp_esp.bimto.tipo_maquina_mapeo"

# Tabla destino
dest_table = "dv_bronze_betslots_systems.betslots.bimto_tipo_maquina_mapeo_esp"

# COMMAND ----------

# DBTITLE 1,Copiar tabla
# Leer tabla origen
print(f"Leyendo tabla: {source_table}")
df = spark.table(source_table)

# Contar registros
total_rows = df.count()
print(f"Total de registros: {total_rows}")

# Escribir en tabla destino (overwrite)
print(f"Escribiendo en tabla: {dest_table}")
df.write.format("delta").mode("overwrite").saveAsTable(dest_table)

print(f"✅ Proceso completado. {total_rows} registros copiados.")