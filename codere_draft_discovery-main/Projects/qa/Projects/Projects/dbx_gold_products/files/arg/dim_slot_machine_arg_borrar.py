# Databricks notebook source
# MAGIC %md
# MAGIC # 🏆 Gold Layer — Dimensión de Máquinas con Ownership - ARGENTINA
# MAGIC
# MAGIC Este notebook implementa la **capa Gold** del maestro de máquinas, enriqueciendo los datos de staging con:
# MAGIC
# MAGIC - 🔹 **Ownership**: Información de propiedad (propia, alquilada, terceros)
# MAGIC - 🔹 **Geolocalización**: Coordenadas y región de la sala
# MAGIC - 🔹 **Métricas agregadas**: Días activos, cambios de configuración
# MAGIC - 🔹 **Limpieza y estandarización**: Normalización de nombres y códigos
# MAGIC - 🔹 **MERGE incremental**: Solo actualiza si detecta cambios (hash_code)
# MAGIC
# MAGIC **Tabla origen:** `dv_enrch_products.slots.dim_slot_machine_siebel_arg` (staging)  
# MAGIC **Tabla destino:** `dv_gold_products.slots.dim_slot_machine_arg` (gold)  
# MAGIC **Modo:** Incremental por hash

# COMMAND ----------

from pyspark.sql.utils      import AnalysisException
from pyspark.sql            import functions as F
from delta.tables           import DeltaTable
from pyspark.sql.functions  import current_timestamp, datediff, when, col, lit, coalesce

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parámetros y Configuración

# COMMAND ----------

# Parámetros
country_code = "ARG"

# Tabla origen (staging enriched)
source_table = "dv_enrch_products.slots.dim_slot_machine_siebel_arg"

# Tabla destino (gold)
target_schema = "dv_gold_products.slots"
target_table = "dim_slot_machine_arg"
target = f"{target_schema}.{target_table}"

# Tabla destino QA (copia para validación)
target_qa_schema = "qa_enrch_products.slots"
target_qa_table = "dim_slot_machine_arg"
target_qa = f"{target_qa_schema}.{target_qa_table}"

# Logging
log_table_name = "dv_silver_siebel.config.log_procesos"
proceso_nombre = f"{target}"

print("📋 Configuración:")
print(f"   🔵 Origen: {source_table}")
print(f"   🟢 Destino Gold: {target}")
print(f"   🟡 Destino QA: {target_qa}")
print(f"   📝 Log: {log_table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Lectura de Datos de Staging

# COMMAND ----------

try:
    #log_event("LECTURA", "INICIO", f"Inicio proceso {proceso_nombre}", None, log_table_name, proceso_nombre)
    
    print(f"📥 Leyendo datos de staging: {source_table}")
    
    if not spark.catalog.tableExists(source_table):
        error_msg = f"⚠️ Tabla origen {source_table} no existe"
        print(error_msg)
        #log_event("LECTURA", "ERROR", error_msg, None, log_table_name, proceso_nombre)
        raise Exception(error_msg)
    
    df_staging = spark.table(source_table)
    
    staging_count = df_staging.count()
    print(f"   ✅ Registros leídos: {staging_count:,}")
    
    #log_event("LECTURA", "FIN", f"Leídos {staging_count:,} registros desde staging", None, log_table_name, proceso_nombre)

except Exception as e:
    print(f"❌ Error durante la lectura: {e}")
    #log_event("LECTURA", "ERROR", str(e), None, log_table_name, proceso_nombre)
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Enriquecimientos Gold

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.1. Cálculo de Ownership y Métricas

# COMMAND ----------

print("🔧 Aplicando enriquecimientos Gold...")

df_enriched = df_staging

# ========================================
# ENRIQUECIMIENTO 1: Ownership Classification
# ========================================
# Clasificar máquinas según propiedad basándose en commercial_line o manufacturer
df_enriched = df_enriched.withColumn(
    "ownership_type",
    when(col("commercial_line").like("%PROPIO%"), "PROPIA")
    .when(col("commercial_line").like("%ALQUILER%"), "ALQUILADA")
    .when(col("commercial_line").like("%TERCERO%"), "TERCERO")
    .otherwise("NO_CLASIFICADA")
)

# ========================================
# ENRIQUECIMIENTO 2: Días de Actividad
# ========================================
# Calcular días activos del período (start_date a end_date o hasta hoy)
df_enriched = df_enriched.withColumn(
    "days_active",
    datediff(
        coalesce(col("end_date"), F.current_date()),
        col("start_date")
    )
)

# ========================================
# ENRIQUECIMIENTO 3: Status Actual
# ========================================
# Determinar si es el registro actual (end_date es NULL)
df_enriched = df_enriched.withColumn(
    "is_current",
    when(col("end_date").isNull(), True).otherwise(False)
)

# ========================================
# ENRIQUECIMIENTO 4: Normalización de Campos
# ========================================
# Estandarizar nombres y códigos
df_enriched = df_enriched \
    .withColumn("manufacturer_normalized", F.upper(F.trim(col("manufacturer")))) \
    .withColumn("theme_normalized", F.upper(F.trim(col("theme")))) \
    .withColumn("hall_id_clean", F.regexp_replace(col("hall_id"), "[^0-9]", ""))

print("   ✅ Enriquecimientos aplicados")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2. Recálculo de Hashes Gold

# COMMAND ----------

print("🔐 Recalculando hashes con datos enriquecidos...")

# Lista de columnas para el hash (incluye nuevos campos gold)
hash_columns = [
    "cod_country", "slot_id", "hall_id", "operation_id",
    "manufacturer", "theme", "typ_game", "bank_id",
    "denomination", "theoretical_hold", "progressive",
    "start_date", "end_date", "status", "status_date",
    "commercial_line", "gabinete",
    "ownership_type", "days_active", "is_current",
    "manufacturer_normalized", "theme_normalized", "hall_id_clean"
]

df_enriched = df_enriched \
    .withColumn("hash_slot_gold", F.sha2(F.concat_ws("||", "slot_id", "start_date", "end_date"), 256)) \
    .withColumn("hash_code_gold", F.sha2(F.concat_ws("||", *[col(c) for c in hash_columns if c in df_enriched.columns]), 256)) \
    .withColumn("insert_date_gold", F.current_timestamp()) \
    .withColumn("update_date_gold", F.current_timestamp()) \
    .withColumn("date_control_gold", F.current_date())

print("   ✅ Hashes gold calculados")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.3. Selección Final de Columnas

# COMMAND ----------

final_columns = [
    # Campos originales de staging
    "cod_country",
    "slot_id",
    "hall_id",
    "operation_id",
    "manufacturer",
    "theme",
    "typ_game",
    "bank_id",
    "denomination",
    "theoretical_hold",
    "progressive",
    "start_date",
    "end_date",
    "status",
    "status_date",
    "commercial_line",
    "gabinete",
    # Campos enriquecidos gold
    "ownership_type",
    "days_active",
    "is_current",
    "manufacturer_normalized",
    "theme_normalized",
    "hall_id_clean",
    # Metadatos gold
    "hash_slot_gold",
    "hash_code_gold",
    "insert_date_gold",
    "update_date_gold",
    "date_control_gold"
]

df_final = df_enriched.select(final_columns)

print(f"📊 Registros preparados para Gold: {df_final.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MERGE Incremental a Gold

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1. Validación de Columnas Destino

# COMMAND ----------

print("🔍 Verificando columnas en tabla destino...")

if spark.catalog.tableExists(target):
    target_cols_set = {c.name.lower() for c in spark.catalog.listColumns(target)}
    cols_faltantes = []

    for c in final_columns:
        if c.lower() not in target_cols_set:
            cols_faltantes.append(c)

    if cols_faltantes:
        print(f"⚠️ Añadiendo columnas faltantes: {cols_faltantes}")
        alter_cmds = ", ".join([f"{c} STRING" for c in cols_faltantes])
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({alter_cmds})")
        print("   ✅ Columnas añadidas")
    else:
        print("   ✅ Todas las columnas existen")
else:
    print("⚠️ Tabla destino no existe (se creará en el MERGE)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2. Ejecución del MERGE

# COMMAND ----------

print("🔄 Ejecutando MERGE incremental a Gold...")

# Deduplicar df_final basándose en la clave del MERGE para evitar errores de Multiple Source Row Matching
print("🧹 Eliminando duplicados en source antes del MERGE...")
df_final = df_final.dropDuplicates(["hash_slot_gold"])
# Recalculamos el count si es necesario, o confiamos en que Spark optimice
# print(f"   ✅ Registros únicos: {df_final.count():,}") 

try:
    if not spark.catalog.tableExists(target):
        # Primera carga: Crear tabla
        print("🚀 Creando tabla Gold por primera vez...")
        (
            df_final.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )
        
        created_count = spark.table(target).count()
        print(f"   ✅ Tabla creada con {created_count:,} registros")
        #log_event("MERGE_GOLD", "CREACION", f"Tabla {target} creada con {created_count:,} registros", None, log_table_name, proceso_nombre)
        
    else:
        # MERGE incremental
        print("🔀 Ejecutando MERGE incremental...")
        
        delta_target = DeltaTable.forName(spark, target)
        merge_condition = "t.hash_slot_gold = s.hash_slot_gold"
        
        merge_result = (
            delta_target.alias("t")
            .merge(df_final.alias("s"), merge_condition)
            .whenMatchedUpdate(
                condition="t.hash_code_gold <> s.hash_code_gold",
                set={
                    "cod_country": "s.cod_country",
                    "slot_id": "s.slot_id",
                    "hall_id": "s.hall_id",
                    "operation_id": "s.operation_id",
                    "manufacturer": "s.manufacturer",
                    "theme": "s.theme",
                    "typ_game": "s.typ_game",
                    "bank_id": "s.bank_id",
                    "denomination": "s.denomination",
                    "theoretical_hold": "s.theoretical_hold",
                    "progressive": "s.progressive",
                    "start_date": "s.start_date",
                    "end_date": "s.end_date",
                    "status": "s.status",
                    "status_date": "s.status_date",
                    "commercial_line": "s.commercial_line",
                    "gabinete": "s.gabinete",
                    "ownership_type": "s.ownership_type",
                    "days_active": "s.days_active",
                    "is_current": "s.is_current",
                    "manufacturer_normalized": "s.manufacturer_normalized",
                    "theme_normalized": "s.theme_normalized",
                    "hall_id_clean": "s.hall_id_clean",
                    "hash_slot_gold": "s.hash_slot_gold",
                    "hash_code_gold": "s.hash_code_gold",
                    "update_date_gold": "current_timestamp()",
                    "date_control_gold": "s.date_control_gold"
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        
        print("   ✅ MERGE completado")
        #log_event("MERGE_GOLD", "FIN", f"MERGE Gold completado exitosamente", None, log_table_name, proceso_nombre)

except Exception as e:
    error_msg = str(e)
    print(f"❌ Error durante el MERGE: {error_msg}")
    #log_event("MERGE_GOLD", "ERROR", error_msg, None, log_table_name, proceso_nombre)
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Volcado a QA (Copia para Validación)

# COMMAND ----------

print("📋 Volcando datos a tabla QA para validación...")

try:
    # Crear/sobrescribir tabla QA con los mismos datos de Gold
    print(f"🟡 Escribiendo en: {target_qa}")
    
    (
        df_final.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_qa)
    )
    
    qa_count = spark.table(target_qa).count()
    print(f"   ✅ Tabla QA actualizada con {qa_count:,} registros")
    #log_event("VOLCADO_QA", "FIN", f"Tabla QA {target_qa} actualizada con {qa_count:,} registros", None, log_table_name, proceso_nombre)

except Exception as e:
    error_msg = str(e)
    print(f"⚠️ Error durante volcado a QA: {error_msg}")
    #log_event("VOLCADO_QA", "ERROR", error_msg, None, log_table_name, proceso_nombre)
    # No levantamos excepción para que continúe el proceso

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Optimización y Mantenimiento

# COMMAND ----------

print("⚡ Optimizando tabla Gold...")

try:
    # OPTIMIZE con ZORDER por campos clave
    spark.sql(f"""
        OPTIMIZE {target}
        ZORDER BY (slot_id, start_date, hall_id)
    """)
    print("   ✅ OPTIMIZE ejecutado")
    
    # VACUUM para limpiar archivos antiguos (7 días de retención)
    spark.sql(f"VACUUM {target} RETAIN 168 HOURS")
    print("   ✅ VACUUM ejecutado")
    
    #log_event("OPTIMIZACION", "FIN", "Optimización y VACUUM completados", None, log_table_name, proceso_nombre)

except Exception as e:
    print(f"⚠️ Error durante optimización: {e}")
    #log_event("OPTIMIZACION", "ERROR", str(e), None, log_table_name, proceso_nombre)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Resumen Final

# COMMAND ----------

print("\n" + "="*80)
print("🎉 PROCESO GOLD COMPLETADO")
print("="*80)

try:
    final_count = spark.table(target).count()
    current_count = spark.sql(f"SELECT COUNT(*) as cnt FROM {target} WHERE is_current = true").first()["cnt"]
    qa_count = spark.table(target_qa).count()
    
    print(f"📊 Registros totales en Gold: {final_count:,}")
    print(f"🟢 Registros actuales (is_current=true): {current_count:,}")
    print(f"🟡 Registros en QA: {qa_count:,}")
    print(f"📅 Tabla Gold: {target}")
    print(f"📅 Tabla QA: {target_qa}")
    print("="*80)
    
    #log_event("FIN_PROCESO", "FIN", f"Proceso completado: Gold={final_count:,} registros, QA={qa_count:,} registros", None, log_table_name, proceso_nombre)

except Exception as e:
    print(f"⚠️ Error obteniendo resumen: {e}")
