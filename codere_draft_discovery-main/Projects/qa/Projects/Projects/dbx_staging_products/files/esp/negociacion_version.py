# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_version (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga completa de la tabla `negociacion_version` en la capa de staging,
# MAGIC replicando la lógica del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo OPTIMIZADO (sin tabla STG intermedia):
# MAGIC 1. **TRUNCATE** - Vaciar tabla destino
# MAGIC 2. **Data Flow** - atnegociacion + htsitu_nego â†’ DataFrame en memoria â†’ negociacion_version
# MAGIC 3. **POST-PROCESO** (opcional) - UPDATE renovacion_exclusiva, validada
# MAGIC
# MAGIC ## Origen de Datos (Silver):
# MAGIC - `atnegociacion`: Datos maestros de negociaciones
# MAGIC - `htsitu_nego`: Histórico de situaciones/estados
# MAGIC
# MAGIC ## Transformaciones Principales:
# MAGIC - `id_situacion`: Último sneid por negid (MAX rsnid)
# MAGIC - `fecha_situacion`: Máxima rsnfecsit por negid
# MAGIC - `renovacion_exclusiva`: 1 si tiene derecho no oficial, 0 si no
# MAGIC - `validada`: 1 si cumple condiciones de validación
# MAGIC
# MAGIC **DTSX Origen:** `Negociacion_modelado.dtsx`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "negociacion_version"

# Setup logger and config

# Tablas Origen y Destino
source_table_negociacion = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.atnegociacion"
source_table_situacion = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.htsitu_nego"
source_table_derecho_no_oficial = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_derecho_no_oficial"
source_table_concesiones = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_concesiones"
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"=== CONFIGURACIÓN ===")
print(f"Fuente negociación: {source_table_negociacion}")
print(f"Fuente situaciones: {source_table_situacion}")
print(f"Destino final: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: DDL - Crear tabla destino si no existe

# COMMAND ----------

# DDL eliminado - ensure_table() maneja la creación automática
print(f"Tabla {target_table} se creará automáticamente con ensure_table()")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: TRUNCATE tabla destino

# COMMAND ----------

# TRUNCATE eliminado - gestionado por el framework

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Data Flow - Carga Directa (en memoria, sin STG)
# MAGIC Todas las transformaciones se realizan en un único DataFrame y se escriben directamente a la tabla final

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")

df_negociacion = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "atnegociacion")
df_situacion = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "htsitu_nego")

print(f"  - atnegociacion: {df_negociacion.count()} registros")
print(f"  - htsitu_nego: {df_situacion.count()} registros")

# COMMAND ----------

# 2.2 Calcular id_situacion y fecha_situacion por negid
# Replica: Subconsultas del DTSX
# - id_situacion: sneid del registro con MAX(rsnid) por negid
# - fecha_situacion: MAX(rsnfecsit) por negid

print("Calculando situaciones...")

# Window para obtener el último registro por negid
window_ultimo = Window.partitionBy("negid").orderBy(F.desc("rsnid"))

df_ultima_situacion = (
    df_situacion
    .withColumn("rn", F.row_number().over(window_ultimo))
    .filter(F.col("rn") == 1)
    .select(
        F.col("negid").alias("sit_negid"),
        F.col("sneid").alias("id_situacion"),
        F.col("rsnfecsit").alias("fecha_situacion")
    )
)

print(f"Situaciones calculadas: {df_ultima_situacion.count()} registros")

# COMMAND ----------

# 2.3 Data Flow Completo: Join + Derived Columns + Escritura directa
print("Ejecutando Data Flow completo (en memoria, sin tabla STG)...")

df_data_flow = (
    df_negociacion
    # Join con situaciones calculadas
    .join(
        df_ultima_situacion,
        df_negociacion.negid == df_ultima_situacion.sit_negid,
        "left"
    )
    # Derived Column: situacion (mapeo de id_situacion)
    .withColumn(
        "situacion",
         .when(F.col("id_situacion") == 1, "En evaluación")
         .when(F.col("id_situacion") == 2, "Aprobada")
         .when(F.col("id_situacion") == 3, "Rechazada")
         .when(F.col("id_situacion") == 4, "En tramitación")
         .when(F.col("id_situacion") == 5, "Anulada")
         .otherwise("Desconocida")
    )
    .withColumn(
        "tipo_desc",
        F.when(df_negociacion["tveid"] == 1, "Captación")
        .when(df_negociacion["tveid"] == 2, "Mantenimiento")
        .when(df_negociacion["tveid"] == 3, "Renovación")
        .otherwise("Renovación")  # Default según DTSX
    )
    # Seleccionar columnas finales (estructura BISTGESP.dbo.negociacion_version)
    .select(
        F.col("negid").cast("int").alias("id_version"),
        F.col("negcodigo").cast("int").alias("codigo"),
        F.col("negnumver").cast("int").alias("version"),
        F.col("negfecver").cast("date").alias("fecha"),
        F.col("negcodigo").cast("int").alias("id_cliente"),
        F.col("tipo_desc").alias("tipo"),
        F.col("situacion"),
        F.col("fecha_situacion").cast("date"),
        # Fechas derivadas según situación
        F.when(F.col("situacion") == "En evaluación", F.col("fecha_situacion").cast("date"))
         .otherwise(None).alias("fecha_en_evaluacion"),
        F.when(F.col("situacion") == "En tramitación", F.col("fecha_situacion").cast("date"))
         .otherwise(None).alias("fecha_en_tramitacion"),
        F.when(F.col("situacion") == "Aprobada", F.col("fecha_situacion").cast("date"))
         .otherwise(None).alias("fecha_aprobada"),
        F.col("motid").alias("id_motivo"),
        F.col("socid").alias("id_sociedad"),
        F.lit(None).cast("int").alias("id_expediente_gpn"),
        F.lit(0).cast("int").alias("validada"),  # Se actualiza en post-proceso
        F.lit(None).cast("string").alias("validada_usuario"),
        F.lit(None).cast("date").alias("validada_fecha"),
        F.lit(0).cast("int").alias("renovacion_exclusiva"),  # Se actualiza en post-proceso
        F.lit(0).cast("int").alias("renovacion_capex"),
        F.current_timestamp().alias("fcreacion")
    )
)

count_data_flow = df_data_flow.count()
print(f"Registros a insertar: {count_data_flow}")

# COMMAND ----------

# 2.4 Escribir directamente en tabla final (sin pasar por STG)
print(f"Escribiendo directamente en tabla final {target_table}...")
# OVERWRITE para forzar recreación con schema correcto (boolean fields)
df_data_flow.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
print(f"âœ“ Data Flow completado: {count_data_flow} registros insertados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: POST-PROCESO - UPDATE renovacion_exclusiva (Opcional)
# MAGIC Lógica: renovacion_exclusiva = 1 si existe al menos un registro en negociacion_derecho_no_oficial

# COMMAND ----------

# 3. UPDATE renovacion_exclusiva
print("Actualizando renovacion_exclusiva...")

try:
    df_derecho = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, "negociacion_derecho_no_oficial")
    df_target = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE)
    
    # Contar derechos no oficiales por id_version
    df_count_derechos = (
        df_derecho
        .groupBy("id_version")
        .agg(F.count("*").alias("count_derechos"))
    )
    
    # Actualizar renovacion_exclusiva
    df_target_updated = (
        df_target
        .join(
            df_count_derechos,
            "id_version",
            "left"
        )
        .withColumn(
            "renovacion_exclusiva",
            F.when(F.col("count_derechos") > 0, 1).otherwise(0)
        )
        .drop("count_derechos")
    )
    
    df_target_updated.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    print("âœ“ renovacion_exclusiva actualizada")
    
except Exception as e:
    print(f"âš ï¸ Warning: No se pudo actualizar renovacion_exclusiva: {e}")
    print("  (La tabla negociacion_derecho_no_oficial puede no existir aún)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: POST-PROCESO - UPDATE validada (Opcional)
# MAGIC Lógica: validada = 1 WHERE:
# MAGIC - situacion = 'Aprobada'
# MAGIC - validada_usuario <> ''
# MAGIC - id_expediente_gpn IS NOT NULL AND id_expediente_gpn > 0
# MAGIC - Existe en negociacion_concesiones con fecha_contrato válida

# COMMAND ----------

# 4. UPDATE validada
print("Actualizando flag validada...")

try:
    df_concesiones = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, "negociacion_concesiones")
    df_target = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE)
    
    # Obtener versiones con concesiones válidas
    df_concesiones_validas = (
        df_concesiones
        .filter(
            (F.col("fecha_contrato").isNotNull()) & 
            (F.year(F.col("fecha_contrato")) > 1950)
        )
        .select("id_version")
        .distinct()
    )
    
    # Actualizar validada
    df_target_updated = (
        df_target
        .join(
            df_concesiones_validas.withColumn("tiene_concesion", F.lit(1)),
            "id_version",
            "left"
        )
        .withColumn(
            "validada",
            F.when(
                (F.col("situacion") == "Aprobada") &
                (F.col("validada_usuario").isNotNull()) &
                (F.col("validada_usuario") != "") &
                (F.col("id_expediente_gpn").isNotNull()) &
                (F.col("id_expediente_gpn") > 0) &
                (F.col("tiene_concesion") == 1),
                1
            ).otherwise(0)
        )
        .drop("tiene_concesion")
    )
    
    df_target_updated.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    print("âœ“ validada actualizada")
    
except Exception as e:
    print(f"âš ï¸ Warning: No se pudo actualizar validada: {e}")
    print("  (La tabla negociacion_concesiones puede no existir aún)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).count()

print(f"Registros en tabla final: {count_target}")

# Distribución por situación
print("\n=== DISTRIBUCIÓN POR SITUACIÓN ===")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).groupBy("situacion").count().show()

# Muestra de datos
print("\n=== MUESTRA DE DATOS FINALES ===")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).select(
    "id_version", "codigo", "version", "tipo", 
    "situacion", "fecha_aprobada", "validada", "renovacion_exclusiva"
).show(10, truncate=False)

print("\nâœ“ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación del DTSX Original
# MAGIC
# MAGIC ### Archivo Origen
# MAGIC - **Nombre:** `Negociacion_modelado.dtsx`
# MAGIC - **Container:** "Crear Versiones" y "Negociacion Version POST"
# MAGIC
# MAGIC ### Orden de Ejecución Correcto
# MAGIC ```
# MAGIC 1. negociacion_version.py        â† Este notebook (carga inicial)
# MAGIC 2. negociacion_derecho_no_oficial.py  â† Crea tabla para renovacion_exclusiva
# MAGIC 3. negociacion_concesiones.py         â† Crea tabla para validada  
# MAGIC 4. negociacion_local_delegacion.py    â† Crea tabla y ACTUALIZA id_delegacion en negociacion_version
# MAGIC ```
# MAGIC
# MAGIC ### Componentes Replicados
# MAGIC
# MAGIC | Paso | DTSX Component | Descripción |
# MAGIC |------|----------------|-------------|
# MAGIC | 1 | Truncate_negociacion_version | TRUNCATE TABLE dbo.negociacion_version |
# MAGIC | 2 | Crear NegVersion STG | atnegociacion + htsitu_nego â†’ negociacion_version_stg |
# MAGIC | 3 | Data Flow | STG â†’ dbo.negociacion_version |
# MAGIC | 4 | Act Renovacion Exclusiva | UPDATE renovacion_exclusiva basado en derecho_no_oficial |
# MAGIC | 5 | Act Negociacion Validada | UPDATE validada basado en concesiones |
# MAGIC | 6 | UG Local Version (en negociacion_local_delegacion.py) | UPDATE id_delegacion |
# MAGIC
# MAGIC ### Mapeo de Columnas
# MAGIC
# MAGIC | Campo Origen | Transformación | Campo Destino |
# MAGIC |--------------|----------------|---------------|
# MAGIC | negid | Directo | id_version |
# MAGIC | negcodigo | Directo | codigo |
# MAGIC | negnumver | Directo | version |
# MAGIC | negfecver | Cast DATE | fecha |
# MAGIC | negtipo | Directo | tipo |
# MAGIC | sneid (último) | Mapeo | situacion |
# MAGIC | MAX(rsnfecsit) | Agregación | fecha_situacion |
# MAGIC | motid | Directo | id_motivo |
# MAGIC | socid | Directo | id_sociedad |
