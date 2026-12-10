# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_porcentaje_reparto_local (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga completa de la tabla `negociacion_porcentaje_reparto_local` en la capa de staging,
# MAGIC replicando la lógica del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo OPTIMIZADO (sin tabla STG intermedia):
# MAGIC 1. **TRUNCATE** - Vaciar tabla destino
# MAGIC 2. **Data Flow (Extract + Join)** - gtconceptos_neg + joins con atrid=52 y tilid=8
# MAGIC 3. **Join observaciones** - Desde gtvalorhueneg WHERE atrid=19 (en memoria)
# MAGIC 4. **Join fecha inicio** - Desde negociacion_version.fecha_aprobada (en memoria)
# MAGIC 5. **Window functions** - Calcular fin (LEAD) y porcentaje_anterior (LAG)
# MAGIC 6. **Filtrar y escribir** - Solo Activo/Inactivo â†’ Tabla final
# MAGIC 7. **Post-Process** - UPDATE tasas desde negociacion_tasa_cantidad_fija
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

# MAGIC %md
# MAGIC # Setup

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
TARGET_TABLE = "negociacion_porcentaje_reparto_local"

# Setup logger and config

# Tablas Origen
source_table_conceptos = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtconceptos_neg"
source_table_valor = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorhueneg"
source_table_atributo = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtatriconcep"
source_table_version = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
source_table_tasas = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_tasa_cantidad_fija"

# Tabla Destino
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Fuente conceptos: {source_table_conceptos}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: Crear tabla si no existe (con esquema mínimo)

# COMMAND ----------

# Crear tabla vacía con esquema mínimo si no existe
print(f"Asegurando que existe la tabla {target_table}...")

from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType, TimestampType

schema_minimo = StructType([
    StructField("id_version", IntegerType(), True),
    StructField("id_local", IntegerType(), True),
    StructField("porcentaje", DoubleType(), True),
    StructField("situacion", StringType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=schema_minimo)
print("âœ“ Tabla asegurada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: TRUNCATE tabla destino

# COMMAND ----------

# 1. TRUNCATE tabla destino (ahora sí existe)
print(f"Truncando tabla final {target_table}...")
spark.sql(f"TRUNCATE TABLE {target_table}")
print("âœ“ Tabla truncada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Data Flow Principal - Extracción y Joins (en memoria)
# MAGIC
# MAGIC ### Lógica:
# MAGIC - **OLE DB Source**: gtconceptos_neg
# MAGIC - **Merge Join 1**: + gtatriconcep WHERE atrid = 52
# MAGIC - **Merge Join 2**: + gtvalorhueneg
# MAGIC - **Filter**: tilid = 8
# MAGIC - **Derived Column**: situacion, b_sst

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")

df_conceptos = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtconceptos_neg")
df_atributo = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtatriconcep")
df_valor = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtvalorhueneg")

print(f"  - gtconceptos_neg_stg: {df_conceptos.count()} registros")
print(f"  - gtatriconcep_stg: {df_atributo.count()} registros")
print(f"  - gtvalorhueneg_stg: {df_valor.count()} registros")

# COMMAND ----------

# 2.3 Data Flow: Triple Join + Filter + Derived Columns
# Replica DTSX líneas 35300-35320 (Query SQL exacta)
# ORDEN DTSX: gtatriconcep â†’ gtvalorhueneg â†’ gtconceptos_neg
print("Ejecutando Data Flow (joins + transformaciones)...")

# Filtrar atributos por atrid=52 primero
df_atributo_52 = df_atributo.filter(F.col("atrid") == 52)

df_data_flow_raw = (
    df_atributo_52.select("attid", "conid")  # Empezar desde gtatriconcep (como DTSX)
    # Join 1: gtatriconcep + gtvalorhueneg (por attid)
    .join(
        df_valor.select("attid", "locid", "hueid", "vhuvalor"),
        on="attid",
        how="inner"
    )
    # Join 2: resultado + gtconceptos_neg (por conid) - esto multiplica por negid
    .join(
        df_conceptos.filter(F.col("tilid") == 8),  # Filter tilid=8 aquí
        on="conid",
        how="inner"
    )
    .select(
        F.col("negid"),
        F.col("locid"),
        F.col("hueid"),
        F.col("conid"),
        F.col("tilid"),
        F.col("consitcon"),
        F.col("vhuvalor").alias("porcentaje_reparto_raw")
    )
)

count_raw = df_data_flow_raw.count()
print(f"  Registros del Data Flow (antes de dedup): {count_raw}")

# Deduplicar por clave natural (locid, hueid, negid, conid)
# El DTSX solo permite un registro por combinación de local+hueco+version+concepto
df_data_flow = df_data_flow_raw.dropDuplicates(["locid", "hueid", "negid", "conid"])
count_dedup = df_data_flow.count()
print(f"  Registros después de deduplicar por clave natural: {count_dedup}")
print(f"  Duplicados eliminados: {count_raw - count_dedup}")

# Agregar Derived Columns después del distinct
df_data_flow = (
    df_data_flow
    # Derived Column: situacion (mapeo de consitcon)
    .withColumn(
        "situacion",
        F.when(F.col("consitcon") == "A", "Activo")
         .when(F.col("consitcon") == "I", "Inactivo")
         .when(F.col("consitcon") == "R", "Rechazado")
         .when(F.col("consitcon") == "E", "En evaluación")
         .when(F.col("consitcon") == "T", "En tramitación")
         .otherwise(None)
    )
    # Derived Column: b_sst (flag de concepto negativo)
    .withColumn(
        "b_sst",
        F.when(F.col("conid") < 0, "1").otherwise("0")
    )
    # Renombrar porcentaje_reparto_raw
    .withColumnRenamed("porcentaje_reparto_raw", "vhuvalor")
)

count_data_flow = df_data_flow.count()
print(f"Registros del Data Flow final: {count_data_flow}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: Agregar observaciones + inicio + fin + porcentaje_anterior (en memoria)
# MAGIC Todas las transformaciones en un solo flujo sin tablas intermedias

# COMMAND ----------

# 3.1 Preparar DataFrame de observaciones (atrid=19, tilid=8)
# IMPORTANTE: Deduplicar por clave para evitar multiplicación en el join
print("Preparando datos de observaciones...")

df_observaciones = (
    df_atributo.filter(F.col("atrid") == 19)
    .join(df_valor, "attid", "inner")
    .join(df_conceptos.filter(F.col("tilid") == 8), "conid", "inner")
    .select(
        F.col("locid").alias("obs_locid"),
        F.col("hueid").alias("obs_hueid"),
        F.col("negid").alias("obs_negid"),
        F.col("conid").alias("obs_conid"),
        F.col("vhuvalor").alias("observaciones_val")
    )
    # Deduplicar para evitar multiplicación en el join posterior
    .dropDuplicates(["obs_locid", "obs_hueid", "obs_negid", "obs_conid"])
)

# 3.2 Leer negociacion_version para obtener fecha_aprobada
df_version = read_catalog(spark, TARGET_CATALOG, "ibm", "negociacion_version")

# 3.3 Window functions para fin y porcentaje_anterior
window_spec = Window.partitionBy("id_local", "id_hueco").orderBy("id_concepto", "id_version")

# 3.4 Transformaciones encadenadas en memoria
print("Aplicando todas las transformaciones en memoria...")

df_completo = (
    df_data_flow
    # Renombrar columnas para evitar conflictos
    .withColumn("id_version", F.col("negid"))
    .withColumn("id_local", F.col("locid"))
    .withColumn("id_hueco", F.col("hueid"))
    .withColumn("id_concepto", F.col("conid"))
    .withColumn("id_tipo_local", F.col("tilid"))
    .withColumn("porcentaje_reparto", F.col("vhuvalor"))
    # Join observaciones
    .join(
        df_observaciones,
        (F.col("id_local") == F.col("obs_locid")) &
        (F.col("id_hueco") == F.col("obs_hueid")) &
        (F.col("id_version") == F.col("obs_negid")) &
        (F.col("id_concepto") == F.col("obs_conid")),
        "left"
    )
    .withColumn("observaciones", F.col("observaciones_val"))
    .drop("obs_locid", "obs_hueid", "obs_negid", "obs_conid", "observaciones_val")
    # Join fecha inicio desde negociacion_version
    .join(
        df_version.select(
            F.col("id_version").alias("ver_id"),
            F.col("fecha_aprobada").cast("date").alias("inicio")
        ),
        F.col("id_version") == F.col("ver_id"),
        "left"
    )
    .drop("ver_id")
    # Window functions: fin y porcentaje_anterior
    .withColumn("fin", F.lead("inicio").over(window_spec))
    .withColumn("porcentaje_reparto_anterior", F.lag("porcentaje_reparto").over(window_spec))
    # Agregar columnas de tasas (null por ahora, se actualizan en post-proceso)
    .withColumn("porcentaje_tasa_negociado", F.lit(None).cast("decimal(18,4)"))
    .withColumn("importe_cantidad_fija_negociado", F.lit(None).cast("decimal(18,4)"))
    .withColumn("fcreacion", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: Filtrar y escribir en tabla final

# COMMAND ----------

# 4. Filtrar solo Activo e Inactivo y seleccionar columnas finales
print("Filtrando registros (Activo/Inactivo) y preparando carga final...")

df_final = (
    df_completo
    .filter(F.col("situacion").isin("Activo", "Inactivo"))
    .select(
        F.col("id_version"),
        F.col("id_local"),
        F.col("id_hueco"),
        F.col("id_concepto"),
        F.col("id_tipo_local"),
        F.col("situacion"),
        F.col("inicio"),
        F.col("fin"),
        F.col("porcentaje_reparto"),
        F.col("observaciones"),
        F.col("porcentaje_reparto_anterior"),
        F.col("porcentaje_tasa_negociado"),
        F.col("importe_cantidad_fija_negociado"),
        F.col("fcreacion")
    )
)

count_final = df_final.count()
print(f"Registros filtrados (Activo/Inactivo): {count_final}")

# COMMAND ----------

# 4.1 Escribir directamente en tabla final (sin pasar por STG)
print(f"Escribiendo directamente en tabla final {target_table}...")

# La tabla ya fue asegurada al inicio con ensure_table()
df_final.write.format("delta").mode("append").saveAsTable(target_table)
print(f"âœ“ Data Flow completado: {count_final} registros insertados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 5: Post-Proceso - UPDATE tasas (Opcional)
# MAGIC Lógica: Actualizar porcentaje_tasa_negociado e importe_cantidad_fija_negociado
# MAGIC desde negociacion_tasa_cantidad_fija

# COMMAND ----------

# 5. UPDATE tasas desde negociacion_tasa_cantidad_fija
print("Actualizando tasas desde negociacion_tasa_cantidad_fija...")

try:
    df_tasas = spark.table(source_table_tasas)
    df_target = spark.table(target_table)
    
    # Join con tabla de tasas y actualizar campos
    df_target_with_tasas = (
        df_target
        .join(
            df_tasas.select(
                F.col("id_version").alias("tasa_version"),
                F.col("id_local").alias("tasa_local"),
                F.col("id_hueco").alias("tasa_hueco"),
                F.col("id_concepto").alias("tasa_concepto"),
                F.col("porcentaje_tasa").alias("nuevo_porcentaje_tasa"),
                F.col("importe_cantidad_fija").alias("nuevo_importe")
            ),
            (df_target.id_version == F.col("tasa_version")) &
            (df_target.id_local == F.col("tasa_local")) &
            (df_target.id_hueco == F.col("tasa_hueco")) &
            (df_target.id_concepto == F.col("tasa_concepto")),
            "left"
        )
        .withColumn(
            "porcentaje_tasa_negociado",
            F.coalesce(F.col("nuevo_porcentaje_tasa"), df_target.porcentaje_tasa_negociado)
        )
        .withColumn(
            "importe_cantidad_fija_negociado",
            F.coalesce(F.col("nuevo_importe"), df_target.importe_cantidad_fija_negociado)
        )
        .drop("tasa_version", "tasa_local", "tasa_hueco", "tasa_concepto", 
              "nuevo_porcentaje_tasa", "nuevo_importe")
    )
    
    # Sobrescribir tabla final
    df_target_with_tasas.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    print("âœ“ Tasas actualizadas")
    
except Exception as e:
    print(f"âš ï¸ Warning: No se pudieron actualizar tasas: {e}")
    print("  (Esto puede ser normal si la tabla negociacion_tasa_cantidad_fija no existe aún)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = spark.table(target_table).count()

print(f"Registros en tabla final: {count_target}")

# Muestra de datos
print("\n=== MUESTRA DE DATOS FINALES ===")
spark.table(target_table).select(
    "id_version", "id_local", "id_hueco", "id_concepto", 
    "situacion", "inicio", "fin", "porcentaje_reparto", 
    "porcentaje_reparto_anterior"
).show(10, truncate=False)

print("\nâœ“ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación del DTSX Original
# MAGIC
# MAGIC ### Archivo Origen
# MAGIC - **Nombre:** `Negociacion_modelado.dtsx`
# MAGIC - **Carpeta:** `negocacion/`
# MAGIC
# MAGIC ### Componentes Replicados (OPTIMIZADO - Sin STG)
# MAGIC
# MAGIC | Paso | DTSX Component | Implementación PySpark |
# MAGIC |------|----------------|------------------------|
# MAGIC | 1 | Truncate | spark.sql("TRUNCATE TABLE target") |
# MAGIC | 2 | Data Flow + Joins | df.join().filter().withColumn() - en memoria |
# MAGIC | 3 | Update observaciones | Join con atrid=19 - en memoria |
# MAGIC | 4 | Update inicio | Join con negociacion_version - en memoria |
# MAGIC | 5 | Update fin | Window.lead("inicio") - en memoria |
# MAGIC | 6 | Update anterior | Window.lag("porcentaje_reparto") - en memoria |
# MAGIC | 7 | Data Flow Final | filter(situacion.isin(Activo,Inactivo)) â†’ write |
# MAGIC | 8 | Update Tasas | Join con negociacion_tasa_cantidad_fija |
# MAGIC
# MAGIC ### Mapeo de Campos Derivados
# MAGIC
# MAGIC | Campo Origen | Transformación | Campo Destino |
# MAGIC |--------------|----------------|---------------|
# MAGIC | consitcon='A' | Derived Column | situacion='Activo' |
# MAGIC | consitcon='I' | Derived Column | situacion='Inactivo' |
# MAGIC | consitcon='R' | Derived Column | situacion='Rechazado' |
# MAGIC | consitcon='E' | Derived Column | situacion='En evaluación' |
# MAGIC | consitcon='T' | Derived Column | situacion='En tramitación' |
# MAGIC | vhuvalor (atrid=52) | Merge Join | porcentaje_reparto |
# MAGIC | vhuvalor (atrid=19) | Left Join | observaciones |
# MAGIC | fecha_aprobada | Left Join | inicio |
# MAGIC | LEAD(inicio) | Window Function | fin |
# MAGIC | LAG(porcentaje_reparto) | Window Function | porcentaje_reparto_anterior |
