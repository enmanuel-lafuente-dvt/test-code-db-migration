# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_tasa_cantidad_fija (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga completa de la tabla `negociacion_tasa_cantidad_fija` en la capa de staging,
# MAGIC replicando la lógica del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo OPTIMIZADO (sin tabla STG intermedia):
# MAGIC 1. **TRUNCATE** - Vaciar tabla destino
# MAGIC 2. **Data Flow** - Extrae tasa (atrid=87, tilid=3) y cantidad_fija (atrid=251, tilid=100)
# MAGIC 3. **Transformaciones en memoria** - Join fecha_aprobada + Window functions (LEAD para fin)
# MAGIC 4. **Filtrar y escribir** - Solo Activo/Inactivo â†’ Tabla final
# MAGIC
# MAGIC ## Origen de Datos (Silver):
# MAGIC - `gtconceptos_neg`: Conceptos de negociación
# MAGIC - `gtatriconcep`: Atributos de conceptos
# MAGIC - `gtvalorhueneg`: Valores de hueco (tasa y cantidad_fija)
# MAGIC
# MAGIC ## Filtros Clave:
# MAGIC - **Tasa**: tilid=3, atrid=87
# MAGIC - **Cantidad Fija**: tilid=100, atrid=251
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
TARGET_TABLE = "negociacion_tasa_cantidad_fija"

# Setup logger and config

# Tablas Origen y Destino
source_table_conceptos = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtconceptos_neg"
source_table_atributo = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtatriconcep"
source_table_valor = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorhueneg"
source_table_version = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"=== CONFIGURACIÓN ===")
print(f"Fuente conceptos: {source_table_conceptos}")
print(f"Fuente atributos: {source_table_atributo}")
print(f"Fuente valores: {source_table_valor}")
print(f"Fuente versiones: {source_table_version}")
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
# MAGIC ## Paso 2: Data Flow Principal - Extracción (TASA + CANTIDAD FIJA)
# MAGIC 
# MAGIC ### Lógica del DTSX Original (líneas 36810-36831):
# MAGIC ```sql
# MAGIC SELECT vhuvalor as tasa, null as cantidad_fija, atrid, conid, negid, consitcon, locid, hueid, tilid
# MAGIC FROM gtatriconcep_stg 
# MAGIC INNER JOIN gtvalorhueneg_stg ON gtatriconcep_stg.attid = gtvalorhueneg_stg.attid 
# MAGIC INNER JOIN gtconceptos_neg_stg ON gtatriconcep_stg.conid = gtconceptos_neg_stg.conid
# MAGIC WHERE tilid IN (3) AND atrid = 87  -- TASA
# MAGIC 
# MAGIC UNION  -- âš ï¸ UNION (NO UNION ALL) - ELIMINA DUPLICADOS
# MAGIC 
# MAGIC SELECT null as tasa, vhuvalor as cantidad_fija, ...
# MAGIC WHERE tilid IN (100) AND atrid = 251  -- CANTIDAD FIJA
# MAGIC ```
# MAGIC 
# MAGIC ### Importante:
# MAGIC - **UNION** (sin ALL) elimina filas duplicadas idénticas
# MAGIC - En PySpark usamos `unionAll()` + `distinct()` para replicar este comportamiento

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")

df_conceptos = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtconceptos_neg")
df_atributo = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtatriconcep")
df_valor = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtvalorhueneg")

print(f"  - gtconceptos_neg: {df_conceptos.count()} registros")
print(f"  - gtatriconcep: {df_atributo.count()} registros")
print(f"  - gtvalorhueneg: {df_valor.count()} registros")

# COMMAND ----------

# 2.2 Query 1: TASA (tilid=3, atrid=87)
# ORDEN CORRECTO: gtvalorhueneg â†’ gtatriconcep â†’ gtconceptos_neg
# Empezamos desde gtvalorhueneg que tiene la granularidad correcta (attid, locid, hueid)
print("Extrayendo registros de TASA (tilid=3, atrid=87)...")

# Filtrar gtatriconcep por atrid=87
df_atributo_tasa = df_atributo.filter(F.col("atrid") == 87).select("attid", "conid")

# Filtrar gtconceptos_neg por tilid=3
# INCLUIR TODAS LAS VERSIONES - el DTSX incluye múltiples versiones por concepto
df_conceptos_tasa = df_conceptos.filter(F.col("tilid") == 3)

print(f"  Conceptos tilid=3: {df_conceptos_tasa.count()}")
print(f"  Atributos atrid=87: {df_atributo_tasa.count()}")
print(f"  Valores hueco: {df_valor.count()}")

df_tasa = (
    df_valor
    .join(df_atributo_tasa, "attid", "inner")  # gtvalorhueneg â†’ gtatriconcep
    .join(df_conceptos_tasa, "conid", "inner")  # â†’ gtconceptos_neg (todas las versiones)
    .select(
        F.col("negid"),
        F.col("locid"),
        F.col("hueid"),
        F.col("conid"),
        F.col("tilid"),
        F.col("consitcon"),
        F.lit(87).alias("atrid"),  # Incluir atrid para que DISTINCT funcione igual que UNION SQL
        # Reemplazar coma por punto + manejar valores vacíos (DTSX: try_convert)
        F.when(
            (F.col("vhuvalor").isNotNull()) & (F.trim(F.col("vhuvalor")) != ""),
            F.regexp_replace(F.col("vhuvalor"), ",", ".").cast("decimal(18,4)")
        ).otherwise(F.lit(None).cast("decimal(18,4)")).alias("tasa"),
        F.lit(None).cast("decimal(18,4)").alias("cantidad_fija")
    )
)

count_tasa = df_tasa.count()
print(f"  Registros TASA (antes de dedup): {count_tasa}")

# COMMAND ----------

# 2.3 Query 2: CANTIDAD FIJA (tilid=100, atrid=251)
# ORDEN CORRECTO: gtvalorhueneg â†’ gtatriconcep â†’ gtconceptos_neg
print("Extrayendo registros de CANTIDAD FIJA (tilid=100, atrid=251)...")

# Filtrar gtatriconcep por atrid=251
df_atributo_cfija = df_atributo.filter(F.col("atrid") == 251).select("attid", "conid")

# Filtrar gtconceptos_neg por tilid=100
# INCLUIR TODAS LAS VERSIONES
df_conceptos_cfija = df_conceptos.filter(F.col("tilid") == 100)

print(f"  Conceptos tilid=100: {df_conceptos_cfija.count()}")
print(f"  Atributos atrid=251: {df_atributo_cfija.count()}")

df_cantidad_fija = (
    df_valor
    .join(df_atributo_cfija, "attid", "inner")  # gtvalorhueneg â†’ gtatriconcep
    .join(df_conceptos_cfija, "conid", "inner")  # â†’ gtconceptos_neg (todas las versiones)
    .select(
        F.col("negid"),
        F.col("locid"),
        F.col("hueid"),
        F.col("conid"),
        F.col("tilid"),
        F.col("consitcon"),
        F.lit(251).alias("atrid"),  # Incluir atrid para que DISTINCT funcione igual que UNION SQL
        F.lit(None).cast("decimal(18,4)").alias("tasa"),
        # Reemplazar coma por punto + manejar valores vacíos (DTSX: try_convert)
        F.when(
            (F.col("vhuvalor").isNotNull()) & (F.trim(F.col("vhuvalor")) != ""),
            F.regexp_replace(F.col("vhuvalor"), ",", ".").cast("decimal(18,4)")
        ).otherwise(F.lit(None).cast("decimal(18,4)")).alias("cantidad_fija")
    )
)

count_cantidad = df_cantidad_fija.count()
print(f"  Registros CANTIDAD FIJA: {count_cantidad}")

# COMMAND ----------

# 2.4 UNION (NO UNION ALL) + Derived Columns + Join fecha_aprobada + Window functions
# El DTSX usa UNION (sin ALL) que elimina duplicados automáticamente
# PySpark .union() es equivalente a SQL UNION (elimina duplicados idénticos en todas las columnas)
print("Combinando TASA y CANTIDAD FIJA con UNION (elimina duplicados)...")

# IMPORTANTE: El DTSX usa UNION (no UNION ALL)
# En PySpark: .union() = SQL UNION ALL, .unionByName().distinct() = SQL UNION
# Usamos .union() + .distinct() para replicar exactamente el comportamiento SQL UNION
df_union_raw = df_tasa.unionAll(df_cantidad_fija)
count_union_raw = df_union_raw.count()
print(f"  Total después de UNION ALL (antes de distinct): {count_union_raw}")

# Aplicar DISTINCT para replicar comportamiento de SQL UNION
df_union = df_union_raw.distinct()
count_union_distinct = df_union.count()
print(f"  Total después de DISTINCT (como SQL UNION): {count_union_distinct}")
print(f"  Duplicados eliminados por DISTINCT: {count_union_raw - count_union_distinct}")

# Leer negociacion_version para obtener fecha_aprobada
df_version = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, "negociacion_version")

# Derived Column: situacion (mapeo de consitcon) + Join fecha_aprobada + Window function para fin
df_data_flow = (
    df_union
    # Derived Column: situacion
    .withColumn(
        "situacion",
        F.when(F.col("consitcon") == "A", "Activo")
         .when(F.col("consitcon") == "I", "Inactivo")
         .when(F.col("consitcon") == "R", "Rechazado")
         .when(F.col("consitcon") == "E", "En evaluación")
         .when(F.col("consitcon") == "T", "En tramitación")
         .otherwise(None)
    )
    # Join con negociacion_version para obtener fecha_aprobada como inicio
    .join(
        df_version.select(
            F.col("id_version").alias("ver_id"),
            F.col("fecha_aprobada").cast("date").alias("inicio")
        ),
        F.col("negid") == F.col("ver_id"),
        "left"
    )
    .drop("ver_id")
)

# Window spec para calcular fin: partición por local+hueco, orden por concepto+version
window_fin = Window.partitionBy("locid", "hueid").orderBy("conid", "negid")

df_data_flow = df_data_flow.withColumn(
    "fin",
    F.lead("inicio").over(window_fin)
)

# Seleccionar columnas finales y filtrar solo Activo/Inactivo
df_final = (
    df_data_flow
    .filter(F.col("situacion").isin("Activo", "Inactivo"))
    .select(
        F.col("locid").alias("id_local"),
        F.col("hueid").alias("id_hueco"),
        F.col("conid").alias("id_concepto"),
        F.col("negid").alias("id_version"),
        F.col("situacion"),
        F.col("inicio"),
        F.col("fin"),
        F.col("tasa"),
        F.col("cantidad_fija"),
        F.current_timestamp().alias("fcreacion")
    )
)

count_final = df_final.count()
print(f"Registros filtrados (Activo/Inactivo): {count_final}")

# COMMAND ----------

# 2.5 Escribir directamente en tabla final (sin pasar por STG)
print(f"Escribiendo directamente en tabla final {target_table}...")
ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=df_final.schema)
df_final.write.format("delta").mode("append").saveAsTable(target_table)
print(f"âœ“ Data Flow completado: {count_final} registros insertados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).count()

print(f"Registros en tabla final: {count_target}")

# Distribución por tipo (tasa vs cantidad_fija)
print("\n=== DISTRIBUCIÓN POR TIPO ===")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).select(
    F.sum(F.when(F.col("tasa").isNotNull(), 1).otherwise(0)).alias("registros_con_tasa"),
    F.sum(F.when(F.col("cantidad_fija").isNotNull(), 1).otherwise(0)).alias("registros_con_cantidad_fija")
).show()

# Muestra de datos
print("\n=== MUESTRA DE DATOS FINALES ===")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).select(
    "id_version", "id_local", "id_hueco", "id_concepto",
    "situacion", "inicio", "fin", "tasa", "cantidad_fija"
).show(10, truncate=False)

print("\nâœ“ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación del DTSX Original
# MAGIC
# MAGIC ### Archivo Origen
# MAGIC - **Nombre:** `Negociacion_modelado.dtsx`
# MAGIC - **Container:** "Negociacion Tasa Cantidad Fija"
# MAGIC
# MAGIC ### Componentes Replicados
# MAGIC
# MAGIC | Paso | DTSX Component | Descripción |
# MAGIC |------|----------------|-------------|
# MAGIC | 1 | Truncate tables | TRUNCATE TABLE dbo.negociacion_tasa_cantidad_fija y stg |
# MAGIC | 2 | Negociacion Tasa | Data Flow: UNION de TASA (atrid=87) + CANTIDAD_FIJA (atrid=251) |
# MAGIC | 3 | Actualizamos Fecha Inicio | UPDATE inicio = negociacion_version.fecha_aprobada |
# MAGIC | 4 | Actualizamos Fecha Fin | UPDATE fin usando ROW_NUMBER + LEAD |
# MAGIC | 5 | Data Flow Final | STG â†’ dbo.negociacion_tasa_cantidad_fija (filtro Activo/Inactivo) |
# MAGIC
# MAGIC ### Filtros de Atributos
# MAGIC
# MAGIC | Tipo | tilid | atrid | Campo Destino |
# MAGIC |------|-------|-------|---------------|
# MAGIC | TASA | 3 | 87 | tasa |
# MAGIC | CANTIDAD FIJA | 100 | 251 | cantidad_fija |
# MAGIC
# MAGIC ### Mapeo de Columnas
# MAGIC
# MAGIC | Campo Origen | Transformación | Campo Destino |
# MAGIC |--------------|----------------|---------------|
# MAGIC | negid | Directo | id_version |
# MAGIC | locid | Directo | id_local |
# MAGIC | hueid | Directo | id_hueco |
# MAGIC | conid | Directo | id_concepto |
# MAGIC | consitcon | Mapeo | situacion |
# MAGIC | fecha_aprobada | UPDATE | inicio |
# MAGIC | LEAD(inicio) | Window Function | fin |
# MAGIC | vhuvalor (atrid=87) | Cast DECIMAL | tasa |
# MAGIC | vhuvalor (atrid=251) | Cast DECIMAL | cantidad_fija |
