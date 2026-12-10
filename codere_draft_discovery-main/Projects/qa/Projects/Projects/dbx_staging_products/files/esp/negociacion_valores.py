# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_valores (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `negociacion_valores` en la capa de staging,
# MAGIC consolidando los valores de atributos desde gtvalorlocneg y gtvalorhueneg.
# MAGIC
# MAGIC ## Flujo:
# MAGIC 1. **TRUNCATE** - Vaciar tabla destino
# MAGIC 2. **Data Flow** - gtatriconcep + gtvalorlocneg/gtvalorhueneg â†’ negociacion_valores
# MAGIC
# MAGIC ## Origen de Datos (Silver):
# MAGIC - `gtatriconcep`: Atributos de concepto (attid, conid, atrid)
# MAGIC - `gtvalorlocneg`: Valores por local (attid, locid, vlovalor)
# MAGIC - `gtvalorhueneg`: Valores por hueco (attid, hueid, vhuvalor)
# MAGIC - `gtconceptos_neg`: Para obtener negid desde conid
# MAGIC
# MAGIC ## Transformaciones Principales:
# MAGIC - Consolidar valores de local y hueco en una sola tabla
# MAGIC - Parsear vlovalor según atrid (fecha, decimal, texto)
# MAGIC - Pivotear por atrid para facilitar consultas downstream
# MAGIC
# MAGIC ## Mapeo de atrid a columnas (usado en negociacion_concesiones):
# MAGIC | atrid | Campo | Tipo |
# MAGIC |-------|-------|------|
# MAGIC | 2 | fecha_inicio | date |
# MAGIC | 3 | fecha_fin | date |
# MAGIC | 64 | fecha_inicio (alt) | date |
# MAGIC | 65 | fecha_fin (alt) | date |
# MAGIC | 69 | fecha_contrato | date |
# MAGIC | 78 | importe_total_estimado | decimal |
# MAGIC | 16 | interes_a_cobrar | decimal |
# MAGIC | 114 | intereses_no_cobrados | decimal |
# MAGIC | 145 | numero_anexo | string |
# MAGIC | 80 | fecha_inicio_pagos | date |
# MAGIC | 81 | fecha_ultimo_pago | date |
# MAGIC | 82 | periodicidad | int |
# MAGIC | 66 | numero_entregas | int |
# MAGIC | 86 | punto_aplicacion | string |
# MAGIC | 104 | menor_importe_concesion | decimal |
# MAGIC | 71 | baremo_referencia | string |
# MAGIC | 241 | incremento_media_referencia | decimal |
# MAGIC | 52 | porcentaje_reparto | decimal |
# MAGIC | 19 | observaciones | string |
# MAGIC | 53 | clausula_baja_rentabilidad | string |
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
TARGET_TABLE = "negociacion_valores"

# Setup logger and config

# Tablas Origen y Destino
source_table_atriconcep = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtatriconcep"
source_table_valorlocneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorlocneg"
source_table_valorhueneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorhueneg"
source_table_conceptos = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtconceptos_neg"
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"=== CONFIGURACIÓN ===")
print(f"Fuente atriconcep: {source_table_atriconcep}")
print(f"Fuente valorlocneg: {source_table_valorlocneg}")
print(f"Fuente valorhueneg: {source_table_valorhueneg}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: DDL - Crear tabla si no existe

# COMMAND ----------

# DDL eliminado - ensure_table() maneja la creación automática
print(f"Tabla {target_table} se creará automáticamente con ensure_table()")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: TRUNCATE tabla

# COMMAND ----------

# TRUNCATE eliminado - gestionado por el framework

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Leer tablas origen

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")

df_atriconcep = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtatriconcep")
df_valorlocneg = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtvalorlocneg")
df_conceptos = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtconceptos_neg").select("conid", "negid")

# Intentar leer gtvalorhueneg (puede no existir o estar vacía)
try:
    df_valorhueneg = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtvalorhueneg")
    has_hueco = df_valorhueneg.count() > 0
    print(f"âœ“ gtvalorhueneg disponible con {df_valorhueneg.count()} registros")
except Exception as e:
    has_hueco = False
    print(f"âš ï¸ gtvalorhueneg no disponible: {e}")

print(f"gtatriconcep: {df_atriconcep.count()} registros")
print(f"gtvalorlocneg: {df_valorlocneg.count()} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: Data Flow - Consolidar valores
# MAGIC 
# MAGIC ### Atrid que son fechas (formato dd/MM/yyyy):
# MAGIC 2, 3, 64, 65, 69, 80, 81
# MAGIC 
# MAGIC ### Atrid que son decimales:
# MAGIC 16, 52, 78, 104, 114, 241
# MAGIC 
# MAGIC ### Atrid que son enteros:
# MAGIC 66, 82
# MAGIC 
# MAGIC ### Atrid que son texto:
# MAGIC 19, 53, 71, 86, 145

# COMMAND ----------

# 3.1 Valores por LOCAL
print("Procesando valores por LOCAL...")

# Join atriconcep con valorlocneg
df_valores_local = (
    df_atriconcep
    .join(df_valorlocneg, "attid")
    .join(df_conceptos, "conid", "left")
    .select(
        F.col("attid").cast("int"),
        F.col("conid"),
        F.col("negid"),
        F.col("atrid"),
        F.col("locid"),
        F.lit(None).cast("int").alias("hueid"),
        F.col("vlovalor"),
        F.lit("LOCAL").alias("tipo_valor")
    )
)

count_local = df_valores_local.count()
print(f"Valores por LOCAL: {count_local} registros")

# COMMAND ----------

# 3.2 Valores por HUECO (si existe)
if has_hueco:
    print("Procesando valores por HUECO...")
    
    df_valores_hueco = (
        df_atriconcep
        .join(df_valorhueneg, "attid")
        .join(df_conceptos, "conid", "left")
        .select(
            F.col("attid").cast("int"),
            F.col("conid"),
            F.col("negid"),
            F.col("atrid"),
            F.lit(None).cast("int").alias("locid"),
            F.col("hueid"),
            F.col("vhuvalor").alias("vlovalor"),  # Renombrar vhuvalor -> vlovalor
            F.lit("HUECO").alias("tipo_valor")
        )
    )
    
    count_hueco = df_valores_hueco.count()
    print(f"Valores por HUECO: {count_hueco} registros")
    
    # Unir ambos DataFrames
    df_valores = df_valores_local.unionByName(df_valores_hueco)
else:
    df_valores = df_valores_local
    print("Solo valores por LOCAL (HUECO no disponible)")

# COMMAND ----------

# 3.3 Parsear valores según atrid
print("Parseando valores según tipo de atrid...")

# Definir listas de atrid por tipo
atrid_fechas = [2, 3, 64, 65, 69, 80, 81]
atrid_decimales = [16, 52, 78, 104, 114, 241]
atrid_enteros = [66, 82]
atrid_texto = [19, 53, 71, 86, 145]

df_final = (
    df_valores
    # Parsear fechas (formato dd/MM/yyyy).
    # F.to_date() ya devuelve null para valores inválidos en Spark 3.x â€” equivalente a try_to_date.
    .withColumn("valor_fecha",
        F.when(
            F.col("atrid").isin(atrid_fechas),
            F.to_date(F.col("vlovalor"), "dd/MM/yyyy")
        ).otherwise(None)
    )
    # Parsear decimales (reemplazar coma por punto para formato europeo)
    .withColumn("valor_decimal",
        F.when(
            F.col("atrid").isin(atrid_decimales + atrid_enteros),
            F.expr("try_cast(regexp_replace(vlovalor, ',', '.') as decimal(18,4))")
        ).otherwise(None)
    )
    # Parsear texto
    .withColumn("valor_texto",
        F.when(
            F.col("atrid").isin(atrid_texto),
            F.trim(F.col("vlovalor"))
        ).otherwise(None)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: Insertar en tabla destino

# COMMAND ----------

# 4.1 Seleccionar columnas finales e insertar
print(f"Insertando en {target_table}...")

df_insert = df_final.select(
    F.col("attid").cast("int"),
    F.col("conid").cast("int"),
    F.col("negid").cast("int"),
    F.col("atrid").cast("int"),
    F.col("locid").cast("int"),
    F.col("hueid").cast("int"),
    "vlovalor",
    "valor_fecha",
    "valor_decimal",
    "valor_texto",
    "tipo_valor"
)

ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=df_insert.schema)
df_insert.write.format("delta").mode("append").saveAsTable(target_table)

print("âœ“ Datos insertados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).count()
print(f"Registros en tabla final: {count_target}")

# Distribución por tipo_valor
print("\nDistribución por tipo_valor:")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).groupBy("tipo_valor").count().orderBy("tipo_valor").show()

# Distribución por atrid (top 20)
print("\nDistribución por atrid (top 20):")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).groupBy("atrid").count().orderBy(F.col("count").desc()).limit(20).show()

# Muestra de valores parseados
print("\nMuestra de valores parseados:")
read_catalog(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE).select(
    "atrid", "vlovalor", "valor_fecha", "valor_decimal", "valor_texto", "tipo_valor"
).filter(
    (F.col("valor_fecha").isNotNull()) | 
    (F.col("valor_decimal").isNotNull()) |
    (F.col("valor_texto").isNotNull())
).limit(10).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen
# MAGIC 
# MAGIC Este notebook carga `negociacion_valores` que consolida los valores de atributos de negociación.
# MAGIC 
# MAGIC ### Uso Downstream:
# MAGIC - `negociacion_concesiones`: POST-PROCESO con múltiples UPDATEs por atrid
# MAGIC - `negociacion_derecho_no_oficial`: fecha_inicio, fecha_fin, fecha_contrato, clausula_baja_rentabilidad
# MAGIC - `negociacion_porcentaje_reparto_local`: porcentaje_reparto (atrid=52)
# MAGIC 
# MAGIC ### Consulta de ejemplo:
# MAGIC ```sql
# MAGIC -- Obtener fecha_inicio (atrid=2 o 64) para un concepto específico
# MAGIC SELECT conid, locid, valor_fecha as fecha_inicio
# MAGIC FROM negociacion_valores
# MAGIC WHERE atrid IN (2, 64) AND valor_fecha IS NOT NULL
# MAGIC ```
