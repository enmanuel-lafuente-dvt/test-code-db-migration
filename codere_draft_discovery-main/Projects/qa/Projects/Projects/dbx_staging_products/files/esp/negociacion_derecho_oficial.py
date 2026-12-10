# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_derecho_oficial (Staging)
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** 
# MAGIC    - `siccod.gtconceptos_neg` (conceptos de negociación)
# MAGIC    - `siccod.gtvalorlocneg` (valores por local)
# MAGIC    - `siccod.gtvalorhueneg` (valores por hueco)
# MAGIC    - `siccod.gtatriconcep` (atributos de conceptos)
# MAGIC 2. **UNION de dos queries:** Valores por Local + Valores por Hueco
# MAGIC 3. **Filtros:**
# MAGIC    - tilid IN (40, 95) -- Solo tipos de local 40 (AWP) y 95
# MAGIC    - atrid = 2 -- Solo atributo 2 (fecha inicio)
# MAGIC 4. **Transformaciones:**
# MAGIC    - situacion: Decodifica consitcon (Aâ†’Activo, Iâ†’Inactivo, etc.)
# MAGIC    - b_sst: Decodifica tilid (40â†’B, elseâ†’S)
# MAGIC    - inicio/fin: Convierte fechas de DD/MM/YYYY a YYYY-MM-DD
# MAGIC 5. **Destino:** `ibm.negociacion_derecho_oficial` (Truncate + Insert)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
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
TARGET_TABLE = "negociacion_derecho_oficial"

# Setup logger and config

# Tablas
table_gtconceptos = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtconceptos_neg"
table_gtatriconcep = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtatriconcep"
table_gtvalorlocneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorlocneg"
table_gtvalorhueneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorhueneg"
table_negociacion_derecho_oficial = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen gtconceptos_neg: {table_gtconceptos}")
print(f"Destino: {table_negociacion_derecho_oficial}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: Tabla destino gestionada por ensure_table()

# COMMAND ----------

# DDL eliminado - ensure_table() maneja la creación automática
print(f"Tabla {table_negociacion_derecho_oficial} se creará automáticamente con ensure_table()")

# COMMAND ----------

print("Leyendo tablas origen...")
df_conceptos = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtconceptos_neg")
df_atriconcep = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtatriconcep")
df_valorloc = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtvalorlocneg")
df_valorhue = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtvalorhueneg")

# COMMAND ----------

print("--- Extrayendo Query 1: Valores por Local ---")

# Base query con fecha_inicio (atrid=2)
df_base_loc = df_atriconcep.filter(F.col("atrid") == 2) \
    .join(df_valorloc, "attid", "inner") \
    .join(df_conceptos, "conid", "inner") \
    .filter(df_conceptos["tilid"].isin(40, 95))

# Crear vista temporal para subconsulta de fecha_fin
df_atriconcep_fin = df_atriconcep.filter(F.col("atrid") == 3) \
    .join(df_valorloc, "attid", "inner") \
    .select(
        F.col("conid").alias("conid_fin"),
        F.col("locid").alias("locid_fin"),
        F.col("vlovalor").alias("fecha_fin")
    )

# LEFT JOIN con subconsulta usando window para asegurar 1 registro por combinación
from pyspark.sql.window import Window
window_spec = Window.partitionBy("conid_fin", "locid_fin").orderBy(F.col("fecha_fin").desc())
df_atriconcep_fin = df_atriconcep_fin.withColumn("rn", F.row_number().over(window_spec)) \
    .filter(F.col("rn") == 1) \
    .drop("rn")

df_query1 = df_base_loc.join(
    df_atriconcep_fin,
    (df_base_loc["conid"] == df_atriconcep_fin["conid_fin"]) & 
    (df_base_loc["locid"] == df_atriconcep_fin["locid_fin"]),
    "left"
).select(
    df_valorloc["vlovalor"].alias("fecha_inicio"),
    F.col("fecha_fin"),
    df_atriconcep["atrid"],
    df_conceptos["conid"].cast("int"),
    df_conceptos["negid"],
    df_conceptos["consitcon"],
    df_valorloc["locid"],
    F.lit(None).cast("int").alias("hueid"),
    df_conceptos["tilid"]
)

print(f"Query 1 (Valores por Local): {df_query1.count()} registros")

# COMMAND ----------

print("--- Extrayendo Query 2: Valores por Hueco ---")

# Base query con fecha_inicio (atrid=2) 
df_base_hue = df_atriconcep.filter(F.col("atrid") == 2) \
    .join(df_valorhue, "attid", "inner") \
    .join(df_conceptos, "conid", "inner") \
    .filter(df_conceptos["tilid"].isin(40, 95))

# Crear vista para subconsulta de fecha_fin para huecos
df_atriconcep_fin_hue = df_atriconcep.filter(F.col("atrid") == 3) \
    .join(df_valorhue, "attid", "inner") \
    .select(
        F.col("conid").alias("conid_fin"),
        F.col("locid").alias("locid_fin"),
        F.col("hueid").alias("hueid_fin"),
        F.col("vhuvalor").alias("fecha_fin")
    )

# LEFT JOIN con window para asegurar 1 registro por combinación
window_spec_hue = Window.partitionBy("conid_fin", "locid_fin", "hueid_fin").orderBy(F.col("fecha_fin").desc())
df_atriconcep_fin_hue = df_atriconcep_fin_hue.withColumn("rn", F.row_number().over(window_spec_hue)) \
    .filter(F.col("rn") == 1) \
    .drop("rn")

df_query2 = df_base_hue.join(
    df_atriconcep_fin_hue,
    (df_base_hue["conid"] == df_atriconcep_fin_hue["conid_fin"]) & 
    (df_base_hue["locid"] == df_atriconcep_fin_hue["locid_fin"]) &
    (df_base_hue["hueid"] == df_atriconcep_fin_hue["hueid_fin"]),
    "left"
).select(
    df_valorhue["vhuvalor"].alias("fecha_inicio"),
    F.col("fecha_fin"),
    df_atriconcep["atrid"],
    df_conceptos["conid"].cast("int"),
    df_conceptos["negid"],
    df_conceptos["consitcon"],
    df_valorhue["locid"],
    df_valorhue["hueid"],
    df_conceptos["tilid"]
)

print(f"Query 2 (Valores por Hueco): {df_query2.count()} registros")

# COMMAND ----------

print("--- Uniendo ambas queries ---")

df_union = df_query1.union(df_query2)
total_union = df_union.count()
print(f"Total después de UNION: {total_union} registros")

# COMMAND ----------

print("--- Aplicando transformaciones (Derived Columns) ---")

# 1. situacion: Decodifica consitcon
df_transformed = df_union.withColumn(
    "situacion",
    F.when(F.col("consitcon") == "A", "Activo")
     .when(F.col("consitcon") == "I", "Inactivo")
     .when(F.col("consitcon") == "R", "Rechazado")
     .when(F.col("consitcon") == "E", "En Evaluación")
     .when(F.col("consitcon") == "T", "Tramitandose")
     .otherwise(F.col("consitcon"))
)

# 2. b_sst: Tipo de máquina (tilid 40 = AWP/Bingo â†’ "B", else â†’ "S")
df_transformed = df_transformed.withColumn(
    "b_sst",
    F.when(df_transformed["tilid"] == 40, "B").otherwise("S")
)

# 3. inicio: Convierte fecha de DD/MM/YYYY a YYYY-MM-DD
df_transformed = df_transformed.withColumn(
    "inicio",
    F.concat(
        F.substring(F.col("fecha_inicio"), -4, 4),  # YYYY (últimos 4 chars)
        F.lit("-"),
        F.substring(F.col("fecha_inicio"), 4, 2),   # MM (posición 4, largo 2)
        F.lit("-"),
        F.substring(F.col("fecha_inicio"), 1, 2)    # DD (primeros 2 chars)
    )
)

# 4. fin: Convierte fecha de DD/MM/YYYY a YYYY-MM-DD
df_transformed = df_transformed.withColumn(
    "fin",
    F.when(
        F.col("fecha_fin").isNotNull(),
        F.concat(
            F.substring(F.col("fecha_fin"), -4, 4),  # YYYY
            F.lit("-"),
            F.substring(F.col("fecha_fin"), 4, 2),   # MM
            F.lit("-"),
            F.substring(F.col("fecha_fin"), 1, 2)    # DD
        )
    ).otherwise(None)
)

# Seleccionar columnas finales
df_mapped = df_transformed.select(
    F.col("negid").cast("int"),
    F.col("locid").cast("int"),
    F.col("hueid").cast("int"),
    F.col("conid").cast("int"),
    "situacion",
    "inicio",
    "fin",
    "b_sst"
)

print(f"Transformaciones aplicadas: {df_mapped.count()} registros")

# COMMAND ----------

print("--- Validando fechas ---")

count_before = df_mapped.count()

# Filtrar solo registros con fechas válidas
fecha_regex = r"^\d{4}-\d{2}-\d{2}$"
df_validated = df_mapped.filter(
    F.col("inicio").rlike(fecha_regex) &
    (F.col("fin").isNull() | F.col("fin").rlike(fecha_regex))
)

count_after = df_validated.count()
count_invalid = count_before - count_after

print(f"Registros antes de validación:  {count_before}")
print(f"Registros después de validación: {count_after}")
print(f"Registros con fechas inválidas:  {count_invalid}")

if count_invalid > 0:
    print("âš ï¸ Se encontraron registros con fechas inválidas (NO se cargarán)")

df_final = df_validated

# COMMAND ----------

print(f"Escribiendo en destino: {table_negociacion_derecho_oficial}")

# Asegurar que la tabla existe
ensure_table(spark, TARGET_CATALOG, "ibm", "negociacion_derecho_oficial", schema=df_final.schema)

df_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_negociacion_derecho_oficial)

print("Carga finalizada exitosamente.")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VERIFICACIÓN: Distribución por situación y tipo de máquina
# MAGIC SELECT 
# MAGIC     situacion,
# MAGIC     b_sst,
# MAGIC     COUNT(*) as cantidad,
# MAGIC     MIN(inicio) as fecha_inicio_min,
# MAGIC     MAX(inicio) as fecha_inicio_max
# MAGIC FROM dv_silver_staging.ibm.negociacion_derecho_oficial
# MAGIC GROUP BY situacion, b_sst
# MAGIC ORDER BY cantidad DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VERIFICACIÓN: Muestra de registros activos
# MAGIC SELECT negid, locid, situacion, b_sst, inicio, fin, conid
# MAGIC FROM dv_silver_staging.ibm.negociacion_derecho_oficial
# MAGIC WHERE situacion = 'Activo'
# MAGIC LIMIT 20;
