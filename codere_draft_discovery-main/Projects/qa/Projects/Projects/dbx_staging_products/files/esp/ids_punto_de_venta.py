# Databricks notebook source
# MAGIC %md
# MAGIC # Generación de ids_punto_de_venta (Staging - Tabla Maestra)
# MAGIC
# MAGIC **âš ï¸ PREREQUISITO:** Este proceso debe ejecutarse ANTES de `dim_punto_de_venta.py`
# MAGIC
# MAGIC **Propósito:** Tabla maestra que genera IDs únicos para puntos de venta y reconcilia entre sistemas (SICCOD â†” Siebel â†” CRM Dynamics)
# MAGIC
# MAGIC **Origen:** `dv_silver_ibm.siccod.atlocal`  
# MAGIC **Destino:** `dv_silver_staging.ibm.ids_punto_de_venta`  
# MAGIC **Modo:** Incremental (APPEND) - Solo inserta locales nuevos sin id_puntoventa

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Configuración - Source (Silver atlocal) y Target (Staging ids_punto_de_venta)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_TABLE = "atlocal"

BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "ids_punto_de_venta"

# Setup framework con config centralizado

print(f"Origen: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}")
print(f"Destino: {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC # DDL - Crear tabla destino

# COMMAND ----------

print(f"Creando tabla {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE} si no existe...")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE} (
    id_puntoventa INT NOT NULL,
    id_local INT,
    id_local_siebel STRING,
    accountid STRING,
    fcreacion TIMESTAMP DEFAULT current_timestamp(),
    CONSTRAINT PK_ids_punto_de_venta PRIMARY KEY (id_puntoventa)
) USING DELTA
TBLPROPERTIES (
    'delta.feature.allowColumnDefaults' = 'supported',
    'delta.enableChangeDataFeed' = 'true'
)
""")

print("âœ“ Tabla asegurada")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer datos origen

# COMMAND ----------

print("Leyendo datos de atlocal...")

df_src = read_catalog(
    spark=spark,
    catalog_name=SOURCE_CATALOG,
    schema_name=SOURCE_SCHEMA,
    table_name=SOURCE_TABLE,
)

# Trim en columnas string
for field in df_src.schema.fields:
    if field.dataType.simpleString() == "string":
        df_src = df_src.withColumn(field.name, F.trim(F.col(field.name)))

total_src = df_src.count()
print(f"Registros leídos de atlocal: {total_src:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detectar locales nuevos

# COMMAND ----------

print("Detectando locales nuevos sin id_puntoventa...")

target_exists = spark.catalog.tableExists(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")

if target_exists:
    # Leer IDs existentes para detectar nuevos
    df_ids_existing = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}").select(
        "id_local", 
        "id_local_siebel"
    )
    registros_existentes = df_ids_existing.count()
    print(f"Registros existentes en ids_punto_de_venta: {registros_existentes:,}")
    
    # LEFT ANTI JOIN: locales en atlocal que NO están en ids_punto_de_venta
    df_nuevos = df_src.join(
        df_ids_existing,
        df_src.locid == df_ids_existing.id_local,
        "left_anti"
    )
else:
    # Primera ejecución: todos son nuevos
    df_nuevos = df_src
    registros_existentes = 0
    print("Primera ejecución: todos los locales son nuevos")

count_nuevos = df_nuevos.count()
print(f"Locales nuevos detectados: {count_nuevos:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar id_puntoventa para locales nuevos

# COMMAND ----------

if count_nuevos > 0:
    print("Generando id_puntoventa para locales nuevos...")
    
    # Obtener el max id_puntoventa actual para continuar la secuencia
    if registros_existentes > 0:
        max_id = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}") \
                      .agg(F.max("id_puntoventa")).collect()[0][0]
        print(f"Max id_puntoventa existente: {max_id}")
    else:
        max_id = 0
        print("Iniciando secuencia desde 1")
    
    # Generar nuevos IDs: row_number() + max_id
    df_nuevos_ids = df_nuevos.select(
        (F.row_number().over(Window.orderBy("locid")) + max_id).alias("id_puntoventa"),
        F.col("locid").cast("int").alias("id_local"),
        F.col("crmlocid").alias("id_local_siebel"),
        F.when(
            F.col("crmpuntoventaid").isNotNull() & (F.trim(F.col("crmpuntoventaid")) != ""),
            F.substring(F.trim(F.col("crmpuntoventaid")), 1, 36)
        ).otherwise(F.lit(None)).alias("accountid"),
        F.current_timestamp().alias("fcreacion")
    )
    
    print("âœ“ IDs generados")
    print("Muestra de nuevos registros:")
    df_nuevos_ids.show(10, truncate=False)
    
else:
    print("âš ï¸ No hay locales nuevos, nada que insertar")
    df_nuevos_ids = None

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga incremental (APPEND)

# COMMAND ----------

if count_nuevos > 0:
    print(f"Insertando {count_nuevos:,} nuevos registros...")
    
    # Escribir en modo APPEND (incremental)
    df_nuevos_ids.write.format("delta").mode("append").saveAsTable(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")
    
    print(f"âœ“ {count_nuevos:,} registros insertados")
    
    # Verificación post-insert
    total_final = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}").count()
    print(f"âœ“ Total registros en tabla: {total_final:,}")
else:
    print("âœ“ Carga omitida (no hay nuevos registros)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen final

# COMMAND ----------

print("\n" + "="*70)
print("RESUMEN DE EJECUCIÓN - ids_punto_de_venta")
print("="*70)
print(f"Origen:              {SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}")
print(f"Destino:             {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")
print(f"Modo:                Incremental (APPEND)")
print(f"Registros en origen: {total_src:,}")
print(f"Registros nuevos:    {count_nuevos:,}")
if target_exists:
    total_final = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}").count()
    print(f"Total final:         {total_final:,}")
print("="*70)
