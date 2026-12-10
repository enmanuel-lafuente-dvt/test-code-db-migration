# Databricks notebook source
# MAGIC %md
# MAGIC # Tabla Maestra: Inactividad Local
# MAGIC
# MAGIC **Fuente SSIS:** DatosMaestros.dtsx
# MAGIC
# MAGIC **Origen:** `siccod.gtinactivo` (Silver Layer)
# MAGIC
# MAGIC **LÃ³gica:**
# MAGIC - Carga completa (TRUNCATE + INSERT)
# MAGIC - Registro de periodos de inactividad de locales/huecos
# MAGIC - Lookups a tabla `xtmotivo` para descripciones
# MAGIC - GestiÃ³n de vigencia temporal (inicio, fin)
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.localinactividad`

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
from dbx_library.params import get_env
ENV = get_env()

SOURCE_CATALOG = get_catalog_name(base_catalog="silver_ibm", env=ENV)
TARGET_CATALOG = get_catalog_name(base_catalog="silver_staging", env=ENV)
SOURCE_SCHEMA = "siccod"
TARGET_SCHEMA = "ibm"
SOURCE_TABLE = "gtinactivo"
LOOKUP_TABLE = "xtmotivo"
TARGET_TABLE = "localinactividad"


source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
lookup_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{LOOKUP_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha: {fecha_ejecucion} | Env: {ENV}")
print(f"ðŸ“‚ Origen: {source_full} | ðŸ” Lookup: {lookup_full} | ðŸŽ¯ Destino: {target_full}")



# COMMAND ----------

# MAGIC %md
# MAGIC ## ExtracciÃ³n y TransformaciÃ³n

# COMMAND ----------

print("ðŸ”„ Leyendo datos de origen...")

try:
    # Leer tabla de inactividades
    df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE)
    
    # Leer tabla de motivos para lookup
    df_motivo = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, LOOKUP_TABLE).select(
        F.col("motid").alias("lkp_motid"),
        F.col("motdescri").alias("lkp_motivo")
    )
    
    # TransformaciÃ³n y mapeo de campos (nombres reales de gtinactivo)
    df_inactividad = df_source.select(
        F.col("lincid").cast("int").alias("id_inactividad"),
        F.col("locid").cast("int").alias("id_local"),
        F.col("hueid").cast("int").alias("id_hueco"),
        F.col("huaid").cast("int").alias("id_hueco_almacen"),
        F.col("linfecini").cast("date").alias("inicio"),
        F.col("linfecfin").cast("date").alias("fin"),
        F.col("motid").cast("int").alias("id_motivo")
    )
    
    # Calcular dÃ­as de inactividad
    df_inactividad = df_inactividad.withColumn(
        "dias",
        F.when(
            F.col("fin").isNotNull(),
            F.datediff(F.col("fin"), F.col("inicio"))
        ).otherwise(None).cast("int")
    )
    
    # Lookup a tabla motivo
    df_inactividad = df_inactividad.join(
        df_motivo,
        df_inactividad.id_motivo == df_motivo.lkp_motid,
        "left"
    ).drop("lkp_motid")
    
    # Renombrar columna lookup
    df_inactividad = df_inactividad.withColumnRenamed("lkp_motivo", "motivo")
    
    # Agregar columnas de auditorÃ­a
    df_inactividad = df_inactividad.withColumn("source_system", F.lit("SICCOD")) \
                                   .withColumn("fcreacion", F.current_timestamp()) \
                                   .withColumn("fmodificacion", F.lit(None).cast("timestamp"))
    
    # Limpieza: trim de strings
    for col_name in ["motivo", "observaciones"]:
        if col_name in df_inactividad.columns:
            df_inactividad = df_inactividad.withColumn(
                col_name,
                F.trim(F.col(col_name))
            )
    
    count_source = df_inactividad.count()
    print(f"âœ… Registros leÃ­dos: {count_source:,}")
    
except Exception as e:
    print(f"âŒ Error leyendo datos de origen: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga (Overwrite)

# COMMAND ----------

print("ðŸ’¾ Escribiendo en tabla destino (OVERWRITE)...")

try:
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_inactividad.schema
    )
    overwrite_table(
        df=df_inactividad,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    count_final = spark.table(target_full).count()
    print(f"âœ… Carga completada: {count_final:,} registros")
    
except Exception as e:
    print(f"âŒ Error en la carga: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones

# COMMAND ----------

print("\nðŸ” Validaciones de calidad:")

df_final = spark.table(target_full)

# 1. Verificar PKs nulos
null_pks = df_final.filter(F.col("id_inactividad").isNull()).count()
print(f"{'âœ…' if null_pks == 0 else 'âŒ'} PKs nulos: {null_pks}")

# 2. Verificar campos obligatorios nulos
null_local = df_final.filter(F.col("id_local").isNull()).count()
null_inicio = df_final.filter(F.col("inicio").isNull()).count()
print(f"{'âœ…' if null_local == 0 else 'âŒ'} id_local nulos: {null_local}")
print(f"{'âœ…' if null_inicio == 0 else 'âŒ'} inicio nulos: {null_inicio}")

# 3. Inactividades activas (fin IS NULL o fin > fecha actual)
activas = df_final.filter(
    F.col("fin").isNull() | (F.col("fin") > F.current_date())
).count()
total = df_final.count()
pct_activas = (activas / total * 100) if total > 0 else 0
print(f"\nðŸ“Š Inactividades activas: {activas:,} ({pct_activas:.1f}%)")
print(f"ðŸ“Š Inactividades finalizadas: {total - activas:,} ({100-pct_activas:.1f}%)")

# 4. Rangos de fechas invÃ¡lidos
invalidos = df_final.filter(
    (F.col("fin").isNotNull()) & 
    (F.col("inicio") > F.col("fin"))
).count()
print(f"\n{'âœ…' if invalidos == 0 else 'âš ï¸'} Rangos de fechas invÃ¡lidos: {invalidos}")

# 5. DistribuciÃ³n por motivo
print("\nðŸ“Š Top 10 motivos de inactividad:")
df_final.groupBy("id_motivo", "motivo") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

# 6. Inactividades sin hueco (aplica a todo el local)
sin_hueco = df_final.filter(F.col("id_hueco").isNull()).count()
con_hueco = df_final.filter(F.col("id_hueco").isNotNull()).count()
print(f"\nðŸ“Š Inactividad a nivel local (sin hueco): {sin_hueco:,}")
print(f"ðŸ“Š Inactividad a nivel hueco: {con_hueco:,}")

# 7. Promedio de dÃ­as de inactividad
avg_dias = df_final.filter(F.col("dias").isNotNull()).agg(F.avg("dias")).collect()[0][0]
print(f"\nðŸ“Š Promedio de dÃ­as de inactividad: {avg_dias:.1f}" if avg_dias else "\nâš ï¸ No hay datos de dÃ­as")

# 8. Muestra de datos (inactividades activas)
print("\nðŸ“Š Muestra de inactividades activas:")
df_final.filter(F.col("fin").isNull() | (F.col("fin") > F.current_date())) \
        .select("id_inactividad", "id_local", "id_hueco", "inicio", "fin", "motivo", "dias") \
        .orderBy("id_local") \
        .show(10, truncate=False)

# COMMAND ----------

print("=" * 70)
print("âœ… LOCALINACTIVIDAD - CARGA COMPLETADA")
print("=" * 70)
print(f"Total de registros: {count_final:,}")
print(f"Tabla: {target_full}")
print("=" * 70)
