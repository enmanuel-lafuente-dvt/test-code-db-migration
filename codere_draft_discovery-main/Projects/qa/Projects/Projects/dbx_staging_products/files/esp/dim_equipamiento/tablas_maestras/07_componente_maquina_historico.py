# Databricks notebook source
# MAGIC %md
# MAGIC # Tabla Maestra: Contador MÃ¡quina HistÃ³rico
# MAGIC
# MAGIC **Fuente SSIS:** DatosMaestros.dtsx
# MAGIC
# MAGIC **Origen:** `siccod.gttconmaq` (Silver Layer)
# MAGIC
# MAGIC **LÃ³gica:**
# MAGIC - Carga completa (TRUNCATE + INSERT)
# MAGIC - HistÃ³rico de CONTADORES instalados en mÃ¡quinas (NO componentes)
# MAGIC - Tabla: gttconmaq (GestiÃ³n Tipo CONtador MAQuina)
# MAGIC - GestiÃ³n de vigencia temporal (tcmfecins, tcmfecret)
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.componente_maquina_historico`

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
SOURCE_TABLE = "gttconmaq"
TARGET_TABLE = "componente_maquina_historico"


source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha: {fecha_ejecucion} | Env: {ENV}")
print(f"ðŸ“‚ Origen: {source_full} | ðŸŽ¯ Destino: {target_full}")



# COMMAND ----------

# MAGIC %md
# MAGIC ## ExtracciÃ³n y TransformaciÃ³n

# COMMAND ----------

print("ðŸ”„ Leyendo datos de origen...")

try:
    # Leer tabla de componentes de mÃ¡quinas
    df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE)
    
    # Aplicar filtro SSIS: tcmfecret IS NULL (componentes activos/no retirados)
    # NOTA: SegÃºn anÃ¡lisis DTSX, el filtro aplica en SSIS para carga inicial
    # Para histÃ³rico completo, comentar o ajustar el filtro
    
    # Para esta tabla maestra, cargamos TODO el histÃ³rico
    # El filtro de activos se aplicarÃ¡ en dim_equipamiento
    
    # TransformaciÃ³n y mapeo de campos (nombres reales de gttconmaq)
    # NOTA: Esta tabla es de CONTADORES no COMPONENTES
    df_componente = df_source.select(
        F.col("tconmaqid").cast("int").alias("id_contador_maquina"),
        F.col("maqid").cast("int").alias("id_maquina"),
        F.col("tcoid").cast("int").alias("id_tipo_contador"),
        F.col("tconclase").alias("clase_contador"),
        F.col("tcoentcal").alias("entra_calculo"),
        F.col("tcmfecins").cast("date").alias("fecha_instalacion"),
        F.col("tcmfecret").cast("date").alias("fecha_retirada")
    )
    
    # Agregar columnas de auditorÃ­a
    df_componente = df_componente.withColumn("source_system", F.lit("SICCOD")) \
                                 .withColumn("fcreacion", F.current_timestamp()) \
                                 .withColumn("fmodificacion", F.lit(None).cast("timestamp"))
    
    # Reordenar columnas
    df_componente = df_componente.select(
        "id_contador_maquina",
        "id_maquina",
        "id_tipo_contador",
        "clase_contador",
        "entra_calculo",
        "fecha_instalacion",
        "fecha_retirada",
        "source_system",
        "fcreacion",
        "fmodificacion"
    )
    
    count_source = df_componente.count()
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
        schema=df_componente.schema
    )
    overwrite_table(
        df=df_componente,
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

# 1. Verificar campos obligatorios nulos
null_maquina = df_final.filter(F.col("id_maquina").isNull()).count()
null_tipo = df_final.filter(F.col("id_contador_maquina").isNull()).count()
print(f"{'âœ…' if null_maquina == 0 else 'âŒ'} id_maquina nulos: {null_maquina}")
print(f"{'âœ…' if null_tipo == 0 else 'âŒ'} id_tipo_contador nulos: {null_tipo}")

# 2. Componentes activos (fecha_retirada IS NULL)
activos = df_final.filter(F.col("fecha_retirada").isNull()).count()
total = df_final.count()
pct_activos = (activos / total * 100) if total > 0 else 0
print(f"\nðŸ“Š Componentes activos: {activos:,} ({pct_activos:.1f}%)")
print(f"ðŸ“Š Componentes retirados: {total - activos:,} ({100-pct_activos:.1f}%)")

# 3. Rangos de fechas invÃ¡lidos
invalidos = df_final.filter(
    (F.col("fecha_retirada").isNotNull()) & 
    (F.col("fecha_instalacion") > F.col("fecha_retirada"))
).count()
print(f"\n{'âœ…' if invalidos == 0 else 'âš ï¸'} Rangos de fechas invÃ¡lidos: {invalidos}")

# 4. DistribuciÃ³n por tipo de contador
print("\nðŸ“Š Top 10 tipos de contador:")
df_final.groupBy("id_tipo_contador") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

# 5. DistribuciÃ³n por clase de contador
print("\nðŸ“Š DistribuciÃ³n por clase de contador:")
df_final.filter(F.col("clase_contador").isNotNull()) \
        .groupBy("clase_contador") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

# 6. Contadores que entran en cÃ¡lculo
if "entra_calculo" in df_final.columns:
    print("\nðŸ“Š DistribuciÃ³n por entra_calculo:")
    df_final.groupBy("entra_calculo").count().show(truncate=False)

# 7. MÃ¡quinas con mÃºltiples contadores activos del mismo tipo
print("\nðŸ“Š MÃ¡quinas con mÃºltiples contadores activos del mismo tipo:")
multiples = df_final.filter(F.col("fecha_retirada").isNull()) \
                    .groupBy("id_maquina", "id_tipo_contador") \
                    .count() \
                    .filter(F.col("count") > 1) \
                    .count()
print(f"{'âœ…' if multiples == 0 else 'âš ï¸'} Casos detectados: {multiples}")

# 8. Muestra de datos (contadores activos)
print("\nðŸ“Š Muestra de contadores activos:")
df_final.filter(F.col("fecha_retirada").isNull()) \
        .select("id_contador_maquina", "id_maquina", "id_tipo_contador", 
                "clase_contador", "fecha_instalacion", "entra_calculo") \
        .orderBy("id_maquina", "id_tipo_contador") \
        .show(10, truncate=False)

# COMMAND ----------

print("=" * 70)
print("âœ… CONTADOR_MAQUINA_HISTORICO - CARGA COMPLETADA")
print("=" * 70)
print(f"Total de registros: {count_final:,}")
print(f"Tabla: {target_full}")
print("=" * 70)
