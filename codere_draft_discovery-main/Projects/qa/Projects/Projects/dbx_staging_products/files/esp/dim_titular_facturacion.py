# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_titular_facturacion (Staging)
# MAGIC
# MAGIC Este notebook replica la lógica del paquete SSIS `DatosMaestros.dtsx` para la tabla `dim_titular_facturacion`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `siccod.gtlocal_interloc` (Silver Layer).
# MAGIC 2.  **Filtro:** Registros donde `tpcid` es 14 (Titular Facturación).
# MAGIC 3.  **Lookups:** Cruce con tabla `xtmotivo` para obtener descripciones.
# MAGIC 4.  **Destino:** `dim_titular_facturacion`.
# MAGIC 5.  **Framework:** dbx_library

# COMMAND ----------

from pyspark.sql.functions import col, lit, current_timestamp, trim
from pyspark.sql.types import IntegerType, DateType, StringType, TimestampType, StructType, StructField

from dbx_library.catalog import get_catalog_name, ensure_table
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuración

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

# Target
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_titular_facturacion"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Tablas Origen
SOURCE_TABLE_STG = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtlocal_interloc"
SOURCE_TABLE_MOTIVO = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.xtmotivo"

print(f"Origen Principal: {SOURCE_TABLE_STG}")
print(f"Origen Lookup: {SOURCE_TABLE_MOTIVO}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

schema = StructType([
    StructField("id_rellocal", IntegerType(), False),
    StructField("id_local", IntegerType(), False),
    StructField("id_interlocutor", IntegerType(), False),
    StructField("deudorsap", StringType(), True),
    StructField("acreedorsap", StringType(), True),
    StructField("inicio", DateType(), False),
    StructField("id_motivo_inicio", IntegerType(), False),
    StructField("motivo_inicio", StringType(), True),
    StructField("fin", DateType(), True),
    StructField("id_motivo_fin", IntegerType(), True),
    StructField("motivo_fin", StringType(), True),
    StructField("observaciones_baja", StringType(), True),
    StructField("situacion_local", IntegerType(), True),
    StructField("eo_procedencia", StringType(), True),
    StructField("eo_mejoroferta", StringType(), True),
    StructField("id_interlocutor_siebel", StringType(), True),
    StructField("fcreacion", TimestampType(), False)
])

print(f"Verificando/Creando tabla {TARGET_QUALIFIED}...")
ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=schema,
    cluster_by=None,
    schema_evolution=False,
    tblproperties={"delta.feature.allowColumnDefaults": "supported"}
)
print("Tabla verificada correctamente.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

print("Leyendo datos origen...")
try:
    df_stg = spark.table(SOURCE_TABLE_STG)
    df_motivo = spark.table(SOURCE_TABLE_MOTIVO)
    print("âœ“ Tablas origen cargadas")
except Exception as e:
    print(f"Error leyendo tablas origen: {e}")
    raise e

print("Iniciando transformaciones...")
try:
    # Aplicar Filtros (Conditional Split: tpcid == 14)
    df_filtered = df_stg.filter(col("tpcid") == 14)
    print(f"Registros después de filtrar tpcid=14: {df_filtered.count():,}")

    # Lookups (Joins con Motivo)
    # Preparamos el DF de motivos para evitar ambigüedades
    df_motivo_clean = df_motivo.select(
        col("motid").alias("id_motivo_lkp"),
        trim(col("motdescri")).alias("descripcion_motivo")
    )

    # Join para Motivo Inicio (Left Join = Ignore Failure en SSIS)
    df_joined_ini = df_filtered.join(
        df_motivo_clean,
        col("motidini") == col("id_motivo_lkp"),
        "left"
    ).withColumnRenamed("descripcion_motivo", "motivo_inicio_desc") \
     .drop("id_motivo_lkp")

    # Join para Motivo Fin
    df_joined_fin = df_joined_ini.join(
        df_motivo_clean,
        col("motidfin") == col("id_motivo_lkp"),
        "left"
    ).withColumnRenamed("descripcion_motivo", "motivo_fin_desc") \
     .drop("id_motivo_lkp")

    # Selección y Mapeo de Columnas
    df_mapped = df_joined_fin.select(
        col("rleid").alias("id_rellocal"),
        col("locid").alias("id_local"),
        col("intid").alias("id_interlocutor"),
        col("rlelikunnr").alias("deudorsap"),
        col("rlelifnr").alias("acreedorsap"),
        col("rlefecini").alias("inicio"),
        col("motidini").alias("id_motivo_inicio"),
        col("motivo_inicio_desc").alias("motivo_inicio"),
        col("rlefecfin").alias("fin"),
        col("motidfin").alias("id_motivo_fin"),
        col("motivo_fin_desc").alias("motivo_fin"),
        col("observbaja").alias("observaciones_baja"),
        col("tcaid").alias("situacion_local"),
        col("rleeoalta").alias("eo_procedencia"),
        col("rleeobaja").alias("eo_mejoroferta"),
        col("crmrleid").alias("id_interlocutor_siebel")
    ).withColumn("fcreacion", current_timestamp())

    # Crear Registro Dummy (SSIS: "DM Crear ID 0")
    df_dummy = spark.range(1).select(
        lit(0).cast(IntegerType()).alias("id_rellocal"),
        lit(0).cast(IntegerType()).alias("id_local"),
        lit(0).cast(IntegerType()).alias("id_interlocutor"),
        lit(None).cast(StringType()).alias("deudorsap"),
        lit(None).cast(StringType()).alias("acreedorsap"),
        lit("1900-01-01").cast(DateType()).alias("inicio"),
        lit(0).cast(IntegerType()).alias("id_motivo_inicio"),
        lit(None).cast(StringType()).alias("motivo_inicio"),
        lit(None).cast(DateType()).alias("fin"),
        lit(None).cast(IntegerType()).alias("id_motivo_fin"),
        lit(None).cast(StringType()).alias("motivo_fin"),
        lit(None).cast(StringType()).alias("observaciones_baja"),
        lit(None).cast(IntegerType()).alias("situacion_local"),
        lit(None).cast(StringType()).alias("eo_procedencia"),
        lit(None).cast(StringType()).alias("eo_mejoroferta"),
        lit(None).cast(StringType()).alias("id_interlocutor_siebel"),
        current_timestamp().alias("fcreacion")
    )

    # Unir el registro dummy
    df_final = df_mapped.unionByName(df_dummy)
    
    count_final = df_final.count()
    print(f"Registros finales (incluido dummy ID=0): {count_final:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

print(f"Escribiendo en destino: {TARGET_QUALIFIED}")
try:
    result = overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    print(f"âœ… Carga completada: {result.rows_written} filas en {result.execution_time_s:.2f}s")
    
except Exception as e:
    print(f"Error escribiendo en destino: {e}")
    raise e
