# Databricks notebook source
# MAGIC %md
# MAGIC # Tabla Maestra: Sociedad (UNIFICADO)
# MAGIC
# MAGIC **Fuente SSIS:** DatosMaestros.dtsx + CargaInicialPuntual.dtsx
# MAGIC
# MAGIC **Origen:** `siccod.atsociedad` (Silver Layer)
# MAGIC
# MAGIC ## Nota Importante
# MAGIC Este archivo UNIFICA dos versiones anteriores:
# MAGIC - `esp/sociedad.py` (workflow nivel 1) 
# MAGIC - `dim_equipamiento/tablas_maestras/02_sociedad.py` (flujo equipamiento)
# MAGIC
# MAGIC Ahora ambos flujos usan este mismo código y la misma tabla sin conflictos.
# MAGIC
# MAGIC **Lógica:**
# MAGIC - Carga completa (OVERWRITE)
# MAGIC - Tabla maestra de sociedades (entidades legales)
# MAGIC - Incluye mapeo a SAP, datos de contacto, direcciones
# MAGIC - **Campo especial:** `grupo` (Grupo Codere vs Competencia) - para punto_de_venta_red_propia
# MAGIC - **Computed Columns:** direccion, comercial_direcccion, fiscal_direcccion, social_direcccion, lopd_direcccion
# MAGIC   - Usan función `get_direccion_sociedades(tipovia, nombrevia, numvia, poblacion, cp, provincia)`
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.sociedad`

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_TABLE = "atsociedad"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "sociedad"

# Setup logger and config

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Fecha de ejecución
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha de ejecución: {fecha_ejecucion}")
print(f"País: ESP")
print(f"Env: {ENV}")
print(f"ðŸ“‚ Origen: {source_full}")
print(f"ðŸŽ¯ Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extracción y Transformación

# COMMAND ----------

print("ðŸ”„ Leyendo datos de origen...")

try:
    # Leer tabla de sociedades
    df_source = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE
    )
    
    # Transformación y mapeo de campos completo (nombres reales de atsociedad)
    # Nota: En SQL Server, los campos de dirección son COMPUTED COLUMNS que NO se insertan
    # domubi, domsoc, domfis, domlopd son IDs (INT) para LOOKUPs posteriores
    df_sociedad = df_source.select(
        F.col("socid").cast("int").alias("id_sociedad"),
        F.col("socrazons").alias("sociedad"),
        F.col("gruid").alias("gruid_raw"),  # Temporal para derivar grupo
        F.col("socdninif").alias("NIF"),
        F.col("soctelef1").alias("telefono1"),
        F.col("soctelef2").alias("telefono2"),
        F.col("soctelefm").alias("telefono_movil"),
        F.col("socteleff").alias("telefono_fijo"),
        F.col("soce_mail").alias("email"),
        F.col("socpagweb").alias("paginaweb"),
        # Campos boolean: Informix usa 'S'/'N' no TRUE/FALSE
        F.when(F.col("socesdesap") == "S", True).otherwise(False).alias("es_sociedad_sap"),
        F.col("socbukrs").alias("sociedad_sap"),
        F.col("soclikunnr").alias("codigo_identificativo"),
        F.col("socescod").alias("tipo"),
        F.col("socfecese").cast("date").alias("fecha_cese_actividad"),
        F.col("motid").cast("int").alias("id_motivo_cese"),
        F.col("crmsocid").alias("id_sociedad_siebel"),
        F.col("socorgven").alias("sociedad_ventas"),
        F.col("rlelikunnr").alias("deudor"),
        F.col("nodobgt").alias("nodo_bgt"),
        F.when(F.col("swaadd") == "S", True).otherwise(False).alias("es_operadora_aadd"),
        F.lit(None).cast("date").alias("fecha_baja_real"),  # Campo no existe en atsociedad
        # Agregar campos de dirección como NULL
        # En SQL Server son computed columns, aquí los inicializamos vacíos
        F.lit(None).cast("string").alias("cp"),
        F.lit(None).cast("string").alias("poblacion"),
        F.lit(None).cast("string").alias("provincia"),
        F.lit(None).cast("string").alias("comunidad_autonoma"),
        F.lit(None).cast("string").alias("tipovia"),
        F.lit(None).cast("string").alias("nombrevia"),
        F.lit(None).cast("string").alias("numvia"),
        F.lit(None).cast("string").alias("fiscal_tipovia"),
        F.lit(None).cast("string").alias("fiscal_nombrevia"),
        F.lit(None).cast("string").alias("fiscal_numvia"),
        F.lit(None).cast("string").alias("fiscal_cp"),
        F.lit(None).cast("string").alias("fiscal_poblacion"),
        F.lit(None).cast("string").alias("fiscal_provincia"),
        F.lit(None).cast("string").alias("fiscal_comunidad_autonoma"),
        F.lit(None).cast("string").alias("social_tipovia"),
        F.lit(None).cast("string").alias("social_nombrevia"),
        F.lit(None).cast("string").alias("social_numvia"),
        F.lit(None).cast("string").alias("social_cp"),
        F.lit(None).cast("string").alias("social_poblacion"),
        F.lit(None).cast("string").alias("social_provincia"),
        F.lit(None).cast("string").alias("social_comunidad_autonoma"),
        F.lit(None).cast("string").alias("lopd_tipovia"),
        F.lit(None).cast("string").alias("lopd_nombrevia"),
        F.lit(None).cast("string").alias("lopd_numvia"),
        F.lit(None).cast("string").alias("lopd_cp"),
        F.lit(None).cast("string").alias("lopd_poblacion"),
        F.lit(None).cast("string").alias("lopd_provincia"),
        F.lit(None).cast("string").alias("lopd_comunidad_autonoma")
    ).distinct()
    
    # COMPUTED COLUMNS: Generar direcciones vacías por ahora
    # En SQL Server estas son computed columns que usan get_direccion_sociedades()
    # TODO: Implementar lookup a tabla de domicilios usando domubi, domfis, domsoc, domlopd
    df_sociedad = df_sociedad.withColumn("direccion", F.lit("")) \
                             .withColumn("comercial_direcccion", F.lit("")) \
                             .withColumn("fiscal_direcccion", F.lit("")) \
                             .withColumn("social_direcccion", F.lit("")) \
                             .withColumn("lopd_direcccion", F.lit(""))
    
    # ====================================================================
    # CAMPO ESPECIAL: grupo (para punto_de_venta_red_propia)
    # Lógica: gruid == 1 â†’ "Grupo Codere", otro â†’ "Competencia"
    # ====================================================================
    df_sociedad = df_sociedad.withColumn("grupo",
        F.when(F.col("gruid_raw") == 1, F.lit("Grupo Codere"))
         .otherwise(F.lit("Competencia"))
    ).drop("gruid_raw")
    
    # Agregar columnas de auditoría
    df_sociedad = df_sociedad.withColumn("source_system", F.lit("SICCOD")) \
                             .withColumn("fcreacion", F.current_timestamp()) \
                             .withColumn("fmodificacion", F.current_timestamp())
    
    # Limpieza: trim de strings key
    string_cols = ["sociedad", "grupo", "NIF", "email", "paginaweb", "sociedad_sap"]
    for col_name in string_cols:
        df_sociedad = df_sociedad.withColumn(col_name, F.trim(F.col(col_name)))
    
    count_source = df_sociedad.count()
    print(f"âœ… Registros leídos: {count_source:,}")
    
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
        schema=df_sociedad.schema,
    )
    
    result = overwrite_table(
        df=df_sociedad,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    count_final = spark.table(target_full).count()
    print(f"âœ… {result}")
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
null_pks = df_final.filter(F.col("id_sociedad").isNull()).count()
print(f"{'âœ…' if null_pks == 0 else 'âŒ'} PKs nulos: {null_pks}")

# 2. Verificar duplicados
duplicados = df_final.groupBy("id_sociedad").count().filter(F.col("count") > 1).count()
print(f"{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados: {duplicados}")

# 3. Verificar descripciones vacías
vacios = df_final.filter(
    F.col("sociedad").isNull() | 
    (F.trim(F.col("sociedad")) == "")
).count()
print(f"{'âœ…' if vacios == 0 else 'âš ï¸'} Nombres vacíos/null: {vacios}")

# 4. Distribución por sociedad SAP
sap_count = df_final.filter(F.col("es_sociedad_sap") == True).count()
print(f"\nðŸ“Š Sociedades SAP: {sap_count:,}")

# 5. Distribución por grupo (Codere vs Competencia)
print("\nðŸ“Š Distribución por grupo:")
df_final.groupBy("grupo").count().orderBy(F.col("count").desc()).show(truncate=False)

# 6. Muestra de datos
print("\nðŸ“Š Muestra de datos:")
df_final.select("id_sociedad", "sociedad", "grupo", "sociedad_sap", "NIF", "tipo") \
        .orderBy("id_sociedad").show(10, truncate=False)

# COMMAND ----------

print("=" * 70)
print("âœ… SOCIEDAD - CARGA COMPLETADA")
print("=" * 70)
print(f"Total de registros: {count_final:,}")
print(f"Tabla: {target_full}")
print("\nðŸ“ NOTA: Este archivo unifica:")
print("   - esp/sociedad.py (nivel 1 workflow)")
print("   - dim_equipamiento/tablas_maestras/02_sociedad.py")
print("   Ambos flujos ahora usan la misma tabla sin conflictos.")
print("=" * 70)
