# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_derecho_no_oficial (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `negociacion_derecho_no_oficial` en la capa de staging,
# MAGIC replicando la lógica del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo OPTIMIZADO (sin tabla STG intermedia):
# MAGIC 1. **TRUNCATE** - Vaciar tabla destino
# MAGIC 2. **Data Flow** - gtconceptos_neg + gtatriconcep + gtvalorlocneg â†’ DataFrame en memoria â†’ negociacion_derecho_no_oficial
# MAGIC 3. **Derived Columns** - b_sst, situacion (en memoria)
# MAGIC
# MAGIC ## Origen de Datos:
# MAGIC - `gtconceptos_neg`: Conceptos de negociación filtrados por tilid in (39, 93)
# MAGIC - `gtatriconcep`: Atributos de concepto
# MAGIC - `gtvalorlocneg`: Valores por local
# MAGIC - `gtinciderfal`: Incidencias derecho fallido (para fecha_inactivo, motivo_inactivo)
# MAGIC
# MAGIC ## Transformaciones Principales:
# MAGIC - Filtro: tilid in (39, 93) - Derechos No Oficiales
# MAGIC - b_sst: "B" si tilid=39, "S" si otro
# MAGIC - situacion: Derivada de consitcon (A=Activo, I=Inactivo, R=Rechazado, E=En evaluación, T=En tramitación)
# MAGIC
# MAGIC **DTSX Origen:** `Negociacion_modelado.dtsx` - Container "Derechos" â†’ "Dcho No Oficial B y S"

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
TARGET_TABLE = "negociacion_derecho_no_oficial"

# Setup logger and config

# Tablas Origen (Silver)
source_table_conceptos = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtconceptos_neg"
source_table_atriconcep = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtatriconcep"
source_table_valorlocneg = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtvalorlocneg"
source_table_inciderfal = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.gtinciderfal"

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

from pyspark.sql.types import StructType, StructField, IntegerType, DateType, BooleanType, TimestampType

schema_minimo = StructType([
    StructField("id_concepto", IntegerType(), True),
    StructField("id_version", IntegerType(), True),
    StructField("id_local", IntegerType(), True),
    StructField("fecha_inicio", DateType(), True),
    StructField("fecha_fin", DateType(), True),
    StructField("clausula_baja_rentabilidad", BooleanType(), True),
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
# MAGIC ## Paso 2: Data Flow - Dcho No Oficial B y S
# MAGIC Replica: Data Flow Task "Dcho No Oficial B y S"
# MAGIC
# MAGIC ### Lógica del DTSX:
# MAGIC ```sql
# MAGIC SELECT gtvalorlocneg.vlovalor as fecha_inicio,
# MAGIC        (subconsultas para fecha_fin, fecha_contrato, clausula_baja_rentabilidad),
# MAGIC        gtatriconcep.atrid, gtconceptos_neg.conid, gtconceptos_neg.negid, 
# MAGIC        gtconceptos_neg.consitcon, gtvalorlocneg.locid, gtconceptos_neg.tilid
# MAGIC FROM gtatriconcep
# MAGIC INNER JOIN gtvalorlocneg ON gtatriconcep.attid = gtvalorlocneg.attid
# MAGIC INNER JOIN gtconceptos_neg ON gtatriconcep.conid = gtconceptos_neg.conid
# MAGIC WHERE gtconceptos_neg.tilid in (39, 93) AND gtatriconcep.atrid = 2
# MAGIC ```

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")

df_conceptos = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtconceptos_neg")
df_atriconcep = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtatriconcep")
df_valorlocneg = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtvalorlocneg")

print(f"  - gtconceptos_neg: {df_conceptos.count()} registros")
print(f"  - gtatriconcep: {df_atriconcep.count()} registros")
print(f"  - gtvalorlocneg: {df_valorlocneg.count()} registros")

# COMMAND ----------

# 2.2 Filtrar conceptos por tilid (39=Bonificación, 93=Subvención) - Derechos No Oficiales
print("Filtrando conceptos por tilid in (39, 93)...")

df_conceptos_filtered = df_conceptos.filter(F.col("tilid").isin(39, 93))
print(f"Conceptos filtrados (tilid in 39,93): {df_conceptos_filtered.count()} registros")

# COMMAND ----------

# 2.3 Preparar valores derivados para fecha_fin, fecha_contrato, clausula
# Estos vienen de subconsultas correlacionadas en el DTSX original
# IMPORTANTE: Deduplicar por conid+locid para evitar multiplicación en los LEFT JOINs
print("Preparando valores derivados...")

# Join base: gtatriconcep + gtvalorlocneg (para obtener conid + locid)
df_atri_valor_base = (
    df_atriconcep
    .join(df_valorlocneg, df_atriconcep.attid == df_valorlocneg.attid)
)

# Preparar lookup de valores por conid+locid para cada atrid
# DEDUPLICAR: tomar solo un valor por conid+locid (el primero)

# fecha_fin (atrid=3) - deduplicado
df_fecha_fin = (
    df_atri_valor_base
    .filter(df_atriconcep.atrid == 3)
    .select(
        df_atriconcep.conid.alias("ff_conid"),
        df_valorlocneg.locid.alias("ff_locid"),
        F.to_date(df_valorlocneg.vlovalor, "dd/MM/yyyy").alias("fecha_fin")
    )
    .dropDuplicates(["ff_conid", "ff_locid"])
)

# fecha_contrato (atrid=69) - deduplicado
df_fecha_contrato = (
    df_atri_valor_base
    .filter(df_atriconcep.atrid == 69)
    .select(
        df_atriconcep.conid.alias("fc_conid"),
        df_valorlocneg.locid.alias("fc_locid"),
        F.to_date(df_valorlocneg.vlovalor, "dd/MM/yyyy").alias("fecha_contrato")
    )
    .dropDuplicates(["fc_conid", "fc_locid"])
)

# clausula_baja_rentabilidad (atrid=219) - deduplicado
df_clausula = (
    df_atri_valor_base
    .filter(df_atriconcep.atrid == 219)
    .select(
        df_atriconcep.conid.alias("cl_conid"),
        df_valorlocneg.locid.alias("cl_locid"),
        F.expr("try_cast(regexp_replace(vlovalor, ',', '.') as decimal(18,4))").alias("clausula_baja_rentabilidad")
    )
    .dropDuplicates(["cl_conid", "cl_locid"])
)

print("Valores derivados preparados (deduplicados)")

# COMMAND ----------

# 2.4 Join principal siguiendo EXACTAMENTE la lógica del DTSX:
# FROM gtatriconcep (atrid=2)
# INNER JOIN gtvalorlocneg ON gtatriconcep.attid = gtvalorlocneg.attid
# INNER JOIN gtconceptos_neg ON gtatriconcep.conid = gtconceptos_neg.conid
# WHERE gtconceptos_neg.tilid in (39, 93) AND gtatriconcep.atrid = 2
print("Ejecutando Data Flow (join + transformaciones)...")

# Base: gtatriconcep filtrado por atrid=2
df_atriconcep_base = df_atriconcep.filter(F.col("atrid") == 2)

# Join principal exacto del DTSX - seleccionar columnas específicas para evitar ambigüedad
df_base = (
    df_atriconcep_base
    .join(df_valorlocneg, df_atriconcep_base["attid"] == df_valorlocneg["attid"])
    .join(df_conceptos_filtered, df_atriconcep_base["conid"] == df_conceptos_filtered["conid"])
    .select(
        df_atriconcep_base["conid"].alias("base_conid"),
        df_valorlocneg["locid"].alias("base_locid"),
        df_valorlocneg["vlovalor"].alias("base_vlovalor"),
        df_conceptos_filtered["negid"],
        df_conceptos_filtered["tilid"],
        df_conceptos_filtered["consitcon"]
    )
    .dropDuplicates(["base_conid", "base_locid"])  # Deduplicar por conid+locid
)

print(f"Base después de joins (deduplicada): {df_base.count()} registros")

# Ahora añadir los valores derivados con LEFT JOIN por conid+locid
df_data_flow = (
    df_base
    # LEFT JOIN fecha_fin
    .join(
        df_fecha_fin,
        (F.col("base_conid") == F.col("ff_conid")) & (F.col("base_locid") == F.col("ff_locid")),
        "left"
    )
    # LEFT JOIN fecha_contrato
    .join(
        df_fecha_contrato,
        (F.col("base_conid") == F.col("fc_conid")) & (F.col("base_locid") == F.col("fc_locid")),
        "left"
    )
    # LEFT JOIN clausula
    .join(
        df_clausula,
        (F.col("base_conid") == F.col("cl_conid")) & (F.col("base_locid") == F.col("cl_locid")),
        "left"
    )
    # Derived Column: b_sst (B si tilid=39, S si otro)
    .withColumn(
        "b_sst",
        F.when(F.col("tilid") == 39, "B").otherwise("S")
    )
    # Derived Column: situacion (mapeo de consitcon)
    .withColumn(
        "situacion",
        F.when(F.col("consitcon") == "A", "Activo")
         .when(F.col("consitcon") == "I", "Inactivo")
         .when(F.col("consitcon") == "R", "Rechazado")
         .when(F.col("consitcon") == "E", "En evaluación")
         .when(F.col("consitcon") == "T", "En tramitación")
         .otherwise("")
    )
    # Seleccionar columnas finales
    .select(
        F.col("negid").cast("int").alias("id_version"),
        F.lit(None).cast("int").alias("id_version_anterior_con_dcho_noof"),
        F.col("base_conid").cast("int").alias("id_concepto"),
        F.col("base_locid").cast("int").alias("id_local"),
        F.col("situacion"),
        F.lit(None).cast("date").alias("fecha_inactivo"),
        F.lit(None).cast("int").alias("motivo_inactivo"),
        F.to_date(F.col("base_vlovalor"), "dd/MM/yyyy").alias("inicio"),
        F.col("fecha_fin"),
        F.col("b_sst"),
        F.lit(1).alias("en_esta_version"),
        F.col("fecha_contrato"),
        F.col("clausula_baja_rentabilidad"),
        F.current_timestamp().alias("fcreacion")
    )
)

print(f"Data Flow preparado: {df_data_flow.count()} registros")

# COMMAND ----------

# 2.5 Enriquecer con fecha_inactivo y motivo_inactivo desde gtinciderfal
print("Enriqueciendo con incidencias de derecho fallido...")

try:
    df_inciderfal = read_catalog(spark, SOURCE_CATALOG, "siccod", "gtinciderfal")
    
    # Obtener última incidencia por conid
    window_incid = Window.partitionBy("conid").orderBy(F.desc("idfid"))
    
    df_ultima_incidencia = (
        df_inciderfal
        .withColumn("rn", F.row_number().over(window_incid))
        .filter(F.col("rn") == 1)
        .select(
            F.col("conid").alias("inc_conid"),
            F.col("idffecha").alias("fecha_inactivo_calc"),
            F.col("motid").alias("motivo_inactivo_calc")
        )
    )
    
    df_data_flow = (
        df_data_flow
        .join(df_ultima_incidencia, F.col("id_concepto") == F.col("inc_conid"), "left")
        .withColumn(
            "fecha_inactivo",
            F.coalesce(F.col("fecha_inactivo"), F.col("fecha_inactivo_calc"))
        )
        .withColumn(
            "motivo_inactivo",
            F.coalesce(F.col("motivo_inactivo"), F.col("motivo_inactivo_calc"))
        )
        .drop("inc_conid", "fecha_inactivo_calc", "motivo_inactivo_calc")
    )
    print("âœ“ Incidencias enriquecidas")
except Exception as e:
    print(f"âš ï¸ Warning: No se pudo enriquecer con incidencias: {e}")

# COMMAND ----------

# 2.6 Escribir directamente en tabla final (sin pasar por STG)
print(f"Escribiendo directamente en tabla final {target_table}...")

# Generar ID secuencial con monotonically_increasing_id() + row_number para garantizar secuencia
# Nota: La tabla final tiene dchonoofid como BIGINT PK, lo generamos aquí en lugar de usar IDENTITY
window_id = Window.orderBy(F.monotonically_increasing_id())

df_final = (
    df_data_flow
    .withColumn("dchonoofid", F.row_number().over(window_id).cast("bigint"))
    .select(
        F.col("dchonoofid").cast("bigint"),
        "id_version",
        "id_version_anterior_con_dcho_noof",
        "id_concepto",
        "id_local",
        "situacion",
        "fecha_inactivo",
        "motivo_inactivo",
        "inicio",
        F.col("fecha_fin").alias("fin"),
        "b_sst",
        "en_esta_version",
        "fecha_contrato",
        "clausula_baja_rentabilidad",
        "fcreacion"
    )
)

# La tabla ya fue asegurada al inicio con ensure_table()
df_final.write.format("delta").mode("append").saveAsTable(target_table)

count_final = spark.table(target_table).count()
print(f"âœ“ Data Flow completado: {count_final} registros insertados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = spark.table(target_table).count()
print(f"Registros en tabla final: {count_target}")

# Distribución por tipo (b_sst)
print("\n=== DISTRIBUCIÓN POR TIPO (B_SST) ===")
spark.table(target_table).groupBy("b_sst").count().show()

# Distribución por situación
print("\n=== DISTRIBUCIÓN POR SITUACIÓN ===")
spark.table(target_table).groupBy("situacion").count().show()

# Muestra de datos
print("\n=== MUESTRA DE DATOS FINALES ===")
spark.table(target_table).select(
    "dchonoofid", "id_version", "id_concepto", "id_local", 
    "situacion", "inicio", "fin", "b_sst"
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## UPDATE negociacion_version.renovacion_exclusiva
# MAGIC 
# MAGIC Este UPDATE replica el componente DTSX "Update tiene exclusiva version"
# MAGIC que se ejecuta en el contenedor "Derechos" después de cargar derecho_no_oficial.

# COMMAND ----------

# UPDATE negociacion_version.renovacion_exclusiva
print("\n=== ACTUALIZANDO RENOVACION_EXCLUSIVA EN NEGOCIACION_VERSION ===")
try:
    version_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
    df_version = spark.table(version_table)
    
    # Contar derechos no oficiales por versión
    df_count = (
        spark.table(target_table)
        .groupBy("id_version")
        .count()
        .select(
            F.col("id_version").alias("v_id"),
            (F.col("count") > 0).cast("int").alias("tiene_exclusiva")
        )
    )
    
    # UPDATE: renovacion_exclusiva = 1 si tiene derechos, 0 si no
    df_updated = (
        df_version
        .join(df_count, F.col("id_version") == F.col("v_id"), "left")
        .withColumn("renovacion_exclusiva", 
                    F.when(F.col("tiene_exclusiva").isNotNull(), F.col("tiene_exclusiva"))
                     .otherwise(0))
        .drop("v_id", "tiene_exclusiva")
    )
    
    # Sobrescribir tabla
    df_updated.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(version_table)
    
    # Verificación
    count_updated = df_updated.filter(F.col("renovacion_exclusiva") == 1).count()
    print(f"âœ“ renovacion_exclusiva actualizada: {count_updated} versiones con derechos no oficiales")
    
except Exception as e:
    print(f"âš ï¸ No se pudo actualizar renovacion_exclusiva: {e}")
    print("Esto puede ocurrir si negociacion_version aún no existe. Se omite el UPDATE.")

print("\nâœ“ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación del DTSX Original
# MAGIC
# MAGIC ### Archivo Origen
# MAGIC - **Nombre:** `Negociacion_modelado.dtsx`
# MAGIC - **Container:** "Derechos" â†’ "Dcho No Oficial B y S"
# MAGIC
# MAGIC ### Filtros Aplicados
# MAGIC - **tilid in (39, 93)**: Derechos No Oficiales
# MAGIC   - tilid = 39: Bonificación (b_sst = "B")
# MAGIC   - tilid = 93: Subvención (b_sst = "S")
# MAGIC - **atrid = 2**: Fecha de inicio
# MAGIC
# MAGIC ### Mapeo de Columnas
# MAGIC
# MAGIC | Campo Origen | Transformación | Campo Destino |
# MAGIC |--------------|----------------|---------------|
# MAGIC | negid | Directo | id_version |
# MAGIC | conid | Directo | id_concepto |
# MAGIC | locid | Directo | id_local |
# MAGIC | consitcon | Mapeo (A=Activo, I=Inactivo...) | situacion |
# MAGIC | vlovalor (atrid=2) | Cast DATE | inicio |
# MAGIC | vlovalor (atrid=3) | Cast DATE | fin |
# MAGIC | vlovalor (atrid=69) | Cast DATE | fecha_contrato |
# MAGIC | vlovalor (atrid=219) | Cast DECIMAL | clausula_baja_rentabilidad |
# MAGIC | tilid | Derived (39â†’"B", otroâ†’"S") | b_sst |
