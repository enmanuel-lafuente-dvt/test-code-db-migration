# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de regimen_maquina (Staging/Gold)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `regimen_maquina`.
# MAGIC
# MAGIC **Contexto SSIS:**
# MAGIC *   Paquete: `DatosMaestros.dtsx`
# MAGIC *   Flujo: `Regimen` -> `Carga regimen máquina`
# MAGIC *   Origen: `htregimenmaq` (Silver) + Enriquecimiento con `estados_maquina` y `motivo`.
# MAGIC *   Destino: `dbo.regimen_maquina`
# MAGIC *   Lógica: Carga tipo 1 (Snapshot actual).
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_ibm.siccod.htregimenmaq` (Silver Layer).
# MAGIC 2.  **Enriquecimiento:**
# MAGIC     *   Join con `estados_maquina` (Staging) para obtener descripción del estado.
# MAGIC     *   Join con `xtmotivo` para obtener descripción del motivo.
# MAGIC 3.  **Transformación:**
# MAGIC     *   Mapeo de columnas según especificación.
# MAGIC     *   Limpieza estándar.
# MAGIC 4.  **Carga:**
# MAGIC     *   **Overwrite:** Se reemplaza todo el contenido (Snapshot).
# MAGIC 5.  **Destino:** `dv_silver_staging.ibm.regimen_maquina`.
# MAGIC 6.  **Framework:** dbx_library

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, DecimalType, TimestampType
from delta.tables import DeltaTable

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

# Source - Silver (htregimenmaq, xtmotivo)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

# Target - Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "regimen_maquina"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# Tablas Origen
SOURCE_TABLE_REGIMEN = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.htregimenmaq"
SOURCE_TABLE_MOTIVO = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.xtmotivo"
SOURCE_TABLE_ESTADOS = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.estados_maquina"  # Tabla Staging

print(f"Origen Regimen: {SOURCE_TABLE_REGIMEN}")
print(f"Origen Motivo: {SOURCE_TABLE_MOTIVO}")
print(f"Origen Estados: {SOURCE_TABLE_ESTADOS}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

schema = StructType([
    StructField("id_regimen", IntegerType(), True, metadata={"comment": "Identificador regimen (htreid/hreid)"}),
    StructField("id_maquina", IntegerType(), True, metadata={"comment": "Identificador maquina (maqid)"}),
    StructField("id_estado_maquina", IntegerType(), True, metadata={"comment": "Identificador estado maquina (esmid)"}),
    StructField("estado_maquina", StringType(), True, metadata={"comment": "Descripción estado maquina"}),
    StructField("id_motivo", IntegerType(), True, metadata={"comment": "Identificador motivo (motid)"}),
    StructField("motivo", StringType(), True, metadata={"comment": "Descripción motivo"}),
    StructField("fecha_inicio", DateType(), True, metadata={"comment": "Fecha inicio (hrefecins)"}),
    StructField("fecha_fin", DateType(), True, metadata={"comment": "Fecha fin (hrefecfin)"}),
    StructField("importe", DecimalType(12, 4), True, metadata={"comment": "Importe (hrimporte)"}),
    StructField("id_moneda", IntegerType(), True, metadata={"comment": "Identificador moneda (monid)"}),
    StructField("blqid", IntegerType(), True, metadata={"comment": "Bloqueo ID (blqid)"}),
    StructField("borid", IntegerType(), True, metadata={"comment": "Borrado ID (borid)"}),
    StructField("source_system", StringType(), True),
    StructField("fcreacion", TimestampType(), True),
    StructField("fmodificacion", TimestampType(), True)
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
    tblproperties={
        "delta.feature.allowColumnDefaults": "supported",
        "delta.enableChangeDataFeed": "true"
    }
)
print("Tabla verificada correctamente.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

print("Leyendo datos origen...")
try:
    df_regimen = spark.table(SOURCE_TABLE_REGIMEN)
    df_motivo = spark.table(SOURCE_TABLE_MOTIVO)
    df_estados = spark.table(SOURCE_TABLE_ESTADOS)
    print("âœ“ Tablas origen cargadas")
except Exception as e:
    print(f"Error leyendo tablas origen: {e}")
    raise e

print("Iniciando transformaciones...")
try:
    # Alias para facilitar joins
    rm = df_regimen.alias("rm")
    mot = df_motivo.alias("mot")
    em = df_estados.alias("em")

    # Joins
    # htregimenmaq.motid -> motivo.id_motivo
    # htregimenmaq.esmid -> estados_maquina.id_estado
    
    df_joined = rm.join(mot, F.col("rm.motid") == F.col("mot.motid"), "left") \
                  .join(em, F.col("rm.esmid") == F.col("em.id_estado"), "left")

    # Selección y Renombrado
    # Nota: Asumimos 'hreid' como columna origen para id_regimen basado en SSIS.
    
    df_final = df_joined.select(
        F.col("rm.hreid").cast("int").alias("id_regimen"),
        F.col("rm.maqid").cast("int").alias("id_maquina"),
        F.col("rm.esmid").cast("int").alias("id_estado_maquina"),
        F.col("em.descripcion").alias("estado_maquina"),
        F.col("rm.motid").cast("int").alias("id_motivo"),
        F.col("mot.motdescri").alias("motivo"),
        F.col("rm.hrefecins").cast("date").alias("fecha_inicio"),
        F.col("rm.hrefecfin").cast("date").alias("fecha_fin"),
        F.col("rm.hreimporte").cast("decimal(12,4)").alias("importe"),
        F.col("rm.monid").cast("int").alias("id_moneda"),
        F.col("rm.blqid").cast("int").alias("blqid"),
        F.col("rm.borid").cast("int").alias("borid")
    )

    # Añadir columnas de auditoría
    df_final = df_final.withColumn("source_system", F.lit("informix")) \
                       .withColumn("fcreacion", F.current_timestamp()) \
                       .withColumn("fmodificacion", F.current_timestamp())
    
    count_transformed = df_final.count()
    print(f"Registros transformados: {count_transformed}")

except Exception as e:
    print(f"Error en transformaciones: {e}")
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
    
    print(f"âœ… Carga finalizada: {result.rows_written} filas en {result.execution_time_s:.2f}s")
    
except Exception as e:
    print(f"Error escribiendo en destino: {e}")
    raise e
