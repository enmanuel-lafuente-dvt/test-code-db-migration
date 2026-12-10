# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de punto_de_venta_red_propia (Staging)
# MAGIC
# MAGIC Este notebook identifica puntos de venta de la red propia de Grupo Codere.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuentes:** 
# MAGIC     - `dv_silver_staging.ibm.dim_titular_facturacion`
# MAGIC     - `dv_silver_staging.ibm.dim_interlocutor`
# MAGIC     - `dv_silver_staging.ibm.sociedad` (tiene NIF y grupo: "Grupo Codere" o "Competencia")
# MAGIC     - `dv_silver_ibm.siccod.atlocal` (para obtener crmlocid)
# MAGIC 2.  **Joins:**
# MAGIC     - titular_facturacion â†’ interlocutor (por id_interlocutor = interlocutor_id)
# MAGIC     - interlocutor â†’ sociedad (por nif = NIF)
# MAGIC     - titular_facturacion â†’ atlocal (por id_local = locid)
# MAGIC 3.  **Filtro:** sociedad.grupo = 'Grupo Codere' (Grupo Codere vs Competencia)
# MAGIC 4.  **Transformación:**
# MAGIC     - DISTINCT por id_local_siebel
# MAGIC     - COALESCE(fin, '9999-12-31') para locales activos
# MAGIC 5.  **Carga (Overwrite):** `dv_silver_staging.ibm.punto_de_venta_red_propia`
# MAGIC 6.  **Framework:** dbx_library
# MAGIC
# MAGIC **Origen DTSX:** get_pdv_red_propia.dtsx

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType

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

# Source - Staging (dim_titular_facturacion, dim_interlocutor, sociedad)
BASE_SOURCE_CATALOG_STAGING = "silver_staging"
SOURCE_CATALOG_STAGING = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_STAGING, env=ENV)
SOURCE_SCHEMA_STAGING = "ibm"

# Source - Silver (atlocal)
BASE_SOURCE_CATALOG_SICCOD = "silver_ibm"
SOURCE_CATALOG_SICCOD = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_SICCOD, env=ENV)
SOURCE_SCHEMA_SICCOD = "siccod"

# Target
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "punto_de_venta_red_propia"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Tablas Origen
TITULAR_FAC_TABLE = f"{SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA_STAGING}.dim_titular_facturacion"
INTERLOCUTOR_TABLE = f"{SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA_STAGING}.dim_interlocutor"
SOCIEDAD_TABLE = f"{SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA_STAGING}.sociedad"
ATLOCAL_TABLE = f"{SOURCE_CATALOG_SICCOD}.{SOURCE_SCHEMA_SICCOD}.atlocal"

print(f"Origen titular_facturacion: {TITULAR_FAC_TABLE}")
print(f"Origen interlocutor: {INTERLOCUTOR_TABLE}")
print(f"Origen sociedad: {SOCIEDAD_TABLE}")
print(f"Origen atlocal: {ATLOCAL_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

schema = StructType([
    StructField("id_local_siebel", StringType(), True, metadata={"comment": "ID Siebel del punto de venta"}),
    StructField("fecha_desde", DateType(), True, metadata={"comment": "Fecha inicio vigencia red propia"}),
    StructField("fecha_hasta", DateType(), True, metadata={"comment": "Fecha fin vigencia (9999-12-31 si activo)"})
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
    tblproperties={"delta.enableChangeDataFeed": "true"}
)
print("Tabla verificada correctamente.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

print("Leyendo tablas origen...")
try:
    df_titular = spark.table(TITULAR_FAC_TABLE)
    print(f"Registros en titular_facturacion: {df_titular.count():,}")
    
    df_interlocutor = spark.table(INTERLOCUTOR_TABLE)
    print(f"Registros en interlocutor: {df_interlocutor.count():,}")
    
    df_sociedad = spark.table(SOCIEDAD_TABLE)
    print(f"Registros en sociedad: {df_sociedad.count():,}")
    
    df_atlocal = spark.table(ATLOCAL_TABLE)
    print(f"Registros en atlocal: {df_atlocal.count():,}")
    
except Exception as e:
    print(f"ERROR al leer tablas origen: {e}")
    raise

print("Aplicando joins...")
try:
    # Join 1: titular_facturacion + interlocutor (por interlocutor_id)
    df_joined = df_titular.alias("tf").join(
        df_interlocutor.alias("i"),
        F.col("tf.id_interlocutor") == F.col("i.id_interlocutor"),
        "inner"
    )
    print(f"Después de JOIN titular + interlocutor: {df_joined.count():,}")
    
    # Join 2: + sociedad (por NIF)
    df_joined = df_joined.join(
        df_sociedad.alias("s"),
        F.col("s.NIF") == F.col("i.dninif"),
        "inner"
    )
    print(f"Después de JOIN + sociedad: {df_joined.count():,}")
    
    # Join 3: + atlocal (por locid = id_local)
    df_joined = df_joined.join(
        df_atlocal.alias("pv"),
        F.col("pv.locid") == F.col("tf.id_local"),
        "inner"
    )
    print(f"Después de JOIN + atlocal: {df_joined.count():,}")
    
    # Filtro: grupo = 'Grupo Codere' (Grupo Codere vs Competencia)
    df_filtered = df_joined.filter(F.col("s.grupo") == "Grupo Codere")
    print(f"Después de filtrar grupo='Grupo Codere': {df_filtered.count():,}")
    
except Exception as e:
    print(f"ERROR en joins: {e}")
    raise

print("Seleccionando columnas finales...")
try:
    df_final = df_filtered.select(
        F.col("pv.crmlocid").cast("string").alias("id_local_siebel"),
        F.col("tf.inicio").cast("date").alias("fecha_desde"),
        F.coalesce(
            F.col("tf.fin"),
            F.lit("9999-12-31").cast("date")
        ).alias("fecha_hasta")
    ).distinct()
    
    count_final = df_final.count()
    print(f"Registros después de SELECT DISTINCT: {count_final:,}")
    
    # Validaciones
    nulos_siebel = df_final.filter(F.col("id_local_siebel").isNull()).count()
    print(f"Validación - Registros con id_local_siebel NULL: {nulos_siebel}")
    
    invalidas = df_final.filter(F.col("fecha_desde") > F.col("fecha_hasta")).count()
    print(f"Validación - Registros con fecha_desde > fecha_hasta: {invalidas}")
    
except Exception as e:
    print(f"ERROR en transformación final: {e}")
    raise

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
    
    # Verificación final
    df_verificacion = spark.table(TARGET_QUALIFIED)
    count_verificacion = df_verificacion.count()
    print(f"Registros en tabla destino: {count_verificacion:,}")
    
except Exception as e:
    print(f"âŒ ERROR en la carga: {e}")
    raise
