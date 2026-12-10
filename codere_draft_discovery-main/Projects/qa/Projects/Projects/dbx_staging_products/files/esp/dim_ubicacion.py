# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_ubicacion (Staging)
# MAGIC
# MAGIC Este notebook replica la lógica del paquete SSIS `DatosMaestros.dtsx` para la tabla `dim_ubicacion`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `siccod.htsitmaq` (Silver Layer).
# MAGIC 2.  **Filtro:** Registros donde `almid` es NULL y `locid` NO es NULL.
# MAGIC 3.  **Registro Dummy:** Se añade un registro artificial (0, 0, 0) que representa "Desconocido/Sin Asignar".
# MAGIC 4.  **Mapeo:** Renombrado de columnas según especificación.
# MAGIC 5.  **Columna Audit:** Se añade `fcreacion` (timestamp actual).
# MAGIC 6.  **Destino:** `dim_ubicacion` (Modo Overwrite/Truncate).

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, DateType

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
SOURCE_TABLE = "htsitmaq"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_ubicacion"

# Setup logger and config

# Referencias completas
source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen: {source_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura y Transformación

# COMMAND ----------

print("Leyendo tabla origen...")
try:
    df_source = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE
    )
except Exception as e:
    print(f"Error leyendo la tabla origen {source_full}: {e}")
    raise e

# COMMAND ----------

print("Aplicando transformaciones...")
try:
    # 2.1 Aplicar Filtros (Conditional Split del SSIS)
    # Condición: ISNULL(almid) && !ISNULL(locid)
    df_filtered = df_source.filter(F.col("almid").isNull() & F.col("locid").isNotNull())

    # 2.2 Selección y Mapeo de Columnas (DF Principal)
    # idsitmaq -> ubilomaid
    # locid -> id_local
    # maqid -> id_maquina
    # hueid -> id_hueco
    # fechaentrada -> fecha_instalacion
    # fechasalida -> fecha_retirada
    df_mapped = df_filtered.select(
        F.col("idsitmaq").alias("ubilomaid"),
        F.col("locid").alias("id_local"),
        F.col("maqid").alias("id_maquina"),
        F.col("hueid").alias("id_hueco"),
        F.col("fechaentrada").alias("fecha_instalacion"),
        F.col("fechasalida").alias("fecha_retirada")
    ).withColumn("fcreacion", F.current_timestamp())

    # 2.2b Calcular fecha_instalacion_registro (lógica v_Dim_Ubicacion de BI)
    # Si existe otro registro de la misma máquina cuya fecha_retirada = esta.fecha_instalacion
    # (transición consecutiva), la fecha efectiva de inicio es fecha_instalacion + 1 día.
    # Se usa left_semi para que no se generen duplicados si hay múltiples predecesores.
    df_predecessor_ids = df_mapped.alias("a").join(
        df_mapped.select("id_maquina", "fecha_retirada").alias("b"),
        (F.col("a.id_maquina") == F.col("b.id_maquina")) &
        (F.col("a.fecha_instalacion") == F.col("b.fecha_retirada")),
        "left_semi"
    ).select(F.col("ubilomaid")).withColumn("_has_predecessor", F.lit(True))

    df_mapped = df_mapped.join(df_predecessor_ids, on="ubilomaid", how="left").withColumn(
        "fecha_instalacion_registro",
        F.when(
            F.col("_has_predecessor").isNotNull(),
            F.date_add(F.col("fecha_instalacion"), 1)
        ).otherwise(F.col("fecha_instalacion"))
    ).drop("_has_predecessor")

    # 2.3 Crear Registro Dummy (SSIS: "Crear ID 0")
    # Valores: idsitmaq=0, locid=0, maqid=0. Resto NULL.
    df_dummy = spark.range(1).select(
        F.lit(0).cast(IntegerType()).alias("ubilomaid"),
        F.lit(0).cast(IntegerType()).alias("id_local"),
        F.lit(0).cast(IntegerType()).alias("id_maquina"),
        F.lit(None).cast(IntegerType()).alias("id_hueco"),
        F.lit(None).cast(DateType()).alias("fecha_instalacion"),
        F.lit(None).cast(DateType()).alias("fecha_retirada"),
        F.lit(None).cast(DateType()).alias("fecha_instalacion_registro"),
        F.current_timestamp().alias("fcreacion")
    )

    # Unir el registro dummy con los datos procesados
    df_final = df_mapped.unionByName(df_dummy)
    
    record_count = df_final.count()
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_final.schema,
)

print(f"Tabla destino verificada: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write - Full Load (Overwrite)

# COMMAND ----------

print(f"Escribiendo en destino (overwrite): {target_full}")

result = overwrite_table(
    df=df_final,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    writer_options={"overwriteSchema": "true"}
)

print(f"âœ… {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")
