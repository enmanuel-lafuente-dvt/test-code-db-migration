# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de estados_maquina (Staging/Gold)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla maestra `estados_maquina`.
# MAGIC
# MAGIC **Contexto SSIS:**
# MAGIC *   Paquete: `DatosMaestros.dtsx`
# MAGIC *   Flujo: `STG ESTADOS_MAQUINA` -> `Carga estados máquina`
# MAGIC *   Origen: `informix.xtestadosmaq`
# MAGIC *   Destino: `dbo.estados_maquina`
# MAGIC *   Lógica: Truncate + Insert (Carga completa).
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_ibm.siccod.xtestadosmaq` (Silver Layer).
# MAGIC 2.  **Transformación:**
# MAGIC     *   Mapeo 1:1 de columnas.
# MAGIC     *   Renombrado de campos según destino SSIS.
# MAGIC     *   Limpieza estándar (Trim).
# MAGIC 3.  **Carga (Tipo 1):**
# MAGIC     *   **Overwrite:** Se reemplaza todo el contenido de la tabla destino.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.estados_maquina`.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
from dbx_library.params import get_env
ENV = get_env()

source_catalog = get_catalog_name(base_catalog="silver_ibm", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

source_schema = "siccod"
target_schema = "ibm"

source_table = f"{source_catalog}.{source_schema}.xtestadosmaq"
target_table = f"{target_catalog}.{target_schema}.estados_maquina"

print(f"Origen: {source_table}")
print(f"Destino: {target_table}")

# COMMAND ----------

# 1. Leer datos origen
try:
    df_src = read_catalog(spark, source_catalog, "siccod", "xtestadosmaq")
except Exception as e:
    print(f"Error leyendo tabla origen {source_table}: {e}")
    raise e

# COMMAND ----------

# 2. Lógica de Transformación
try:
    print("Iniciando transformaciones...")

    # 2.1 Selección y Renombrado (Mapping SSIS)
    # esmid -> id_estado
    # esmcodigo -> codigo_estado
    # esmdescri -> descripcion
    df_transformed = df_src.select(
        F.col("esmid").cast("int").alias("id_estado"),
        F.col("esmcodigo").alias("codigo_estado"),
        F.col("esmdescri").alias("descripcion")
    )

    # 2.2 Limpieza (Trim strings)
    for f in df_transformed.schema.fields:
        if f.dataType.simpleString() == "string":
            df_transformed = df_transformed.withColumn(f.name, F.trim(F.col(f.name)))

    # 2.3 Columnas de Auditoría
    df_final = df_transformed \
        .withColumn("source_system", F.lit("informix")) \
        .withColumn("fcreacion", F.current_timestamp()) \
        .withColumn("fmodificacion", F.current_timestamp())

    # 3. Carga (Overwrite - Full Load)
    # SSIS hace Truncate + Insert, replicamos con Overwrite
    print(f"Ejecutando OVERWRITE en {target_table}...")
    
    ensure_table(spark, target_catalog, "ibm", "estados_maquina", schema=df_final.schema)
    result = overwrite_table(
        df_final,
        target_catalog,
        "ibm",
        "estados_maquina",
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"Carga completada exitosamente en {target_table}.")

except Exception as e:
    print(f"ERROR CRÍTICO en {target_table}: {str(e)}")
    raise e
