# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_delegacion (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la dimensión `dim_delegacion` replicando la lógica del paquete SSIS `DatosMaestros.dtsx`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:**
# MAGIC     *   Principal: `siccod.xtunigestion` (Silver Layer) - Se consume como subquery ordenada por `feccrereg DESC`.
# MAGIC     *   Apoyo: `siccod.xtuniorganizacion` (Silver Layer) - Para obtener la descripción de la unidad organizativa.
# MAGIC 2.  **Transformación:**
# MAGIC     *   **Unidad Organizativa:** LEFT JOIN con `xtuniorganizacion` (`t.uorid = xtuniorganizacion.uorid`).
# MAGIC     *   **Tipo:** Lógica CASE (`O` -> Organizativa, ELSE -> Administrativa).
# MAGIC     *   **Mapeo:** Directo según especificación SSIS.
# MAGIC 3.  **Carga (Snapshot):**
# MAGIC     *   **Overwrite:** Carga completa en cada ejecución (Tipo 1).
# MAGIC 4.  **Destino:** `ibm.dim_delegacion`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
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
SOURCE_TABLE_UNIGESTION = "xtunigestion"
SOURCE_TABLE_UNIORGANIZACION = "xtuniorganizacion"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_delegacion"

# Setup logger and config

source_unigestion_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE_UNIGESTION}"
source_uniorganizacion_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE_UNIORGANIZACION}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen Principal: {source_unigestion_full}")
print(f"Origen Apoyo: {source_uniorganizacion_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# 1. Leer datos origen
try:
    print("Leyendo tablas origen...")
    # Lectura de xtunigestion y aplicación de ordenamiento (simulando subquery)
    # Query SSIS: (SELECT * FROM xtunigestion ORDER BY feccrereg DESC) t
    df_xtunigestion = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE_UNIGESTION
    ).orderBy(F.col("feccrereg").desc()).alias("t")
    
    # Lectura de xtuniorganizacion
    df_xtuniorganizacion = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE_UNIORGANIZACION
    ).alias("o")
    
except Exception as e:
    print(f"Error leyendo tablas origen: {e}")
    raise e

# COMMAND ----------

# 2. Lógica de Transformación
try:
    print("Iniciando transformaciones...")

    # 2.1 Join con XTUNIORGANIZACION para obtener unidad_organizativa
    # t.uorid = xtuniorganizacion.uorid
    df_joined = df_xtunigestion.join(
        df_xtuniorganizacion,
        F.col("t.uorid") == F.col("o.uorid"),
        "left"
    )

    # 2.2 Mapeo y Cálculos
    df_final = df_joined.select(
        F.col("t.ugeid").cast("int").alias("id_delegacion"),
        
        # Unidad Organizativa desde tabla de apoyo
        F.col("o.uordescri").alias("unidad_organizativa"),
        
        # Tipo (CASE t.ugetipo WHEN 'O' THEN 'Organizativa' ELSE 'Administrativa' END)
        F.when(F.col("t.ugetipo") == "O", "Organizativa")
         .otherwise("Administrativa").alias("tipo"),
         
        F.col("t.ugedescri").alias("delegacion"),
        F.col("t.ugefecini").cast("date").alias("inicio_actividad"),
        F.col("t.ugefecfin").cast("date").alias("fin_actividad"),
        F.col("t.ccostid").cast("int").alias("id_centro_coste"),
        F.col("t.ugeofiven").alias("oficina_ventas"),
        
        # Nota: Se usa crmugeid según especificación. Verificar si en origen es cmugeid.
        F.col("t.crmugeid").alias("id_delegacion_siebel"),
        
        F.col("t.ugecodsap").alias("codigo_sap"),
        F.col("t.ugetelef").alias("telefono"),
        F.col("t.ugeobligaficha").alias("ficha_negociacion"),
        F.col("t.ugeareageo").alias("area_geografica"),
        F.col("t.swsolasnef").alias("solicita_asnef"),
        F.col("t.destmailasnef").alias("calificador_asneg"),
        F.col("t.swvalanexo").alias("envia_gpn"),
        F.col("t.ugecompar").alias("locales_compartidos"),
        F.col("t.ugectrdif").alias("control_diferencias_recaudacion"),
        F.col("t.swaadd").alias("gestiona_aadd"),
        F.col("t.swretribvariable").alias("retribucion_variable"),
        F.col("t.swinterconexionb").alias("interconexion_maquina_b"),
        F.col("t.swrecaudamovil").alias("recaudable"),
        F.col("t.swautocuadre").alias("autocuadre"),
        
        F.current_timestamp().alias("fcreacion")
    )
    
except Exception as e:
    print(f"Error en transformaciones: {e}")
    raise e

# COMMAND ----------

# 3. Escritura en Destino
try:
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_final.schema,
    )
    
    print(f"Escribiendo en {target_full} (Mode: Overwrite)...")
    
    result = overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"âœ… {result}")
    print("âœ… Carga completada exitosamente.")
except Exception as e:
    print(f"Error escribiendo en destino: {e}")
    raise e
