# Databricks notebook source
# MAGIC %md
# MAGIC # fct_taxes_esp - Tasas por Local
# MAGIC
# MAGIC **Query original:** `informe7_1` &nbsp;|&nbsp; **Tabla Gold:** `fact_taxes_esp`
# MAGIC
# MAGIC Este informe extrae las tasas por local para los años 2023, 2024 y 2025.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - dv_silver_staging.ibm.costes_gastos_generales_ccaa
# MAGIC - dv_silver_staging.ibm.dim_punto_de_venta
# MAGIC
# MAGIC ## Destino
# MAGIC - dv_gold_products.slots.fct_taxes_esp

# COMMAND ----------

import pyspark.sql.functions as F
from datetime import datetime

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

# Parámetros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
ENV = dbutils.widgets.get("ENV")

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_taxes_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 7.1 ...")
try:
    query = f"""
    SELECT DISTINCT
        a.id_local AS partner_id,
        a.tasa AS tax,
        a.desde AS tax_start_date,
        a.hasta AS tax_end_date
    FROM (
        SELECT DISTINCT
            PDV.ID_LOCAL,
            CONCAT(CAST(YEAR(desde) AS STRING), '/', LPAD(CAST(MONTH(desde) AS STRING), 2, '0')) AS desde,
            CONCAT(CAST(YEAR(hasta) AS STRING), '/', LPAD(CAST(MONTH(hasta) AS STRING), 2, '0')) AS hasta,
            SUM(CASE WHEN tipo = 'Tasa' THEN importe ELSE 0 END) AS tasa,
            CONCAT(CAST(COS.id_delegacion AS STRING), '#', CAST(id_comunidad AS STRING)) AS ug_cca
        FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.costes_gastos_generales_ccaa COS
        INNER JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_punto_de_venta PDV
            ON COS.id_delegacion = PDV.id_delegacion
           AND COS.id_comunidad = PDV.id_siccod_ccaa
        WHERE id_tipo_maquina = 1
          AND PDV.ID_LOCAL > 0
          AND canal_de_negocio IN ('HOSTELERIA', 'HOTELES', 'OTROS')
        GROUP BY PDV.ID_LOCAL, COS.id_delegacion, id_comunidad, desde, hasta
    ) AS a
    WHERE CAST(SUBSTRING(desde, 1, 4) AS INT) >= 2023
    """
    
    df_final = spark.sql(query)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

# COMMAND ----------

df_final.display()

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

print(f"✅ {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación Final

# COMMAND ----------

print("🔍 Validando datos guardados...")
print("-" * 60)
df_validacion = spark.table(target_full)
print(f"Total registros en tabla: {df_validacion.count():,}")
print(f"Columnas: {len(df_validacion.columns)}")
df_validacion.printSchema()
df_validacion.display()
print("\n✅ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "partner_id":       "Local ID in SICCOD",
    "tax":              "Tax amount for the local for the period (sum of Tax-type costs)",
    "tax_start_date":   "Start month of the tax period (format YYYY/MM)",
    "tax_end_date":     "End month of the tax period (format YYYY/MM)",
    "update_date":      "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
