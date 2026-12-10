# Databricks notebook source
# MAGIC %md
# MAGIC # param_tipos_contadores - Silver

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

import pyspark.sql.functions as F

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.logging import get_logger
from dbx_library.readers import read_catalog
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table, WriteResult

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# Parametros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])

ENV = dbutils.widgets.get("ENV")

metrics = []

# Configuracion - Source (Bronze)
SOURCE_BASE_CATALOG = "bronze_betslots_systems"
SOURCE_CATALOG = get_catalog_name(base_catalog=SOURCE_BASE_CATALOG, env=ENV)
SOURCE_SCHEMA = "betslots"
SOURCE_TABLE = "param_tipos_contadores"

# Configuracion - Target (Silver)
TARGET_BASE_CATALOG = "silver_betslots_systems"
TARGET_CATALOG = get_catalog_name(base_catalog=TARGET_BASE_CATALOG, env=ENV)
TARGET_SCHEMA = "betslots"
TARGET_TABLE = "param_tipos_contadores"

print(f"Origen: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}")
print(f"Destino: {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Bronze

# COMMAND ----------

df = read_catalog(
    spark=spark,
    catalog_name=SOURCE_CATALOG,
    schema_name=SOURCE_SCHEMA,
    table_name=SOURCE_TABLE,
)

row_count = df.count()
print(f"Registros leidos desde Bronze: {row_count:,}")

if row_count == 0:
    print("Sin datos en Bronze. Fin del proceso.")
    dbutils.notebook.exit("NO_DATA_IN_BRONZE")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply Silver transformations

# COMMAND ----------

# Aplicar transformaciones Silver (trim + metadatos)
string_columns = [field.name for field in df.schema.fields if field.dataType.typeName() == "string"]

df_silver = df
for col_name in string_columns:
    df_silver = df_silver.withColumn(col_name, F.trim(F.col(col_name)))

# Añadir timestamp de Silver
df_silver = df_silver.withColumn("silver_ingestion_timestamp", F.current_timestamp())

print(f"Registros procesados con transformaciones Silver: {row_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_silver.schema,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to target

# COMMAND ----------

# Para parámetros usamos OVERWRITE (son tablas de referencia)
result: WriteResult = overwrite_table(
    df=df_silver,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    writer_options={
        "mergeSchema": "true",
        "overwriteSchema": "true",
    }
)

metrics.append(result)
print(result)

# COMMAND ----------

# MAGIC %md
# MAGIC # Send metrics

# COMMAND ----------

print(f"OK - Tabla {TARGET_TABLE} cargada correctamente (overwrite)")