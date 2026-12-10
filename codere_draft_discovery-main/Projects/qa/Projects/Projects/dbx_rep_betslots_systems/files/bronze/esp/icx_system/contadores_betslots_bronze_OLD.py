# Databricks notebook source
import pyspark.sql.functions as F

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table, overwrite_table_schema, upsert_to_table, WriteResult

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
dbutils.widgets.dropdown("WRITE_MODE", "incremental", ["incremental", "full", "full_schema"])

ENV = dbutils.widgets.get("ENV")
WRITE_MODE = dbutils.widgets.get("WRITE_MODE")

SOURCE_CATALOG = "lhf_rep_interconexion_esp"
SOURCE_TABLE_FULL = f"{SOURCE_CATALOG}.dbo.contadores"

BASE_TARGET_CATALOG = "bronze_betslots_systems"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "icx_system"
TARGET_TABLE = "contadores_OLD"
TARGET_TABLE_FULL = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

PRIMARY_KEYS = ["PartitionKey", "RowKey", "Timestamp"]
INCREMENTAL_COLUMN = "Timestamp"
BUFFER_DAYS = 3

print(f"Entorno: {ENV} | Modo: {WRITE_MODE}")
print(f"Origen:  {SOURCE_TABLE_FULL}")
print(f"Destino: {TARGET_TABLE_FULL}")

# COMMAND ----------

# Checkpoint incremental: MAX(Timestamp) en destino - buffer
last_ts = None
if WRITE_MODE == "incremental" and spark.catalog.tableExists(TARGET_TABLE_FULL):
    result = spark.sql(f"SELECT MAX({INCREMENTAL_COLUMN}) AS last_ts FROM {TARGET_TABLE_FULL}").collect()[0][0]
    if result is not None:
        last_ts = result
        print(f"Checkpoint: {last_ts} (buffer -{BUFFER_DAYS} días)")
    else:
        print("Tabla destino vacía → carga inicial completa")
else:
    print("Carga FULL (sin checkpoint)")

# COMMAND ----------

if last_ts and WRITE_MODE == "incremental":
    last_ts_str = last_ts.strftime("%Y-%m-%d %H:%M:%S") if hasattr(last_ts, "strftime") else str(last_ts)[:19]
    query = f"SELECT * FROM {SOURCE_TABLE_FULL} WHERE {INCREMENTAL_COLUMN} >= DATEADD(day, -{BUFFER_DAYS}, '{last_ts_str}')"
else:
    query = f"SELECT * FROM {SOURCE_TABLE_FULL}"

print(f"Query: {query}")

df = spark.sql(query)
df = df.withColumn("fecha_carga", F.current_timestamp())

row_count = df.count()
print(f"Registros leidos: {row_count:,} | Columnas: {len(df.columns)}")

if row_count == 0:
    print("Sin datos nuevos. Fin del proceso.")
    dbutils.notebook.exit("NO_NEW_DATA")

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df.schema,
    cluster_by=["PartitionKey", "RowKey"],
)

if WRITE_MODE == "full_schema" or not spark.catalog.tableExists(TARGET_TABLE_FULL):
    result: WriteResult = overwrite_table_schema(
        df=df,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
    )
elif WRITE_MODE == "full":
    result: WriteResult = overwrite_table(
        df=df,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
    )
else:
    result: WriteResult = upsert_to_table(
        spark=spark,
        df=df,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        primary_keys=PRIMARY_KEYS,
    )

print(result)
print(f"Completado: {row_count:,} registros -> {TARGET_TABLE_FULL}")
