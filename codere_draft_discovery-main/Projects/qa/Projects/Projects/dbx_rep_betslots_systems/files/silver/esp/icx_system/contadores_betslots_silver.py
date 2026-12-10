# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql.types import StringType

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

BASE_SOURCE_CATALOG = "bronze_betslots_systems"
BASE_TARGET_CATALOG = "silver_betslots_systems"

SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
SOURCE_SCHEMA = "icx_system"
SOURCE_TABLE = "contadores"
TARGET_SCHEMA = "icx_system"
TARGET_TABLE = "contadores"

SOURCE_TABLE_FULL = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
TARGET_TABLE_FULL = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

PRIMARY_KEYS = ["PartitionKey", "RowKey", "Timestamp"]
INCREMENTAL_COLUMN = "Timestamp"
BUFFER_DAYS = 3

print(f"Entorno: {ENV} | Modo: {WRITE_MODE}")
print(f"Origen:  {SOURCE_TABLE_FULL}")
print(f"Destino: {TARGET_TABLE_FULL}")

# COMMAND ----------

if not spark.catalog.tableExists(SOURCE_TABLE_FULL):
    print(f"Tabla Bronze no existe: {SOURCE_TABLE_FULL}")
    dbutils.notebook.exit(f"ERROR: Tabla Bronze {SOURCE_TABLE_FULL} no encontrada")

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

df_bronze = spark.sql(query)
row_count = df_bronze.count()
print(f"Registros leidos de Bronze: {row_count:,}")

if row_count == 0:
    print("Sin datos nuevos. Fin del proceso.")
    dbutils.notebook.exit("NO_NEW_DATA")

# COMMAND ----------

# TRIM a todas las columnas STRING (excepto metadatos bronze)
columnas_excluir_trim = ["fecha_carga"]
df_transformed = df_bronze
for field in df_bronze.schema.fields:
    if isinstance(field.dataType, StringType) and field.name not in columnas_excluir_trim:
        df_transformed = df_transformed.withColumn(field.name, F.trim(F.col(field.name)))

# Cast columnas contadores STRING -> INT
cols_cast_int = [
    "E_Bill_1000", "E_Bill_2000", "E_Bill_500", "E_Bill_5000",
    "E_Mon_10", "E_Mon_100", "E_Mon_20", "E_Mon_200", "E_Mon_50",
    "S_Bill_1000", "S_Bill_2000", "S_Bill_500", "S_Bill_5000",
    "S_Mon_10", "S_Mon_100", "S_Mon_20", "S_Mon_200", "S_Mon_50",
    "R_Parcial_Ent", "R_Parcial_Sal", "R_total___ent", "R_total___sal",
]
for col_name in cols_cast_int:
    if col_name in df_transformed.columns:
        df_transformed = df_transformed.withColumn(col_name, F.col(col_name).cast("int"))

# Cast columnas sesion/juego INTEGER -> BIGINT
cols_cast_bigint = ["Tot_Partidas1A", "Tot_Partidas2A", "Tot_Partidas3A",
                    "InSession", "Credits", "CreditsPlayed", "CreditsWon",
                    "GamesPlayed", "GamesWon"]
for col_name in cols_cast_bigint:
    if col_name in df_transformed.columns:
        df_transformed = df_transformed.withColumn(col_name, F.col(col_name).cast("bigint"))

# Eliminar metadatos bronze y añadir timestamp silver
df_silver = df_transformed.drop("fecha_carga", "fichero_origen") \
    .withColumn("silver_ingestion_timestamp", F.current_timestamp())

print(f"Columnas Silver: {len(df_silver.columns)}")

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_silver.schema,
    cluster_by=["PartitionKey", "RowKey"],
)

if WRITE_MODE == "full_schema" or not spark.catalog.tableExists(TARGET_TABLE_FULL):
    result: WriteResult = overwrite_table_schema(
        df=df_silver,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
    )
elif WRITE_MODE == "full":
    result: WriteResult = overwrite_table(
        df=df_silver,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
    )
else:
    result: WriteResult = upsert_to_table(
        spark=spark,
        df=df_silver,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        primary_keys=PRIMARY_KEYS,
    )

print(result)
print(f"Completado: {row_count:,} registros -> {TARGET_TABLE_FULL}")
