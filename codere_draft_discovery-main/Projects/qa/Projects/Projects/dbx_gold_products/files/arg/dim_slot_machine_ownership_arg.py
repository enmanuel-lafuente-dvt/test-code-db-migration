# Databricks notebook source

# MAGIC %md
# MAGIC # dim_slot_machine_ownership_arg
# MAGIC
# MAGIC ETL para la carga de informacion de propiedad/contratacion de maquinas Argentina.
# MAGIC Lee del CSV arg_dataset_4 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/arg/retail_data/master_data/arg_dataset_4.csv`
# MAGIC - **Destino:** `dv_gold_products.slots.dim_slot_machine_ownership_arg`
# MAGIC - **PK:** `slot_id, hall_id`
# MAGIC - **Modo:** MERGE (upsert por PK)

# COMMAND ----------

import re
from dbx_library import init_framework
from dbx_library.catalog import ensure_table, ensure_schema
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

SOURCE_PATH = "/Volumes/dv_landing_area/arg/retail_data/master_data/arg_dataset_4.csv"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_slot_machine_ownership_arg"

PK = ["slot_id", "hall_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura

# COMMAND ----------

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("sep", ";")
    .option("inferSchema", "true")
    .option("encoding", "UTF-8")
    .load(SOURCE_PATH)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformacion

# COMMAND ----------

def clean_column_name(name: str) -> str:
    """Limpia nombres de columnas: minusculas, sin acentos ni caracteres especiales."""
    name = name.lower().strip()
    name = re.sub(r"[\s,;:{}()\[\]\n\t=/%-]+", "_", name)
    name = (
        name.replace("ó", "o").replace("á", "a").replace("é", "e")
        .replace("í", "i").replace("ú", "u").replace("ñ", "n")
    )
    name = re.sub(r"[^a-z0-9_]", "", name)
    name = re.sub(r"_+", "_", name).strip("_")
    return name

for c in df.columns:
    df = df.withColumnRenamed(c, clean_column_name(c))

# Renombrar a nombres de negocio
rename_map = {
    "sala":         "hall_name",
    "slot_id":      "slot_id",
    "hall_id":      "hall_id",
    "fabricante":   "manufacturer",
    "owned_leased": "contratacion",
    "juego":        "game",
    "monthly_cost": "monthly_cost",
    "tax":          "prcntg_tax_payment",
    "start_date":   "start_date",
    "end_date":     "end_date",
}

for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# Trim de todas las columnas STRING (el CSV trae valores con espacios al final,
# especialmente en slot_id que forma parte de la PK del MERGE).
for f in df.schema.fields:
    if isinstance(f.dataType, StringType):
        df = df.withColumn(f.name, F.trim(F.col(f.name)))

# COMMAND ----------

# Parsear fechas: 'Ene-19' -> 2019-01-01
def parse_mes_ano(colname):
    mes_abr = F.substring(colname, 1, 3)
    anyo2 = F.substring(colname, 5, 2)
    anyo4 = F.concat(F.lit("20"), anyo2)
    mes_num = (
        F.when(mes_abr == "Ene", "01").when(mes_abr == "Feb", "02")
        .when(mes_abr == "Mar", "03").when(mes_abr == "Abr", "04")
        .when(mes_abr == "May", "05").when(mes_abr == "Jun", "06")
        .when(mes_abr == "Jul", "07").when(mes_abr == "Ago", "08")
        .when(mes_abr == "Sep", "09").when(mes_abr == "Oct", "10")
        .when(mes_abr == "Nov", "11").when(mes_abr == "Dic", "12")
    )
    fecha_str = F.concat_ws("-", anyo4, mes_num, F.lit("01"))
    return F.to_date(fecha_str, "yyyy-MM-dd")

df = df.withColumn("start_date",
    F.when(F.col("start_date").isNotNull(), parse_mes_ano("start_date"))
    .otherwise(F.lit(None).cast("date"))
)

df = df.withColumn("end_date",
    F.when(F.col("end_date").startswith("Indeterminado"), F.lit(None).cast("date"))
    .when(F.col("end_date").isNotNull(), parse_mes_ano("end_date"))
    .otherwise(F.lit(None).cast("date"))
)

# COMMAND ----------

# Columnas tecnicas
df = (
    df
    .withColumn("cod_country", F.lit("ARG"))
    .withColumn("id_slot_machine_ownership",
        F.row_number().over(Window.orderBy(F.monotonically_increasing_id())))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||",
            F.coalesce(F.col("cod_country").cast("string"), F.lit("NULL")),
            F.coalesce(F.col("slot_id").cast("string"), F.lit("NULL")),
            F.coalesce(F.col("hall_id").cast("string"), F.lit("NULL")),
        ), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escritura

# COMMAND ----------

ensure_schema(spark, TARGET_CATALOG, TARGET_SCHEMA)

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df.schema,
    schema_evolution=True,
)

upsert_to_table(
    spark=spark,
    df=df,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    primary_keys=PK,
    exclude_update_columns=["insert_date"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen

# COMMAND ----------

count = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}").count()
print(f"{TARGET_TABLE}: {count:,} registros")
