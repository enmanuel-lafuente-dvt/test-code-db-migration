# Databricks notebook source
# MAGIC %md
# MAGIC # Staging — dim_slot_machine_ownership_ury
# MAGIC
# MAGIC Dimensión de Propiedad/Contratación de Máquinas Uruguay.
# MAGIC Carga información de ownership de máquinas (owned/leased) desde CSV a Delta Lake.
# MAGIC
# MAGIC **Fuente:** `/Volumes/dv_landing_area/uru/retail_data/master_data/ury_dataset_4.csv`
# MAGIC
# MAGIC **Estrategia de carga:**
# MAGIC | Parámetro | Valor |
# MAGIC |-----------|-------|
# MAGIC | `write_mode` primera carga | `full` |
# MAGIC | `write_mode` carga posterior | `incremental` |
# MAGIC | `primary_keys` | `id_slot`, `hall_id` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

import re
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import ensure_table
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

spark = get_spark()

init_framework()
context = ctx_context.get()

SOURCE_PATH = f"/Volumes/{context.env_short}_landing_area/uru/retail_data/master_data/ury_dataset_4.csv"
COD_COUNTRY = "URY"

target_catalog = context.target_catalog_name
target_schema = context.task.target_schema_name
target_table = context.task.target_table_name
target = f"{target_catalog}.{target_schema}.{target_table}"

print("=" * 65)
print("  dim_slot_machine_ownership_ury")
print("=" * 65)
print(f"  ENV          : {context.job.env}")
print(f"  Source       : {SOURCE_PATH}")
print(f"  Target       : {target}")
print("=" * 65)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Configuración de transformación

# COMMAND ----------

RENAME_MAP = {
    "sala": "hall_name",
    "slot_id": "id_slot",
    "hall_id": "hall_id",
    "fabricante": "manufacturer",
    "owned_leased": "ownership_type",
    "juego": "game",
    "monthly_cost": "monthly_cost",
    "tax": "tax_percentage",
    "start_date": "start_date",
    "end_date": "end_date",
}

HASH_COLUMNS = [
    "cod_country",
    "id_slot",
    "hall_id",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Funciones de transformación

# COMMAND ----------

def clean_column_name(name: str) -> str:
    """Limpia nombres de columnas: minúsculas, sin acentos ni caracteres especiales."""
    name = name.lower().strip()
    name = re.sub(r"[\s,;:{}()\[\]\n\t=/%-]+", "_", name)
    name = (
        name.replace("ó", "o")
        .replace("á", "a")
        .replace("é", "e")
        .replace("í", "i")
        .replace("ú", "u")
        .replace("ñ", "n")
    )
    name = re.sub(r"[^a-z0-9_]", "", name)
    name = re.sub(r"_+", "_", name).strip("_")
    return name


def read_source_csv(spark, path: str) -> DataFrame:
    """Lee el CSV fuente con la configuración correcta."""
    return (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("sep", ";")
        .option("inferSchema", "false")
        .load(path)
    )


def clean_column_names(df: DataFrame) -> DataFrame:
    """Aplica limpieza a todos los nombres de columnas."""
    for col_name in df.columns:
        df = df.withColumnRenamed(col_name, clean_column_name(col_name))
    return df


def rename_columns(df: DataFrame, rename_map: dict) -> DataFrame:
    """Renombra columnas según el mapeo proporcionado."""
    for old_name, new_name in rename_map.items():
        if old_name in df.columns:
            df = df.withColumnRenamed(old_name, new_name)
    return df


def parse_mes_ano(colname):
    """Convierte formato 'feb-24' / 'Ene-19' a date 2024-02-01."""
    mes_abr = F.upper(F.substring(colname, 1, 3))
    anyo2 = F.substring(colname, 5, 2)
    anyo4 = F.concat(F.lit("20"), anyo2)

    mes_num = (
        F.when(mes_abr == "ENE", "01")
        .when(mes_abr == "FEB", "02")
        .when(mes_abr == "MAR", "03")
        .when(mes_abr == "ABR", "04")
        .when(mes_abr == "MAY", "05")
        .when(mes_abr == "JUN", "06")
        .when(mes_abr == "JUL", "07")
        .when(mes_abr == "AGO", "08")
        .when(mes_abr == "SEP", "09")
        .when(mes_abr == "OCT", "10")
        .when(mes_abr == "NOV", "11")
        .when(mes_abr == "DIC", "12")
    )

    fecha_str = F.concat_ws("-", anyo4, mes_num, F.lit("01"))
    return F.to_date(fecha_str, "yyyy-MM-dd")


def parse_date_columns(df: DataFrame) -> DataFrame:
    """Parsea columnas de fecha start_date y end_date."""
    df = df.withColumn(
        "start_date",
        F.when(F.col("start_date").isNotNull(), parse_mes_ano("start_date"))
        .otherwise(F.lit(None).cast("date"))
    )

    df = df.withColumn(
        "end_date",
        F.when(F.col("end_date").startswith("Indeterminado"), F.lit(None).cast("date"))
        .when(F.col("end_date").isNotNull(), parse_mes_ano("end_date"))
        .otherwise(F.lit(None).cast("date"))
    )

    return df


def trim_string_values(df: DataFrame) -> DataFrame:
    """Aplica trim a todas las columnas string."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, F.trim(F.col(field.name)))
    return df


def add_technical_columns(df: DataFrame, cod_country: str) -> DataFrame:
    """Añade columnas técnicas: cod_country, timestamps, hash_code, id_slot_machine_ownership."""
    df = (
        df
        .withColumn("cod_country", F.lit(cod_country))
        .withColumn("insert_date", F.current_timestamp())
        .withColumn("update_date", F.current_timestamp())
    )

    hash_cols_available = [c for c in HASH_COLUMNS if c in df.columns]
    df = df.withColumn(
        "hash_code",
        F.sha2(
            F.concat_ws(
                "||",
                *[F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in hash_cols_available]
            ),
            256
        )
    )

    df = df.withColumn(
        "id_slot_machine_ownership",
        F.row_number().over(Window.orderBy(F.monotonically_increasing_id()))
    )

    return df


# def get_master_lookup(spark) -> DataFrame:
#     """
#     Lookup en el maestro de máquinas para resolver id_slot a partir de operation_id.
#     Desempate: start_date más reciente; en empate, LENGTH(id_slot) mayor.
#     """
#     master_table = f"{target_catalog}.{target_schema}.dim_slot_machine_ury"
#     window = Window.partitionBy("operation_id").orderBy(
#         F.col("start_date").desc_nulls_last(),
#         F.length("id_slot").desc(),
#     )
#     return (
#         spark.table(master_table)
#         .filter(F.col("operation_id").isNotNull())
#         .select("operation_id", "id_slot", "start_date")
#         .withColumn("_rn", F.row_number().over(window))
#         .filter(F.col("_rn") == 1)
#         .select("operation_id", "id_slot")
#     )
#
#
# def enrich_with_master_id_slot(df: DataFrame, spark) -> DataFrame:
#     """LEFT JOIN con el maestro para añadir id_slot. Si no matchea → id_slot=NULL."""
#     return df.join(get_master_lookup(spark), on="operation_id", how="left")


def transform(df: DataFrame, spark) -> DataFrame:
    """Pipeline completo de transformación."""
    df = clean_column_names(df)
    df = rename_columns(df, RENAME_MAP)
    df = trim_string_values(df)
    df = df.withColumn("ownership_type", F.upper(F.col("ownership_type")))
    df = parse_date_columns(df)
    # df = enrich_with_master_id_slot(df, spark)  # Lookup desactivado — id_slot viene directo del CSV
    df = add_technical_columns(df, COD_COUNTRY)
    df = df.dropDuplicates(context.task.primary_keys)
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Lectura y transformación

# COMMAND ----------

try:
    dbutils.fs.ls(SOURCE_PATH)
except Exception:
    print(f"No se encontró el fichero: {SOURCE_PATH}")
    dbutils.notebook.exit("SIN_FICHERO")

df_raw = read_source_csv(spark, SOURCE_PATH)
raw_count = df_raw.count()
print(f"Registros leídos: {raw_count}")

if raw_count == 0:
    print("No hay registros en el archivo fuente. Proceso finalizado.")
    dbutils.notebook.exit("SIN_DATOS")

df = transform(df_raw, spark)

# no_match_count = df.filter(F.col("id_slot").isNull()).count()
# if no_match_count > 0:
#     print(f"[WARN] {no_match_count} registros sin match en el maestro "
#           f"(id_slot=NULL). Revisar operation_id en CSV.")

print(f"Registros transformados: {df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Escritura en destino

# COMMAND ----------

if context.task.write_mode == "full":
    spark.sql(f"DROP TABLE IF EXISTS {target}")

ensure_table(
    spark=spark,
    catalog_name=target_catalog,
    schema_name=target_schema,
    table_name=target_table,
    schema=df.schema,
    schema_evolution=True,
)

match context.task.write_mode:
    case "incremental":
        upsert_to_table(
            spark=spark,
            df=df,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
            primary_keys=context.task.primary_keys,
        )
    case "full":
        overwrite_table(
            df=df,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
        )
    case _:
        raise ValueError(f"write_mode no soportado: {context.task.write_mode}")

print(f"OK - dim_slot_machine_ownership_ury completado ({context.task.write_mode})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Mover fichero a processed

# COMMAND ----------

today = datetime.now().strftime("%Y%m%d")
filename = SOURCE_PATH.rsplit("/", 1)[-1]
name, ext = filename.rsplit(".", 1)
processed_path = SOURCE_PATH.rsplit("/", 1)[0] + f"/processed/{name}_{today}.{ext}"

dbutils.fs.mv(SOURCE_PATH, processed_path)
print(f"Fichero movido a: {processed_path}")
