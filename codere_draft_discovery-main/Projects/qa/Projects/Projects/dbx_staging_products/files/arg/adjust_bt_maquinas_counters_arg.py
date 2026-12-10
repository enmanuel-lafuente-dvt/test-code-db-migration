# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Staging: `bt_maquinas_adjusted` — ARG
# MAGIC
# MAGIC Corrección de contadores físicos de máquinas sobre los datos Silver Siebel (diario).
# MAGIC
# MAGIC **Origen:** `{env}_silver_siebel.psieaparg.bt_maquinas`
# MAGIC
# MAGIC **Destino:** `{env}_silver_staging.siebel.bt_maquinas_adjusted`
# MAGIC
# MAGIC ---
# MAGIC ## Reglas de ajuste
# MAGIC
# MAGIC ### `i_partidas`
# MAGIC | Condición | Acción |
# MAGIC |-----------|--------|
# MAGIC | len == 9 AND i_win == 0 | → 0 |
# MAGIC | len == 9 AND starts with "1" | → i_partidas - 100_000_000 |
# MAGIC | len == 9 AND starts with "2" | → i_partidas - 200_000_000 |
# MAGIC | len == 9 AND starts with "3" | → i_partidas - 300_000_000 |
# MAGIC | len == 9 AND starts with "9" | → 100_000_000 - i_partidas |
# MAGIC | len == 8 AND starts with "9" AND i_win == 0 | → 0 |
# MAGIC | i_partidas < 0 | → 0 |
# MAGIC | i_partidas >= 100_000 | → 0 |
# MAGIC
# MAGIC ### `i_total_in` / `i_total_out`
# MAGIC | Condición | Acción |
# MAGIC |-----------|--------|
# MAGIC | Ambos == 13 dígitos | → restar 1_000_000_000_000 |
# MAGIC | Alguno >= 14 dígitos | → ambos a 0 |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import ensure_table
from dbx_library.writers import upsert_to_table, overwrite_table, overwrite_where_table
from dbx_library.checkpoints import (
    read_checkpoint,
    upsert_checkpoint,
    Checkpoint,
    ensure_checkpoint_table,
)
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Funciones de ajuste

# COMMAND ----------

def _digits(col_expr):
    """Return the number of digits of the integer part of a numeric column."""
    return F.length(F.abs(col_expr).cast("long").cast("string"))


def apply_daily_partidas_adjustment(df):
    p_str   = F.col("i_partidas").cast("long").cast("string")
    p_len   = F.length(p_str)
    p_first = F.substring(p_str, 1, 1)
    no_activity = F.col("i_win") == 0

    return df.withColumn(
        "i_partidas",
        F.when((p_len == 9) & no_activity,                               F.lit(0.0))
         .when((p_len == 9) & (p_first == "1"),  (F.col("i_partidas") - 100_000_000).cast(DecimalType(16, 4)))
         .when((p_len == 9) & (p_first == "2"),  (F.col("i_partidas") - 200_000_000).cast(DecimalType(16, 4)))
         .when((p_len == 9) & (p_first == "3"),  (F.col("i_partidas") - 300_000_000).cast(DecimalType(16, 4)))
         .when((p_len == 9) & (p_first == "9"),  (100_000_000 - F.col("i_partidas")).cast(DecimalType(16, 4)))
         .when((p_len == 8) & (p_first == "9") & no_activity,            F.lit(0.0))
         .when(F.col("i_partidas") < 0,                                  F.lit(0.0))
         .when(
             (F.col("i_partidas") == 0) &
             (F.col("i_total_in") == 0) &
             (F.col("i_win") == 0),                                       F.lit(0.0)
         )
         .when(F.col("i_partidas") >= 100_000,                           F.lit(0.0))
         .otherwise(F.col("i_partidas"))
    )


def apply_daily_totals_adjustment(df):
    OVERFLOW_DAILY = F.lit(1_000_000_000_000).cast(DecimalType(16, 4))

    len_in  = _digits(F.col("i_total_in"))
    len_out = _digits(F.col("i_total_out"))

    both_13  = (len_in == 13) & (len_out == 13)
    any_over = (len_in >= 14) | (len_out >= 14)

    return (
        df
        .withColumn("i_total_in",
            F.when(any_over, F.lit(0.0).cast(DecimalType(16, 4)))
             .when(both_13,  (F.col("i_total_in")  - OVERFLOW_DAILY).cast(DecimalType(16, 4)))
             .otherwise(F.col("i_total_in"))
        )
        .withColumn("i_total_out",
            F.when(any_over, F.lit(0.0).cast(DecimalType(16, 4)))
             .when(both_13,  (F.col("i_total_out") - OVERFLOW_DAILY).cast(DecimalType(16, 4)))
             .otherwise(F.col("i_total_out"))
        )
    )


def transform_bt_maquinas_adjusted(df):
    df = apply_daily_partidas_adjustment(df)
    df = apply_daily_totals_adjustment(df)
    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Checkpoint
# MAGIC
# MAGIC Solo activo en modo `incremental` y si `checkpoint_key` está configurado.

# COMMAND ----------

checkpoint = None
if context.task.write_mode == "incremental" and context.task.checkpoint_key:
    ensure_checkpoint_table(
        spark=spark,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
    )
    checkpoint = read_checkpoint(
        spark=spark,
        target_catalog_name=context.target_catalog_name,
        target_schema_name=context.task.target_schema_name,
        target_table_name=context.task.target_table_name,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Lectura y transformación

# COMMAND ----------

df = context.task.source.read(spark)
df = transform_bt_maquinas_adjusted(df)

if context.task.write_mode == "incremental" and checkpoint is not None:
    df = df.filter(f"{checkpoint.checkpoint_key} > '{checkpoint.checkpoint_value}'")

if context.task.write_mode == "reprocess" and context.task.reprocess_condition:
    df = df.filter(context.task.reprocess_condition)

df = df.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Escritura en destino

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=context.target_catalog_name,
    schema_name=context.task.target_schema_name,
    table_name=context.task.target_table_name,
    schema=df.schema,
    schema_evolution=True,
)

match context.task.write_mode:
    case "incremental":
        upsert_to_table(
            spark=spark,
            df=df,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            primary_keys=context.task.primary_keys,
        )
    case "full":
        overwrite_table(
            df=df,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
        )
    case "reprocess":
        if not context.task.reprocess_condition:
            raise ValueError(
                "reprocess_condition es obligatorio cuando write_mode='reprocess'"
            )
        overwrite_where_table(
            spark=spark,
            df=df,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            delete_condition=context.task.reprocess_condition,
        )
    case _:
        raise ValueError(f"write_mode desconocido: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Actualización de checkpoint

# COMMAND ----------

try:
    if (
        context.task.write_mode == "incremental"
        and context.task.checkpoint_key
        and context.task.checkpoint_type
    ):
        max_value = df.agg(F.max(context.task.checkpoint_key)).first()[0]
        if max_value is not None:
            upsert_checkpoint(
                spark=spark,
                checkpoint_catalog_name=context.checkpoint_catalog_name,
                checkpoint_schema_name=context.checkpoint_schema_name,
                checkpoint_table_name=context.checkpoint_table_name,
                checkpoint=Checkpoint(
                    target_catalog_name=context.target_catalog_name,
                    target_schema_name=context.task.target_schema_name,
                    target_table_name=context.task.target_table_name,
                    checkpoint_key=context.task.checkpoint_key,
                    checkpoint_value=str(max_value),
                    checkpoint_type=context.task.checkpoint_type,
                ),
            )
finally:
    df.unpersist()
