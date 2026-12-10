# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: `bt_maquinas_hora` — ARG
# MAGIC
# MAGIC Promoción de datos de Bronze a Silver con transformaciones de tipos y columnas.
# MAGIC
# MAGIC **Origen:** `{env}_bronze_siebel.psieaparg.bt_maquinas_hora`
# MAGIC
# MAGIC **Destino:** `{env}_silver_siebel.psieaparg.bt_maquinas_hora`
# MAGIC
# MAGIC ---
# MAGIC ## Esquema destino
# MAGIC
# MAGIC | # | Campo | Tipo | Comentario |
# MAGIC |---|-------|------|------------|
# MAGIC | 1 | id_tie_dia | timestamp | null |
# MAGIC | 2 | id_maq_puesto | int | null |
# MAGIC | 3 | uid | int | null |
# MAGIC | 4 | id_maq_estado_historico | int | null |
# MAGIC | 5 | id_maq_sala_historica | int | null |
# MAGIC | 6 | i_partidas | decimal(16,4) | null |
# MAGIC | 7 | i_total_in | decimal(16,4) | null |
# MAGIC | 8 | i_total_out | decimal(16,4) | null |
# MAGIC | 9 | i_jackpots | decimal(16,4) | null |
# MAGIC | 10 | i_porc_dev_teorico | decimal(10,4) | null |
# MAGIC | 11 | i_max_bet | decimal(16,4) | null |
# MAGIC | 12 | i_valor_credito | decimal(16,4) | null |
# MAGIC | 13 | i_valor_token | decimal(18,4) | null |
# MAGIC | 14 | i_top_award | decimal(16,4) | null |
# MAGIC | 15 | i_top_award_con_bonus | decimal(16,4) | null |
# MAGIC | 16 | i_coef_multiplicador | decimal(16,4) | null |
# MAGIC | 17 | i_cotizacion | decimal(16,4) | null |
# MAGIC | 18 | i_win | decimal(18,4) | null |
# MAGIC | 19 | i_token | decimal(18,4) | null |
# MAGIC | 20 | i_drop | decimal(18,4) | null |
# MAGIC | 21 | id_tie_dia_prod | date | null |
# MAGIC | 22 | id_hora | int | null |
# MAGIC | 23 | _silver_ingestion_timestamp | timestamp | añadido automáticamente |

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
# MAGIC ## 2. Transformación Bronze → Silver

# COMMAND ----------

def transform_bt_maquinas_hora(df):
    """
    Transformaciones de Bronze a Silver:
    - Conversión de tipos string a tipos específicos
    - Renombrado de columnas según esquema destino
    - Nuevas columnas derivadas
    """

    df_transformed = df.select(
        F.to_timestamp(F.col("id_tie_dia")).alias("id_tie_dia"),
        F.col("id_maq_puesto").cast("int").alias("id_maq_puesto"),
        F.col("uid").cast("string").alias("uid"),
        F.col("id_maq_estado_historico").cast("int").alias("id_maq_estado_historico"),
        F.col("id_maq_sala").cast("int").alias("id_maq_sala_historica"),
        F.col("partidas").cast(DecimalType(16, 4)).alias("i_partidas"),
        F.when(F.abs(F.col("i_total_in"))  > 999999999999, F.lit(0).cast(DecimalType(16, 4))).otherwise(F.col("i_total_in").cast(DecimalType(16, 4))).alias("i_total_in"),
        F.when(F.abs(F.col("i_total_out")) > 999999999999, F.lit(0).cast(DecimalType(16, 4))).otherwise(F.col("i_total_out").cast(DecimalType(16, 4))).alias("i_total_out"),
        F.col("i_jackpot").cast(DecimalType(16, 4)).alias("i_jackpots"),
        F.col("devol").cast(DecimalType(10, 4)).alias("i_porc_dev_teorico"),
        F.col("max_bet").cast(DecimalType(16, 4)).alias("i_max_bet"),
        F.col("denominacion").cast(DecimalType(16, 4)).alias("i_valor_credito"),
        F.col("v_token").cast(DecimalType(18, 4)).alias("i_valor_token"),
        F.col("i_top_award").cast(DecimalType(16, 4)).alias("i_top_award"),
        F.lit(None).cast(DecimalType(16, 4)).alias("i_top_award_con_bonus"),
        F.lit(None).cast(DecimalType(16, 4)).alias("i_coef_multiplicador"),
        F.lit(None).cast(DecimalType(16, 4)).alias("i_cotizacion"),
        F.col("i_win").cast(DecimalType(18, 4)).alias("i_win"),
        F.col("v_token").cast(DecimalType(18, 4)).alias("i_token"),
        F.col("i_drop").cast(DecimalType(18, 4)).alias("i_drop"),
        F.to_date(F.col("dia")).alias("id_tie_dia_prod"),
        F.col("hora").cast("int").alias("id_hora"),
    )

    return df_transformed \
        .filter(F.col("id_tie_dia").isNotNull() & F.col("uid").isNotNull()) \
        .dropDuplicates(["id_tie_dia", "uid", "id_maq_puesto", "id_hora", "id_maq_sala_historica"])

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
df = transform_bt_maquinas_hora(df)
df = df.withColumn("_silver_ingestion_timestamp", F.current_timestamp())

if context.task.write_mode == "incremental" and checkpoint is not None:
    df = df.filter(f"{checkpoint.checkpoint_key} > '{checkpoint.checkpoint_value}'")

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
