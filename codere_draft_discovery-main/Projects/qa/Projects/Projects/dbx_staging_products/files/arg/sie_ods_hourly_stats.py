# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Siebel: `sie_ods_hourly_stats` — ARG
# MAGIC
# MAGIC Estadísticas horarias de máquinas a partir de tablas ajustadas de contadores.
# MAGIC
# MAGIC **Origen:** `{env}_silver_staging.siebel.bt_maquinas_hora_adjusted` + `bt_maquinas_adjusted`
# MAGIC
# MAGIC **Destino:** `{env}_silver_siebel.psieaparg.sie_ods_hourly_stats`
# MAGIC
# MAGIC ---
# MAGIC ## Esquema destino
# MAGIC
# MAGIC | # | Campo | Tipo | Comentario |
# MAGIC |---|-------|------|------------|
# MAGIC | 1 | uid | int | null |
# MAGIC | 2 | journey_date_id | int | null |
# MAGIC | 3 | day_code | int | null |
# MAGIC | 4 | machine_position_id | int | null |
# MAGIC | 5 | credit_in | int | null |
# MAGIC | 6 | credit_out | int | null |
# MAGIC | 7 | credit_jackpot | int | null |
# MAGIC | 8 | hall_code | string | null |
# MAGIC | 9 | hour_slot_code | int | null |
# MAGIC | 10 | coin_in | decimal(18,4) | null |
# MAGIC | 11 | coin_out | decimal(18,4) | null |
# MAGIC | 12 | jackpot | decimal(18,4) | null |
# MAGIC | 13 | calculated_win | decimal(18,4) | null |
# MAGIC | 14 | theoretical_win | decimal(18,4) | null |
# MAGIC | 15 | denomination | decimal(18,4) | null |
# MAGIC | 16 | games_played | int | null |
# MAGIC | 17 | denomination_volume | decimal(18,4) | null |
# MAGIC | 18 | max_bet | decimal(18,4) | null |
# MAGIC | 19 | max_bet_volume | decimal(18,4) | null |
# MAGIC | 20 | adjustment_flag | int | null |
# MAGIC | 21 | creation_date | timestamp | null |
# MAGIC | 22 | modification_date | timestamp | null |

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
from pyspark.sql.types import IntegerType, DecimalType, StringType, LongType

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Transformación

# COMMAND ----------

def transform_sie_ods_hourly_stats(df_hora, df_maquinas):
    """
    JOIN entre bt_maquinas_hora_adjusted (hechos) y bt_maquinas_adjusted (dimensión diaria),
    cálculo de métricas monetarias y selección de columnas finales.
    """
    df_dim = df_maquinas.withColumn("join_date_clean", F.to_date(F.col("id_tie_dia")))

    df_joined = df_hora.alias("a").join(
        df_dim.alias("b"),
        (F.col("a.uid") == F.col("b.uid")) &
        (F.to_date(F.col("a.id_tie_dia")) == F.col("b.join_date_clean")),
        "left"
    ).select(
        F.col("a.*"),
        F.col("b.i_valor_credito").alias("i_valor_credito_dia")
    )

    df_transformed = (
        df_joined
        .withColumn("i_valor_credito_dia", F.coalesce(F.col("i_valor_credito_dia"), F.lit(0.0)))
        .withColumn("coin_in",             F.col("i_total_in")  * F.col("i_valor_credito_dia"))
        .withColumn("coin_out",            F.col("i_total_out") * F.col("i_valor_credito_dia"))
        .withColumn("jackpot",             F.col("i_jackpots")  * F.col("i_valor_credito_dia"))
        .withColumn("adjustment_flag",     F.lit(0))
        .withColumn("calculated_win",      F.col("coin_in") - F.col("coin_out") - F.col("jackpot"))
        .withColumn("theoretical_win",     F.col("coin_in") * (F.lit(1) - F.coalesce(F.col("i_porc_dev_teorico"), F.lit(0))))
        .withColumn("denomination",        F.col("i_valor_credito_dia"))
        .withColumn("denomination_volume", F.col("i_valor_credito_dia") * F.col("i_partidas"))
        .withColumn("max_bet",             F.coalesce(F.col("i_max_bet"), F.lit(0.0)))
        .withColumn("max_bet_volume",      F.col("max_bet") * F.col("i_partidas"))
        .withColumn("creation_date",       F.current_timestamp())
        .withColumn("day_code",            F.substring(F.regexp_replace(F.col("id_tie_dia_prod"), "-", ""), 1, 8).cast(IntegerType()))
        .withColumn("journey_date_id",     F.substring(F.regexp_replace(F.col("id_tie_dia"),      "-", ""), 1, 8).cast(IntegerType()))
    )

    return df_transformed.select(
        F.expr("try_cast(uid as int)").alias("uid"),
        F.col("journey_date_id"),
        F.col("day_code"),
        F.col("id_maq_puesto").alias("machine_position_id"),
        F.col("i_total_in").alias("credit_in").cast(LongType()),
        F.col("i_total_out").alias("credit_out").cast(LongType()),
        F.col("i_jackpots").alias("credit_jackpot").cast(LongType()),
        F.col("id_maq_sala_historica").alias("hall_code").cast(StringType()),
        F.col("id_hora").alias("hour_slot_code").cast(IntegerType()),
        F.col("coin_in").cast(DecimalType(18, 4)),
        F.col("coin_out").cast(DecimalType(18, 4)),
        F.col("jackpot").cast(DecimalType(18, 4)),
        F.col("calculated_win").cast(DecimalType(18, 4)),
        F.col("theoretical_win").cast(DecimalType(18, 4)),
        F.col("denomination").cast(DecimalType(18, 4)),
        F.col("i_partidas").alias("games_played").cast(LongType()),
        F.col("denomination_volume").cast(DecimalType(18, 4)),
        F.col("max_bet").cast(DecimalType(18, 4)),
        F.col("max_bet_volume").cast(DecimalType(18, 4)),
        F.col("adjustment_flag").cast(IntegerType()),
        F.col("creation_date"),
        F.col("creation_date").alias("modification_date"),
    ).filter(F.col("uid").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

# Source: dv_silver_staging.siebel (table_name vacío — el notebook construye las tablas)
source_prefix = f"{context.task.source.catalog_name}.{context.task.source.schema_name}"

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

df_hora     = spark.read.table(f"{source_prefix}.bt_maquinas_hora_adjusted")
df_maquinas = spark.read.table(f"{source_prefix}.bt_maquinas_adjusted")

df = transform_sie_ods_hourly_stats(df_hora, df_maquinas)

if context.task.write_mode == "incremental" and checkpoint is not None:
    df = df.filter(f"journey_date_id > '{checkpoint.checkpoint_value}'")

if context.task.write_mode == "reprocess" and context.task.reprocess_condition:
    df = df.filter(context.task.reprocess_condition)

df = df.dropDuplicates(["uid", "journey_date_id", "hall_code", "hour_slot_code"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.1 Cuarentena — filas con overflow en columnas INT

# COMMAND ----------

_INT_MIN = -2147483648
_INT_MAX = 2147483647
_int_cols = ["credit_in", "credit_out", "credit_jackpot", "games_played"]

_overflow_cond = F.lit(False)
for _c in _int_cols:
    _overflow_cond = _overflow_cond | (F.col(_c) > _INT_MAX) | (F.col(_c) < _INT_MIN)

df_overflow = df.filter(_overflow_cond)
df          = df.filter(~_overflow_cond)

# Las filas que pasan el filtro ya están dentro del rango INT — castear de Long a Int
for _c in _int_cols:
    df = df.withColumn(_c, F.col(_c).cast(IntegerType()))

if df_overflow.count() > 0:
    df_quarantine = df_overflow.select(
        F.lit("sie_ods_hourly_stats").alias("source_table"),
        F.col("uid"),
        F.col("journey_date_id"),
        F.expr(
            "stack(4,"
            " 'credit_in', credit_in,"
            " 'credit_out', credit_out,"
            " 'credit_jackpot', credit_jackpot,"
            " 'games_played', games_played"
            ") as (column_name, overflow_value)"
        ),
        F.current_timestamp().alias("detection_datetime"),
    ).filter(
        (F.col("overflow_value") > _INT_MAX) | (F.col("overflow_value") < _INT_MIN)
    )

    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name="_overflow_sie_ods_hourly_stats",
        schema=df_quarantine.schema,
        schema_evolution=True,
    )

    (
        df_quarantine.write
        .format("delta")
        .mode("append")
        .saveAsTable(
            f"{context.target_catalog_name}.{context.task.target_schema_name}._overflow_sie_ods_hourly_stats"
        )
    )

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
            exclude_update_columns=["creation_date"],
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
