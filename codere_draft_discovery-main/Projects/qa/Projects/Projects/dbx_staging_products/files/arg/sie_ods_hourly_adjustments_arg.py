# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Staging: `sie_ods_hourly_adjustments` — ARG
# MAGIC
# MAGIC Calcula y escribe los ajustes horarios comparando la suma horaria (`sie_ods_hourly_stats`)
# MAGIC contra la verdad diaria (`bt_maquinas_adjusted`).
# MAGIC
# MAGIC **Origen:** `{env}_silver_staging.siebel.sie_ods_hourly_stats` + `bt_maquinas_adjusted`
# MAGIC
# MAGIC **Destino:** `{env}_silver_staging.siebel.sie_ods_hourly_adjustments`
# MAGIC
# MAGIC ---
# MAGIC ## Tipos de ajuste
# MAGIC
# MAGIC - **Tipo 1:** Registros donde suma horaria ≠ total diario → ajuste = diario - horario
# MAGIC - **Tipo 2:** Horas huérfanas (existen en horario pero no en diario) → ajuste negativo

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
from pyspark.sql.types import IntegerType, DecimalType, StringType

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

source_prefix = f"{context.task.source.catalog_name}.{context.task.source.schema_name}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint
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
# MAGIC ## 4. Definición del rango a procesar

# COMMAND ----------

METRICS = [
    "games_played", "credit_in", "credit_out", "credit_jackpot",
    "jackpot", "coin_in", "coin_out", "calculated_win",
    "theoretical_win", "denomination_volume", "max_bet_volume"
]

TARGET_TABLE = f"{context.target_catalog_name}.{context.task.target_schema_name}.{context.task.target_table_name}"
HOURLY_TABLE = f"{source_prefix}.sie_ods_hourly_stats"
DAILY_TABLE  = f"{source_prefix}.bt_maquinas_adjusted"

if context.task.write_mode == "full":
    range_row = spark.read.table(HOURLY_TABLE).agg(
        F.min("journey_date_id").alias("fec_ini"),
        F.max("journey_date_id").alias("fec_fin"),
    ).collect()[0]
    fec_ini_int = range_row["fec_ini"]
    fec_fin_int = range_row["fec_fin"]

elif context.task.write_mode == "incremental":
    if checkpoint is not None:
        fec_ini_int = int(str(checkpoint.checkpoint_value).replace("-", "")[:8]) + 1
        fec_fin_int = spark.read.table(HOURLY_TABLE).agg(
            F.max("journey_date_id")
        ).collect()[0][0]
    else:
        # Cold start: no hay checkpoint previo, procesar rango completo
        range_row = spark.read.table(HOURLY_TABLE).agg(
            F.min("journey_date_id").alias("fec_ini"),
            F.max("journey_date_id").alias("fec_fin"),
        ).collect()[0]
        fec_ini_int = range_row["fec_ini"]
        fec_fin_int = range_row["fec_fin"]

elif context.task.write_mode == "reprocess" and context.task.reprocess_condition:
    range_row = spark.read.table(HOURLY_TABLE).filter(
        context.task.reprocess_condition
    ).agg(
        F.min("journey_date_id").alias("fec_ini"),
        F.max("journey_date_id").alias("fec_fin"),
    ).collect()[0]
    fec_ini_int = range_row["fec_ini"]
    fec_fin_int = range_row["fec_fin"]

else:
    raise ValueError(f"No se pudo determinar el rango para write_mode='{context.task.write_mode}'")

if fec_ini_int is None or fec_fin_int is None:
    raise ValueError("No hay datos en sie_ods_hourly_stats para calcular ajustes")

fec_ini_str  = str(fec_ini_int)
fec_fin_str  = str(fec_fin_int)
fec_ini_date = f"{fec_ini_str[:4]}-{fec_ini_str[4:6]}-{fec_ini_str[6:8]}"
fec_fin_date = f"{fec_fin_str[:4]}-{fec_fin_str[4:6]}-{fec_fin_str[6:8]}"

print(f"[AJUSTES] Rango: {fec_ini_int} - {fec_fin_int}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Cálculo de ajustes

# COMMAND ----------

# --- Agregación horaria (excluyendo ajustes previos) ---
df_hourly_agg = (
    spark.read.table(HOURLY_TABLE)
    .filter(
        (F.col("journey_date_id") >= fec_ini_int) &
        (F.col("journey_date_id") <= fec_fin_int) &
        (F.col("adjustment_flag") == 0)
    )
    .groupBy("uid", "journey_date_id", "hall_code")
    .agg(*[F.sum(m).alias(f"sum_{m}") for m in METRICS])
)

# --- Verdad diaria (bt_maquinas_adjusted) ---
df_daily = (
    spark.read.table(DAILY_TABLE)
    .filter(
        (F.to_date(F.col("id_tie_dia")) >= fec_ini_date) &
        (F.to_date(F.col("id_tie_dia")) <= fec_fin_date)
    )
    .withColumn("i_valor_credito_safe", F.coalesce(F.col("i_valor_credito"), F.lit(0.0)))
    .withColumn("coin_in",             F.col("i_total_in")  * F.col("i_valor_credito_safe"))
    .withColumn("coin_out",            F.col("i_total_out") * F.col("i_valor_credito_safe"))
    .withColumn("jackpot",             F.col("i_jackpots")  * F.col("i_valor_credito_safe"))
    .withColumn("calculated_win",      F.col("coin_in") - F.col("coin_out") - F.col("jackpot"))
    .withColumn("theoretical_win",     F.col("coin_in") * (F.lit(1) - F.coalesce(F.col("i_porc_dev_teorico"), F.lit(0))))
    .withColumn("denomination_volume", F.col("i_valor_credito_safe") * F.col("i_partidas"))
    .withColumn("max_bet_volume",      F.coalesce(F.col("i_max_bet"), F.lit(0.0)) * F.col("i_partidas"))
    .withColumn("journey_date_id",     F.substring(F.regexp_replace(F.col("id_tie_dia"), "-", ""), 1, 8).cast(IntegerType()))
    .select(
        F.col("uid"),
        F.col("journey_date_id"),
        F.col("id_maq_sala").cast(StringType()).alias("hall_code"),
        F.col("i_partidas").alias("games_played"),
        F.col("i_total_in").alias("credit_in"),
        F.col("i_total_out").alias("credit_out"),
        F.col("i_jackpots").alias("credit_jackpot"),
        F.col("jackpot"),
        F.col("coin_in"),
        F.col("coin_out"),
        F.col("calculated_win"),
        F.col("theoretical_win"),
        F.col("denomination_volume"),
        F.col("max_bet_volume"),
        F.col("i_valor_credito_safe").alias("denomination"),
        F.coalesce(F.col("i_max_bet"), F.lit(0.0)).alias("max_bet"),
        F.col("i_porc_dev_teorico").alias("theoretical_payout_pct"),
        F.col("i_win").alias("win_direct"),
        F.col("i_drop").alias("revenue"),
    )
)

process_date = F.current_timestamp()

# --- Tipo 1: Descuadre Diario vs Suma Horaria ---
df_adjustments = (
    df_daily.alias("d")
    .join(
        df_hourly_agg.alias("h"),
        (F.col("d.uid") == F.col("h.uid")) &
        (F.col("d.journey_date_id") == F.col("h.journey_date_id")) &
        (F.col("d.hall_code") == F.col("h.hall_code")),
        "left"
    )
    .select(
        F.col("d.uid"),
        F.col("d.journey_date_id"),
        F.col("d.hall_code"),
        F.lit(7).alias("hour_slot_code"),
        F.lit(1).alias("adjustment_flag"),
        F.col("d.denomination"),
        F.col("d.max_bet"),
        F.col("d.theoretical_payout_pct"),
        F.col("d.win_direct"),
        F.col("d.revenue"),
        *[(F.coalesce(F.col(f"d.{m}"), F.lit(0)) - F.coalesce(F.col(f"h.sum_{m}"), F.lit(0))).alias(m) for m in METRICS],
        process_date.alias("process_date"),
        F.current_timestamp().alias("creation_date"),
    )
    .filter(F.expr(" OR ".join([f"{m} <> 0" for m in METRICS])))
)

# --- Tipo 2: Horas huérfanas ---
df_orphan_adjustments = (
    df_hourly_agg.alias("h")
    .join(
        df_daily.alias("d"),
        (F.col("h.uid") == F.col("d.uid")) &
        (F.col("h.journey_date_id") == F.col("d.journey_date_id")) &
        (F.col("h.hall_code") == F.col("d.hall_code")),
        "left"
    )
    .filter(F.col("d.uid").isNull())
    .select(
        F.col("h.uid"),
        F.col("h.journey_date_id"),
        F.col("h.hall_code"),
        F.lit(7).alias("hour_slot_code"),
        F.lit(1).alias("adjustment_flag"),
        F.lit(0.0).alias("denomination"),
        F.lit(0.0).alias("max_bet"),
        F.lit(0.0).alias("theoretical_payout_pct"),
        F.lit(0.0).alias("win_direct"),
        F.lit(0.0).alias("revenue"),
        *[(-F.col(f"h.sum_{m}")).alias(m) for m in METRICS],
        process_date.alias("process_date"),
        F.current_timestamp().alias("creation_date"),
    )
)

df_final = df_adjustments.unionByName(df_orphan_adjustments).cache()
total = df_final.count()

print(f"  Ajustes Tipo 1 (Descuadre): {df_adjustments.count()}")
print(f"  Ajustes Tipo 2 (Huérfanas): {df_orphan_adjustments.count()}")
print(f"  Total ajustes: {total}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Escritura en destino

# COMMAND ----------

try:
    if total > 0:
        ensure_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            schema=df_final.schema,
            schema_evolution=True,
        )

        match context.task.write_mode:
            case "incremental":
                upsert_to_table(
                    spark=spark,
                    df=df_final,
                    catalog_name=context.target_catalog_name,
                    schema_name=context.task.target_schema_name,
                    table_name=context.task.target_table_name,
                    primary_keys=["uid", "journey_date_id", "hall_code", "hour_slot_code"],
                    exclude_update_columns=["creation_date"],
                )
            case "full":
                overwrite_table(
                    df=df_final,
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
                    df=df_final,
                    catalog_name=context.target_catalog_name,
                    schema_name=context.task.target_schema_name,
                    table_name=context.task.target_table_name,
                    delete_condition=f"journey_date_id >= {fec_ini_int} AND journey_date_id <= {fec_fin_int}",
                )
            case _:
                raise ValueError(f"write_mode desconocido: {context.task.write_mode}")

        print(f"  sie_ods_hourly_adjustments actualizado")
    else:
        print("  Sin diferencias — no se requieren ajustes")

finally:
    df_final.unpersist()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Actualización de checkpoint

# COMMAND ----------

if (
    context.task.write_mode == "incremental"
    and context.task.checkpoint_key
    and context.task.checkpoint_type
    and total > 0
):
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
            checkpoint_value=str(fec_fin_int),
            checkpoint_type=context.task.checkpoint_type,
        ),
    )
