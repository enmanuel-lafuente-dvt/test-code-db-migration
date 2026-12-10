# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `fact_terminals` — PAN
# MAGIC
# MAGIC Actividad de juego en terminales de Panamá: sesiones, duración, movimientos monetarios y spins.
# MAGIC
# MAGIC **Origen:** LHF — `{env}_lhf_coazdwh_space_dm_pan`
# MAGIC
# MAGIC **Destino:** `{env}_gold_client.interactions.fact_terminals`
# MAGIC
# MAGIC ---
# MAGIC ## Lógica
# MAGIC
# MAGIC 1. Lectura vía Lakehouse Federation (spark.sql)
# MAGIC 2. Filtro incremental por `session_date` (checkpoint)
# MAGIC 3. Upsert en destino por `id_session` + `session_date`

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
from dbx_library.transformations import add_ingestion_date_and_timestamp_columns
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

TARGET_TABLE = f"{context.target_catalog_name}.{context.task.target_schema_name}.{context.task.target_table_name}"

DWH_PREFIX = f"{context.env_short}_lhf_coazdwh_space_dwh_pan.dbo"

SALA_ONLINE = 29
FULL_LOAD_START_DATE = "2025-01-01"

print(f"[FACT_TERMINALS] DWH prefix: {DWH_PREFIX}")
print(f"[FACT_TERMINALS] Target:     {TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint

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
# MAGIC ## 4. Definición del filtro incremental

# COMMAND ----------

if context.task.write_mode == "incremental" and checkpoint is not None:
    date_filter = f"AND t.Sys_dJor > CAST('{checkpoint.checkpoint_value}' AS DATE)"
elif context.task.write_mode in ("incremental", "full"):
    date_filter = f"AND t.Sys_dJor >= CAST('{FULL_LOAD_START_DATE}' AS DATE)"
else:
    date_filter = ""

print(f"[FACT_TERMINALS] Filtro: {date_filter if date_filter else 'full range'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Lectura vía LHF

# COMMAND ----------

df = spark.sql(f"""
    SELECT
        t.Sie_nIdSesWS                           AS id_session,
        sa.Sala_nIdWig                           AS hall_id,
        so.Soc_sNumClub                          AS id_club_member,
        -- sa.Sala_sNomWigos                        AS hall_name,
        t.Sys_dJor                               AS session_date,
        t.Sie_nDurSes                            AS session_duration,
        CASE WHEN tt.TTick_nId = 1
             THEN t.Sie_nCoinIn  ELSE 0
        END                                      AS coin_in_cash,
        t.Sie_nCoinIn                            AS coin_in_total,
        CASE WHEN tt.TTick_nId = 1
             THEN t.Sie_nCoinOut ELSE 0
        END                                      AS coin_out_cash,
        t.Sie_nCoinOut                           AS coin_out_total,
        CASE WHEN tt.TTick_nId = 1
             THEN t.Sie_nCashIn  ELSE 0
        END                                      AS cash_in_cash,
        t.Sie_nCashIn                            AS cash_in_total,
        CASE WHEN tt.TTick_nId = 1
             THEN t.Sie_nCashOut ELSE 0
        END                                      AS cash_out_cash,
        t.Sie_nCashOut                           AS cash_out_total,
        t.Sie_nPartidas                          AS spins_count,
        t.TrJgoSie_nPtoGan                       AS player_tracking_points
    FROM
        {DWH_PREFIX}.TranJgoSie AS t
        LEFT JOIN {DWH_PREFIX}.TTick tt
            ON t.Sie_sfRedim = tt.TTick_sCod
        LEFT JOIN {DWH_PREFIX}.Socio AS so
            ON t.Soc_nId = so.Soc_nId
        LEFT JOIN {DWH_PREFIX}.Sala AS sa
            ON t.Sala_nId = sa.Sala_nId
    WHERE
        t.Soc_nId > 0
        AND t.Sala_nId != {SALA_ONLINE}
        {date_filter}
""")

df = add_ingestion_date_and_timestamp_columns(df)

df = df.cache()
total = df.count()
print(f"  Registros a escribir: {total:,}")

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
                    primary_keys=["id_session", "session_date"],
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
                    raise ValueError("reprocess_condition es obligatorio cuando write_mode='reprocess'")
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

        print(f"  fact_terminals actualizado ({total:,} registros)")
    else:
        print("  Sin datos — no se escribe")

finally:
    df.unpersist()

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
    max_date = df.agg(F.max("session_date")).collect()[0][0]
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
            checkpoint_value=str(max_date),
            checkpoint_type=context.task.checkpoint_type,
        ),
    )
