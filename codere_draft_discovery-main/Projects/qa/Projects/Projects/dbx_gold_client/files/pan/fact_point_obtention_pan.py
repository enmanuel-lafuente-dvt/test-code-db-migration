# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `fact_point_obtention` — PAN
# MAGIC
# MAGIC Puntos promocionales obtenidos por los clientes en Panamá.
# MAGIC
# MAGIC **Origen:** LHF — `{env}_lhf_coazdwh_space_dm_pan` + `{env}_lhf_coazdwh_space_dm_pan`
# MAGIC
# MAGIC **Destino:** `{env}_gold_client.interactions.fact_point_obtention`
# MAGIC
# MAGIC ---
# MAGIC ## Lógica
# MAGIC
# MAGIC 1. Lectura vía Lakehouse Federation (spark.sql)
# MAGIC 2. Filtro incremental por `obtention_date` (checkpoint)
# MAGIC 3. Upsert en destino por `id_promotion` + `id_club_member` + `obtention_date` + `transaction_datetime`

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
DM_PREFIX  = f"{context.env_short}_lhf_coazdwh_space_dm_pan.dwh"

SALA_ONLINE = 29
FULL_LOAD_START_DATE = "2025-01-01"

print(f"[FACT_POINT_OBTENTION] DWH prefix: {DWH_PREFIX}")
print(f"[FACT_POINT_OBTENTION] DM  prefix: {DM_PREFIX}")
print(f"[FACT_POINT_OBTENTION] Target:     {TARGET_TABLE}")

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
    date_filter = f"AND CAST(A.IdJornada AS DATE) > CAST('{checkpoint.checkpoint_value}' AS DATE)"
elif context.task.write_mode in ("incremental", "full"):
    date_filter = f"AND CAST(A.IdJornada AS DATE) >= CAST('{FULL_LOAD_START_DATE}' AS DATE)"
else:
    date_filter = ""

print(f"[FACT_POINT_OBTENTION] Filtro: {date_filter if date_filter else 'full range'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Lectura vía LHF

# COMMAND ----------

df = spark.sql(f"""
    SELECT
        P.Prom_nId                               AS id_promotion,
        CAST(B.Sala_nIdWig AS STRING)            AS hall_id,
        CAST(C.Soc_sNumClub AS STRING)           AS id_club_member,
        CAST(A.IdJornada AS DATE)                AS obtention_date,
        CAST(P.Prom_sNom AS STRING)              AS promotion,
        CASE WHEN FlagPuntosJuego = 1
             THEN 'Player tracking'
             ELSE 'Promocion'
        END                                      AS promotion_type,
        A.CantPuntosPromocion                    AS promotional_points,
        A.CantPuntosPromocionCancelados          AS cancelled_points,
        A.CantPuntosPromocion
            - A.CantPuntosPromocionCancelados    AS obtained_points,
        A.FecTransaccion                         AS transaction_datetime
    FROM
        {DM_PREFIX}.FctEntregaPromociones AS A
        LEFT JOIN {DWH_PREFIX}.Promocion AS P
            ON A.IdPromocion = P.Prom_nId
        LEFT JOIN {DWH_PREFIX}.Sala AS B
            ON A.IdSala = B.Sala_nId
        LEFT JOIN {DWH_PREFIX}.Socio AS C
            ON A.IdSocio = C.Soc_nId
    WHERE
        A.IdSocio != -1
        AND A.IdSala != {SALA_ONLINE}
        AND FlagPuntosJuego = 0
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
                    primary_keys=["id_promotion", "id_club_member", "obtention_date", "transaction_datetime"],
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

        print(f"  fact_point_obtention actualizado ({total:,} registros)")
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
    max_date = df.agg(F.max("obtention_date")).collect()[0][0]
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
