# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `fact_weekly_status` — PAN
# MAGIC
# MAGIC Histórico semanal de estados de cliente en Panamá.
# MAGIC
# MAGIC **Origen:** LHF — `{env}_lhf_coazdwh_space_dm_pan` + `{env}_lhf_coazdwh_space_dm_pan`
# MAGIC
# MAGIC **Destino:** `{env}_gold_client.core.fact_weekly_status`
# MAGIC
# MAGIC ---
# MAGIC ## Lógica
# MAGIC
# MAGIC 1. Lectura vía Lakehouse Federation (spark.sql)
# MAGIC 2. Filtro incremental por `iso_week_id` (checkpoint)
# MAGIC 3. Upsert en destino por `iso_week_id` + `id_club_member`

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

DWH_PREFIX     = f"{context.env_short}_lhf_coazdwh_space_dwh_pan.dbo"
DM_PREFIX      = f"{context.env_short}_lhf_coazdwh_space_dm_pan.dwh"
DM_CLUB_PREFIX = f"{context.env_short}_lhf_coazdwh_space_dm_pan.club"

FULL_LOAD_START_WEEK = "202501"

print(f"[FACT_WEEKLY_STATUS] DWH prefix:     {DWH_PREFIX}")
print(f"[FACT_WEEKLY_STATUS] DM  prefix:     {DM_PREFIX}")
print(f"[FACT_WEEKLY_STATUS] DM club prefix: {DM_CLUB_PREFIX}")
print(f"[FACT_WEEKLY_STATUS] Target:         {TARGET_TABLE}")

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
    week_filter = f"AND ft1.IdSemana > {checkpoint.checkpoint_value}"
elif context.task.write_mode in ("incremental", "full"):
    week_filter = f"AND ft1.IdSemana >= '{FULL_LOAD_START_WEEK}'"
else:
    week_filter = ""

print(f"[FACT_WEEKLY_STATUS] Filtro: {week_filter if week_filter else 'full range'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Lectura vía LHF

# COMMAND ----------

df = spark.sql(f"""
    SELECT
        iso_week_id,
        id_club_member,
        status,
        MAX(customer_level) OVER (
            PARTITION BY id_club_member
            ORDER BY     iso_week_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                                AS customer_level,
        MAX(is_vip) OVER (
            PARTITION BY id_club_member
            ORDER BY     iso_week_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                                AS is_vip
    FROM (
        SELECT
            ft1.IdSemana                                 AS iso_week_id,
            s.Soc_sNumClub                               AS id_club_member,
            s.Soc_nId,
            de.NomEstado                                 AS status,
            mniv.NomNivel                                AS customer_level,
            CASE
                WHEN sub.SubSeg_nId IN (1, 2)            THEN 1
                WHEN sub.SubSeg_nId IN (3, 4, 5, 6)      THEN 0
                ELSE                                          NULL
            END                                          AS is_vip
        FROM
            {DM_PREFIX}.FctSocSegEstadosSemanalCliente   AS ft1
            LEFT JOIN {DWH_PREFIX}.Socio                 AS s
                ON  ft1.IdSocio                          = s.Soc_nId
            LEFT JOIN {DM_PREFIX}.DimSubEstadoCliente    AS de
                ON  ft1.IdSubestado                      = de.IdSubEstado
            LEFT JOIN (
                SELECT DISTINCT
                    Soc_nId,
                    SubSeg_nId,
                    GREATEST(nSemIni, {FULL_LOAD_START_WEEK})    AS nSemIni
                FROM {DM_CLUB_PREFIX}.tRangoSegmentoJuegoMaquinas_Semanal
            )                                            AS sub
                ON  ft1.IdSocio                          = sub.Soc_nId
                AND CAST(ft1.IdSemana AS STRING)         = CAST(sub.nSemIni AS STRING)
            LEFT JOIN (
                SELECT DISTINCT
                    IdSocio,
                    IdNivel,
                    CONCAT(
                        CAST(YEAR(CASE WHEN IdJornada < DATE'2025-01-01' THEN DATE'2025-01-01' ELSE IdJornada END) AS STRING),
                        LPAD(WEEKOFYEAR(CASE WHEN IdJornada < DATE'2025-01-01' THEN DATE'2025-01-01' ELSE IdJornada END), 2, '0')
                    )                                    AS Semana
                FROM {DM_PREFIX}.FctNiveles
            )                                            AS A
                ON  ft1.IdSocio                          = A.IdSocio
                AND CAST(ft1.IdSemana AS STRING)         = CAST(A.Semana AS STRING)
            LEFT JOIN {DM_PREFIX}.DimNiveles             AS mniv
                ON  A.IdNivel                            = mniv.IdNivel
        WHERE
                s.Soc_nId <> '0'
                {week_filter}
    )                                                    AS W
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
                    primary_keys=["iso_week_id", "id_club_member"],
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

        print(f"  fact_weekly_status actualizado ({total:,} registros)")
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
    max_week = df.agg(F.max("iso_week_id")).collect()[0][0]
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
            checkpoint_value=str(max_week),
            checkpoint_type=context.task.checkpoint_type,
        ),
    )
