# Databricks notebook source

# MAGIC %md
# MAGIC # Staging — informe_7_slot_agreement_ita
# MAGIC
# MAGIC **Propósito:** Informe 7 — listado diario de slots activos (AWP y VLT) con acuerdo revenue share.
# MAGIC Equivalente al Informe 7 SQL Server (`getdate()-3`).
# MAGIC
# MAGIC ## Fuentes (`dv_silver_pazbibdita`)
# MAGIC
# MAGIC | Bloque | Schema | Tablas |
# MAGIC |--------|--------|--------|
# MAGIC | AWP | `biitaawpdm` | `fact_awp_reading`, `dim_manager`, `dim_location`, `dim_machine` |
# MAGIC | VLT | `biitavltdm` | `fact_vlt_game_message`, `dim_manager`, `dim_location`, `dim_vlt` |
# MAGIC
# MAGIC ## Campos de salida
# MAGIC | Campo | Descripción | PK |
# MAGIC |-------|-------------|----|
# MAGIC | `country` | Literal `'ITA'` (ISO 3166-1 alpha-3) | |
# MAGIC | `partner_id` | Código AAMS de la ubicación | ✓ |
# MAGIC | `slot_id` | Código del aparato (AWP) o VLT | ✓ |
# MAGIC | `agreement_type` | Literal `'revenue share'` | |
# MAGIC | `revenue_share_pct` | NULL | |
# MAGIC | `cost_to_serve` | NULL | |
# MAGIC | `start_date` | MIN fecha de lectura del día | ✓ |
# MAGIC | `end_date` | MAX fecha de lectura del día | |
# MAGIC | `investment_client` | NULL | |
# MAGIC | `location_id` | NULL | |
# MAGIC | `tax_rate` | 24.8 (AWP) / 9.4 (VLT) | |
# MAGIC
# MAGIC ## Estrategia de carga
# MAGIC | Parámetro | Valor |
# MAGIC |-----------|-------|
# MAGIC | `write_mode` primera carga | `full` |
# MAGIC | `write_mode` carga diaria | `incremental` |
# MAGIC | `primary_keys` | `partner_id`, `slot_id`, `start_date` |
# MAGIC | `checkpoint_key` | `start_date` |
# MAGIC | `checkpoint_type` | `date` |
# MAGIC | Filtro incremental | `start_date > checkpoint_value` |
# MAGIC
# MAGIC ## Authors / change log
# MAGIC | Date | Author | Change |
# MAGIC |------|--------|--------|
# MAGIC | 2026-03-14 | mc | Created |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.checkpoints import Checkpoint, ensure_checkpoint_table, read_checkpoint, upsert_checkpoint
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, overwrite_where_table, upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

SOURCE_CATALOG = get_catalog_name("silver_pazbibdita", context.job.env)   # dv_silver_pazbibdita / qa_ / pd_

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint
# MAGIC
# MAGIC Solo se inicializa si `write_mode=incremental` y `checkpoint_key` está definido.
# MAGIC Si no existe checkpoint previo (primera carga), no se aplica filtro de fecha → carga completa.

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
# MAGIC ## 4. Transformación via SQL
# MAGIC
# MAGIC **Sin checkpoint** → sin filtro de fecha → carga todo el histórico (primera carga).
# MAGIC **Con checkpoint** → `start_date > checkpoint_value` → solo datos nuevos.
# MAGIC
# MAGIC **Bloque AWP:** `biitaawpdm` — tax_rate 24.8
# MAGIC **Bloque VLT:** `biitavltdm` — tax_rate 9.4

# COMMAND ----------

# Filtro incremental basado en checkpoint
if checkpoint is not None:
    where_awp = f"WHERE  TO_DATE(x.reading_datetime) > '{checkpoint.checkpoint_value}'"
    where_vlt = f"WHERE  TO_DATE(x.period_datetime)  > '{checkpoint.checkpoint_value}'"
else:
    where_awp = ""
    where_vlt = ""

# COMMAND ----------

df = spark.sql(f"""

    -- =========================================================
    -- BLOQUE 1: AWP (Amusement With Prize) — Tax: 24.8
    -- Fuente: {SOURCE_CATALOG}.biitaawpdm
    -- =========================================================
    SELECT
        'ITA'                                       AS country,
        z.aams_code                                 AS partner_id,
        w.code                                      AS slot_id,
        'revenue share'                             AS agreement_type,
        CAST(NULL AS DOUBLE)                        AS revenue_share_pct,
        CAST(NULL AS DOUBLE)                        AS cost_to_serve,
        CAST(MIN(x.reading_datetime) AS DATE)       AS start_date,
        CAST(MAX(x.reading_datetime) AS DATE)       AS end_date,
        CAST(NULL AS DOUBLE)                        AS investment_client,
        CAST(NULL AS STRING)                        AS location_id,
        24.8                                        AS tax_rate

    FROM       {SOURCE_CATALOG}.biitaawpdm.fact_awp_reading  AS x

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_manager       AS y
           ON  x.manager_id  = y.id_gestore
           AND y.type        IN ('SOCIO', 'OPERBINGO')

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_location      AS z
           ON  x.location_id = z.id_location
           AND z.id_location <> 1

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine       AS w
           ON  x.machine_id  = w.id_machine

    {where_awp}

    GROUP BY
           z.aams_code,
           w.code

    UNION ALL

    -- =========================================================
    -- BLOQUE 2: VLT (Video Lottery Terminal) — Tax: 9.4
    -- Fuente: {SOURCE_CATALOG}.biitavltdm
    -- =========================================================
    SELECT
        'ITA'                                       AS country,
        z.aams_code                                 AS partner_id,
        w.code                                      AS slot_id,
        'revenue share'                             AS agreement_type,
        CAST(NULL AS DOUBLE)                        AS revenue_share_pct,
        CAST(NULL AS DOUBLE)                        AS cost_to_serve,
        CAST(MIN(x.period_datetime) AS DATE)        AS start_date,
        CAST(MAX(x.period_datetime) AS DATE)        AS end_date,
        CAST(NULL AS DOUBLE)                        AS investment_client,
        CAST(NULL AS STRING)                        AS location_id,
        9.4                                         AS tax_rate

    FROM       {SOURCE_CATALOG}.biitavltdm.fact_vlt_game_message  AS x

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_manager            AS y
           ON  x.id_manager  = y.id_manager
           AND y.type        IN ('SOCIO', 'OPERBINGO')

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_location           AS z
           ON  x.id_location = z.id_location
           AND z.id_location <> 1

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_vlt                AS w
           ON  x.id_vlt      = w.id_vlt

    {where_vlt}

    GROUP BY
           z.aams_code,
           w.code

""")

df.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escritura en destino
# MAGIC
# MAGIC `ensure_table` crea schema y tabla si no existen (idempotente).
# MAGIC
# MAGIC - `incremental` → merge SCD1 por `primary_keys`
# MAGIC - `full`        → sobreescritura completa
# MAGIC - `reprocess`   → delete por condición + append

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
# MAGIC ## 6. Actualización de checkpoint
# MAGIC
# MAGIC Persiste el nuevo checkpoint solo si hubo datos en modo `incremental`.
# MAGIC El `finally` garantiza que `df.unpersist()` se ejecuta siempre.

# COMMAND ----------

try:
    if (
        context.task.write_mode == "incremental"
        and context.task.checkpoint_key
        and context.task.checkpoint_type
    ):
        max_value = df.agg({"start_date": "max"}).first()[0]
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
