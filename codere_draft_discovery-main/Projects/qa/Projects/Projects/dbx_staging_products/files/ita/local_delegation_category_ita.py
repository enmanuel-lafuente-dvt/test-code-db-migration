# Databricks notebook source

# MAGIC %md
# MAGIC # Staging — local_delegation_category_ita
# MAGIC
# MAGIC **Propósito:** Listado de locales activos de Italia combinando datos de AWP y VLT,
# MAGIC enriquecido con ranking de ubicación y fecha de activación SISMI.
# MAGIC
# MAGIC ## Fuentes (`dv_silver_pazbibdita`)
# MAGIC
# MAGIC | Bloque | Schema | Tablas |
# MAGIC |--------|--------|--------|
# MAGIC | AWP | `biitadwh` / `biitaawpdm` | `fct_awp_reading`, `dim_manager`, `dim_location` |
# MAGIC | VLT | `biitavltdm` / `biitadwh` | `fact_vlt_game_message`, `dim_manager`, `location` |
# MAGIC | Ranking | `biitadwh` | `location_ranking` |
# MAGIC | SISMI | `biitaawpsismistg` | `sismi_location` |
# MAGIC
# MAGIC ## Campos de salida
# MAGIC | Campo | Descripción |
# MAGIC |-------|-------------|
# MAGIC | `country` | Literal `'ITALIA'` |
# MAGIC | `partner_id` | Código AAMS de la ubicación |
# MAGIC | `partner_name` | Nombre de la ubicación |
# MAGIC | `location` | Municipio |
# MAGIC | `coordinates` | Código postal |
# MAGIC | `ccaa` | NULL |
# MAGIC | `start_date` | Fecha de activación SISMI |
# MAGIC | `end_date` | Fecha de cierre SISMI |
# MAGIC | `category` | Ranking o `'NON CALCOLABILE'` |
# MAGIC | `delegation` | Cluster del gestor |
# MAGIC | `society` | NULL |
# MAGIC
# MAGIC ## Estrategia de carga
# MAGIC | Parámetro | Valor |
# MAGIC |-----------|-------|
# MAGIC | `write_mode` | `full` (snapshot completo) / `incremental` (filtro por checkpoint) |
# MAGIC | `primary_keys` | `partner_id` |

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

SOURCE_CATALOG = get_catalog_name("silver_pazbibdita", context.job.env)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint
# MAGIC
# MAGIC Solo se inicializa si `write_mode=incremental` y `checkpoint_key` está definido.
# MAGIC Este ETL opera normalmente en modo `full` (snapshot diario), pero soporta
# MAGIC `incremental` y `reprocess` si se configura.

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

if checkpoint:
    where_awp = f"WHERE  TO_DATE(x.reading_datetime) > '{checkpoint.checkpoint_value}'"
    where_vlt = f"WHERE  TO_DATE(x.period_datetime)  > '{checkpoint.checkpoint_value}'"
else:
    where_awp = ""
    where_vlt = ""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Transformación via SQL
# MAGIC
# MAGIC Snapshot de locales activos. Combina AWP + VLT, enriquece con ranking y SISMI.
# MAGIC **Sin checkpoint** → sin filtro de fecha → carga completa.
# MAGIC **Con checkpoint** → `reading_datetime/period_datetime > checkpoint_value` → solo datos nuevos.

# COMMAND ----------

df = spark.sql(f"""

    SELECT
        xx.country,
        xx.partner_id,
        xx.partner_name,
        xx.location,
        xx.coordinates,
        xx.ccaa,
        CAST(zz.activation_datetime AS DATE)             AS start_date,
        CAST(zz.closure_datetime AS DATE)                AS end_date,
        COALESCE(yy.ranking, 'NON CALCOLABILE')          AS category,
        xx.socio_name                                    AS delegation,
        CAST(NULL AS STRING)                             AS society

    FROM (
        -- =========================================================
        -- BLOQUE 1: AWP
        -- Fuente: {SOURCE_CATALOG}.biitadwh + biitaawpdm
        -- =========================================================
        SELECT DISTINCT
            'ITALIA'                AS country,
            z.aams_code             AS partner_id,
            z.municipality          AS location,
            z.postal_code           AS coordinates,
            z.name                  AS partner_name,
            CAST(NULL AS STRING)    AS ccaa,
            y.tax_code              AS socio_id,
            y.cluster_name          AS socio_name

        FROM       {SOURCE_CATALOG}.biitadwh.fct_awp_reading       AS x

        INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_manager          AS y
               ON  x.id_manager  = y.id_gestore
               AND y.type        IN ('SOCIO', 'OPERBINGO')

        INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_location         AS z
               ON  x.id_location = z.id_location
               AND z.id_location <> 1

        WHERE  x.reading_datetime = CAST(date_sub(CAST(GETDATE() AS DATE), 3) AS TIMESTAMP)

        UNION

        -- =========================================================
        -- BLOQUE 2: VLT
        -- Fuente: {SOURCE_CATALOG}.biitavltdm + biitadwh
        -- =========================================================
        SELECT DISTINCT
            'ITALIA'                AS country,
            z.aams_code             AS partner_id,
            z.municipality          AS location,
            z.postal_code           AS coordinates,
            z.name                  AS partner_name,
            CAST(NULL AS STRING)    AS ccaa,
            y.tax_code              AS socio_id,
            y.cluster_name          AS socio_name

        FROM       {SOURCE_CATALOG}.biitavltdm.fact_vlt_game_message  AS x

        INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_manager             AS y
               ON  x.id_manager  = y.id_manager
               AND y.type        IN ('SOCIO', 'OPERBINGO')

        INNER JOIN {SOURCE_CATALOG}.biitadwh.location                  AS z
               ON  x.id_location = z.id_location
               AND z.id_location <> 1

        WHERE  x.period_datetime = CAST(date_sub(CAST(GETDATE() AS DATE), 3) AS TIMESTAMP)
    ) xx

    LEFT JOIN (
        SELECT DISTINCT
            aams_code,
            ranking,
            start_datetime,
            MAX(start_datetime) OVER (PARTITION BY aams_code) AS max_start_datetime
        FROM    {SOURCE_CATALOG}.biitadwh.location_ranking
        WHERE   month >= date_format(add_months(current_date(), -1), 'yyyy/MM')
    ) yy
           ON  xx.partner_id       = yy.aams_code
           AND yy.start_datetime   = yy.max_start_datetime

    LEFT JOIN  {SOURCE_CATALOG}.biitaawpsismistg.sismi_location AS zz
           ON  xx.partner_id       = zz.aams_location_code

    WHERE  zz.activation_datetime IS NOT NULL

""")

df = df.cache()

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
