# Databricks notebook source

# MAGIC %md
# MAGIC # Staging — fact_machine_counter_ita
# MAGIC
# MAGIC **Propósito:** Informe 9 — lectura diaria de rendimiento de slots (AWP y VLT) por máquina y sala.
# MAGIC Coin in, coin out y num_spin por `id_slot + hall_id + día`.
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
# MAGIC | `cod_country` | Literal `'ITA'` (ISO 3166-1 alpha-3) | |
# MAGIC | `id_slot` | Código del aparato (AWP) o VLT | ✓ |
# MAGIC | `hall_id` | Código AAMS de la ubicación | ✓ |
# MAGIC | `start_date` | Fecha de lectura | ✓ |
# MAGIC | `end_date` | Fecha de lectura (igual a start_date) | |
# MAGIC | `coin_in` | Dinero introducido (AWP: coin_in / VLT: bet) | |
# MAGIC | `coin_out` | Dinero pagado (AWP: coin_out / VLT: win) | |
# MAGIC | `num_spin` | Número de partidas (NULL en AWP / num_bets en VLT) | |
# MAGIC | `delegation` | Cluster del gestor | |
# MAGIC
# MAGIC ## Estrategia de carga
# MAGIC | Parámetro | Valor |
# MAGIC |-----------|-------|
# MAGIC | `write_mode` | `full` (overwrite — ventana acotada) |
# MAGIC | `primary_keys` | `id_slot`, `hall_id`, `start_date` |
# MAGIC | Filtro AWP | `CAST(reading_datetime AS DATE)` ∈ `[2023-01-01, hoy-3]` |
# MAGIC | Filtro VLT | `CAST(period_datetime AS DATE)`  ∈ `[2023-01-01, hoy-3]` |
# MAGIC
# MAGIC > Alineado con el Informe 9 SQL Server: rango `[2023-01-01, hoy-3]` (cota superior cerrada, como el resto de gold ITA).
# MAGIC > `hall_id = COALESCE(au_code, aams_code)` (código preferente AU).
# MAGIC > `end_date` se calcula con `LEAD` por slot (fecha de la siguiente lectura, o `start_date+1` si es la última).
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
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, overwrite_where_table, upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

SOURCE_CATALOG = get_catalog_name("silver_pazbibdita", context.job.env)   # dv_silver_pazbibdita / qa_ / pd_

LOWER_BOUND_DATE = "2023-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Transformación via SQL
# MAGIC
# MAGIC Rango fijo `[2023-01-01, hoy-3]` aplicado en el `WHERE` de cada bloque.
# MAGIC
# MAGIC **Bloque AWP:** `biitaawpdm` — lectura diaria de aparatos
# MAGIC **Bloque VLT:** `biitavltdm` — mensajes de terminales de lotería

# COMMAND ----------

# Rango histórico [2023-01-01, hoy-3] alineado con el Informe 9 y el resto de gold ITA.
where_awp = (
    f"WHERE CAST(x.reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}') "
    f"AND CAST(x.reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)"
)
where_vlt = (
    f"WHERE CAST(x.period_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}') "
    f"AND CAST(x.period_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)"
)

# COMMAND ----------

df = spark.sql(f"""

    -- =========================================================
    -- BLOQUE 1: AWP (Amusement With Prize)
    -- Fuente: {SOURCE_CATALOG}.biitaawpdm
    -- =========================================================
    SELECT
        'ITA'                                       AS cod_country,
        w.code                                      AS id_slot,
        COALESCE(u.au_code, u.aams_code)            AS hall_id,
        CAST(x.reading_datetime AS DATE)            AS start_date,
        COALESCE(
            CAST(LEAD(x.reading_datetime) OVER (PARTITION BY w.code ORDER BY x.reading_datetime) AS DATE),
            DATE_ADD(CAST(x.reading_datetime AS DATE), 1)
        )                                           AS end_date,
        x.coin_in                                   AS coin_in,
        x.coin_out                                  AS coin_out,
        CAST(NULL AS LONG)                          AS num_spin,
        y.cluster_name                              AS delegation

    FROM       {SOURCE_CATALOG}.biitaawpdm.fact_awp_reading  AS x

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_manager       AS y
           ON  x.manager_id  = y.id_gestore
           AND x.location_id <> 1

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_location      AS u
           ON  x.location_id = u.id_location
           AND u.id_location <> 1

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine       AS w
           ON  x.machine_id  = w.id_machine

    {where_awp}

    UNION ALL

    -- =========================================================
    -- BLOQUE 2: VLT (Video Lottery Terminal)
    -- Fuente: {SOURCE_CATALOG}.biitavltdm
    -- =========================================================
    SELECT DISTINCT
        'ITA'                                       AS cod_country,
        w.code                                      AS id_slot,
        COALESCE(u.au_code, u.aams_code)            AS hall_id,
        CAST(x.period_datetime AS DATE)             AS start_date,
        COALESCE(
            CAST(LEAD(x.period_datetime) OVER (PARTITION BY w.code ORDER BY x.period_datetime) AS DATE),
            DATE_ADD(CAST(x.period_datetime AS DATE), 1)
        )                                           AS end_date,
        x.bet                                       AS coin_in,
        x.win                                       AS coin_out,
        x.num_bets                                  AS num_spin,
        y.cluster_name                              AS delegation

    FROM       {SOURCE_CATALOG}.biitavltdm.fact_vlt_game_message  AS x

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_manager            AS y
           ON  x.id_manager  = y.id_manager

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_location           AS u
           ON  x.id_location = u.id_location

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_vlt                AS w
           ON  x.id_vlt      = w.id_vlt

    {where_vlt}

""")

df.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Escritura en destino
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
# MAGIC ## 5. Liberación de caché

# COMMAND ----------

df.unpersist()
