# Databricks notebook source

# MAGIC %md
# MAGIC # Staging — dim_slot_machine_ita
# MAGIC
# MAGIC **Propósito:** Informe 8 — inventario de máquinas slot de Italia (AWP y VLT)
# MAGIC con especificaciones técnicas, fechas de actividad y estado operativo.
# MAGIC
# MAGIC ## Fuentes (`dv_silver_pazbibdita`)
# MAGIC
# MAGIC | Bloque | Schema | Tablas |
# MAGIC |--------|--------|--------|
# MAGIC | AWP | `biitaawpdm` | `fact_awp_reading`, `dim_manager`, `dim_machine`, `dim_model`, `dim_machine_physical_status` |
# MAGIC | AWP | `mds` | `awp_model` |
# MAGIC | VLT | `biitavltdm` | `fact_vlt_game_message`, `dim_manager`, `dim_vlt`, `dim_game_system` |
# MAGIC
# MAGIC ## Campos de salida
# MAGIC | Campo | Descripción |
# MAGIC |-------|-------------|
# MAGIC | `country` | Literal `'ITALIA'` |
# MAGIC | `slot_id` | Código del aparato (AWP) o VLT |
# MAGIC | `slot_type` | Tipo: `'AWP'` o `'VLT'` |
# MAGIC | `slot_name` | Nombre del modelo AWP (`awp_model.name`) o modelo VLT (`dim_vlt.model`) |
# MAGIC | `theme` | Juego AWP (`awp_model.game`) / NULL (VLT) |
# MAGIC | `multijuego` | Flag multi-juego (`dim_model.is_multigame`) / `'NO'` (VLT) |
# MAGIC | `ciclo` | Partidas por ciclo (`dim_model.num_cycle_games`) / 5000000 (VLT) |
# MAGIC | `manufacturer` | Fabricante AAMS (AWP) o sistema de juego (VLT) |
# MAGIC | `game_type` | NULL |
# MAGIC | `light_or_full` | NULL |
# MAGIC | `maximum_prize` | 10000 (AWP) / 500000 (VLT) — en eurocéntimos |
# MAGIC | `bet_type` | Tipo de apuesta (`awp_model.bet_type`) / NULL (VLT) |
# MAGIC | `denomination` | Calculado desde `bet_type` (AWP) / 10 (VLT) — en eurocéntimos |
# MAGIC | `theoretical_hold` | 100 - win_percentage (AWP) / NULL (VLT) |
# MAGIC | `progressive` | NULL |
# MAGIC | `start_date` | MIN fecha de lectura |
# MAGIC | `end_date` | MAX fecha de lectura |
# MAGIC | `status` | Active/Inactive basado en estado físico (AWP) o actividad últimos 3 días (VLT) |
# MAGIC
# MAGIC ## Estrategia de carga
# MAGIC | Parámetro | Valor |
# MAGIC |-----------|-------|
# MAGIC | `write_mode` primera carga | `full` |
# MAGIC | `write_mode` carga diaria | `incremental` |
# MAGIC | `primary_keys` | `slot_id` |
# MAGIC | `checkpoint_key` | `start_date` |
# MAGIC | `checkpoint_type` | `date` |
# MAGIC | Filtro incremental | `start_date > checkpoint_value` |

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
# MAGIC **Con checkpoint** → `reading_datetime/period_datetime > checkpoint_value` → solo datos nuevos.
# MAGIC
# MAGIC **Bloque AWP:** `biitaawpdm` + `mds` — maximum_prize 10000, denomination desde bet_type
# MAGIC **Bloque VLT:** `biitavltdm` — maximum_prize 500000, denomination 10

# COMMAND ----------

# Filtro incremental basado en checkpoint
if checkpoint is not None:
    where_awp = f"WHERE  TO_DATE(x.reading_datetime) > '{checkpoint.checkpoint_value}'"
    where_vlt = f"WHERE  TO_DATE(x.period_datetime)  > '{checkpoint.checkpoint_value}'"
    where_left = f"AND  COALESCE(end_datetime, TIMESTAMP '2099-01-01') = '{checkpoint.checkpoint_value}'"
else:
    where_awp = ""
    where_vlt = ""
    where_left = ""

# COMMAND ----------

df = spark.sql(f"""

    -- =========================================================
    -- BLOQUE 1: AWP (Amusement With Prize)
    -- Fuente: {SOURCE_CATALOG}.biitaawpdm + {SOURCE_CATALOG}.mds
    -- =========================================================
    SELECT DISTINCT
        'ITALIA'                                    AS country,
        w.code                                      AS slot_id,
        'AWP'                                       AS slot_type,
        MA.name                                     AS slot_name,
        MA.game                                     AS theme,
        UPPER(z.is_multigame)                       AS multijuego,
        z.num_cycle_games                           AS ciclo,
        z.aams_manufacturer                         AS manufacturer,
        CAST(NULL AS STRING)                        AS game_type,
        CAST(NULL AS STRING)                        AS light_or_full,
        10000                                       AS maximum_prize,
        MA.bet_type                                 AS bet_type,
        CASE
            WHEN MA.bet_type RLIKE '[A-Za-z]'
                 OR MA.bet_type IS NULL THEN 0
            ELSE TRY_CAST(
                LEFT(
                    MA.bet_type,
                    LOCATE('/', CONCAT(MA.bet_type, '/')) - 1
                ) AS INT
            )
        END                                         AS denomination,
        100 - z.win_percentage                      AS theoretical_hold,
        CAST(NULL AS STRING)                        AS progressive,
        CAST(MIN(x.reading_datetime) AS DATE)       AS start_date,
        CAST(MAX(x.reading_datetime) AS DATE)       AS end_date,
        CASE
            WHEN sc.physical_status = 'IN LOCALE' THEN 'ACTIVO'
            ELSE 'INACTIVO'
        END                                         AS status

    FROM       {SOURCE_CATALOG}.biitaawpdm.fact_awp_reading              AS x

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_manager                   AS y
           ON  x.manager_id   = y.id_gestore
           AND x.location_id <> 1
           AND y.type          IN ('SOCIO', 'OPERBINGO')

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine                   AS w
           ON  x.machine_id   = w.id_machine

    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_model                     AS z
           ON  x.model_id     = z.id_model

    INNER JOIN {SOURCE_CATALOG}.mds.awp_model                            AS MA
           ON  MA.code         = z.code

    LEFT JOIN  {SOURCE_CATALOG}.biitaawpdm.dim_machine_physical_status   AS sc
           ON  x.src_code_id  = sc.machine_code
        {where_left}

    {where_awp}

    GROUP BY
           w.code,
           z.is_multigame,
           z.num_cycle_games,
           z.aams_manufacturer,
           MA.name,
           MA.game,
           z.aams_card_commercial_name,
           z.win_percentage,
           MA.bet_type,
           CASE
               WHEN MA.bet_type RLIKE '[A-Za-z]'
                    OR MA.bet_type IS NULL THEN 0
               ELSE TRY_CAST(
                   LEFT(
                       MA.bet_type,
                       LOCATE('/', CONCAT(MA.bet_type, '/')) - 1
                   ) AS INT
               )
           END,
           CASE
               WHEN sc.physical_status = 'IN LOCALE' THEN 'ACTIVO'
               ELSE 'INACTIVO'
           END

    UNION ALL

    -- =========================================================
    -- BLOQUE 2: VLT (Video Lottery Terminal)
    -- Fuente: {SOURCE_CATALOG}.biitavltdm
    -- =========================================================
    SELECT DISTINCT
        'ITALIA'                                    AS country,
        w.code                                      AS slot_id,
        'VLT'                                       AS slot_type,
        w.model                                     AS slot_name,
        CAST(NULL AS STRING)                        AS theme,
        'NO'                                        AS multijuego,
        5000000                                     AS ciclo,
        sg.game_system                              AS manufacturer,
        CAST(NULL AS STRING)                        AS game_type,
        CAST(NULL AS STRING)                        AS light_or_full,
        500000                                      AS maximum_prize,
        CAST(NULL AS STRING)                        AS bet_type,
        10                                          AS denomination,
        CAST(NULL AS DOUBLE)                        AS theoretical_hold,
        CAST(NULL AS STRING)                        AS progressive,
        CAST(MIN(x.period_datetime) AS DATE)        AS start_date,
        CAST(MAX(x.period_datetime) AS DATE)        AS end_date,
        CASE
            WHEN ac.code IS NOT NULL THEN 'ACTIVO'
            ELSE 'INACTIVO'
        END                                         AS status

    FROM       {SOURCE_CATALOG}.biitavltdm.fact_vlt_game_message         AS x

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_manager                   AS y
           ON  x.id_manager     = y.id_manager
           AND y.type           IN ('SOCIO', 'OPERBINGO')

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_vlt                       AS w
           ON  x.id_vlt          = w.id_vlt

    INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_game_system               AS sg
           ON  x.id_game_system  = sg.id_game_system

    LEFT JOIN (
        SELECT DISTINCT w2.code
        FROM   {SOURCE_CATALOG}.biitavltdm.fact_vlt_game_message         AS a
        INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_vlt                   AS w2
               ON  a.id_vlt      = w2.id_vlt
        WHERE  CAST(a.period_datetime AS DATE) >= DATE_SUB(current_date(), 3)
    ) AS ac
           ON  w.code = ac.code

    {where_vlt}

    GROUP BY
           w.code,
           sg.game_system,
           w.model,
           CASE
               WHEN ac.code IS NOT NULL THEN 'ACTIVO'
               ELSE 'INACTIVO'
           END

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
