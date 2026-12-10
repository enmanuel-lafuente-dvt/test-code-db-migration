# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `dim_machine_counter` — ARG
# MAGIC
# MAGIC Contadores horarios de máquinas tragamonedas combinando estadísticas horarias con ajustes diarios.
# MAGIC
# MAGIC **Origen:** `{env}_silver_staging.siebel.sie_ods_hourly_stats` + `sie_ods_hourly_adjustments`
# MAGIC
# MAGIC **Destino:** `{env}_gold_products.slots.dim_machine_counter_arg`
# MAGIC
# MAGIC ---
# MAGIC ## Lógica
# MAGIC
# MAGIC 1. UNION ALL de `sie_ods_hourly_stats` (adjustment_flag=0) y `sie_ods_hourly_adjustments` (adjustment_flag=1)
# MAGIC 2. Mapeo hall_code → hall_id (códigos internos ARG)
# MAGIC 3. Agrega métricas por máquina + día + hora + sala
# MAGIC 4. Fase 2: enriquece atributos de máquina desde `dim_slot_machine_arg`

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

source_prefix = f"{context.task.source.catalog_name}.{context.task.source.schema_name}"
TARGET_TABLE  = f"{context.target_catalog_name}.{context.task.target_schema_name}.{context.task.target_table_name}"
STATS_TABLE   = f"{source_prefix}.sie_ods_hourly_stats"
ADJ_TABLE     = f"{source_prefix}.sie_ods_hourly_adjustments"
DIM_TABLE     = f"{context.target_catalog_name}.slots.dim_slot_machine_arg"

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

if context.task.write_mode == "full":
    range_row = spark.read.table(STATS_TABLE).agg(
        F.min("journey_date_id").alias("fec_ini"),
        F.max("journey_date_id").alias("fec_fin"),
    ).collect()[0]
    fec_ini_int = range_row["fec_ini"]
    fec_fin_int = range_row["fec_fin"]

elif context.task.write_mode == "incremental":
    if checkpoint is not None:
        fec_ini_int = int(str(checkpoint.checkpoint_value).replace("-", "")[:8]) + 1
        fec_fin_int = spark.read.table(STATS_TABLE).agg(
            F.max("journey_date_id")
        ).collect()[0][0]
    else:
        # Cold start: no hay checkpoint previo, procesar rango completo
        range_row = spark.read.table(STATS_TABLE).agg(
            F.min("journey_date_id").alias("fec_ini"),
            F.max("journey_date_id").alias("fec_fin"),
        ).collect()[0]
        fec_ini_int = range_row["fec_ini"]
        fec_fin_int = range_row["fec_fin"]

elif context.task.write_mode == "reprocess" and context.task.reprocess_condition:
    range_row = spark.read.table(STATS_TABLE).filter(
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
    raise ValueError("No hay datos en sie_ods_hourly_stats para el rango solicitado")

print(f"[DIM_MACHINE_COUNTER] Rango: {fec_ini_int} - {fec_fin_int}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Transformación

# COMMAND ----------

df = spark.sql(f"""
    SELECT
        'ARG'                                                                       AS Country,
        CASE
            WHEN A.hall_code = 201  THEN 760
            WHEN A.hall_code = 402  THEN 761
            WHEN A.hall_code = 401  THEN 762
            WHEN A.hall_code = 403  THEN 763
            WHEN A.hall_code = 404  THEN 764
            WHEN A.hall_code = 2001 THEN 765
            WHEN A.hall_code = 2301 THEN 766
            WHEN A.hall_code = 101  THEN 767
            WHEN A.hall_code = 2101 THEN 768
            WHEN A.hall_code = 301  THEN 769
            WHEN A.hall_code = 2401 THEN 770
            WHEN A.hall_code = 2501 THEN 771
            WHEN A.hall_code = 2201 THEN 772
            ELSE A.hall_code
        END                                                                         AS Hall_ID,
        CAST(A.uid AS INT)                                                          AS operation_id,
        to_date(CAST(COALESCE(A.journey_date_id, 19000101) AS STRING), 'yyyyMMdd') AS Start_Date,
        A.journey_date_id,
        A.hour_slot_code                                                            AS Start_time,
        SUM(A.coin_in)                                                              AS CoinIn,
        SUM(A.coin_out)                                                             AS CoinOut,
        SUM(A.calculated_win)                                                       AS Win,
        SUM(A.games_played)                                                         AS Spins,
        CAST(NULL AS STRING)                                                        AS NumSerieFabricante,
        CAST(NULL AS STRING)                                                        AS Manufacturer,
        CAST(NULL AS STRING)                                                        AS Theme,
        CAST(NULL AS DECIMAL(18,4))                                                 AS Denomination,
        CAST(NULL AS DECIMAL(10,4))                                                 AS Theo_Hold,
        CAST(NULL AS DECIMAL(10,4))                                                 AS progressive,
        current_timestamp()                                                         AS creation_date,
        current_timestamp()                                                         AS modification_date
    FROM (
        -- Datos horarios originales (adjustment_flag = 0)
        SELECT uid, journey_date_id, coin_in, coin_out, calculated_win, games_played, hall_code, hour_slot_code
        FROM {STATS_TABLE}
        WHERE adjustment_flag = 0
          AND to_date(CAST(journey_date_id AS STRING), 'yyyyMMdd') >= to_date('{fec_ini_int}', 'yyyyMMdd')
          AND to_date(CAST(journey_date_id AS STRING), 'yyyyMMdd') <= to_date('{fec_fin_int}', 'yyyyMMdd')

        UNION ALL

        -- Ajustes diarios (adjustment_flag = 1)
        SELECT uid, journey_date_id, coin_in, coin_out, calculated_win, games_played, hall_code, hour_slot_code
        FROM {ADJ_TABLE}
        WHERE adjustment_flag = 1
          AND to_date(CAST(journey_date_id AS STRING), 'yyyyMMdd') >= to_date('{fec_ini_int}', 'yyyyMMdd')
          AND to_date(CAST(journey_date_id AS STRING), 'yyyyMMdd') <= to_date('{fec_fin_int}', 'yyyyMMdd')
    ) A
    WHERE to_date(CAST(COALESCE(A.journey_date_id, 19000101) AS STRING), 'yyyyMMdd') >= to_date('{fec_ini_int}', 'yyyyMMdd')
      AND to_date(CAST(COALESCE(A.journey_date_id, 19000101) AS STRING), 'yyyyMMdd') <= to_date('{fec_fin_int}', 'yyyyMMdd')
      AND A.hall_code <> 0
    GROUP BY Country, Hall_ID, operation_id, Start_Date, journey_date_id, Start_time
    ORDER BY Start_Date ASC
""")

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
                    primary_keys=["Country", "Hall_ID", "operation_id", "journey_date_id", "Start_time"],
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
                    raise ValueError("reprocess_condition es obligatorio cuando write_mode='reprocess'")
                overwrite_where_table(
                    spark=spark,
                    df=df,
                    catalog_name=context.target_catalog_name,
                    schema_name=context.task.target_schema_name,
                    table_name=context.task.target_table_name,
                    delete_condition=f"journey_date_id >= {fec_ini_int} AND journey_date_id <= {fec_fin_int}",
                )
            case _:
                raise ValueError(f"write_mode desconocido: {context.task.write_mode}")

        print(f"  dim_machine_counter_arg actualizado")
    else:
        print("  Sin datos en el rango — no se escribe")

finally:
    df.unpersist()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Fase 2: Enriquecimiento de atributos de máquina

# COMMAND ----------

if total > 0:
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _dim_siebel_clean AS
        SELECT *
        FROM (
            SELECT
                id_slot AS slot_id,
                manufacturer,
                theme,
                denomination,
                theoretical_hold,
                progressive,
                operation_id,
                ROW_NUMBER() OVER (
                    PARTITION BY operation_id
                    ORDER BY
                        (CASE WHEN manufacturer     IS NOT NULL THEN 1 ELSE 0 END +
                         CASE WHEN theme            IS NOT NULL THEN 1 ELSE 0 END +
                         CASE WHEN denomination     IS NOT NULL THEN 1 ELSE 0 END +
                         CASE WHEN theoretical_hold IS NOT NULL THEN 1 ELSE 0 END +
                         CASE WHEN progressive      IS NOT NULL THEN 1 ELSE 0 END) DESC,
                        start_date DESC
                ) AS rn
            FROM {DIM_TABLE}
            WHERE id_slot IS NOT NULL
              AND id_slot NOT LIKE 'S/N%'
        )
        WHERE rn = 1
    """)

    _existing_cols = {f.name.lower() for f in spark.read.table(TARGET_TABLE).schema.fields}
    _phase2_cols = [
        ("NumSerieFabricante", "STRING"),
        ("Manufacturer",       "STRING"),
        ("Theme",              "STRING"),
        ("Denomination",       "DECIMAL(18,4)"),
        ("Theo_Hold",          "DECIMAL(10,4)"),
        ("progressive",        "DECIMAL(10,4)"),
    ]
    for _col, _type in _phase2_cols:
        if _col.lower() not in _existing_cols:
            spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD COLUMN {_col} {_type}")
            print(f"  Columna añadida: {_col} {_type}")

    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS g
        USING _dim_siebel_clean AS s
        ON try_cast(g.operation_id AS STRING) = try_cast(s.operation_id AS STRING)
        WHEN MATCHED THEN UPDATE SET
            g.NumSerieFabricante = s.slot_id,
            g.Manufacturer       = s.manufacturer,
            g.Theme              = s.theme,
            g.Denomination       = try_cast(regexp_replace(cast(s.denomination     as string), ',', '.') as decimal(18,4)),
            g.Theo_Hold          = try_cast(regexp_replace(cast(s.theoretical_hold as string), ',', '.') as decimal(10,4)),
            g.progressive        = coalesce(try_cast(regexp_replace(cast(s.progressive as string), ',', '.') as decimal(10,4)), 0.0)
    """)

    print("  Atributos de maquina actualizados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Actualización de checkpoint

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
