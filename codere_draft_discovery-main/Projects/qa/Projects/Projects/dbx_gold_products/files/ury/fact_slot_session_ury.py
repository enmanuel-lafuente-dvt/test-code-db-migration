# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — fact_slot_session_ury
# MAGIC
# MAGIC Fact de sesiones slot Uruguay. Construye sesiones combinando
# MAGIC **indicescalculadosonlinehora** con dimensiones **salas**, **fabricantes**
# MAGIC y **tematicas** desde Silver, aplicando LEAD window para generar end_time.
# MAGIC Importes en moneda original con columna `original_currency` (PESOS/DOLARES).
# MAGIC
# MAGIC **Fuentes (Silver Bolt):**
# MAGIC | Schema | Tablas |
# MAGIC |--------|--------|
# MAGIC | `slotsbi` | `indicescalculadosonlinehora`, `salas`, `fabricantes`, `tematicas` |
# MAGIC
# MAGIC **Estrategia de carga:**
# MAGIC | Parámetro | Valor |
# MAGIC |-----------|-------|
# MAGIC | `write_mode` primera cargas | `full` |
# MAGIC | `write_mode` carga diarias | `incremental` |
# MAGIC | `primary_keys` | `id_slot`, `start_datetime`, `hall_id` |
# MAGIC | `checkpoint_key` | `start_datetime` |
# MAGIC | `checkpoint_type` | `timestamp` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.checkpoints import Checkpoint, ensure_checkpoint_table, read_checkpoint, upsert_checkpoint
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

spark = get_spark()

init_framework()
context = ctx_context.get()

source_catalog = get_catalog_name(context.task.source.base_catalog_name, context.job.env)
source_schema = context.task.source.schema_name

target_catalog = context.target_catalog_name
target_schema = context.task.target_schema_name
target_table = context.task.target_table_name
target = f"{target_catalog}.{target_schema}.{target_table}"

print("=" * 65)
print("  fact_slot_session_ury")
print("=" * 65)
print(f"  ENV          : {context.job.env}")
print(f"  Source       : {source_catalog}.{source_schema}")
print(f"  Target       : {target}")
print(f"  Write mode   : {context.task.write_mode}")
print("=" * 65)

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
        target_catalog_name=target_catalog,
        target_schema_name=target_schema,
        target_table_name=target_table,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
    )

match context.task.write_mode:
    case "incremental":
        last_val = checkpoint.checkpoint_value if checkpoint else None
        incremental_filter = (
            f"AND A.FechaHora >= '{last_val}'"
            if last_val else ""
        )
        print(f"Modo incremental — último checkpoint: {last_val or 'Sin checkpoint previo — carga completa'}")
    case "full":
        incremental_filter = "AND A.FechaHora >= '2023-01-01'"
        print("Modo full — carga completa desde 2023-01-01")
    case "reprocess":
        if not context.task.reprocess_condition:
            raise ValueError("write_mode='reprocess' requiere reprocess_condition")
        incremental_filter = f"AND {context.task.reprocess_condition}"
        print(f"Modo reprocess — filtro: {context.task.reprocess_condition}")
    case _:
        raise ValueError(f"write_mode no soportado: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Transformación via SQL

# COMMAND ----------

df = spark.sql(f"""
    SELECT
        'URY'                                AS cod_country,
        A.codigo_dgc                         AS id_slot,
        CASE UPPER(B.descripcion_sala)
            WHEN 'CARRASCO NOBILE DOLARES'  THEN '11'
            WHEN 'CARRASCO NOBILE PESOS'    THEN '11'
            WHEN '18 DE JULIO'              THEN '30'
            WHEN 'GEANT'                    THEN '32'
            WHEN 'LAS PIEDRAS'              THEN '170'
            WHEN 'MONTEVIDEO SHOPPING'      THEN '31'
            WHEN 'NUEVO CENTRO'             THEN '47'
        END                                  AS hall_id,
        CASE WHEN UPPER(B.descripcion_sala) IN ('CARRASCO NOBILE DOLARES', 'CARRASCO NOBILE PESOS')
             THEN 'CARRASCO'
             ELSE UPPER(B.descripcion_sala)
        END                                  AS hall_name,
        C.nombre_fab                         AS manufacturer,
        D.nom_tematica                       AS theme,
        A.Denominacion                       AS denomination,
        CAST(ROUND(A.hold_teorico, 2) AS DECIMAL(10,2)) AS theoretical_hold,
        A.FechaHora                          AS start_datetime,
        LEAD(A.FechaHora) OVER (
            PARTITION BY A.nro_serie
            ORDER BY A.FechaHora
        )                                    AS end_datetime,
        CAST(A.ind_MB AS DOUBLE)             AS coin_in,
        CAST(A.ind_cout AS DOUBLE)           AS coin_out,
        CAST(A.ind_JP AS DOUBLE)             AS jackpot,
        CAST(A.ind_MB - A.ind_cout - A.ind_JP AS DOUBLE) AS win,
        A.partidas                           AS num_spin,
        CASE WHEN A.cod_sala_contador = '040108'
             THEN 'DOLARES'
             ELSE 'PESOS'
        END                                  AS original_currency
    FROM {source_catalog}.{source_schema}.indicescalculadosonlinehora A
    LEFT JOIN {source_catalog}.{source_schema}.salas B
        ON A.cod_sala_contador = B.cod_sala
    LEFT JOIN {source_catalog}.{source_schema}.fabricantes C
        ON A.fabricante = C.cod_fab
    LEFT JOIN {source_catalog}.{source_schema}.tematicas D
        ON A.juegop = D.cod_tematica
    WHERE (
            A.ind_MB <> 0
            OR A.ind_cout <> 0
            OR A.ind_JP <> 0
            OR A.partidas <> 0
        )
        {incremental_filter}
""")

df.cache()
print(f"Registros: {df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escritura en destino

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=target_catalog,
    schema_name=target_schema,
    table_name=target_table,
    schema=df.schema,
    schema_evolution=True,
)

match context.task.write_mode:
    case "incremental":
        upsert_to_table(
            spark=spark,
            df=df,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
            primary_keys=context.task.primary_keys,
        )
    case "full":
        overwrite_table(
            df=df,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
        )
    case _:
        raise ValueError(f"write_mode no soportado: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Checkpoint

# COMMAND ----------

try:
    if (
        context.task.write_mode == "incremental"
        and context.task.checkpoint_key
        and context.task.checkpoint_type
    ):
        max_value = df.agg({"start_datetime": "max"}).first()[0]
        if max_value is not None:
            upsert_checkpoint(
                spark=spark,
                checkpoint_catalog_name=context.checkpoint_catalog_name,
                checkpoint_schema_name=context.checkpoint_schema_name,
                checkpoint_table_name=context.checkpoint_table_name,
                checkpoint=Checkpoint(
                    target_catalog_name=target_catalog,
                    target_schema_name=target_schema,
                    target_table_name=target_table,
                    checkpoint_key=context.task.checkpoint_key,
                    checkpoint_value=str(max_value),
                    checkpoint_type=context.task.checkpoint_type,
                ),
            )
            print(f"Checkpoint actualizado: {max_value}")
        else:
            print("Sin datos nuevos — checkpoint sin cambios.")
    else:
        print(f"Modo {context.task.write_mode} — checkpoint no modificado.")
finally:
    df.unpersist()

print("OK - fact_slot_session_ury completado")
