# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ETL — Template
# MAGIC
# MAGIC Template genérico para carga Bronze usando `dbx_library`.
# MAGIC
# MAGIC Cubre los tres modos de escritura configurados en el job de Databricks:
# MAGIC
# MAGIC | Modo | Comportamiento |
# MAGIC |---|---|
# MAGIC | `incremental` | Upsert de registros nuevos desde el último checkpoint |
# MAGIC | `full` | Sobreescritura completa de la tabla destino |
# MAGIC | `reprocess` | Borrado + recarga del rango indicado en `reprocess_condition` |
# MAGIC
# MAGIC **Parámetros requeridos en el job:**
# MAGIC - `env`, `layer`, `write_mode`, `source`, `base_target_catalog_name`
# MAGIC - `target_schema_name`, `target_table_name`, `primary_keys`
# MAGIC - `checkpoint_key`, `checkpoint_type` _(solo modo incremental)_
# MAGIC - `reprocess_condition` _(solo modo reprocess)_

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import ensure_table
from dbx_library.transformations import add_ingestion_date_and_timestamp_columns
from dbx_library.writers import upsert_to_table, overwrite_table, overwrite_where_table
from dbx_library.checkpoints import (
    read_checkpoint,
    upsert_checkpoint,
    Checkpoint,
    ensure_checkpoint_table,
)
import pyspark.sql.functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework
# MAGIC
# MAGIC `init_framework()` lee los parámetros del job y configura el contexto global.
# MAGIC
# MAGIC Propiedades derivadas del contexto:
# MAGIC - `context.target_catalog_name` → `{env}_{base_target_catalog_name}`
# MAGIC - `context.checkpoint_catalog_name` → `{env}_resources`
# MAGIC - `context.task.source.read(spark)` → polimórfico: CatalogSource o JdbcSource

# COMMAND ----------

init_framework()
context = ctx_context.get()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint
# MAGIC
# MAGIC Solo activo en modo `incremental` y si `checkpoint_key` está configurado.
# MAGIC
# MAGIC Crea la tabla `etl_checkpoints` si no existe (idempotente) antes de leerla,
# MAGIC evitando el `AnalysisException` en la primera ejecución.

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
# MAGIC ## 4. Lectura y transformación
# MAGIC
# MAGIC Lee la fuente mediante polimorfismo (`CatalogSource` o `JdbcSource`).
# MAGIC Añade columnas de auditoría `_ingestion_timestamp` y `_ingestion_date`.
# MAGIC Aplica el filtro incremental como comparación SQL de cadenas.
# MAGIC
# MAGIC El `df.cache()` al final evita re-ejecutar el plan de lectura en pasos posteriores.

# COMMAND ----------

df = context.task.source.read(spark)
df = add_ingestion_date_and_timestamp_columns(df)

if context.task.write_mode == "incremental" and checkpoint is not None:
    df = df.filter(f"{checkpoint.checkpoint_key} > '{checkpoint.checkpoint_value}'")

df = df.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escritura en destino
# MAGIC
# MAGIC `ensure_table` crea el schema y la tabla si no existen (idempotente).
# MAGIC `schema_evolution=True` añade columnas nuevas si el esquema de la fuente evoluciona.
# MAGIC
# MAGIC La escritura se delega al modo configurado en el job:
# MAGIC - `incremental` → merge SCD1 por `primary_keys`
# MAGIC - `full` → sobreescritura completa
# MAGIC - `reprocess` → delete por condición + append (requiere `reprocess_condition`)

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
# MAGIC Persiste el nuevo checkpoint solo si hubo datos procesados en modo `incremental`.
# MAGIC El bloque `finally` garantiza que `df.unpersist()` se ejecuta siempre,
# MAGIC liberando la memoria del cache independientemente de si hay error.

# COMMAND ----------

try:
    if (
        context.task.write_mode == "incremental"
        and context.task.checkpoint_key
        and context.task.checkpoint_type
    ):
        max_value = df.agg(F.max(context.task.checkpoint_key)).first()[0]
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
