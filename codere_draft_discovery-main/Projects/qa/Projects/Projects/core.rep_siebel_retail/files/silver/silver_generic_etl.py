# Databricks notebook source
# MAGIC %md
# MAGIC # Silver ETL — Genérico
# MAGIC
# MAGIC Template genérico para carga Silver usando `dbx_library`.
# MAGIC La fuente siempre es una tabla Bronze (CatalogSource).
# MAGIC
# MAGIC Transformaciones aplicadas a todas las tablas:
# MAGIC - Trim de columnas string
# MAGIC - Drop de columnas de auditoría Bronze (`_ingestion_timestamp`, `_ingestion_date`)
# MAGIC - Añade `_silver_ingestion_timestamp`
# MAGIC
# MAGIC Cubre los tres modos de escritura configurados en el job de Databricks:
# MAGIC
# MAGIC | Modo | Comportamiento |
# MAGIC |---|---|
# MAGIC | `incremental` | Upsert de registros nuevos desde el último checkpoint |
# MAGIC | `full` | Sobreescritura completa de la tabla destino |
# MAGIC | `reprocess` | Borrado + recarga del rango indicado en `reprocess_condition` |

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
import pyspark.sql.functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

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
# MAGIC ## 4. Lectura y transformación
# MAGIC
# MAGIC Lee desde Bronze (CatalogSource) y aplica transformaciones Silver:
# MAGIC - Trim de todas las columnas string
# MAGIC - Drop de columnas de auditoría Bronze
# MAGIC - Añade `_silver_ingestion_timestamp`
# MAGIC
# MAGIC Aplica el filtro incremental si hay checkpoint previo.

# COMMAND ----------

df = context.task.source.read(spark)

# Trim string columns
for field in df.schema.fields:
    if field.dataType.simpleString() == "string":
        df = df.withColumn(field.name, F.trim(F.col(field.name)))

# Drop Bronze audit columns
df = df.drop("_ingestion_timestamp", "_ingestion_date")

# Add Silver audit column
df = df.withColumn("_silver_ingestion_timestamp", F.current_timestamp())

if context.task.write_mode == "incremental" and checkpoint is not None:
    df = df.filter(f"{checkpoint.checkpoint_key} > '{checkpoint.checkpoint_value}'")

df = df.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escritura en destino
# MAGIC
# MAGIC `ensure_table` crea el schema y la tabla si no existen (idempotente).
# MAGIC `schema_evolution=True` añade columnas nuevas si el esquema de Bronze evoluciona.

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
