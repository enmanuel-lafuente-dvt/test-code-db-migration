# Databricks notebook source
# MAGIC %md
# MAGIC # ETL dim_hall_ury - Enrichment a Gold
# MAGIC
# MAGIC Lee la dimension de salas desde la capa Enrichment y la vuelca en Gold.
# MAGIC
# MAGIC - **Fuente:** `dv_enrch_products.corporate.dim_hall_ury`
# MAGIC - **Destino:** `dv_gold_products.corporate.dim_hall_ury`
# MAGIC - **Modo escritura:** Overwrite / Upsert (merge)
# MAGIC - **Merge key:** `src_hall_id`

# COMMAND ----------

from dbx_library.catalog import table_exists, ensure_schema
from dbx_library.config import setup_get_config_and_get_logger
from dbx_library.utils import get_spark
from dbx_library.writers import overwrite_table, upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuracion

# COMMAND ----------

spark = get_spark()

SOURCE_CATALOG = "dv_enrch_products"
SOURCE_SCHEMA = "corporate"
SOURCE_TABLE = "dim_hall_ury"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "corporate"
TARGET_TABLE = "dim_hall_ury"

PRIMARY_KEY = ["src_hall_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC # Funcion principal

# COMMAND ----------

def run():
    """Ejecuta el pipeline ETL dim_hall_ury Enrichment -> Gold."""

    _config, logger = setup_get_config_and_get_logger(
        process_name=TARGET_TABLE,
        env="dev",
        target_catalog_name=TARGET_CATALOG,
        target_schema_name=TARGET_SCHEMA,
        target_table_name=TARGET_TABLE,
        config_path="/Volumes/dv_resources/config/config/config.yml",
        logging_folder_name="gold",
    )

    source_qualified = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
    target_qualified = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

    logger.info(f"Iniciando ETL dim_hall_ury Enrichment -> Gold")
    logger.info(f"Source: {source_qualified}")
    logger.info(f"Target: {target_qualified}")

    # LECTURA
    logger.info(f"Leyendo tabla {source_qualified}...")
    df = spark.table(source_qualified)
    row_count = df.count()
    logger.info(f"Registros leidos: {row_count}")

    if row_count == 0:
        logger.warning("No hay registros en la tabla fuente. Proceso finalizado.")
        return

    # ESCRITURA
    logger.info(f"Escribiendo {row_count} registros a {target_qualified}...")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    ensure_schema(spark, TARGET_CATALOG, TARGET_SCHEMA)

    if not table_exists(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE):
        result = overwrite_table(
            df=df,
            catalog_name=TARGET_CATALOG,
            schema_name=TARGET_SCHEMA,
            table_name=TARGET_TABLE,
            writer_options={
                "mergeSchema": "true",
                "overwriteSchema": "true",
            },
        )
        logger.info(f"Tabla {target_qualified} creada (full load): {result.rows_written} filas")
    else:
        merge_keys = " AND ".join(
            [f"target.{k} = source.{k}" for k in PRIMARY_KEY]
        )
        result = upsert_to_table(
            spark=spark,
            df=df,
            catalog_name=TARGET_CATALOG,
            schema_name=TARGET_SCHEMA,
            table_name=TARGET_TABLE,
            merge_condition=merge_keys,
            target_alias="target",
            source_alias="source",
        )
        logger.info(f"MERGE en {target_qualified} completado: {result.rows_written} filas")

    logger.info("ETL dim_hall_ury Enrichment -> Gold completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC # Entry point

# COMMAND ----------

if __name__ == "__main__":
    run()
