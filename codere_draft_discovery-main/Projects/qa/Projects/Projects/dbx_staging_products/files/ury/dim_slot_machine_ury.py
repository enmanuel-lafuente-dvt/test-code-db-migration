# Databricks notebook source
# MAGIC %md
# MAGIC # ETL dim_slot_machine_ury - Dimension de Maquinas Slot Uruguay
# MAGIC
# MAGIC Construye la dimension de maquinas slot combinando **maestro** (estado actual)
# MAGIC y **modificaciones** (historial de cambios) desde Silver, aplicando LEAD window
# MAGIC para generar rangos Start_date/End_date por maquina.
# MAGIC
# MAGIC - **Fuente:** `silver_bolt.slotsbi.maestro_uruguay` + `silver_bolt.slotsbi.modificacion_uruguay`
# MAGIC - **Destino:** `enrch_products.slots.dim_slot_machine_ury`
# MAGIC - **Merge key:** `slot_id` + `start_date` + `hall_name` + `num_operativo`

# COMMAND ----------

from dbx_library import init_framework, ctx_context
from dbx_library.catalog import get_catalog_name, table_exists, ensure_schema
from dbx_library.logging import get_logger
from dbx_library.utils import get_spark
from dbx_library.writers import overwrite_table, upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuracion

# COMMAND ----------

TARGET_TABLES = [
    ("enrch_products", "slots", "dim_slot_machine_ury"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta SQL

# COMMAND ----------

QUERY = """
SELECT
    'URY' AS cod_country,
    'Uruguay - HRU' AS country,
    slot_id,
    num_operativo,
    CASE UPPER(hall_name)
        WHEN '18 DE JULIO'          THEN '040101'
        WHEN 'CARRASCO'             THEN '040107'
        WHEN 'GEANT'               THEN '040303'
        WHEN 'LAS PIEDRAS'         THEN '040204'
        WHEN 'MONTEVIDEO SHOPPING'  THEN '040102'
        WHEN 'NUEVO CENTRO'        THEN '040103'
        WHEN 'PANDO'               THEN '040405'
        ELSE NULL
    END AS hall_id,
    hall_name,
    manufacturer,
    theme,
    game_type,
    NULL AS bank_id,
    NULL AS position,
    NULL AS zone,
    denomination,
    theoretical_hold,
    progressive,
    NULL AS linea_comercial,
    gabinete,
    CAST(manufacture_year AS INTEGER) AS manufacture_year,
    start_date,
    end_date,
    CASE WHEN end_date IS NULL THEN 'Activo' ELSE 'Inactivo' END AS state,
    CURRENT_TIMESTAMP() AS insert_date,
    CURRENT_TIMESTAMP() AS update_date
FROM (
    SELECT
        slot_id,
        num_operativo,
        hall_name,
        manufacturer,
        theme,
        game_type,
        denomination,
        theoretical_hold,
        progressive,
        gabinete,
        manufacture_year,
        status_date AS start_date,
        LEAD(status_date) OVER (PARTITION BY slot_id ORDER BY status_date) AS end_date
    FROM (
        SELECT
            CAST(f_instalacion AS DATE) AS status_date,
            CAST(nro_serie AS STRING) AS slot_id,
            CAST(nro_slots AS STRING) AS num_operativo,
            sala AS hall_name,
            fabricante AS manufacturer,
            juego AS theme,
            familia AS game_type,
            REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(denominacion, ' ', ''), '\\$', ''), '(?i)denomulti', '') AS denomination,
            CAST(hold_teorico AS STRING) AS theoretical_hold,
            aporte_progresivo AS progressive,
            gabinete,
            ano_fabricacion AS manufacture_year
        FROM {source_catalog}.{source_schema}.maestro_uruguay

        UNION ALL

        SELECT
            CAST(fecha_modificacion AS DATE) AS status_date,
            CAST(nro_serie AS STRING) AS slot_id,
            CAST(slot AS STRING) AS num_operativo,
            sala AS hall_name,
            fabricante AS manufacturer,
            juego AS theme,
            familia AS game_type,
            REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(denominacion, ' ', ''), '\\$', ''), '(?i)denomulti', '') AS denomination,
            CAST(hold_teorico AS STRING) AS theoretical_hold,
            aporte_progresivo AS progressive,
            gabinete,
            ano_fabricacion AS manufacture_year
        FROM {source_catalog}.{source_schema}.modificacion_uruguay
    ) unioned
) with_dates
"""

# COMMAND ----------

# MAGIC %md
# MAGIC # Funcion principal

# COMMAND ----------

def run():
    """Ejecuta el pipeline ETL de dim_slot_machine_ury."""

    init_framework()
    context = ctx_context.get()
    logger = get_logger()
    spark = get_spark()

    # Configuracion
    env = context.job.env
    base_catalog, target_schema, target_table = TARGET_TABLES[0]
    target_catalog = get_catalog_name(base_catalog=base_catalog, env=env)

    # Source
    source_catalog = get_catalog_name(base_catalog="silver_bolt", env=env)
    source_schema = "slotsbi"
    target_qualified = f"{target_catalog}.{target_schema}.{target_table}"

    logger.info(f"Iniciando ETL dim_slot_machine_ury")
    logger.info(f"Source: {source_catalog}.{source_schema}")
    logger.info(f"Target: {target_qualified}")

    # TRANSFORMACION
    logger.info("Ejecutando consulta...")
    df_final = spark.sql(
        QUERY.format(
            source_catalog=source_catalog,
            source_schema=source_schema,
        )
    )

    final_count = df_final.count()
    logger.info(f"Registros finales: {final_count}")

    if final_count == 0:
        logger.warning("No hay registros para escribir. Proceso finalizado.")
        return

    # ESCRITURA
    logger.info(f"Escribiendo {final_count} registros a {target_qualified}...")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    ensure_schema(spark, target_catalog, target_schema)

    if not table_exists(spark, target_catalog, target_schema, target_table):
        result = overwrite_table(
            df=df_final,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
            writer_options={
                "mergeSchema": "true",
                "overwriteSchema": "true",
            },
        )
        logger.info(f"Tabla {target_qualified} creada (full load): {result.rows_written} filas")
    else:
        result = upsert_to_table(
            spark=spark,
            df=df_final,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
            primary_keys=["slot_id", "start_date", "hall_name", "num_operativo"],
        )
        logger.info(f"MERGE en {target_qualified} completado: {result.rows_written} filas")

    logger.info("ETL dim_slot_machine_ury completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC # Entry point

# COMMAND ----------

if __name__ == "__main__":
    run()
