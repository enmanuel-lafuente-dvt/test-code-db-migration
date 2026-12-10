# Databricks notebook source
# MAGIC %md
# MAGIC # ETL fact_slot_session_ury - Fact de Sesiones Slot Uruguay
# MAGIC
# MAGIC Construye la fact de sesiones slot combinando **indicescalculadosonlinehora**
# MAGIC con dimensiones **salas**, **fabricantes** y **tematicas** desde Silver,
# MAGIC aplicando LEAD window para generar End_Time por sesion.
# MAGIC
# MAGIC - **Fuente:** `silver_bolt.slotsbi.indicescalculadosonlinehora` + `salas` + `fabricantes` + `tematicas` + `dv_gold_corp.ury.exchange_rates`
# MAGIC - **Destino:** `enrch_products.slots.fact_slot_session_ury`
# MAGIC - **Merge key:** `Slot_ID` + `Start_Date` + `Start_Time` + `Hall_ID`

# COMMAND ----------

from datetime import date

from dbx_library.catalog import get_catalog_name, table_exists, ensure_schema
from dbx_library.config import setup_get_config_and_get_logger
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table, upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuracion

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

dbutils.widgets.text("fecha_produccion_inicio", "")
dbutils.widgets.text("fecha_inicio", "")
dbutils.widgets.text("fecha_fin", "")

TARGET_TABLES = [
    ("enrch_products", "slots", "fact_slot_session_ury"),
]

# COMMAND ----------

# MAGIC %md
# MAGIC # Consulta SQL

# COMMAND ----------

QUERY = """
SELECT
    'URY' AS Country,
    A.codigo_dgc AS Slot_ID,
    A.cod_sala_contador AS Hall_ID,
    B.descripcion_sala AS Hall_Name,
    C.nombre_fab AS Manufacturer,
    D.nom_tematica AS Theme,
    A.Denominacion AS Denomination,
    A.hold_teorico AS Theo_Hold,
    CAST(A.FechaHora AS DATE) AS Start_Date,
    date_format(A.FechaHora, 'HH:mm:ss') AS Start_Time,
    date_format(
        LEAD(A.FechaHora) OVER (
            PARTITION BY A.codigo_dgc
            ORDER BY A.FechaHora
        ), 'HH:mm:ss'
    ) AS End_Time,
    CASE
        WHEN A.cod_sala_contador = '040108'
        THEN A.ind_MB * E.exchange_rate
        ELSE A.ind_MB
    END AS CoinIn,
    CASE
        WHEN A.cod_sala_contador = '040108'
        THEN A.ind_cout * E.exchange_rate
        ELSE A.ind_cout
    END AS CoinOut,
    CASE
        WHEN A.cod_sala_contador = '040108'
        THEN A.ind_JP * E.exchange_rate
        ELSE A.ind_JP
    END AS JackPot,
    CASE
        WHEN A.cod_sala_contador = '040108'
        THEN (A.ind_MB - A.ind_cout - A.ind_JP) * E.exchange_rate
        ELSE (A.ind_MB - A.ind_cout - A.ind_JP)
    END AS Win,
    A.partidas AS Spins
FROM {source_catalog}.{source_schema}.indicescalculadosonlinehora A
LEFT JOIN {source_catalog}.{source_schema}.salas B
    ON A.cod_sala_contador = B.cod_sala
LEFT JOIN {source_catalog}.{source_schema}.fabricantes C
    ON A.fabricante = C.cod_fab
LEFT JOIN {source_catalog}.{source_schema}.tematicas D
    ON A.juegop = D.cod_tematica
LEFT JOIN dv_gold_corp.ury.exchange_rates E
    ON E.base_currency = 'USD'
    AND E.quote_currency = 'UYU'
    AND E.rate_code = 'M'
    AND E.date_valid_from = CAST(A.FechaHora AS DATE)
WHERE
    A.FechaProduccion >= '{fecha_produccion_inicio}'
    AND A.FechaHora >= '{fecha_inicio}'
    AND A.FechaHora < '{fecha_fin}'
    AND (
        A.ind_MB <> 0
        OR A.ind_cout <> 0
        OR A.ind_JP <> 0
        OR A.partidas <> 0
    )
"""

# COMMAND ----------

# MAGIC %md
# MAGIC # Funcion principal

# COMMAND ----------

def run():
    """Ejecuta el pipeline ETL de fact_slot_session_ury."""

    fecha_produccion_inicio = dbutils.widgets.get("fecha_produccion_inicio")
    fecha_inicio = dbutils.widgets.get("fecha_inicio")
    fecha_fin = dbutils.widgets.get("fecha_fin") or str(date.today())

    # Configuracion y logger via framework
    base_catalog, target_schema, target_table = TARGET_TABLES[0]
    target_catalog = get_catalog_name(base_catalog=base_catalog, env="dev")

    _config, logger = setup_get_config_and_get_logger(
        process_name=target_table,
        env="dev",
        target_catalog_name=target_catalog,
        target_schema_name=target_schema,
        target_table_name=target_table,
        config_path="/Volumes/dv_resources/config/config/config.yml",
        logging_folder_name="staging",
    )

    # Source
    source_catalog = get_catalog_name(base_catalog="silver_bolt", env="dev")
    source_schema = "slotsbi"
    target_qualified = f"{target_catalog}.{target_schema}.{target_table}"

    logger.info(f"Iniciando ETL fact_slot_session_ury")
    logger.info(f"Source: {source_catalog}.{source_schema}")
    logger.info(f"Target: {target_qualified}")
    logger.info(f"Rango: {fecha_inicio} a {fecha_fin}")

    # TRANSFORMACION
    logger.info("Ejecutando consulta...")
    df_final = spark.sql(
        QUERY.format(
            source_catalog=source_catalog,
            source_schema=source_schema,
            fecha_produccion_inicio=fecha_produccion_inicio,
            fecha_inicio=fecha_inicio,
            fecha_fin=fecha_fin,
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
            merge_condition="target.Slot_ID = source.Slot_ID AND target.Start_Date = source.Start_Date AND target.Start_Time = source.Start_Time AND target.Hall_ID = source.Hall_ID",
            target_alias="target",
            source_alias="source",
        )
        logger.info(f"MERGE en {target_qualified} completado: {result.rows_written} filas")

    logger.info("ETL fact_slot_session_ury completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC # Entry point

# COMMAND ----------

if __name__ == "__main__":
    run()
