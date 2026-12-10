# Databricks notebook source
from pyspark.sql import DataFrame  # type:ignore
import pyspark.sql.functions as F  # type:ignore
from pyspark.dbutils import DBUtils  # type:ignore

from dbx_library import init_framework  # type:ignore
from dbx_library.context import ctx_context, Context  # type:ignore
from dbx_library.checkpoints import Checkpoint, read_checkpoint, upsert_checkpoint, ensure_checkpoint_table  # type:ignore
from dbx_library.readers import read_jdbc  # type:ignore
from dbx_library.writers import upsert_to_table, overwrite_table, append_to_table  # type:ignore
from dbx_library.catalog import ensure_table  # type:ignore
from dbx_library.logging import get_logger  # type:ignore
from dbx_library.utils import get_spark  # type:ignore

# COMMAND ----------

init_framework()
logger = get_logger()
spark = get_spark()
dbutils = DBUtils(spark)

# COMMAND ----------

def get_required_param(name: str) -> str:
    try:
        value = dbutils.widgets.get(name)
        if value:
            return value
    except Exception:
        pass
    raise RuntimeError(f"Required `{name}` parameter not provided")


CONNECTION_STRING = dbutils.secrets.get(
    scope=get_required_param("connection_string_secret_scope"),
    key=get_required_param("connection_string_secret_key"),
)
qualified_table = get_required_param("qualified_table")

FULL_LOAD_BLOCK_SIZE = 2_000_000

# Parámetros opcionales de reproceso (vacíos = flujo normal)
def _get_optional_param(name: str) -> str:
    try:
        return dbutils.widgets.get(name) or ""
    except Exception:
        return ""

# COMMAND ----------


def transform_and_ensure_table(df: DataFrame, context: Context) -> DataFrame:
    df = df.withColumn("process_date", F.current_timestamp())
    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
        schema=df.schema,
    )
    return df


def get_uln_id(table_name: str) -> int:
    """Busca el ID de notificación en Update_Log_Notifications para la tabla dada."""
    query = f"(SELECT uln_id FROM dbo.Update_Log_Notifications WHERE uln_Description = '{table_name}') AS _uln" 
    df = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=query)
    row = df.first() 
    if row is None:
        raise RuntimeError(
            f"Table '{table_name}' not found in Update_Log_Notifications"
        )
    return row["uln_id"]


def build_update_log_pushdown_incremental(
    qualified_table: str, primary_key: str, uln_id: int, last_checkpoint_value: str
) -> str:
    """
    Modo incremental: solo filas que cambiaron desde el último checkpoint.
    Equivale a: CTE(Update_Log WHERE ul_Increment_Id > last) JOIN tabla.
    Reescrito como subqueries anidadas para compatibilidad con JDBC dbtable.
    """
    return f"""(
        SELECT
            t.*,
            ISNULL(ul.ul_Increment_Id, 0) AS LastLoadedIncrementId,
            ISNULL(ul.ul_Action_occurred, 0) AS sq_operation_id,
            ISNULL(ul.ul_date, '1900-01-01') AS ActionDate
        FROM (
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY ul_id ORDER BY ul_increment_id DESC) AS rownum
                FROM [dbo].[Update_Log]
                WHERE ul_notification_type_id = {uln_id}
                  AND ul_Increment_Id > {last_checkpoint_value}
            ) _ranked WHERE rownum = 1
        ) ul
        INNER JOIN {qualified_table} t WITH (NOLOCK) ON ul.ul_id = t.{primary_key}
    ) AS _inc"""


def build_full_block_pushdown(
    qualified_table: str, primary_key: str, uln_id: int,
    id_ini: int, id_fin: int,
) -> str:
    """
    Modo full por bloques: lee un rango de PKs con LEFT JOIN a Update_Log.
    Así cada fila obtiene su LastLoadedIncrementId real (o 0 si no tiene).
    Replica el comportamiento del código original que hacía LEFT JOIN.
    """
    return f"""(
        SELECT
            t.*,
            ISNULL(ul.ul_Increment_Id, 0) AS LastLoadedIncrementId,
            ISNULL(ul.ul_Action_occurred, 0) AS sq_operation_id,
            ISNULL(ul.ul_date, '1900-01-01') AS ActionDate
        FROM {qualified_table} t WITH (NOLOCK)
        LEFT JOIN (
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY ul_id ORDER BY ul_increment_id DESC) AS rownum
                FROM [dbo].[Update_Log]
                WHERE ul_notification_type_id = {uln_id}
            ) _ranked WHERE rownum = 1
        ) ul ON ul.ul_id = t.{primary_key}
        WHERE t.{primary_key} >= {id_ini} AND t.{primary_key} < {id_fin}
    ) AS _block"""


def get_pk_range(qualified_table: str, primary_key: str) -> tuple[int, int]:
    """Obtiene MIN y MAX de la PK desde SQL Server para calcular bloques."""
    query = f"(SELECT MIN({primary_key}) AS pk_min, MAX({primary_key}) AS pk_max FROM {qualified_table} WITH (NOLOCK)) AS _range"
    df = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=query)
    row = df.first()
    if row is None or row["pk_min"] is None:
        raise RuntimeError(f"Table '{qualified_table}' is empty, cannot determine PK range")
    return int(row["pk_min"]), int(row["pk_max"])


def get_increment_id_range_for_dates(
    uln_id: int, date_ini: str, date_fin: str = ""
) -> tuple[int, int]:
    """
    Traduce un rango de fechas a un rango de ul_Increment_Id en Update_Log.
    Si date_fin está vacío, no se aplica límite superior (hasta el presente).
    Si date_fin está informado, es inclusivo (DATEADD(day,1) para capturar el día completo).
    """
    date_filter = f"AND ul_date >= '{date_ini}'"
    if date_fin:
        date_filter += f" AND ul_date < DATEADD(day, 1, '{date_fin}')"

    query = f"""(
        SELECT
            MIN(ul_Increment_Id) AS id_ini,
            MAX(ul_Increment_Id) AS id_fin
        FROM [dbo].[Update_Log]
        WHERE ul_notification_type_id = {uln_id}
          {date_filter}
    ) AS _reprocess_range"""
    df = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=query)
    row = df.first()
    if row is None or row["id_ini"] is None:
        label_fin = date_fin or "hoy"
        raise RuntimeError(
            f"No hay registros en Update_Log para uln_id={uln_id} "
            f"entre {date_ini} y {label_fin}. Nada que reprocesar."
        )
    return int(row["id_ini"]), int(row["id_fin"])


def build_update_log_pushdown_by_range(
    qualified_table: str, primary_key: str, uln_id: int,
    id_ini: int, id_fin: int,
) -> str:
    """
    Modo reproceso: lee filas cuyo ul_Increment_Id está en [id_ini, id_fin].
    Misma estructura que el pushdown incremental pero con BETWEEN.
    """
    return f"""(
        SELECT
            t.*,
            ISNULL(ul.ul_Increment_Id, 0) AS LastLoadedIncrementId,
            ISNULL(ul.ul_Action_occurred, 0) AS sq_operation_id,
            ISNULL(ul.ul_date, '1900-01-01') AS ActionDate
        FROM (
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY ul_id ORDER BY ul_increment_id DESC) AS rownum
                FROM [dbo].[Update_Log]
                WHERE ul_notification_type_id = {uln_id}
                  AND ul_Increment_Id BETWEEN {id_ini} AND {id_fin}
            ) _ranked WHERE rownum = 1
        ) ul
        INNER JOIN {qualified_table} t WITH (NOLOCK) ON ul.ul_id = t.{primary_key}
    ) AS _reprocess"""


# ══════════════════════════════════════════════════════════════════════════════
# MIGRACIÓN: Fallback al sistema de checkpoints legado
def read_legacy_checkpoint(
    catalog_name: str, schema_name: str, table_name: str, checkpoint_type: str
) -> "Checkpoint | None":
    tmp_catalog_name = catalog_name.replace("dv_bronze", "dv_raw")
    try:
        row = spark.sql(
            f"SELECT last_id "
            f"FROM {tmp_catalog_name}.config.load_checkpoint "
            f"WHERE table_name = '{table_name}' AND schema_name = '{schema_name}'"
        ).first()
        if row is None or row["last_id"] is None:
            return None
        logger.info(
            f"[MIGRACIÓN] Checkpoint legado encontrado para "
            f"{schema_name}.{table_name}: last_id={row['last_id']}"
        )
        return Checkpoint(
            target_catalog_name=catalog_name,
            target_schema_name=schema_name,
            target_table_name=table_name,
            checkpoint_key="LastLoadedIncrementId",
            checkpoint_value=str(row["last_id"]),
            checkpoint_type=checkpoint_type,
        )
    except Exception as e:
        logger.warning(f"[MIGRACIÓN] No se pudo leer checkpoint legado para {schema_name}.{table_name}: {e}")
        return None


def full_strategy(qualified_table, primary_key, uln_id, context: Context):
    pk_min, pk_max = get_pk_range(qualified_table, primary_key)
    table_created = False
    block_num = 0
    id_ini = pk_min
    while id_ini <= pk_max:
        id_fin = id_ini + FULL_LOAD_BLOCK_SIZE
        block_num += 1

        pushdown = build_full_block_pushdown(qualified_table, primary_key, uln_id, id_ini, id_fin)

        df_block = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=pushdown)

        if not table_created:
            df_block = transform_and_ensure_table(df_block, context)
            table_created = True
        else:
            df_block = df_block.withColumn("process_date", F.current_timestamp())

        if block_num == 1:
            overwrite_table(
                catalog_name=context.target_catalog_name,
                schema_name=context.task.target_schema_name,
                table_name=context.task.target_table_name,
                df=df_block,
                writer_options={"overwriteSchema": "true"}
            )
        else:
            append_to_table(
                df=df_block,
                catalog_name=context.target_catalog_name,
                schema_name=context.task.target_schema_name,
                table_name=context.task.target_table_name
            )

        id_ini = id_fin

    max_ul_query = f"(SELECT ISNULL(MAX(ul_Increment_Id), 0) AS max_increment_id FROM [dbo].[Update_Log] WHERE ul_notification_type_id = {uln_id}) AS _max_ul"
    max_increment_id = str(read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=max_ul_query).first()["max_increment_id"])

    new_checkpoint = Checkpoint(
        target_catalog_name=context.target_catalog_name,
        target_schema_name=context.task.target_schema_name,
        target_table_name=context.task.target_table_name,
        checkpoint_key="LastLoadedIncrementId",
        checkpoint_value=max_increment_id,
        checkpoint_type=context.task.checkpoint_type
    )
    upsert_checkpoint(
        spark=spark,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
        checkpoint=new_checkpoint
    )


def delete(checkpoint: Checkpoint, uln_id: int, primary_key: str, context: Context):
    dst_full_table = f"{context.target_catalog_name}.{context.task.target_schema_name}.{context.task.target_table_name}"
    try:
        logger.info(f"START PHYSICAL DELETE PROCESS FOR {dst_full_table}")

        delete_query = f"""(
            SELECT ul_id, ul_Increment_Id
            FROM (
                SELECT ul_id, ul_Increment_Id, ul_Action_occurred,
                       ROW_NUMBER() OVER (PARTITION BY ul_id ORDER BY ul_Increment_Id DESC) AS rownum
                FROM [dbo].[Update_Log]
                WHERE ul_notification_type_id = {uln_id}
                  AND ul_Increment_Id > {checkpoint.checkpoint_value}
            ) sub
            WHERE rownum = 1 AND ul_Action_occurred = 3
        ) AS _deletes"""

        delete_df = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=delete_query)
        delete_count = delete_df.count()

        if delete_count == 0:
            logger.info(f"NO RECORDS TO DELETE FROM {dst_full_table}")
        else:
            delete_df.createOrReplaceTempView("tmp_deletes")
            logger.info(f"DELETING {delete_count} RECORDS FROM {dst_full_table}")
            spark.sql(
                f"DELETE FROM {dst_full_table} "
                f"WHERE {primary_key} IN (SELECT ul_id FROM tmp_deletes)"
            )
            logger.info(f"PHYSICAL DELETE COMPLETED FOR {delete_count} RECORDS IN {dst_full_table}")

    except Exception as ex:
        logger.error(f"ERROR IN PHYSICAL DELETE PROCESS FOR {dst_full_table} --> {ex}")

# COMMAND ----------

context: Context = ctx_context.get()

ensure_checkpoint_table(
    spark=spark,
    checkpoint_catalog_name=context.checkpoint_catalog_name,
    checkpoint_schema_name=context.checkpoint_schema_name,
    checkpoint_table_name=context.checkpoint_table_name,
)

primary_key = context.task.primary_keys[0]

# Extraer nombre de tabla: "dbo.bonusoffers" → "bonusoffers"
src_table_name = qualified_table.split(".")[-1]

# Obtener el ID de notificación en Update_Log
uln_id = get_uln_id(src_table_name)
logger.info(f"Update_Log notification ID for '{src_table_name}': {uln_id}")

# COMMAND ----------

match context.task.write_mode:
    case "reprocess":
        reprocess_date_ini = get_required_param("reprocess_date_ini")
        reprocess_date_fin = _get_optional_param("reprocess_date_fin")

        is_open_reprocess = not reprocess_date_fin

        label_fin = reprocess_date_fin or "hoy"
        logger.info(f"[REPROCESO] Iniciado para {context.task.target_schema_name}.{context.task.target_table_name}: {reprocess_date_ini} → {label_fin}")

        id_ini, id_fin = get_increment_id_range_for_dates(uln_id, reprocess_date_ini, reprocess_date_fin)

        pushdown = build_update_log_pushdown_by_range(qualified_table, primary_key, uln_id, id_ini, id_fin)

        df = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=pushdown)

        df = transform_and_ensure_table(df, context)

        row_count = df.count()
        if row_count == 0:
            logger.info("[REPROCESO] 0 filas. Nada que actualizar.")
        else:
            upsert_to_table(
                spark=spark,
                catalog_name=context.target_catalog_name,
                schema_name=context.task.target_schema_name,
                table_name=context.task.target_table_name,
                df=df,
                primary_keys=context.task.primary_keys
            )

            current_checkpoint = read_checkpoint(
                spark=spark,
                checkpoint_catalog_name=context.checkpoint_catalog_name,
                checkpoint_schema_name=context.checkpoint_schema_name,
                checkpoint_table_name=context.checkpoint_table_name,
                target_catalog_name=context.target_catalog_name,
                target_schema_name=context.task.target_schema_name,
                target_table_name=context.task.target_table_name
            )

            max_checkpoint_value = df.select(F.max("LastLoadedIncrementId")).first()[0]
            if max_checkpoint_value is not None:
                new_checkpoint = Checkpoint(
                    target_catalog_name=context.target_catalog_name,
                    target_schema_name=context.task.target_schema_name,
                    target_table_name=context.task.target_table_name,
                    checkpoint_key="LastLoadedIncrementId",
                    checkpoint_value=str(max_checkpoint_value),
                    checkpoint_type=context.task.checkpoint_type
                )

                if is_open_reprocess or current_checkpoint is None or int(new_checkpoint.checkpoint_value) > int(current_checkpoint.checkpoint_value):
                    upsert_checkpoint(
                        spark=spark,
                        checkpoint_catalog_name=context.checkpoint_catalog_name,
                        checkpoint_schema_name=context.checkpoint_schema_name,
                        checkpoint_table_name=context.checkpoint_table_name,
                        checkpoint=new_checkpoint
                    )
    
    case "full":
        full_strategy(
            qualified_table=qualified_table,
            primary_key=primary_key,
            uln_id=uln_id,
            context=context
        )

    case "incremental":
        checkpoint = read_checkpoint(
            spark=spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name
        )
        if checkpoint is None:
            checkpoint = read_legacy_checkpoint(
                catalog_name=context.target_catalog_name,
                schema_name=context.task.target_schema_name,
                table_name=context.task.target_table_name,
                checkpoint_type=context.task.checkpoint_type,
            )
        if checkpoint is None:
            full_strategy(
                qualified_table=qualified_table,
                primary_key=primary_key,
                uln_id=uln_id,
                context=context
            )
        else:
            pushdown = build_update_log_pushdown_incremental(qualified_table, primary_key, uln_id, checkpoint.checkpoint_value)

            df = read_jdbc(spark=spark, url=CONNECTION_STRING, pushdown_query=pushdown)
            df = transform_and_ensure_table(df, context)

            upsert_to_table(
                spark=spark,
                catalog_name=context.target_catalog_name,
                schema_name=context.task.target_schema_name,
                table_name=context.task.target_table_name,
                df=df,
                primary_keys=context.task.primary_keys
            )

            max_checkpoint_value = df.select(F.max("LastLoadedIncrementId")).first()[0]
            if max_checkpoint_value is not None:
                new_checkpoint = Checkpoint(
                    target_catalog_name=context.target_catalog_name,
                    target_schema_name=context.task.target_schema_name,
                    target_table_name=context.task.target_table_name,
                    checkpoint_key="LastLoadedIncrementId",
                    checkpoint_value=str(max_checkpoint_value),
                    checkpoint_type=context.task.checkpoint_type
                )
                if int(new_checkpoint.checkpoint_value) > int(checkpoint.checkpoint_value):
                    upsert_checkpoint(
                        spark=spark,
                        checkpoint_catalog_name=context.checkpoint_catalog_name,
                        checkpoint_schema_name=context.checkpoint_schema_name,
                        checkpoint_table_name=context.checkpoint_table_name,
                        checkpoint=new_checkpoint
                    )

            delete(checkpoint=checkpoint, uln_id=uln_id, primary_key=primary_key, context=context)
    case _:
        raise ValueError(f"Proveded write mode {context.task.write_mode} is not supported")
