# Databricks notebook source
# MAGIC %md
# MAGIC ## Includes

# COMMAND ----------

import os
from datetime import date, datetime, timedelta
import pytz

# COMMAND ----------

### ENV
ENV = os.environ['ENV']
CATALOG_PREFIX = f"{ENV}_" if ENV in ["dv", "qa", "pr"] else ""

# COMMAND ----------

# Secrets  
URL = dbutils.secrets.get('dbx-core-sc','genbet-url')
PSW = dbutils.secrets.get('dbx-core-sc','genbet-url-pass')
USR = dbutils.secrets.get('dbx-core-sc','genbet-url-usr')
JDBC_CONNECTION_STRING = dbutils.secrets.get(
    'dbx-core-sc',
    'sql-connectionString-playtech-mx-der-mysql'
)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Path logs

# COMMAND ----------

TODAY_LOG = datetime.now()
today = date.today()
TIME_PATH_LOG= "process_date={}-{:02d}-{:02d}".format(today.year,today.month,today.day)
ROOT_PATH_LOGS=f'/Volumes/{CATALOG_PREFIX}resources/default/logs'
CLEANUP_DAYS = 7

# COMMAND ----------

# MAGIC %md
# MAGIC ### Funciones Playtech

# COMMAND ----------


from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, sha2, concat_ws, coalesce, col, lit, when

###############################################################################################################
def playtech_add_row_hash(df_source: DataFrame):
    exclude_cols = ['audit_creation_date', 'audit_modification_date', 'process_date', 'sq_row_hash', 'hashcode', 'row_hash', 'der_update_time', 'sq_execution_id']
    hash_columns = sorted([c for c in df_source.columns if c not in exclude_cols])

    if not hash_columns:
        return df_source.withColumn("row_hash", lit(None).cast("string"))

    return df_source.withColumn(
        "row_hash",
        sha2(
            concat_ws(
                "-",
                *[when(col(c).isNull(), lit("NULL")).otherwise(col(c).cast("string")) for c in hash_columns]
            ),
            256
        )
    )
###############################################################################################################
def _playtech_set_delta_write_conf(spark: SparkSession):
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
    spark.conf.set("spark.databricks.delta.autoOptimize.optimizeWrite", True)
    spark.conf.set("spark.databricks.delta.autoOptimize.autoCompact", True)
###############################################################################################################
def _playtech_temp_view_name(prefix: str):
    return f"{prefix}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}"
###############################################################################################################
def _playtech_ensure_target_columns(spark: SparkSession, table_name: str, df_source: DataFrame):
    target_columns = {field.name.lower() for field in spark.table(table_name).schema}
    new_fields = [field for field in df_source.schema if field.name.lower() not in target_columns]

    if not new_fields:
        return

    add_columns_sql = ", ".join(
        [f"`{field.name}` {field.dataType.simpleString()}" for field in new_fields]
    )
    spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({add_columns_sql})")
###############################################################################################################
def _playtech_build_select_columns_for_write(spark: SparkSession, table_name: str, view_name: str):
    table_schema = spark.table(table_name).schema
    view_schema = spark.table(view_name).schema

    columns_table = [field.name for field in table_schema]
    columns_view = [field.name for field in view_schema]
    view_columns_map = {field_name.lower(): field_name for field_name in columns_view}

    select_columns_list = []

    for table_column in columns_table:
        source_column = view_columns_map.get(table_column.lower())
        if source_column:
            select_columns_list.append(f"source.`{source_column}` AS `{table_column}`")
        else:
            select_columns_list.append(f"NULL AS `{table_column}`")

    for view_column in columns_view:
        if view_column.lower() not in {table_column.lower() for table_column in columns_table}:
            select_columns_list.append(f"source.`{view_column}`")

    return ", ".join(select_columns_list)
###############################################################################################################
def playtech_prepare_historical_df(df_source: DataFrame):
    try:
        df_source = df_source.withColumn("process_date", current_timestamp())
        df_source = playtech_add_row_hash(df_source)
        return df_source

    except Exception as ex:
        raise ValueError(f"Error in playtech_prepare_historical_df: {ex}")
###############################################################################################################
def playtech_prepare_incremental_df(df_source: DataFrame):
    try:
        if "audit_creation_date" in df_source.columns:
            df_source = df_source.withColumn(
                "audit_creation_date",
                coalesce(col("audit_creation_date"), current_timestamp())
            )
        else:
            df_source = df_source.withColumn("audit_creation_date", current_timestamp())

        if "audit_modification_date" in df_source.columns:
            df_source = df_source.withColumn(
                "audit_modification_date",
                coalesce(col("audit_modification_date"), current_timestamp())
            )
        else:
            df_source = df_source.withColumn("audit_modification_date", current_timestamp())

        df_source = df_source.withColumn("process_date", current_timestamp())
        df_source = playtech_add_row_hash(df_source)
        return df_source

    except Exception as ex:
        raise ValueError(f"Error in playtech_prepare_incremental_df: {ex}")
###############################################################################################################
def playtech_add_audit_columns(spark: SparkSession, df_source: DataFrame):
    try:
        return playtech_prepare_incremental_df(df_source)
    except Exception as ex:
        raise ValueError(f"Error in playtech_add_audit_columns: {ex}")
###############################################################################################################
def _playtech_insert_prepared_append(spark: SparkSession, table_name: str, df_source: DataFrame):
    try:
        _playtech_set_delta_write_conf(spark)
        _playtech_ensure_target_columns(spark, table_name, df_source)

        view_name = _playtech_temp_view_name("df_source_tempview")
        df_source.createOrReplaceTempView(view_name)
        select_columns = _playtech_build_select_columns_for_write(spark, table_name, view_name)

        query = f"""
            INSERT INTO {table_name}
            SELECT {select_columns}
            FROM {view_name} AS source
        """
        spark.sql(query)
        spark.catalog.dropTempView(view_name)
        print(f"Datos insertados en {table_name}")

    except Exception as ex:
        raise ValueError(f"Error in _playtech_insert_prepared_append: {ex}")
###############################################################################################################
def _playtech_replace_prepared_data(spark: SparkSession, table_name: str, df_source: DataFrame,
                              replace_field: str, start: str, end: str):
    try:
        _playtech_set_delta_write_conf(spark)
        _playtech_ensure_target_columns(spark, table_name, df_source)

        view_name = _playtech_temp_view_name("df_source_tempview")
        df_source.createOrReplaceTempView(view_name)
        select_columns = _playtech_build_select_columns_for_write(spark, table_name, view_name)

        query = f"""
            INSERT INTO {table_name} 
            REPLACE WHERE {replace_field} >= {start} AND {replace_field} < {end}
            SELECT {select_columns}
            FROM {view_name} AS source 
            WHERE source.{replace_field} >= {start} AND source.{replace_field} < {end}
        """
        spark.sql(query)
        spark.catalog.dropTempView(view_name)
        print(f"Replace completado en {table_name} para rango {start} - {end}")

    except Exception as ex:
        raise ValueError(f"Error in _playtech_replace_prepared_data: {ex}")
###############################################################################################################
def _playtech_build_merge_clauses(spark: SparkSession, table_name: str, view_name: str, audit_mode: str):
    table_schema = spark.table(table_name).schema
    view_schema = spark.table(view_name).schema
    view_columns_map = {field.name.lower(): field.name for field in view_schema}

    update_assignments = []
    insert_columns = []
    insert_values = []

    for field in table_schema:
        target_column = field.name
        source_column = view_columns_map.get(target_column.lower())

        insert_columns.append(f"`{target_column}`")
        insert_values.append(
            f"source.`{source_column}`" if source_column else "NULL"
        )

        if not source_column:
            continue

        target_column_lower = target_column.lower()
        if audit_mode == "incremental" and target_column_lower == "audit_creation_date":
            expression = f"delta_table.`{target_column}`"
        elif audit_mode == "incremental" and target_column_lower in ("audit_modification_date", "process_date"):
            expression = "current_timestamp()"
        else:
            expression = f"source.`{source_column}`"

        update_assignments.append(f"`{target_column}` = {expression}")

    return ", ".join(update_assignments), ", ".join(insert_columns), ", ".join(insert_values)
###############################################################################################################
def _playtech_merge_prepared_data(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list, audit_mode: str):
    try:
        _playtech_set_delta_write_conf(spark)
        _playtech_ensure_target_columns(spark, table_name, df_source)

        view_name = _playtech_temp_view_name("df_source_tempview")
        df_source.createOrReplaceTempView(view_name)

        merge_condition = " AND ".join(
            [f"delta_table.`{key}` <=> source.`{key}`" for key in lst_key]
        )
        update_set, insert_columns, insert_values = _playtech_build_merge_clauses(
            spark, table_name, view_name, audit_mode
        )

        query = f"""
            MERGE INTO {table_name} AS delta_table
            USING {view_name} AS source
            ON {merge_condition}
            WHEN MATCHED AND COALESCE(delta_table.`row_hash`, '') <> COALESCE(source.`row_hash`, '')
              THEN UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
              INSERT ({insert_columns})
              VALUES ({insert_values})
        """

        spark.sql(query)
        spark.catalog.dropTempView(view_name)
        print(f"Merge completado en {table_name}")

    except Exception as ex:
        raise ValueError(f"Error in _playtech_merge_prepared_data: {ex}")
###############################################################################################################
def playtech_insert_data_uc_historical_append(spark: SparkSession, table_name: str, df_source: DataFrame):
    try:
        df_prepared = playtech_prepare_historical_df(df_source)
        _playtech_insert_prepared_append(spark, table_name, df_prepared)
    except Exception as ex:
        raise ValueError(f"Error in playtech_insert_data_uc_historical_append: {ex}")
###############################################################################################################
def playtech_replace_data_uc_historical(spark: SparkSession, table_name: str, df_source: DataFrame,
                              replace_field: str, start: str, end: str):
    try:
        df_filtered = df_source.filter(f"{replace_field} >= {start} AND {replace_field} < {end}")
        df_prepared = playtech_prepare_historical_df(df_filtered)
        _playtech_replace_prepared_data(spark, table_name, df_prepared, replace_field, start, end)
    except Exception as ex:
        raise ValueError(f"Error in playtech_replace_data_uc_historical: {ex}")
###############################################################################################################
def playtech_merge_data_uc_historical(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    try:
        df_prepared = playtech_prepare_historical_df(df_source)
        _playtech_merge_prepared_data(spark, table_name, df_prepared, lst_key, audit_mode="historical")
    except Exception as ex:
        raise ValueError(f"Error in playtech_merge_data_uc_historical: {ex}")
###############################################################################################################
def playtech_insert_data_uc_incremental_append(spark: SparkSession, table_name: str, df_source: DataFrame):
    try:
        df_prepared = playtech_prepare_incremental_df(df_source)
        _playtech_insert_prepared_append(spark, table_name, df_prepared)
    except Exception as ex:
        raise ValueError(f"Error in playtech_insert_data_uc_incremental_append: {ex}")
###############################################################################################################
def playtech_replace_data_uc_incremental(spark: SparkSession, table_name: str, df_source: DataFrame,
                              replace_field: str, start: str, end: str):
    try:
        df_filtered = df_source.filter(f"{replace_field} >= {start} AND {replace_field} < {end}")
        df_prepared = playtech_prepare_incremental_df(df_filtered)
        _playtech_replace_prepared_data(spark, table_name, df_prepared, replace_field, start, end)
    except Exception as ex:
        raise ValueError(f"Error in playtech_replace_data_uc_incremental: {ex}")
###############################################################################################################
def playtech_merge_data_uc_incremental(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    try:
        df_prepared = playtech_prepare_incremental_df(df_source)
        _playtech_merge_prepared_data(spark, table_name, df_prepared, lst_key, audit_mode="incremental")
    except Exception as ex:
        raise ValueError(f"Error in playtech_merge_data_uc_incremental: {ex}")
###############################################################################################################
def playtech_insert_data_uc_with_audit_append(spark: SparkSession, table_name: str, df_source: DataFrame):
    try:
        playtech_insert_data_uc_incremental_append(spark, table_name, df_source)
    except Exception as ex:
        raise ValueError(f"Error in playtech_insert_data_uc_with_audit_append: {ex}")
###############################################################################################################
def playtech_merge_data_uc_with_audit(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    try:
        playtech_merge_data_uc_incremental(spark, table_name, df_source, lst_key)
    except Exception as ex:
        raise ValueError(f"Error in playtech_merge_data_uc_with_audit: {ex}")
###############################################################################################################
def playtech_replace_data_uc_with_audit(spark: SparkSession, table_name: str, df_source: DataFrame,
                              replace_field: str, start: str, end: str):
    try:
        playtech_replace_data_uc_incremental(spark, table_name, df_source, replace_field, start, end)
    except Exception as ex:
        raise ValueError(f"Error in playtech_replace_data_uc_with_audit: {ex}")