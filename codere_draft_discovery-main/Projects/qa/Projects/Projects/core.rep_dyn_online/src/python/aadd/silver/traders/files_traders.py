# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
from datetime import datetime


# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/traders/{notebook_name}/"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------


# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_area"  # Catálogo de destino
DST_SCHEMA="traders" # Esquema de destino

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

#Manejo de archivo mediante input
TRADERS_FILES = dbutils.widgets.get("input")

VOLUME = f"/Volumes/{CATALOG_PREFIX}landing_area/traders/analisis_clientes/"

# Diccionario para cambio de nombre a Inglés y selección de PK
FILE_CONFIG = {
    "anotaciones_genbet": {
        "name": "annotations_genbet",
        "keys": ["GenBetId"]
    },
    "grupo_liga": {
        "name": "group_league",
        "keys": ["Proveedor", "Codigo_Liga"]
    },
    "grupo_mercado": {
        "name": "group_market",
        "keys": ["CodGameTypes", "Codigo_Deporte"]
    },
    "perfil_actual_online": {
        "name": "profile_current_online",
        "keys": [""]
    },
    "perfil_actual_tarjetas": {
        "name": "profile_current_card",
        "keys": [""]
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading Table

# COMMAND ----------

log.info("START READING PROCESS")

try:
    log.info("SEARCH IN VOLUME DIRECTORY")
    files = dbutils.fs.ls(f"{VOLUME}{TRADERS_FILES}")
    csv_files = [file.path for file in files if file.path.endswith(".csv")]
    log.info(f"READING CURRENT CSV FILE --> {csv_files}")

    encodingCSV = "UTF-16" if TRADERS_FILES == "grupo_mercado" else "UTF-8"

    try:
        df_source = spark.read.csv(
            csv_files,
            header=True,
            sep=",",
            encoding=encodingCSV,
            inferSchema=True,
            multiLine=True,
            quote='"'
        )
        log.info(f"encoding: {encodingCSV}")
        log.info("FINISH PROCESS OF READING CSV")
    except Exception as ex:
        log.error(f"ERROR IN READING CSV FILE {ex}")
        raise ex
    finally:
        # Renombrar las columnas para eliminar los espacios
        new_column_names = [col.replace(" ", "_") for col in df_source.columns]
        df_source = df_source.toDF(*new_column_names).withColumn('process_date', current_timestamp())

        # Obtener el nombre y las claves primarias según el archivo manejado
        file_config = FILE_CONFIG.get(TRADERS_FILES, {"name": TRADERS_FILES, "keys": [""]})

        # Cambiar el nombre a su equivalente en inglés si está en el diccionario
        DST_TABLE = file_config["name"]
        log.info(f"TABLE NAME IN CATALOG: {DST_CATALOG} SCHEMA: {DST_SCHEMA} TABLE: {DST_TABLE}")
        DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

        LST_KEY = file_config["keys"]

        log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
        functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
        log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")

        df_nr = df_source.count()
        log.info(f"NUMBER OF ROWS IN DATAFRAME: {df_nr}")

        if df_nr == 0:
            log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
        else:
            log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
            # functions_delta.merge_data_uc_schema_evolution_by_key(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
            log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR IN READING DESTINATION TABLE {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Writing Table

# COMMAND ----------

try:
    df_nr = df_source.count()
    log.info(f"NUMBER OF ROWS IN DATAFRAME: {df_nr}")

    if df_nr == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        
        df_source.createOrReplaceTempView("df_source_TempView")

        existing_fields = {field.name.lower(): field.dataType.simpleString() for field in spark.table(DST_FULL_TABLE_NAME).schema}
        new_fields = {field.name: field.dataType.simpleString() for field in df_source.schema}

        # Detectar columnas nuevas que no están en la tabla
        columns_to_add = {name: dtype for name, dtype in new_fields.items() if name.lower() not in existing_fields}

        # Agregar nuevas columnas a la tabla
        for col_name, col_type in columns_to_add.items():
            spark.sql(f"ALTER TABLE {DST_FULL_TABLE_NAME} ADD COLUMNS ({col_name} {col_type})")

        # Construir lista de columnas ordenadas (las de la tabla primero, luego las nuevas)
        ordered_columns = list(new_fields.keys())  # usamos todas del DataFrame, ya que la tabla se ha actualizado
        select_expr = ", ".join(f"`{col}`" for col in ordered_columns)

        # Ejecutar INSERT OVERWRITE
        query = f"""
            INSERT OVERWRITE {DST_FULL_TABLE_NAME}
            SELECT {select_expr}
            FROM df_source_TempView
        """
        spark.sql(query)

        # Limpiar vista temporal
        spark.catalog.dropTempView("df_source_TempView")
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        
except Exception as ex:
    raise ValueError(f"Error in insert_overwrite_sql_with_schema_evolution: {ex}")

# COMMAND ----------

log.close()
