# Databricks notebook source
# MAGIC %md
# MAGIC ## MIGRATION: `dimensiones.deportes` → `dim_sports`
# MAGIC
# MAGIC **Origen:** `pr_lhf_esazstgaadd_coderepbs_stg.dimensiones.deportes`
# MAGIC
# MAGIC **Destino:** `{CATALOG_PREFIX}gold_products.sportbook.dim_sports`
# MAGIC
# MAGIC **Tipo:** ONE-TIME copy-paste directo. Sin joins, sin logica de negocio.
# MAGIC
# MAGIC **Merge keys:** `['id_sport']`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import col
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen LHF
SRC_CATALOG = "pr_lhf_esazstgaadd_coderepbs_stg"
SRC_SCHEMA = "dimensiones"
SRC_TABLE = "deportes"
SRC_FULL = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino Databricks
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "sportbook"
DST_TABLE = "dim_sports"
DST_FULL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge keys
LST_KEY = ['id_sport']

# Mapeo: {campo_origen_LHF: (campo_destino, tipo_cast)}
COLUMN_MAPPING = {
    "ID_DEPORTE":                   ("id_sport",              "int"),
    "COD_TIPO_JUEGO_CDON":         ("sport_cdon_type_code",  "string"),
    "TXT_DEPORTE":                  ("txt_sports",            "string"),
    "TXT_FAMILIA":                  ("txt_family",            "string"),
    "FEC_FECHA_UTC_DWH_CREATE":    ("fec_fecha_utc_dwh_create",       "timestamp"),
    "FEC_FECHA_UTC_DWH_UPDATE":    ("fec_fecha_utc_dwh_update",       "timestamp"),
    "ROW_HASH":                    ("row_hash",              "string"),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/sportbook/migration"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START MIGRATION - dimensiones.deportes -> dim_sports ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 1: Leer datos desde LHF

# COMMAND ----------

try:
    log.info(f"Reading from LHF: {SRC_FULL}")

    df_source = spark.table(SRC_FULL)
    count_source = df_source.count()

    log.info(f"Records in source: {count_source}")
    log.info(f"Columns in source: {df_source.columns}")
    display(df_source.limit(5))

except Exception as e:
    log.error(f"ERROR reading from LHF: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 2: Crear tabla destino si no existe

# COMMAND ----------

try:
    log.info(f"START - Creating target table if not exists: {DST_FULL}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL} (
            id_sport INT,
            sport_cdon_type_code STRING,
            txt_sports STRING,
            txt_family STRING,
            fec_fecha_utc_dwh_create TIMESTAMP,
            fec_fecha_utc_dwh_update TIMESTAMP,
            row_hash STRING,
            hashcode STRING,
            insert_date TIMESTAMP,
            update_date TIMESTAMP
        )
        USING DELTA
        CLUSTER BY AUTO
        TBLPROPERTIES (
            delta.enableChangeDataFeed = false,
            delta.autoOptimize.optimizeWrite = true,
            delta.autoOptimize.autoCompact = true
        )
    """)

    log.info("Target table structure verified")

except Exception as e:
    log.error(f"Error creating target table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 3: Mapear columnas y aplicar type cast

# COMMAND ----------

try:
    log.info("START - Mapping columns and type casting")

    df_mapped = df_source
    for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
        df_mapped = df_mapped.withColumn(dst_col, col(src_col).cast(dtype))

    dst_columns = [v[0] for v in COLUMN_MAPPING.values()]
    df_final = df_mapped.select(dst_columns)

    log.info(f"Columns mapped: {len(dst_columns)}")
    display(df_final.limit(5))

except Exception as e:
    log.error(f"ERROR mapping columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 4: INSERT directo preservando IDs originales
# MAGIC
# MAGIC Se usa `INSERT ... WHERE NOT EXISTS` en lugar de MERGE porque Delta
# MAGIC no permite UPDATE sobre columnas IDENTITY.
# MAGIC
# MAGIC Esto preserva los `id_sport` originales de LHF y solo inserta
# MAGIC registros nuevos (los que no existen con las mismas merge keys).

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")

    df_audit = functions_delta.add_audit_columns(spark, df_final)

    # Registrar como temp view para el INSERT
    df_audit.createOrReplaceTempView("src_migration")

    log.info(f"Audit columns added. Inserting new records into {DST_FULL}")

    if count_source > 0:
        where_clause = " AND ".join([f"t.{k} = s.{k}" for k in LST_KEY])
        insert_cols = ", ".join(df_audit.columns)

        spark.sql(f"""
            INSERT INTO {DST_FULL} ({insert_cols})
            SELECT s.*
            FROM src_migration s
            WHERE NOT EXISTS (
                SELECT 1
                FROM {DST_FULL} t
                WHERE {where_clause}
            )
        """)

        inserted = spark.sql(f"""
            SELECT COUNT(*) as cnt FROM {DST_FULL}
        """).collect()[0]['cnt']

        log.info(f"Insert completed. Total records in target: {inserted}")
    else:
        log.warning("No records to insert")

    spark.sql("DROP VIEW IF EXISTS src_migration")

except Exception as e:
    log.error(f"ERROR in insert: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 6: Validacion post-migracion

# COMMAND ----------

# MAGIC %run ./validation_migration

# COMMAND ----------

run_validation(spark, log, df_source, DST_FULL, LST_KEY, COLUMN_MAPPING)

# COMMAND ----------

log.info("## MIGRATION COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


