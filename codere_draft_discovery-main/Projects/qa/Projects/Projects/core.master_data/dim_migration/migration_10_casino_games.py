# Databricks notebook source
# MAGIC %md
# MAGIC ## MIGRATION: `dimensiones.juegoslots` → `dim_casino_games`
# MAGIC
# MAGIC **Origen:** `pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.juegosslots`
# MAGIC
# MAGIC **Destino:** `{CATALOG_PREFIX}gold_products.online.dim_casino_games`
# MAGIC
# MAGIC **Tipo:** ONE-TIME copy-paste directo. Sin joins, sin logica de negocio.
# MAGIC
# MAGIC **Merge keys:** `['id_game']`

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
SRC_CATALOG = "pr_lhf_bitabular_database_windows_net_coderebi"
SRC_SCHEMA = "dimensiones"
SRC_TABLE = "juegoslots"
SRC_FULL = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino Databricks
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = "dim_casino_games"
DST_FULL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge keys
LST_KEY = ['id_game']

# Mapeo: {campo_origen_LHF: (campo_destino, tipo_cast)}
COLUMN_MAPPING = {
    "IdJuego":                ("id_game",                  "bigint"),
    "JuegoDynId":             ("src_game_id",              "string"),
    "NombreJuego":            ("game",                     "string"),
    "IdProveedorJuegos":      ("id_game_provider",         "bigint"),
    "ProveedorJuegosDynId":   ("src_gameprovider_id",      "string"),
    "CodTipoJuego":           ("cod_game_type",            "string"),
    "TipoJuego":              ("game_type",                "string"),
    "CodEstado":              ("cod_status",               "string"),
    "Estado":                 ("status",                   "string"),
    "FechaUtcCarga":          ("fecha_utc_carga",          "string"),
    "Familia":                ("family_name",              "string"),
    "FechaEliminado":         ("delete_date",              "string"),
    "TipoJuegoCDON":          ("game_type_cdon",           "string"),
    "GameHelpUrl":            ("game_help_url",            "string"),
    "IdPaymentTable":         ("id_payment_table",         "string"),
    "Rtp":                    ("rtp",                      "double"),
    "SourceCode":             ("source_code",              "int"),
    "ExternalId":             ("external_id",              "string"),
    "SubProveedor":           ("subprovider_name",         "string"),
    "SciTipo":                ("sci_type",                 "string"),
    "SciSubTipo":             ("sci_subtype",              "string"),
    "ApuestaMin":             ("min_bet",                  "decimal(23,10)"),
    "NumLineas":              ("lines_number",             "string"),
    "NumCarretes":            ("reels_number",             "string"),
    "NumFilas":               ("rows_number",              "string"),
    "OmniChannel":            ("omni_channel",             "string"),
    "ProveedorReal":          ("real_provider_name",       "string"),
    "Volatibilidad":          ("volatility",               "string"),
    "Notas":                  ("notes",                    "string"),
    "CaracteristicasEspeciales": ("special_features",      "string"),
    "Temas":                  ("themes",                   "string"),
    "CodigoCategoria":        ("cod_category",             "string"),
    "Categoria":              ("category",                 "string"),
    "Juegoenvivo":            ("is_live_game",             "string"),
    "FlagNuevoJuego":         ("is_new_game",              "string"),
    "Jackpot":                ("jackpot",                  "string"),
    "FechaVencimiento":       ("expiration_date",          "string"),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/online/migration"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START MIGRATION - dimensiones.JuegosSlots -> dim_casino_games ##")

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
            id_game BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            src_game_id STRING,
            game STRING,
            id_game_provider BIGINT,
            src_gameprovider_id STRING,
            cod_game_type STRING,
            game_type STRING,
            cod_status STRING,
            status STRING,
            fecha_utc_carga STRING,
            family_name STRING,
            delete_date STRING,
            game_type_cdon STRING,
            game_help_url STRING,
            id_payment_table STRING,
            rtp DOUBLE,
            source_code INT,
            external_id STRING,
            subprovider_name STRING,
            sci_type STRING,
            sci_subtype STRING,
            min_bet DECIMAL(23,10),
            lines_number STRING,
            reels_number STRING,
            rows_number STRING,
            omni_channel STRING,
            real_provider_name STRING,
            volatility STRING,
            notes STRING,
            special_features STRING,
            themes STRING,
            cod_category STRING,
            category STRING,
            is_live_game STRING,
            is_new_game STRING,
            jackpot STRING,
            expiration_date STRING,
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
# MAGIC Esto preserva los `id_game` originales de LHF y solo inserta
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
# MAGIC ## CELL 5: Sincronizar contador IDENTITY tras insertar IDs explícitos
# MAGIC
# MAGIC La migración inserta `id_game` explícito preservado de LHF vía `INSERT ... WHERE NOT
# MAGIC EXISTS`. Delta no actualiza el contador interno de la IDENTITY en ese caso, por lo que
# MAGIC hay que sincronizarlo manualmente para evitar colisiones cuando el incremental
# MAGIC (`dim_casino_games.py`) inserte altas nuevas (filas no encontradas por la clave
# MAGIC compuesta del MERGE) dejando que `id_game` se autogenere.

# COMMAND ----------

try:
    log.info(f"START - Sincronizando IDENTITY de {DST_FULL}")

    spark.sql(f"ALTER TABLE {DST_FULL} ALTER COLUMN id_game SYNC IDENTITY")

    log.info("IDENTITY sincronizada correctamente")

except Exception as e:
    log.error(f"ERROR sincronizando IDENTITY: {e}")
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


