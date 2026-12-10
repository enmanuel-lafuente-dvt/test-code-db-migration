# Databricks notebook source
# MAGIC %md
# MAGIC ## MIGRATION: `dimensiones.tarjeta` → `dim_customercard`
# MAGIC
# MAGIC **Origen:** `pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.tarjeta`
# MAGIC
# MAGIC **Destino:** `{CATALOG_PREFIX}gold_products.sportbook.dim_customercard`
# MAGIC
# MAGIC **Tipo:** ONE-TIME copy-paste directo. Sin joins, sin logica de negocio.
# MAGIC
# MAGIC **Merge keys:** `['id_customercard']`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import col, when, regexp_replace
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
SRC_TABLE = "tarjeta"
SRC_FULL = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino Databricks
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "sportbook"
DST_TABLE = "dim_customercard"
DST_FULL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge keys
LST_KEY = ['id_customercard']

# Mapeo: {campo_origen_LHF: (campo_destino, tipo_cast)}
COLUMN_MAPPING = {
    "IdTarjeta":                                        ("id_customercard",                          "bigint"),
    "IdSistema":                                        ("id_system",                                "int"),
    "Sistema":                                          ("system_name",                              "string"),
    "PartnerNodoId":                                    ("license_node_id",                          "int"),
    "TarjetaNodoId":                                    ("customercard_node_id",                     "int"),
    "TarjetaNombre":                                    ("customercard_number",                      "string"),
    "NodoTipo":                                         ("node_type",                                "string"),
    "CodTipo":                                          ("cod_node_type",                            "int"),
    "TipoTarjeta":                                      ("customercard_type",                        "string"),
    "FechaVinculacion":                                 ("link_local_date",                          "timestamp"),
    "FechaRegistroNIF":                                 ("registration_num_document_date",           "timestamp"),
    "NIF":                                              ("num_document",                             "string"),
    "FechaCreacionNodoTarjeta":                         ("creation_node_date",                       "timestamp"),
    "NumeroSpace":                                      ("siebel_customer_number",                   "bigint"),
    "TarjetaCdrOnline":                                 ("is_cdronline",                             "boolean"),
    "OrigenTarjetaBGT":                                 ("source_bgt_customercard",                  "string"),
    "Sala_CodNodoTerminal":                             ("hall_terminal_node_id",                    "int"),
    "Sala_SistemaId":                                   ("hall_system_id",                           "int"),
    "IdPartner":                                        ("id_license",                               "int"),
    "IdSala":                                           ("id_hall",                                  "int"),
    # Campos nuevos añadidos con tipos corregidos
    "IdProveedor":                                      ("id_provider",                              "int"),
    "HASH_CODE_TYPE1":                                  ("hash_code_type1",                          "string"),
    "FechaUtcCarga":                                    ("utc_load_date",                            "timestamp"),
    "FechaPrimeraApuesta":                              ("first_bet_date",                           "timestamp"),
    "FechaPrimeraApuestaDesdeVinculacion":              ("first_bet_since_link_date",                "timestamp"),
    "FechaUltimaApuestaDesdeVinculacion":               ("last_bet_since_link_date",                 "timestamp"),
    "FechaPrimerDepositoDesdeVinculacion":              ("first_deposit_since_link_date",            "timestamp"),
    "FechaUltimoDepositoDesdeVinculacion":              ("last_deposit_since_link_date",             "timestamp"),
    "FechaVinculacionKey":                              ("link_date_key",                            "string"),
    "FechaPrimeraApuestaDesdeVinculacionKey":           ("first_bet_since_link_date_key",            "string"),
    "FechaPrimerDepositoDesdeVinculacionKey":           ("first_deposit_since_link_date_key",        "string"),
    "PerfilTarjetaTraders":                             ("traders_card_profile",                     "string"),
    "InformacionPerfilTarjetaTraders":                  ("traders_card_profile_info",                "string"),
    "FechaPerfilTarjetaTraders":                        ("traders_card_profile_date",                "date"),
    "Detalle1PerfilTarjetaTraders":                     ("traders_card_profile_detail1",             "string"),
    "Detalle2PerfilTarjetaTraders":                     ("traders_card_profile_detail2",             "string"),
    "PrimerPerfilTarjetaTraders":                       ("first_traders_card_profile",               "string"),
    "FechaPrimerPerfilTarjetaTraders":                  ("first_traders_card_profile_date",          "date"),
    "PerfilDinamicoTarjetaTraders":                     ("dynamic_traders_card_profile",             "string"),
    "FechaPerfilDinamicoTarjetaTraders":                ("dynamic_traders_card_profile_date",        "date"),
    "FechaPrimerP13TarjetaTraders":                     ("first_p13_traders_card_date",              "date"),
    "SoloUnPerfilTarjetaTraders":                       ("single_traders_card_profile",              "string"),
    "DiasDesdeActualizadoTarjetaTraders":               ("days_since_updated_traders_card",          "int"),
    "HistoriaPerfilDinamicoTarjetaTraders":             ("dynamic_traders_card_profile_history",     "string"),
    "SegmentosHistoricosTarjetaTraders":                ("historical_traders_card_segments",         "string"),
    "InfoTarjetaTraders":                               ("traders_card_info",                        "string"),
    "MicroPTarjetaTraders":                             ("micro_p_traders_card",                     "string"),
    "PromoTarjetaTraders":                              ("promo_traders_card",                       "string"),
    "SegmentoTradersCustSegmentName":                   ("traders_cust_segment_name",                "string"),
    "SegmentoTradersInplayDelay":                       ("traders_inplay_delay",                     "int"),
    "SegmentoTradersAllowOverask":                      ("traders_allow_overask",                    "string"),
    "SegmentoTradersLastUpdate":                        ("traders_last_update",                      "timestamp"),
    "SegmentoTradersLastUpdateDefault":                 ("traders_last_update_default",              "timestamp"),
    "SegmentoTradersFechaActualizacionSegmento":        ("traders_segment_update_date",              "timestamp"),
    "SegmentoTradersUsuarioActualizacionSegmento":      ("traders_segment_update_user",              "int"),
    "IdSalaTerminal":                                   ("id_hall_terminal",                         "int"),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/sportbook/migration"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START MIGRATION - dimensiones.tarjeta -> dim_customercard ##")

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
            id_customercard BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            id_system INT,
            system_name STRING,
            license_node_id INT,
            customercard_node_id INT,
            customercard_number STRING,
            node_type STRING,
            cod_node_type INT,
            customercard_type STRING,
            link_local_date TIMESTAMP,
            registration_num_document_date TIMESTAMP,
            num_document STRING,
            creation_node_date TIMESTAMP,
            siebel_customer_number BIGINT,
            is_cdronline BOOLEAN,
            source_bgt_customercard STRING,
            hall_terminal_node_id INT,
            hall_system_id INT,
            id_license INT,
            id_hall INT,
            id_provider INT,
            hash_code_type1 STRING,
            utc_load_date TIMESTAMP,
            first_bet_date TIMESTAMP,
            first_bet_since_link_date TIMESTAMP,
            last_bet_since_link_date TIMESTAMP,
            first_deposit_since_link_date TIMESTAMP,
            last_deposit_since_link_date TIMESTAMP,
            link_date_key STRING,
            first_bet_since_link_date_key STRING,
            first_deposit_since_link_date_key STRING,
            traders_card_profile STRING,
            traders_card_profile_info STRING,
            traders_card_profile_date DATE,
            traders_card_profile_detail1 STRING,
            traders_card_profile_detail2 STRING,
            first_traders_card_profile STRING,
            first_traders_card_profile_date DATE,
            dynamic_traders_card_profile STRING,
            dynamic_traders_card_profile_date DATE,
            first_p13_traders_card_date DATE,
            single_traders_card_profile STRING,
            days_since_updated_traders_card INT,
            dynamic_traders_card_profile_history STRING,
            historical_traders_card_segments STRING,
            traders_card_info STRING,
            micro_p_traders_card STRING,
            promo_traders_card STRING,
            traders_cust_segment_name STRING,
            traders_inplay_delay INT,
            traders_allow_overask STRING,
            traders_last_update TIMESTAMP,
            traders_last_update_default TIMESTAMP,
            traders_segment_update_date TIMESTAMP,
            traders_segment_update_user INT,
            id_hall_terminal INT,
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
# MAGIC
# MAGIC NOTA: Los siguientes campos estan marcados como ELIMINAR en el mapping pero no se incluyen en COLUMN_MAPPING (no se mapean):
# MAGIC - `PrimerPerfilTarjetaTraders`
# MAGIC - `FechaPrimerPerfilTarjetaTraders`
# MAGIC - `PerfilDinamicoTarjetaTraders`
# MAGIC - `FechaPerfilDinamicoTarjetaTraders`
# MAGIC - `FechaPrimerP13TarjetaTraders`
# MAGIC - `SoloUnPerfilTarjetaTraders`
# MAGIC - `DiasDesdeActualizadoTarjetaTraders`
# MAGIC - `HistoriaPerfilDinamicoTarjetaTraders`
# MAGIC - `SegmentosHistoricosTarjetaTraders`
# MAGIC - `InfoTarjetaTraders`
# MAGIC - `MicroPTarjetaTraders`
# MAGIC - `PromoTarjetaTraders`

# COMMAND ----------

try:
    log.info("START - Mapping columns and type casting")

    df_mapped = df_source
    for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
        df_mapped = df_mapped.withColumn(dst_col, col(src_col).cast(dtype))

    dst_columns = [v[0] for v in COLUMN_MAPPING.values()]
    df_final = df_mapped.select(dst_columns)

    # Normalizar valores para que coincidan con el incremental (dim_customercard.py)
    # node_type: LHF 'Tarjetas' → destino 'CustomerCards'
    df_final = df_final.withColumn("node_type",
        when(col("node_type") == "Tarjetas", "CustomerCards").otherwise(col("node_type")))

    # customercard_type: LHF 'Anonima' → destino 'Anónima'
    df_final = df_final.withColumn("customercard_type",
        when(col("customercard_type") == "Anonima", "Anónima").otherwise(col("customercard_type")))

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
# MAGIC Esto preserva los `id_customercard` originales de LHF y solo inserta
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
# MAGIC ## CELL 5: Sincronizar contador IDENTITY tras INSERT con IDs explícitos
# MAGIC El INSERT de la CELL 4 preserva los `id_customercard` originales de LHF,
# MAGIC insertándolos explícitamente sobre una columna `GENERATED BY DEFAULT AS IDENTITY`.
# MAGIC Esto desincroniza el contador interno de la IDENTITY. El incremental
# MAGIC (`dim_customercard.py`) no calcula `id_customercard` en ninguna de sus queries —
# MAGIC depende de la autogeneración para sus altas nuevas (registros con
# MAGIC `customercard_node_id`/`customercard_number` no presentes en LHF), por lo que sin
# MAGIC este paso esas filas nuevas colisionarían con IDs ya migrados desde LHF.
# MAGIC

# COMMAND ----------

try:
    log.info(f"START - Sincronizando contador IDENTITY de {DST_FULL}")

    spark.sql(f"ALTER TABLE {DST_FULL} ALTER COLUMN id_customercard SYNC IDENTITY")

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
