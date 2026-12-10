# Databricks notebook source
# MAGIC %md
# MAGIC ## MIGRATION: `dimensiones.sala` → `dim_hall`
# MAGIC
# MAGIC **Origen:** `pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.sala`
# MAGIC
# MAGIC **Destino:** `{CATALOG_PREFIX}gold_products.sportbook.dim_hall`
# MAGIC
# MAGIC **Tipo:** ONE-TIME copy-paste directo. Sin joins, sin logica de negocio.
# MAGIC
# MAGIC **Merge keys:** `['hall_node_id', 'src_hall_id']`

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
SRC_TABLE = "sala"
SRC_FULL = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino Databricks
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "sportbook"
DST_TABLE = "dim_hall"
DST_FULL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge keys
LST_KEY = ['hall_node_id', 'src_hall_id']

# Mapeo: {campo_origen_LHF: (campo_destino, tipo_cast)}
COLUMN_MAPPING = {
    "IdSala":                               ("id_hall",                              "bigint"),
    "IdSistema":                            ("id_system",                            "bigint"),
    "Sistema":                              ("system",                               "string"),
    "SalaDynId":                            ("src_hall_id",                          "string"),
    "SociedadDynId":                        ("src_partnership_id",                   "string"),
    "PartnerDynId":                         ("src_license_id",                       "string"),
    "CiudadDynId":                          ("src_city_id",                          "string"),
    "SalaNombre":                           ("hall",                                 "string"),
    "SalaNodoId":                           ("hall_node_id",                         "string"),
    "CodEstado":                            ("cod_status",                           "string"),
    "Estado":                               ("status",                               "string"),
    "ContactoPrincipalId":                  ("src_primary_contact_id",               "string"),
    "ContactoPrincipal":                    ("primary_contact",                      "string"),
    "Email":                                ("email",                                "string"),
    "TelefonoPrincipal":                    ("phone_number",                         "string"),
    "Observacion":                          ("notes",                                "string"),
    "FechaApertura":                        ("opening_date",                         "string"),
    "FechaCierre":                          ("closing_date",                         "string"),
    "CIF":                                  ("tax_id",                               "string"),
    "TelefonoMovil":                        ("phone_mobile",                         "string"),
    "NumeroADSL":                           ("adsl_number",                          "string"),
    "SociedadSAP":                          ("partnership_sap",                      "string"),
    "TelefonoTrabajo":                      ("phone_work",                           "string"),
    "TelefonoAdicional1":                   ("phone_additional_1",                   "string"),
    "TelefonoAdicional2":                   ("phone_additional_2",                   "string"),
    "TipoSala":                             ("hall_type",                            "string"),
    "TipoVia":                              ("street_type",                          "string"),
    "CodVerificada":                        ("verified_code",                        "string"),
    "Verificada":                           ("verified_name",                        "string"),
    "IdSociedad":                           ("id_partnership",                       "bigint"),
    "IdGeografia":                          ("id_geography",                         "bigint"),
    "IdPartner":                            ("id_license",                           "bigint"),
    "Latitud":                              ("latitude",                             "string"),
    "Longitud":                             ("longitude",                            "string"),
    "Direccion":                            ("address",                              "string"),
    "CodigoPostal":                         ("postal_code",                          "string"),
    "NumAutorizacionLocal":                 ("local_authorization_number",           "string"),
    "NumeroCuenta":                         ("account_number",                       "string"),
    "FechaEliminado":                       ("delete_date",                          "string"),
    "IdIntegracionTerceros":                ("id_thirdparty_integration",            "string"),
    "Segmento":                             ("segment",                              "string"),
    "MojoServerId":                         ("mojo_server_id",                       "string"),
    "MojoLocationId":                       ("mojo_location_id",                     "string"),
    "SubTipoSala":                          ("hall_subtype",                         "string"),
    "CodigoSap":                            ("sap_code",                             "string"),
    "CentroCosteSap":                       ("sap_cost_center",                      "string"),
    "IdIntegracionTercerosOnline":          ("id_thirdparty_integration_online",     "string"),
    "CodigoSapOnline":                      ("sap_online_code",                      "string"),
    "OmnichannelFlag":                      ("is_omnichannel",                       "string"),
    "VenueCode":                            ("venue_code",                           "string"),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/sportbook/migration"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START MIGRATION - dimensiones.sala -> dim_hall ##")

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
            id_hall BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            id_system BIGINT,
            system STRING,
            src_hall_id STRING,
            src_partnership_id STRING,
            src_license_id STRING,
            src_city_id STRING,
            hall STRING,
            hall_node_id STRING,
            cod_status STRING,
            status STRING,
            src_primary_contact_id STRING,
            primary_contact STRING,
            email STRING,
            phone_number STRING,
            notes STRING,
            opening_date STRING,
            closing_date STRING,
            tax_id STRING,
            phone_mobile STRING,
            adsl_number STRING,
            partnership_sap STRING,
            phone_work STRING,
            phone_additional_1 STRING,
            phone_additional_2 STRING,
            hall_type STRING,
            street_type STRING,
            verified_code STRING,
            verified_name STRING,
            id_partnership BIGINT,
            id_geography BIGINT,
            id_license BIGINT,
            latitude STRING,
            longitude STRING,
            address STRING,
            postal_code STRING,
            local_authorization_number STRING,
            account_number STRING,
            delete_date STRING,
            id_thirdparty_integration STRING,
            segment STRING,
            mojo_server_id STRING,
            mojo_location_id STRING,
            hall_subtype STRING,
            sap_code STRING,
            sap_cost_center STRING,
            id_thirdparty_integration_online STRING,
            sap_online_code STRING,
            is_omnichannel STRING,
            venue_code STRING,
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
# MAGIC Esto preserva los `id_hall` originales de LHF y solo inserta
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
