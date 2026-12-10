# Databricks notebook source
# MAGIC %md
# MAGIC # DDL — Maestro de Locales - ITALIA (snapshot + histórico)
# MAGIC
# MAGIC Crea (si no existen) las dos tablas destino del dominio `dim_local_category` en Italia:
# MAGIC
# MAGIC | Tabla | PK | Contenido |
# MAGIC |-------|----|-----------|
# MAGIC | `{target_catalog}.{target_schema}.dim_local_category_ita`      | `hall_id`                          | Snapshot vigente |
# MAGIC | `{target_catalog}.{target_schema}.dim_local_category_hist_ita` | `hall_id, num_seq, start_date`     | Timeline SCD2 — todos los segmentos |
# MAGIC
# MAGIC Idempotente: si las tablas ya existen, no las toca (los `COMMENT` solo aplican en creación inicial).
# MAGIC
# MAGIC **Catálogo destino:** resuelto por `dbx_library` según `env` → `dv_gold_products`, `qa_gold_products`, `pd_gold_products`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.utils import get_spark

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

spark = get_spark()

init_framework()
context = ctx_context.get()

target_catalog = context.target_catalog_name
target_schema  = context.task.target_schema_name

target_current = f"{target_catalog}.{target_schema}.dim_local_category_ita"
target_hist    = f"{target_catalog}.{target_schema}.dim_local_category_hist_ita"

print("=" * 65)
print("  DDL dim_local_category_ita (current + hist)")
print("=" * 65)
print(f"  ENV          : {context.job.env}")
print(f"  Current      : {target_current}")
print(f"  Hist         : {target_hist}")
print("=" * 65)

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `dim_local_category_ita` (snapshot vigente)

# COMMAND ----------

ddl_current = f"""
CREATE TABLE IF NOT EXISTS {target_current} (
    hall_id              STRING       COMMENT 'Hall (venue) identifier — preferred AU code, falls back to AAMS code',
    cod_country          STRING       COMMENT 'ISO country code (always ITA for this table)',
    key_type             STRING       COMMENT 'Indicates which code identifies the hall: AU when UBI_CODICE_AU is informed, AAMS otherwise',
    hall_name            STRING       COMMENT 'Commercial name of the venue (location)',
    location_type        STRING       COMMENT 'Type of venue (e.g. Sala Giochi, Bar, Tabaccheria)',
    municipality         STRING       COMMENT 'Municipality (Comune) where the venue is located',
    postal_code          STRING       COMMENT 'Italian postal code (CAP)',
    province             STRING       COMMENT 'Province where the venue is located',
    region               STRING       COMMENT 'Region where the venue is located',
    start_date           DATE         COMMENT 'Date the current attribute state started being valid',
    status               STRING       COMMENT 'Operational status — ACTIVO if listed in any active source, DEF INACTIVO otherwise',
    ranking_category     STRING       COMMENT 'Official venue category (ranking) assigned by the Italian State monopoly (ADM/AAMS). The categorisation is official and provided by the State monopoly; over time some categories become obsolete and others change. NON CALCOLABILE when not available.',
    society              STRING       COMMENT 'Society / company associated to the venue (NULL — reserved for future use)',
    hash_code            STRING       COMMENT 'Hash of the row used to detect changes between loads',
    insert_datetime      TIMESTAMP    COMMENT 'Timestamp when the row was written by the gold pipeline',
    _ingestion_timestamp TIMESTAMP    COMMENT 'Framework-level ingestion timestamp',
    _ingestion_date      DATE         COMMENT 'Framework-level ingestion date'
)
USING DELTA
COMMENT 'Current snapshot of Italian gambling venues (AWP CN, AWP AC and VLT). One row per hall_id with its currently valid attributes (municipality, province, region, postal code, type, ranking, status). Source: silver_pazbibdita (biitadwh AWP readings, biitaawpselstg active locations, biitaawpsismistg machines, vlt_message). Use to analyse the active venue inventory and join with slot machines / sessions facts.'
"""

print(ddl_current)
spark.sql(ddl_current)
print(f"✓ Table ensured: {target_current}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `dim_local_category_hist_ita` (histórico SCD2)

# COMMAND ----------

ddl_hist = f"""
CREATE TABLE IF NOT EXISTS {target_hist} (
    hall_id              STRING       COMMENT 'Hall (venue) identifier — preferred AU code, falls back to AAMS code',
    num_seq              INT          COMMENT 'Sequence number of the SCD2 segment within hall_id (1 = currently valid, increases backwards in time)',
    cod_country          STRING       COMMENT 'ISO country code (always ITA for this table)',
    key_type             STRING       COMMENT 'Indicates which code identifies the hall: AU when UBI_CODICE_AU is informed, AAMS otherwise',
    hall_name            STRING       COMMENT 'Commercial name of the venue (location)',
    location_type        STRING       COMMENT 'Type of venue (e.g. Sala Giochi, Bar, Tabaccheria)',
    municipality         STRING       COMMENT 'Municipality (Comune) where the venue was located in this segment',
    postal_code          STRING       COMMENT 'Italian postal code (CAP) in this segment',
    province             STRING       COMMENT 'Province where the venue was located in this segment',
    region               STRING       COMMENT 'Region where the venue was located in this segment',
    start_date           DATE         COMMENT 'Date the segment started being valid',
    end_date             DATE         COMMENT 'Date the segment ceased to be valid (NULL = currently valid segment)',
    status               STRING       COMMENT 'Operational status — ACTIVO if listed in any active source, DEF INACTIVO otherwise',
    ranking_category     STRING       COMMENT 'Official venue category (ranking) assigned by the Italian State monopoly (ADM/AAMS). The categorisation is official and provided by the State monopoly; over time some categories become obsolete and others change. NON CALCOLABILE when not available.',
    society              STRING       COMMENT 'Society / company associated to the venue (NULL — reserved for future use)',
    hash_code            STRING       COMMENT 'Hash of the row used to detect changes between loads',
    insert_datetime      TIMESTAMP    COMMENT 'Timestamp when the row was written by the gold pipeline',
    _ingestion_timestamp TIMESTAMP    COMMENT 'Framework-level ingestion timestamp',
    _ingestion_date      DATE         COMMENT 'Framework-level ingestion date'
)
USING DELTA
COMMENT 'SCD2 historical timeline of Italian gambling venues (AWP CN, AWP AC and VLT). One row per (hall_id, num_seq, start_date) tracking changes in municipality, province, region, postal code, type, ranking and status over time. Source: silver_pazbibdita (biitadwh AWP readings, biitaawpselstg active locations, biitaawpsismistg machines, vlt_message). Use to analyse venue attribute changes through time, perform point-in-time joins and audit hall lifecycle.'
"""

print(ddl_hist)
spark.sql(ddl_hist)
print(f"✓ Table ensured: {target_hist}")
