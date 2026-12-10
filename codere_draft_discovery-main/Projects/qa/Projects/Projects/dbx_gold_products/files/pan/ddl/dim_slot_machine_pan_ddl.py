# Databricks notebook source
# MAGIC %md
# MAGIC # DDL — Maestro de Máquinas Auditadas - PANAMÁ
# MAGIC
# MAGIC Crea (si no existe) la tabla destino `{target_catalog}.{target_schema}.dim_slot_machine_pan`
# MAGIC con su esquema explícito y comments a nivel de tabla y de columna.
# MAGIC
# MAGIC Idempotente: si la tabla ya existe, no la toca (los `COMMENT` solo aplican en creación inicial).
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
target_table   = context.task.target_table_name
target         = f"{target_catalog}.{target_schema}.{target_table}"

print("=" * 65)
print("  DDL dim_slot_machine_pan")
print("=" * 65)
print(f"  ENV          : {context.job.env}")
print(f"  Target       : {target}")
print("=" * 65)

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS

# COMMAND ----------

ddl = f"""
CREATE TABLE IF NOT EXISTS {target} (
    id_slot_machine     INT             COMMENT 'Surrogate primary key of the slot machine record',
    source_row_id       STRING          COMMENT 'Row identifier from the source system (Siebel) used as natural key',
    audit_row_id        STRING          COMMENT 'Audit row identifier from Siebel used to track attribute changes',
    machine_row_id      STRING          COMMENT 'Slot machine row identifier from the source system',
    cod_country         STRING          COMMENT 'ISO country code where the machine operates',
    src_slot_id         STRING          COMMENT 'Slot identifier from the source system',
    src_hall_id         STRING          COMMENT 'Hall (venue) identifier from the source system',
    name                STRING          COMMENT 'Commercial name of the slot machine',
    manufacturer        STRING          COMMENT 'Slot machine manufacturer / vendor',
    theme               STRING          COMMENT 'Game theme of the slot machine',
    typ_game            STRING          COMMENT 'Type of game (e.g. video slot, reel, video poker)',
    bank_id             STRING          COMMENT 'Bank (group of machines) identifier within the hall',
    denomination        STRING          COMMENT 'Coin denomination configured on the machine',
    theoretical_hold    DOUBLE          COMMENT 'Theoretical hold percentage configured for the machine',
    progressive         DECIMAL(20,4)   COMMENT 'Progressive jackpot amount linked to the machine',
    start_date          DATE            COMMENT 'Date the current attribute state started being valid',
    end_date            DATE            COMMENT 'Date the attribute state ceased to be valid (NULL if current)',
    status              STRING          COMMENT 'Standardised operational status of the machine',
    status_orig         STRING          COMMENT 'Original operational status as received from the source',
    status_date         DATE            COMMENT 'Date the current status started — checkpoint column for the load',
    position_island     DECIMAL(10,0)   COMMENT 'Position of the machine inside its hall island',
    zone                STRING          COMMENT 'Zone of the hall where the machine is located',
    operational_number  STRING          COMMENT 'Operational number assigned to the machine',
    commercial_line     STRING          COMMENT 'Commercial product line the machine belongs to',
    cabinet             STRING          COMMENT 'Physical cabinet model of the slot machine',
    manufacture_year    INT             COMMENT 'Year the machine was manufactured',
    insert_date         TIMESTAMP       COMMENT 'Timestamp when the row was inserted in the source system',
    update_date         TIMESTAMP       COMMENT 'Timestamp of the last update of the row in the source system',
    hash_code           STRING          COMMENT 'Hash of the row used to detect changes between loads'
)
USING DELTA
COMMENT 'Stores detailed information about slot machines, including identifiers, location, manufacturer, game type and operational status. Tracks financial attributes like denomination and theoretical hold, plus timestamps for insertions and updates. Use to analyse slot machine inventory, monitor machine performance and status changes, and support operational/commercial decisions.'
"""

print(ddl)
spark.sql(ddl)
print(f"✓ Table ensured: {target}")
