# Databricks notebook source
# MAGIC %md
# MAGIC # DDL — Gold Slots URUGUAY
# MAGIC
# MAGIC Crea (si no existen) las tablas destino del dominio slots de Uruguay en el schema `slots`:
# MAGIC
# MAGIC | Tabla | Contenido |
# MAGIC |-------|-----------|
# MAGIC | `{catalog}.slots.dim_slot_machine_ury`            | Maestro de máquinas — snapshot vigente |
# MAGIC | `{catalog}.slots.dim_slot_machine_hist_ury`       | Maestro de máquinas — histórico SCD2 |
# MAGIC | `{catalog}.slots.fact_interconnection_ury`        | Fact de sesiones / interconexión (contadores) |
# MAGIC | `{catalog}.slots.dim_bank_hall_ury`               | Dimensión banco-sala |
# MAGIC | `{catalog}.slots.dim_slot_machine_ownership_ury`  | Dimensión propiedad de máquina |
# MAGIC
# MAGIC Idempotente: si las tablas ya existen, no las toca (los `COMMENT` solo aplican en la creación inicial).
# MAGIC
# MAGIC **Catálogo destino:** resuelto por `dbx_library` según `env` → `dv_gold_products`, `qa_gold_products`, `pd_gold_products`.
# MAGIC
# MAGIC Esquema espejo del existente en dev (no se alinean inconsistencias `country`/`cod_country` ni tipos: prevalece la convención gold ya desplegada).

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

t_machine     = f"{target_catalog}.{target_schema}.dim_slot_machine_ury"
t_machine_hist = f"{target_catalog}.{target_schema}.dim_slot_machine_hist_ury"
t_fact         = f"{target_catalog}.{target_schema}.fact_interconnection_ury"
t_bank_hall    = f"{target_catalog}.{target_schema}.dim_bank_hall_ury"
t_ownership    = f"{target_catalog}.{target_schema}.dim_slot_machine_ownership_ury"

print("=" * 70)
print("  DDL Gold Slots URY")
print("=" * 70)
print(f"  ENV     : {context.job.env}")
print(f"  Catalog : {target_catalog}")
print(f"  Schema  : {target_schema}")
for t in (t_machine, t_machine_hist, t_fact, t_bank_hall, t_ownership):
    print(f"    - {t}")
print("=" * 70)

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `dim_slot_machine_ury` (maestro, snapshot vigente)

# COMMAND ----------

ddl_machine = f"""
CREATE TABLE IF NOT EXISTS {t_machine} (
    src_audit_row_id     STRING        COMMENT 'Source audit row identifier from Siebel (ROW_ID of the audit record)',
    src_machine_row_id   STRING        COMMENT 'Source machine row identifier from Siebel (ROW_ID of the asset)',
    country              STRING        COMMENT 'ISO country code (URY)',
    slot_id              STRING        COMMENT 'Slot machine identifier',
    hall_id              STRING        COMMENT 'Hall (venue) identifier where the machine is installed',
    hall_name            STRING        COMMENT 'Commercial name of the hall',
    manufacturer         STRING        COMMENT 'Machine manufacturer',
    theme                STRING        COMMENT 'Game theme of the machine',
    slot_type            STRING        COMMENT 'Type of slot machine',
    bank_id              STRING        COMMENT 'Bank / island identifier the machine belongs to',
    hall_island_position DECIMAL(10,0) COMMENT 'Position of the machine within the hall island',
    hall_environment     STRING        COMMENT 'Environment / zone of the hall where the machine is placed',
    denomination         STRING        COMMENT 'Coin denomination of the machine',
    theoretical_hold     DECIMAL(23,7) COMMENT 'Theoretical hold percentage of the machine',
    progressive          DECIMAL(22,7) COMMENT 'Progressive jackpot value',
    start_date           DATE          COMMENT 'Date the current attribute state started being valid',
    end_date             DATE          COMMENT 'Date the current attribute state ceased to be valid (NULL = currently valid)',
    status               STRING        COMMENT 'Operational status of the machine',
    commercial_line      STRING        COMMENT 'Commercial line of the machine',
    cabinet              STRING        COMMENT 'Cabinet model of the machine',
    manufacture_year     INT           COMMENT 'Year the machine was manufactured',
    src_row_id           STRING        COMMENT 'Source row identifier (primary key from the source system)',
    hash_slot            STRING        COMMENT 'Hash of the slot business key used to identify the machine',
    hash_code            STRING        COMMENT 'Hash of the row used to detect changes between loads',
    insert_date          TIMESTAMP     COMMENT 'Timestamp when the row was first written by the gold pipeline',
    update_date          TIMESTAMP     COMMENT 'Timestamp when the row was last updated by the gold pipeline',
    date_control         DATE          COMMENT 'Control date of the load',
    operative_number     STRING        COMMENT 'Operative number of the machine',
    serial_number        STRING        COMMENT 'Serial number of the machine'
)
USING DELTA
COMMENT 'Current snapshot of Uruguayan slot machines (Siebel HRU + Carrasco). One row per machine with its currently valid attributes. Source: silver_siebel (psieaphru, psieapuru).'
"""

print(ddl_machine)
spark.sql(ddl_machine)
print(f"✓ Table ensured: {t_machine}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `dim_slot_machine_hist_ury` (maestro, histórico SCD2)

# COMMAND ----------

ddl_machine_hist = f"""
CREATE TABLE IF NOT EXISTS {t_machine_hist} (
    src_audit_row_id     STRING        COMMENT 'Source audit row identifier from Siebel (ROW_ID of the audit record)',
    country              STRING        COMMENT 'ISO country code (URY)',
    status_date          TIMESTAMP     COMMENT 'Timestamp of the status change captured in this segment',
    slot_id              STRING        COMMENT 'Slot machine identifier',
    hall_id              STRING        COMMENT 'Hall (venue) identifier where the machine was installed in this segment',
    hall_name            STRING        COMMENT 'Commercial name of the hall',
    manufacturer         STRING        COMMENT 'Machine manufacturer',
    theme                STRING        COMMENT 'Game theme of the machine',
    slot_type            STRING        COMMENT 'Type of slot machine',
    bank_id              STRING        COMMENT 'Bank / island identifier the machine belonged to',
    hall_island_position DECIMAL(10,0) COMMENT 'Position of the machine within the hall island',
    hall_environment     STRING        COMMENT 'Environment / zone of the hall where the machine was placed',
    denomination         STRING        COMMENT 'Coin denomination of the machine',
    theoretical_hold     DECIMAL(23,7) COMMENT 'Theoretical hold percentage of the machine',
    progressive          DECIMAL(22,7) COMMENT 'Progressive jackpot value',
    commercial_line      STRING        COMMENT 'Commercial line of the machine',
    cabinet              STRING        COMMENT 'Cabinet model of the machine',
    manufacture_year     TIMESTAMP     COMMENT 'Manufacture year of the machine as stored in the historical record',
    status               STRING        COMMENT 'Operational status of the machine in this segment',
    hash_slot            STRING        COMMENT 'Hash of the slot business key used to identify the machine',
    hash_code            STRING        COMMENT 'Hash of the row used to detect changes between loads',
    insert_date          TIMESTAMP     COMMENT 'Timestamp when the row was first written by the gold pipeline',
    update_date          TIMESTAMP     COMMENT 'Timestamp when the row was last updated by the gold pipeline',
    date_control         DATE          COMMENT 'Control date of the load',
    installation_date    TIMESTAMP     COMMENT 'Installation date of the machine',
    serial_number        STRING        COMMENT 'Serial number of the machine',
    operative_number     STRING        COMMENT 'Operative number of the machine'
)
USING DELTA
COMMENT 'SCD2 historical timeline of Uruguayan slot machines (Siebel HRU + Carrasco). One row per machine attribute segment over time. Source: silver_siebel (psieaphru, psieapuru).'
"""

print(ddl_machine_hist)
spark.sql(ddl_machine_hist)
print(f"✓ Table ensured: {t_machine_hist}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `fact_interconnection_ury` (sesiones / contadores)

# COMMAND ----------

ddl_fact = f"""
CREATE TABLE IF NOT EXISTS {t_fact} (
    cod_country      STRING        COMMENT 'ISO country code (URY)',
    id_slot          STRING        COMMENT 'Slot machine identifier',
    hall_id          STRING        COMMENT 'Hall (venue) identifier where the machine is installed',
    hall_name        STRING        COMMENT 'Commercial name of the hall',
    manufacturer     STRING        COMMENT 'Machine manufacturer',
    theme            STRING        COMMENT 'Game theme of the machine',
    denomination     DECIMAL(10,4) COMMENT 'Coin denomination of the machine',
    theoretical_hold DECIMAL(10,2) COMMENT 'Theoretical hold percentage of the machine',
    coin_in          DOUBLE        COMMENT 'Total wagered amount (coin in) in the interval',
    coin_out         DOUBLE        COMMENT 'Total paid amount (coin out) in the interval',
    jackpot          DOUBLE        COMMENT 'Jackpot amount paid in the interval',
    win              DOUBLE        COMMENT 'Net win (coin in minus coin out) in the interval',
    num_spin         DECIMAL(18,0) COMMENT 'Number of spins / plays in the interval',
    original_currency STRING       COMMENT 'Original currency of the monetary amounts',
    start_datetime   TIMESTAMP     COMMENT 'Start timestamp of the aggregation interval',
    end_datetime     TIMESTAMP     COMMENT 'End timestamp of the aggregation interval'
)
USING DELTA
COMMENT 'Hourly interconnection / session counters for Uruguayan slot machines. One row per machine and interval with metered amounts (coin in/out, jackpot, win, spins). Source: silver_bolt (slotsbi).'
"""

print(ddl_fact)
spark.sql(ddl_fact)
print(f"✓ Table ensured: {t_fact}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `dim_bank_hall_ury`

# COMMAND ----------

ddl_bank_hall = f"""
CREATE TABLE IF NOT EXISTS {t_bank_hall} (
    id_bank_hall      INT       COMMENT 'Surrogate identifier of the bank-hall row',
    cod_country       STRING    COMMENT 'ISO country code (URY)',
    id_slot           INT       COMMENT 'Slot machine identifier',
    id_src_hall       INT       COMMENT 'Source hall identifier',
    bank_id           STRING    COMMENT 'Bank / island identifier',
    cod_area          STRING    COMMENT 'Area code within the hall',
    bar_distance      STRING    COMMENT 'Distance from the machine to the bar',
    restroom_distance STRING    COMMENT 'Distance from the machine to the restroom',
    hall_size         INT       COMMENT 'Size of the hall',
    is_smokers        STRING    COMMENT 'Whether the area allows smokers (Si/No)',
    insert_date       TIMESTAMP COMMENT 'Timestamp when the row was first written by the gold pipeline',
    update_date       TIMESTAMP COMMENT 'Timestamp when the row was last updated by the gold pipeline',
    hash_code         STRING    COMMENT 'Hash of the row used to detect changes between loads'
)
USING DELTA
COMMENT 'Bank-hall dimension for Uruguay: machine placement attributes within a hall (bank, area, distances, smokers). Source: silver layer.'
"""

print(ddl_bank_hall)
spark.sql(ddl_bank_hall)
print(f"✓ Table ensured: {t_bank_hall}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CREATE TABLE IF NOT EXISTS — `dim_slot_machine_ownership_ury`

# COMMAND ----------

ddl_ownership = f"""
CREATE TABLE IF NOT EXISTS {t_ownership} (
    hall_name                 STRING COMMENT 'Commercial name of the hall',
    id_slot                   STRING COMMENT 'Slot machine identifier',
    hall_id                   STRING COMMENT 'Hall (venue) identifier where the machine is installed',
    manufacturer              STRING COMMENT 'Machine manufacturer',
    ownership_type            STRING COMMENT 'Type of ownership of the machine (e.g. owned, leased)',
    game                      STRING COMMENT 'Game running on the machine',
    monthly_cost              STRING COMMENT 'Monthly cost associated to the machine ownership',
    tax_percentage            STRING COMMENT 'Tax percentage applied to the machine',
    start_date                DATE   COMMENT 'Date the ownership segment started being valid',
    end_date                  DATE   COMMENT 'Date the ownership segment ceased to be valid (NULL = currently valid)',
    cod_country               STRING COMMENT 'ISO country code (URY)',
    insert_date               TIMESTAMP COMMENT 'Timestamp when the row was first written by the gold pipeline',
    update_date               TIMESTAMP COMMENT 'Timestamp when the row was last updated by the gold pipeline',
    hash_code                 STRING COMMENT 'Hash of the row used to detect changes between loads',
    id_slot_machine_ownership INT    COMMENT 'Surrogate identifier of the machine-ownership row'
)
USING DELTA
COMMENT 'Machine ownership dimension for Uruguay: ownership type, game, monthly cost and tax per machine over time. Source: silver layer.'
"""

print(ddl_ownership)
spark.sql(ddl_ownership)
print(f"✓ Table ensured: {t_ownership}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen

# COMMAND ----------

for t in (t_machine, t_machine_hist, t_fact, t_bank_hall, t_ownership):
    print(f"✓ {t}")
print("DDL Gold Slots URY completada.")
