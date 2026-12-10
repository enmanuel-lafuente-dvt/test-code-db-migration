# Databricks notebook source
# MAGIC %md
# MAGIC # DDL — Hechos de Sesiones de Jugador en Slots - PANAMÁ
# MAGIC
# MAGIC Crea (si no existe) la tabla destino `{target_catalog}.{target_schema}.fact_slot_player_session_pan`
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
print("  DDL fact_slot_player_session_pan")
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
    cod_country         STRING          COMMENT 'ISO country code where the session took place',
    src_slot_id         STRING          COMMENT 'Slot machine identifier from the source system (Wigos)',
    src_hall_id         INT             COMMENT 'Hall (venue) identifier from the source system',
    manufacturer        STRING          COMMENT 'Slot machine manufacturer / vendor',
    theme               STRING          COMMENT 'Game theme of the slot machine',
    denomination        STRING          COMMENT 'Coin denomination configured during the session',
    theoretical_hold    DOUBLE          COMMENT 'Theoretical hold percentage configured for the machine',
    session_id          BIGINT          COMMENT 'Unique identifier of the playing session from the source',
    start_date          DATE            COMMENT 'Date on which the session started',
    start_time          TIMESTAMP       COMMENT 'Timestamp at which the session started',
    duration            BIGINT          COMMENT 'Duration of the session, in seconds',
    src_player_id       BIGINT          COMMENT 'Player identifier from the source system (Wigos)',
    coin_in             DECIMAL(19,4)   COMMENT 'Total amount played by the player during the session',
    coin_out            DECIMAL(19,4)   COMMENT 'Total amount paid out to the player during the session',
    num_spins           INT             COMMENT 'Number of spins played during the session'
)
USING DELTA
COMMENT 'Stores one row per slot machine playing session in Panama, including session duration, player identifier, coin-in / coin-out and number of spins. Source: Wigos. Use to analyse player behaviour and slot performance at session grain.'
"""

print(ddl)
spark.sql(ddl)
print(f"✓ Table ensured: {target}")
