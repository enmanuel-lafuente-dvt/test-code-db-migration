# Databricks notebook source
# MAGIC %md
# MAGIC ### Populate Checkpoints for BGT Tables
# MAGIC %md
# MAGIC Script para poblar `config.load_checkpoint` con el MAX(fecha) de cada tabla destino BGT.
# MAGIC %md
# MAGIC **Uso:** Ajustar `LICENSES` y `TABLES` según necesidad. Ejecutar en Databricks.

# COMMAND ----------

from pyspark.sql.functions import *
from utils import functions_delta, functions_util
from utils.logs import Log

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START POPULATE CHECKPOINTS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuration

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

# COMMAND ----------

DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "bgt"
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
LOAD_TYPE = "Full"

LICENSES = ["victoria", "madrid", "valencia"]

# Each entry:
#   dst_table:          destination table name (with {LICENSE} placeholder)
#   date_columns:       list of date columns in destination (if >1, uses UNION ALL MAX)
#   source_name:        source table full name (with {LICENSE} placeholder)
#   lst_key:            list of key columns
#   column_name_data_date: metadata for checkpoint
#   type_key:           metadata for checkpoint
TABLES = [
    {
        "dst_table": "bgt_sport_bet_ticket_{LICENSE}",
        "date_columns": ["bet_ticket_creation_date", "bet_ticket_modification_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_bettingservice.bettickets",
        "lst_key": ["bet_ticket_id", "src_system_id"],
        "column_name_data_date": "bet_ticket_creation_date or bet_ticket_modification_date",
        "type_key": "Por columnas bet_ticket_creation_date or bet_ticket_modification_date",
    },
    {
        "dst_table": "bgt_sport_bet_tickets_paid_{LICENSE}",
        "date_columns": ["bet_ticket_paid_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_bettingservice.bettickettransactions",
        "lst_key": ["bet_ticket_id", "src_system_id"],
        "column_name_data_date": "bet_ticket_paid_date",
        "type_key": "Por columnas bet_ticket_id y src_system_id",
    },
    {
        "dst_table": "bgt_sport_bet_tickets_expired_{LICENSE}",
        "date_columns": ["bet_ticket_expirated_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_paymentservice.transactions",
        "lst_key": ["bet_ticket_id", "src_system_id"],
        "column_name_data_date": "bet_ticket_expirated_date",
        "type_key": "Por columnas bet_ticket_id y src_system_id",
    },
    {
        "dst_table": "bgt_sport_bet_tickets_resolved_{LICENSE}",
        "date_columns": ["bet_ticket_resolved_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_paymentservice.transactions",
        "lst_key": ["bet_ticket_id", "src_system_id"],
        "column_name_data_date": "bet_ticket_resolved_date",
        "type_key": "Por columnas bet_ticket_id y src_system_id",
    },
    {
        "dst_table": "bgt_sports_bet_leg_tickets_{LICENSE}",
        "date_columns": ["bet_ticket_creation_date", "settled_date"],
        "source_name": f"pr_silver_bgt_{{LICENSE}}.{{LICENSE}}_bettingservice.bettickets",
        "lst_key": ["src_system_id", "results_id", "cod_bet_leg_types", "cod_product", "cod_subproduct"],
        "column_name_data_date": "bet_ticket_creation_date or settled_date",
        "type_key": "Por columnas src_system_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct",
    },
    {
        "dst_table": "bgt_sports_shop_hall_transactions_{LICENSE}",
        "date_columns": ["transactions_creation_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_paymentservice.transactions",
        "lst_key": ["transactions_id", "src_system_id", "bgt_nodes_id"],
        "column_name_data_date": "transactions_creation_date",
        "type_key": "Por columnas transactions_id, src_system_id, bgt_nodes_id",
    },
    {
        "dst_table": "bgt_sports_shop_ticket_transactions_{LICENSE}",
        "date_columns": ["transactions_creation_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_paymentservice.transactions",
        "lst_key": ["transactions_id", "src_system_id", "bgt_nodes_id", "bet_ticket_id"],
        "column_name_data_date": "transactions_creation_date",
        "type_key": "Por columnas transactions_id, src_system_id, bgt_nodes_id, bet_ticket_id",
    },
    {
        "dst_table": "bgt_sports_shop_transactions_{LICENSE}",
        "date_columns": ["transactions_creation_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_paymentservice.transactions",
        "lst_key": ["transactions_id", "src_system_id", "bgt_nodes_id"],
        "column_name_data_date": "transactions_creation_date",
        "type_key": "Por columnas transactions_id, src_system_id, bgt_nodes_id",
    },
    {
        "dst_table": "bgt_sports_bet_transactions_{LICENSE}",
        "date_columns": ["transactions_creation_date"],
        "source_name": f"{CATALOG_PREFIX}silver_bgt_{{LICENSE}}.{{LICENSE}}_paymentservice.transactions",
        "lst_key": ["transactions_id", "src_system_id"],
        "column_name_data_date": "transactions_creation_date",
        "type_key": "Por columnas transactions_id, src_system_id",
    },
    {
        "dst_table": "bgt_sports_bet_leg_transactions_{LICENSE}",
        "date_columns": ["transactions_local_creation_date"],
        "source_name": f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_transactions_{{LICENSE}}, {CATALOG_PREFIX}silver_staging.bgt.bgt_sports_bet_leg_tickets_{{LICENSE}}",
        "lst_key": ["bet_ticket_id", "src_system_id", "results_id", "cod_results", "transactions_local_creation_date"],
        "column_name_data_date": "transactions_local_creation_date",
        "type_key": "Por columnas bet_ticket_id, src_system_id, results_id, cod_results, transactions_local_creation_date",
    },
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ensure Checkpoint Table Exists

# COMMAND ----------

try:
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"Checkpoint table ready: {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}")
except Exception as ex:
    log.error(f"ERROR ensuring checkpoint table --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Populate Checkpoints

# COMMAND ----------

results_ok = []
results_failed = []

for license in LICENSES:
    log.info(f"===== LICENSE: {license} =====")

    for cfg in TABLES:
        dst_table = cfg["dst_table"].replace("{LICENSE}", license)
        full_table_name = f"{DST_CATALOG}.{DST_SCHEMA}.{dst_table}"
        source_name = cfg["source_name"].replace("{LICENSE}", license)
        date_cols = cfg["date_columns"]

        try:
            if len(date_cols) == 1:
                max_date = spark.sql(f"""
                    SELECT MAX({date_cols[0]}) as max_date FROM {full_table_name}
                """).first().max_date
            else:
                union_parts = " UNION ALL ".join([
                    f"SELECT MAX({col}) as fecha FROM {full_table_name}" for col in date_cols
                ])
                max_date = spark.sql(f"""
                    SELECT MAX(fecha) as max_date FROM ({union_parts})
                """).first().max_date

            if max_date is None:
                msg = f"{dst_table} -> TABLE EMPTY (no rows or date columns are NULL)"
                log.warning(f"SKIP {msg}")
                results_failed.append((license, dst_table, "EMPTY"))
                continue

            log.info(f"REGISTER CHECKPOINT {dst_table} -> last_data_date={max_date}")

            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=source_name,
                schema_name=DST_SCHEMA,
                table_name=dst_table,
                last_id='',
                last_data_date=str(max_date),
                column_name_data_date=cfg["column_name_data_date"],
                load_type=LOAD_TYPE,
                type_key=cfg["type_key"],
            )

            log.info(f"OK {dst_table} - checkpoint registered with date={max_date}")
            results_ok.append((license, dst_table, str(max_date)))

        except Exception as ex:
            error_msg = str(ex)
            if "TABLE_OR_VIEW_NOT_FOUND" in error_msg or "does not exist" in error_msg.lower():
                status = "NOT_FOUND"
            else:
                status = "ERROR"
            log.error(f"FAILED {dst_table} -> {status}: {error_msg}")
            results_failed.append((license, dst_table, status))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Summary

# COMMAND ----------

log.info("=" * 80)
log.info("CHECKPOINT POPULATION SUMMARY")
log.info("=" * 80)

log.info(f"\n--- OK ({len(results_ok)} tables) ---")
for lic, table, date in results_ok:
    log.info(f"  [OK]      {lic:10s} | {table:55s} | last_data_date={date}")

log.info(f"\n--- FAILED ({len(results_failed)} tables) ---")
for lic, table, status in results_failed:
    log.info(f"  [{status:9s}] {lic:10s} | {table}")

log.info("=" * 80)
log.info(f"TOTAL: {len(results_ok)} OK, {len(results_failed)} FAILED, {len(results_ok) + len(results_failed)} TOTAL")
log.info("=" * 80)

# COMMAND ----------

log.info("## POPULATE CHECKPOINTS COMPLETED ##")
log.close()

# COMMAND ----------


