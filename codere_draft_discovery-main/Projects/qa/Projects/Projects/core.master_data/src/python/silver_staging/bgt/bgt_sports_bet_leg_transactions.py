# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# dbutils.widgets.dropdown("LICENSE", "valencia", ["victoria", "madrid", "valencia"])
# dbutils.widgets.text("MODE", "full")
# dbutils.widgets.text("DATE_INI", "")
# dbutils.widgets.text("DATE_FIN", "")

LICENSE = dbutils.widgets.get("LICENSE")
MODE    = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

SYSTEM_ID = {"victoria": 2, "madrid": 3, "valencia": 1}[LICENSE]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
SRC_CATALOG = f"{CATALOG_PREFIX}silver_staging"
# PARÁMETROS DE TABLAS FUENTE
SRC_SCHEMA  = "bgt"
TABLE_TRANSACTIONS = f"{SRC_CATALOG}.{SRC_SCHEMA}.bgt_sports_bet_transactions_{LICENSE}"
TABLE_LEG_TICKETS  = f"{SRC_CATALOG}.{SRC_SCHEMA}.bgt_sports_bet_leg_tickets_{LICENSE}"

# PARÁMETROS DE DESTINO
DST_CATALOG         = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA          = "bgt"
DST_TABLE           = f"bgt_sports_bet_leg_transactions_{LICENSE}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY             = ['bet_ticket_id', 'src_system_id', 'results_id', 'cod_results', 'transactions_local_creation_date']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT    = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Discrepancy Control Tables Parameters

# COMMAND ----------

DST_DISCREPANCY_TABLE_SUMMARY      = f"bgt_discrepancy_tickets_summary_{LICENSE}"
DST_DISCREPANCY_TABLE_DETAILS      = f"bgt_discrepancy_tickets_detail_{LICENSE}"
DST_DISCREPANCY_SUMMARY_FULL_NAME  = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_DISCREPANCY_TABLE_SUMMARY}"
DST_DISCREPANCY_DETAILS_FULL_NAME  = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_DISCREPANCY_TABLE_DETAILS}"

LST_KEY_DETAILS = ['transactions_local_creation_date', 'bet_ticket_id', 'src_system_id']

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName   = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH     = f"{ROOT_PATH_LOGS}/pre_enrch_codata/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"LICENSE: {LICENSE} | SYSTEM_ID: {SYSTEM_ID} | MODE: {MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup Temp Tables from previous run

# COMMAND ----------

TMP_STEPS = ["transacciones_agregadas", "transacciones_pata_result", "tickets_descuadres", "metricas_control"]
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")
log.info("Temp tables cleanup completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Table Checkpoint

# COMMAND ----------

try:
    log.info(f"CREATE TABLE IF NOT EXISTS CHECKPOINT IN CATALOG: {DST_CATALOG}")
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)
    log.info(f"TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} IN CATALOG: {DST_CATALOG} HAS BEEN CREATED OR ALREADY EXISTS")
except Exception as ex:
    log.error(f"ERROR CREATING TABLE CHECKPOINT: {TABLE_NAME_CHECKPOINT} IN CATALOG {DST_CATALOG} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT FOR {DST_FULL_TABLE_NAME}")

        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01 00:00:00') AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE table_name  = '{DST_TABLE}'
              AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date

        fecha_inicio = str(last_checkpoint_value)

        # Fecha fin = última hora completa ya cerrada (hora actual - 1h, truncada a :00:00)
        current_time       = datetime.now()
        last_complete_hour = current_time.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
        fecha_fin          = last_complete_hour.strftime('%Y-%m-%d %H:%M:%S')

    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        if DATE_INI_str not in ('null', '') and DATE_FIN_str not in ('null', ''):
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE   = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            START_DATE = START_DATE.replace(minute=0, second=0, microsecond=0)
            END_DATE   = END_DATE.replace(minute=0, second=0, microsecond=0)
            fecha_inicio = START_DATE.strftime('%Y-%m-%d %H:%M:%S')
            fecha_fin    = END_DATE.strftime('%Y-%m-%d %H:%M:%S')
            log.info(f"PROCESS DATA {DST_TABLE} FROM {fecha_inicio} TO {fecha_fin}")
        elif DATE_INI_str in ('null', '') and DATE_FIN_str in ('null', ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")

    else:  # Full mode
        log.info("MODE Full: Processing all data")
        fecha_inicio       = '1900-01-01 00:00:00'
        current_time       = datetime.now()
        last_complete_hour = current_time.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
        fecha_fin          = last_complete_hour.strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Processing data from {fecha_inicio} to {fecha_fin}")

except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Agregación de transacciones

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Agregación de transacciones")

    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas AS
    SELECT
        bet_ticket_id,
        src_system_id,
        DATE_TRUNC('hour', transactions_local_creation_date) AS transactions_local_creation_date,
        SUM(open_stakes)                          AS open_stakes,
        SUM(won_stakes)                           AS won_stakes,
        SUM(lost_stakes)                          AS lost_stakes,
        SUM(cancelled_stakes)                     AS cancelled_stakes,
        SUM(won_amount)      * -1                 AS won_amount,
        SUM(bonus_amount)    * -1                 AS bonus_amount,
        SUM(cancelled_amount)                     AS cancelled_amount,
        SUM(tax1_amount)                          AS tax1_amount,
        SUM(tax2_amount)                          AS tax2_amount,
        MAX(transactions_local_creation_date)     AS max_transaction_date
    FROM {TABLE_TRANSACTIONS}
    WHERE transactions_local_creation_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
      AND transactions_local_creation_date <  CAST('{fecha_fin}' AS TIMESTAMP)
    GROUP BY bet_ticket_id, src_system_id,
             DATE_TRUNC('hour', transactions_local_creation_date)
    """)

    log.info("Vista 1: Agregación de transacciones creada exitosamente")

except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Join transacciones con leg tickets + distribución por tipo de ticket
# MAGIC
# MAGIC **Tipos de ticket (bet_ticket_type_id):**
# MAGIC - 1 = Sencilla (X=1, BankLegs=0)
# MAGIC - 2 = Multiselección (X=Y > 1, NumeroApuestasUnitarias > 1)
# MAGIC - 3 = Acumulada (X=Y > 1, NumeroApuestasUnitarias <= 1)
# MAGIC - 4 = Multiple (X < Y, X >= 0)
# MAGIC
# MAGIC **Distribución:**
# MAGIC - Tipos 1 y 3 (Sencilla/Acumulada): reparto equitativo → `importe / COUNT(*)`
# MAGIC - Tipos 2 y 4 (Multiselección/Multiple): reparto proporcional al multiplicador:
# MAGIC   - `open_stakes`, `lost_stakes`, `cancelled_stakes`, `bonus_amount`, `cancelled_amount`, `tax1_amount`, `tax2_amount` → `importe * (initial_multiplier / SUM(initial_multiplier))`
# MAGIC   - `won_stakes`, `won_amount` → `importe * (settlement_multiplier / SUM(settlement_multiplier))`

# COMMAND ----------


try:
    log.info("START - Creating Vista 2: Join transacciones con leg tickets + distribución por tipo de ticket")

    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_pata_result AS
    WITH leg_ticket_stats AS (
        SELECT
            tc.src_system_id,
            tc.bet_ticket_id,
            tc.bet_ticket_creation_date,
            tc.bet_ticket_local_creation_date,
            tc.bet_ticket_local_business_creation_date,
            tc.results_id,
            tc.cod_results,
            tc.cod_bet_leg_types,
            tc.initial_multiplier,
            tc.settlement_multiplier,
            tc.cod_status,
            tc.cod_event,
            tc.cod_sport,
            tc.cod_league,
            tc.cod_game,
            tc.cod_country,
            tc.cod_product,
            tc.cod_subproduct,
            tc.is_bank,
            tc.is_payback,
            tc.is_live,
            tc.bet_ticket_x,
            tc.bet_ticket_y,
            tc.qty_single_bet,

            COUNT(*) OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS number_of_leg_combinations,

            CASE WHEN tc.bet_ticket_x = 1 AND tc.is_bank = 0 THEN 1
                 WHEN COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0)
                   AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN
                     CASE WHEN COALESCE(tc.qty_single_bet, 0) > 1 THEN 2
                          ELSE 3 END
                 WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0)
                   AND COALESCE(tc.bet_ticket_x, 0) >= 0 THEN 4
                 ELSE 0
            END                                                             AS bet_ticket_type_id,

            SUM(tc.initial_multiplier)     OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_initial_multiplier,
            SUM(tc.settlement_multiplier)  OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_settlement_multiplier

        FROM {TABLE_LEG_TICKETS} tc
    ),
    joined AS (
        SELECT
            tc.src_system_id,
            tc.bet_ticket_id,
            tc.bet_ticket_creation_date,
            tc.bet_ticket_local_creation_date,
            tc.bet_ticket_local_business_creation_date,
            tc.results_id,
            tc.cod_results,
            tc.cod_bet_leg_types,
            tc.initial_multiplier,
            tc.settlement_multiplier,
            tc.cod_status,
            tc.cod_event,
            tc.cod_sport,
            tc.cod_league,
            tc.cod_game,
            tc.cod_country,
            tc.cod_product,
            tc.cod_subproduct,
            tc.is_bank,
            tc.is_payback,
            tc.is_live,
            tc.bet_ticket_x,
            tc.bet_ticket_y,
            tc.qty_single_bet,
            tc.number_of_leg_combinations,
            tc.bet_ticket_type_id,
            tc.total_initial_multiplier,
            tc.total_settlement_multiplier,
            tps.transactions_local_creation_date,
            tps.open_stakes,
            tps.won_stakes,
            tps.lost_stakes,
            tps.cancelled_stakes,
            tps.won_amount,
            tps.bonus_amount,
            tps.cancelled_amount,
            tps.tax1_amount,
            tps.tax2_amount,
            tps.max_transaction_date
        FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
        INNER JOIN leg_ticket_stats tc
            ON tps.bet_ticket_id = tc.bet_ticket_id
           AND tps.src_system_id = tc.src_system_id
    ),
    distributed AS (
        SELECT
            *,
            -- Reparto equitativo: importe / COUNT(*)
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(open_stakes      / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS open_stakes_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(lost_stakes      / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS lost_stakes_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(cancelled_stakes / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS cancelled_stakes_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(won_stakes       / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS won_stakes_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(won_amount       / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS won_amount_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(bonus_amount     / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS bonus_amount_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(cancelled_amount / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS cancelled_amount_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(tax1_amount      / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS tax1_amount_eq,
            CASE WHEN number_of_leg_combinations > 0
                 THEN ROUND(tax2_amount      / number_of_leg_combinations, 6)
                 ELSE 0.0 END AS tax2_amount_eq,

            -- Reparto proporcional al initial_multiplier (stakes, amounts no-ganador, taxes)
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(open_stakes      * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS open_stakes_prop,
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(lost_stakes      * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS lost_stakes_prop,
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(cancelled_stakes * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS cancelled_stakes_prop,
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(bonus_amount     * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS bonus_amount_prop,
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(cancelled_amount * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS cancelled_amount_prop,
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(tax1_amount      * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS tax1_amount_prop,
            CASE WHEN total_initial_multiplier > 0
                 THEN ROUND(tax2_amount      * (initial_multiplier / total_initial_multiplier), 6)
                 ELSE 0.0 END AS tax2_amount_prop,

            -- Reparto proporcional al settlement_multiplier (won_stakes, won_amount)
            CASE WHEN total_settlement_multiplier > 0
                 THEN ROUND(won_stakes * (settlement_multiplier / total_settlement_multiplier), 6)
                 ELSE 0.0 END AS won_stakes_prop,
            CASE WHEN total_settlement_multiplier > 0
                 THEN ROUND(won_amount * (settlement_multiplier / total_settlement_multiplier), 6)
                 ELSE 0.0 END AS won_amount_prop
        FROM joined
    )
    SELECT
        src_system_id,
        bet_ticket_id,
        bet_ticket_creation_date,
        bet_ticket_local_creation_date,
        bet_ticket_local_business_creation_date,
        results_id,
        cod_results,
        cod_bet_leg_types,
        initial_multiplier,
        settlement_multiplier                                        AS settlement_odd,
        cod_status                                                   AS settlement_status,
        cod_event,
        cod_sport,
        cod_league,
        cod_game,
        cod_country,
        cod_product,
        cod_subproduct,
        is_bank,
        is_payback,
        is_live,
        bet_ticket_x,
        bet_ticket_y,
        qty_single_bet,
        transactions_local_creation_date,
        bet_ticket_type_id,
        number_of_leg_combinations,
        '{fecha_inicio}'                                             AS start_date,
        '{fecha_fin}'                                                AS end_date,

        -- Selección final: tipos 1,3 → equitativo; tipos 2,4 → proporcional
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN open_stakes_eq      ELSE open_stakes_prop      END AS open_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN lost_stakes_eq      ELSE lost_stakes_prop      END AS lost_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN cancelled_stakes_eq ELSE cancelled_stakes_prop END AS cancelled_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN won_stakes_eq       ELSE won_stakes_prop       END AS won_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN won_amount_eq       ELSE won_amount_prop       END AS won_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN bonus_amount_eq     ELSE bonus_amount_prop     END AS bonus_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN cancelled_amount_eq ELSE cancelled_amount_prop END AS cancelled_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN tax1_amount_eq      ELSE tax1_amount_prop      END AS tax1_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN tax2_amount_eq      ELSE tax2_amount_prop      END AS tax2_amount,

        max_transaction_date
    FROM distributed
    """)

    log.info("Vista 2: Join transacciones con leg tickets creada exitosamente")

except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Tickets sin patas (descuadres)

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Tickets sin patas (descuadres)")

    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_descuadres AS
    SELECT
        tps.bet_ticket_id   AS ticket_without_leg,
        tps.src_system_id,
        tps.transactions_local_creation_date,
        tps.max_transaction_date
    FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
    LEFT JOIN {TABLE_LEG_TICKETS} tc
        ON tps.bet_ticket_id = tc.bet_ticket_id
       AND tps.src_system_id = tc.src_system_id
    WHERE tc.bet_ticket_id IS NULL
    """)

    log.info("Vista 3: Tickets sin patas identificados exitosamente")

except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Métricas de control

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Métricas de control")

    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_metricas_control AS
    SELECT
        '{fecha_fin}'                                                           AS day_hour,
        COUNT(DISTINCT tps.bet_ticket_id)                                       AS total_transaction_tickets,
        COUNT(DISTINCT tc.bet_ticket_id)                                        AS total_header_leg_tickets,
        COUNT(DISTINCT td.ticket_without_leg)                                   AS total_tickets_without_leg,
        COUNT(DISTINCT CASE WHEN tc.bet_ticket_id IS NOT NULL
                            THEN tps.bet_ticket_id END)                         AS total_tickets_with_leg
    FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
    LEFT JOIN {TABLE_LEG_TICKETS} tc
        ON tps.bet_ticket_id = tc.bet_ticket_id
       AND tps.src_system_id = tc.src_system_id
    LEFT JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_descuadres td
        ON tps.bet_ticket_id = td.ticket_without_leg
       AND tps.src_system_id = td.src_system_id
    """)

    log.info("Vista 4: Métricas de control creadas exitosamente")

except Exception as e:
    log.error(f"Error creating Vista 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info("START READ FINAL DATA FROM aux_transacciones_pata_result")

    df_source = spark.sql(f"SELECT * FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_pata_result")
    df_source = df_source.drop("max_transaction_date")

    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")

    df_metricas = spark.sql(f"SELECT * FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_metricas_control")
    metricas    = df_metricas.collect()[0]
    log.info(f"Control Metrics - Total Tickets Transacciones: {metricas['total_transaction_tickets']}")
    log.info(f"Control Metrics - Total Tickets con Pata:      {metricas['total_tickets_with_leg']}")
    log.info(f"Control Metrics - Total Tickets sin Pata:      {metricas['total_tickets_without_leg']}")

except Exception as e:
    log.error(f"ERROR READING FINAL DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as e:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")
except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Save Control Tables for Discrepancies

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create and Save Discrepancy Summary Table

# COMMAND ----------

try:
    if record_count > 0:
        log.info(f"START - Creating discrepancy summary table: {DST_DISCREPANCY_SUMMARY_FULL_NAME}")

        df_discrepancy_summary = spark.sql(f"""
            SELECT
                CAST('{fecha_fin}' AS TIMESTAMP)                                AS day_hour,
                COUNT(DISTINCT tc.bet_ticket_id)                                AS header_leg_ticket_number,
                COUNT(DISTINCT tps.bet_ticket_id)                               AS transaction_ticket_number,
                COUNT(DISTINCT CASE WHEN tc.bet_ticket_id IS NULL
                                    THEN tps.bet_ticket_id END)                 AS transaction_ticket_without_leg_number
            FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
            LEFT JOIN {TABLE_LEG_TICKETS} tc
                ON tps.bet_ticket_id = tc.bet_ticket_id
               AND tps.src_system_id = tc.src_system_id
        """)

        df_discrepancy_summary = functions_delta.add_audit_columns(spark, df_discrepancy_summary)
        log.info(f"Summary records to save: {df_discrepancy_summary.count()}")

except Exception as e:
    log.error(f"ERROR creating discrepancy summary dataframe: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Escribir tabla summary

# COMMAND ----------

try:
    if record_count > 0:
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, DST_CATALOG, DST_SCHEMA, DST_DISCREPANCY_TABLE_SUMMARY, df_discrepancy_summary
        )
        functions_delta.insert_data_uc_schema_evolution_append(
            spark, DST_DISCREPANCY_SUMMARY_FULL_NAME, df_discrepancy_summary
        )
        log.info(f"FINISH - Saved discrepancy summary to {DST_DISCREPANCY_SUMMARY_FULL_NAME}")
except Exception as e:
    log.error(f"ERROR writing discrepancy summary table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create and Save Discrepancy Details Table

# COMMAND ----------

try:
    if record_count > 0:
        log.info(f"START - Creating discrepancy details table: {DST_DISCREPANCY_DETAILS_FULL_NAME}")

        df_discrepancy_details = spark.sql(f"""
            SELECT
                tps.transactions_local_creation_date AS transactions_local_creation_date,
                tps.bet_ticket_id,
                tps.src_system_id,
                '{fecha_inicio}'                AS start_date,
                '{fecha_fin}'                   AS end_date
            FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
            LEFT JOIN {TABLE_LEG_TICKETS} tc
                ON tps.bet_ticket_id = tc.bet_ticket_id
               AND tps.src_system_id = tc.src_system_id
            WHERE tc.bet_ticket_id IS NULL
        """)

        discrepancy_count = df_discrepancy_details.count()
        log.info(f"Found {discrepancy_count} tickets without legs")

except Exception as e:
    log.error(f"ERROR creating discrepancy details dataframe: {e}")
    raise e

# COMMAND ----------

try:
    if record_count > 0 and discrepancy_count > 0:
        log.warning(f"Saving {discrepancy_count} discrepancy details")

        df_discrepancy_details = functions_delta.add_audit_columns(spark, df_discrepancy_details)

        functions_delta.create_table_uc_if_notExist_from_df(
            spark, DST_CATALOG, DST_SCHEMA, DST_DISCREPANCY_TABLE_DETAILS, df_discrepancy_details
        )
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_DISCREPANCY_DETAILS_FULL_NAME, df_discrepancy_details, LST_KEY_DETAILS
        )
        log.info(f"FINISH - Saved {discrepancy_count} discrepancy details to {DST_DISCREPANCY_DETAILS_FULL_NAME}")

    elif record_count > 0 and discrepancy_count == 0:
        log.info("No tickets without legs found - skipping detail table")
    else:
        log.info("No records to process - skipping discrepancy control tables")

    if record_count > 0:
        log.info("FINISH SAVING CONTROL DATA FOR DISCREPANCIES")

except Exception as e:
    log.error(f"ERROR writing discrepancy details table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate' and record_count > 0:
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")

        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_TRANSACTIONS}, {TABLE_LEG_TICKETS}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=fecha_fin,
            column_name_data_date="transactions_local_creation_date",
            load_type=MODE,
            type_key="Por columnas bet_ticket_id, src_system_id, results_id, cod_results, transactions_local_creation_date"
        )

        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {fecha_fin}")
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed - Checkpoint not updated")

except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


