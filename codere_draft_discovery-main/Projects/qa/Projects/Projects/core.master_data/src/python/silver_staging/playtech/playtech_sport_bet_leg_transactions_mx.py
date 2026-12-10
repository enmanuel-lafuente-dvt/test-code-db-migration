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

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Full")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "")  # Para modo ByDate
dbutils.widgets.text("DATE_FIN", "")  # Para modo ByDate

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

CATALOG_PREFIX ='pr_'

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_TRANSACCIONES_PLAYTECH_MEXICO = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_transactions_mx"
TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_leg_tickets_mx"
# Fuentes crudas usadas SOLO por la corrección point-in-time de settlement_multiplier (cargas Full/ByDate)
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_sport_bet_leg_transactions_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
# Grano horario: replica el bucket EndDate=@startdate del SP/SSIS original.
# La tabla NO se actualiza por MERGE sino por DELETE+INSERT del rango horario procesado.
LST_KEY = ['bet_ticket_id', 'system_id', 'betslip_id', 'leg_number', 'part_number', 'end_date']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
PRIMARY_KEY = "bet_ticket_id"

# Definir valores constantes
SISTEMA_ID = 13

# Crear schema etl si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tablas temporales de runs anteriores (sin bloques: borrado al inicio)
TMP_STEPS = ["transacciones_agregadas", "transacciones_pata_result", "tickets_descuadres", "metricas_control", "settlement_multiplier_asof"]
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")

# COMMAND ----------

spark.sql(f""" drop table if exists {DST_FULL_TABLE_NAME}""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Discrepancy Control Tables Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS DE CONTROL DE DISCREPANCIAS
DST_DISCREPANCY_TABLE_SUMMARY = "playtech_discrepancy_tickets_summary_mx"
DST_DISCREPANCY_TABLE_DETAILS = "playtech_discrepancy_tickets_detail_mx"
DST_DISCREPANCY_SUMMARY_FULL_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_DISCREPANCY_TABLE_SUMMARY}"
DST_DISCREPANCY_DETAILS_FULL_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_DISCREPANCY_TABLE_DETAILS}"

# Llaves primarias para tablas de discrepancias
# LST_KEY_SUMMARY -- No hay, se hace append
LST_KEY_DETAILS = ['day_hour_transaction_creation', 'bet_id']

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/silver_staging/playtech/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE: {MODE}")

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
        
        # Obtener último checkpoint (ya debe estar en formato de hora completa)
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2025-06-01 00:00:00') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        fecha_inicio = str(last_checkpoint_value)
        
        # Calcular fecha fin como última hora completa (hora actual - 1 hora, truncada)
        current_time = datetime.now()
        last_complete_hour = current_time.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
        fecha_fin = last_complete_hour.strftime('%Y-%m-%d %H:%M:%S')
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        # Inicializar fechas
        START_DATE = None
        END_DATE = None 
        if DATE_INI_str != 'null' and DATE_INI_str != '' and DATE_FIN_str != 'null' and DATE_FIN_str != '': 
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")   
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            
            # Truncar a horas completas
            START_DATE = START_DATE.replace(minute=0, second=0, microsecond=0)
            END_DATE = END_DATE.replace(minute=0, second=0, microsecond=0)
            
            fecha_inicio = START_DATE.strftime('%Y-%m-%d %H:%M:%S')
            fecha_fin = END_DATE.strftime('%Y-%m-%d %H:%M:%S')
            
            log.info(f"PROCESS DATA {DST_TABLE} FROM {fecha_inicio} TO {fecha_fin}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        fecha_inicio = '2021-04-01 00:00:00'
        
        # Calcular fecha fin como última hora completa (hora actual - 1 hora, truncada)
        current_time = datetime.now()
        last_complete_hour = current_time.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
        fecha_fin = last_complete_hour.strftime('%Y-%m-%d %H:%M:%S')
    
    log.info(f"Processing data from {fecha_inicio} to {fecha_fin}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Agregación de transacciones

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Agregación de transacciones por hora (replica el loop horario del SSIS)")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas AS
    SELECT
        bet_id,
        id_system as system_id,
        date_trunc('HOUR', transaction_date) AS hour_bucket,
        SUM(open_stakes) AS open_stakes,
        SUM(won_stakes) AS won_stakes,
        SUM(lost_stakes) AS lost_stakes,
        SUM(cancelled_stakes) AS cancelled_stakes,
        SUM(won_amount) * -1 AS won_amount,
        SUM(cancelled_amount) * -1 AS cancelled_amount,
        SUM(open_bonus_stakes) AS open_bonus_stakes,
        SUM(lost_bonus_stakes) AS lost_bonus_stakes,
        SUM(won_bonus_stakes) AS won_bonus_stakes,
        SUM(cancelled_bonus_stakes) AS cancelled_bonus_stakes
    FROM {TABLE_TRANSACCIONES_PLAYTECH_MEXICO}
    WHERE transaction_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
        AND transaction_date < CAST('{fecha_fin}' AS TIMESTAMP)
    GROUP BY bet_id, id_system, date_trunc('HOUR', transaction_date)
    """)
    
    log.info("Vista 1: Agregación de transacciones por hora creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Join transacciones con tickets cabecera pata

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Join transacciones con tickets")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_pata_result AS
    SELECT
        tc.bet_ticket_id,
        tc.src_system_id as system_id,
        tc.cust_bet_id,
        tc.root_node_id,
        tc.betslip_id,
        tc.leg_number,
        tc.part_number,
        tc.customer_system_id,
        tc.customer_node_id,
        tc.customer_cdrid,
        tc.username,
        tc.src_license_id,
        tc.initial_multiplier,
        tc.settlement_multiplier,
        
        -- Status Estado Apuesta
        CASE 
            WHEN tps.won_stakes <> 0 THEN 3001  -- Ganadora
            WHEN tps.lost_stakes <> 0 THEN 3002  -- Perdedora
            WHEN tps.cancelled_stakes <> 0 THEN 3003  -- Cancelada
            ELSE 3000  -- Abierta
        END AS cod_forecast_status,
        
        tc.lines,
        tc.selections,
        -- start_date/end_date = bucket horario procesado (equivalente a EndDate=@startdate en el SP original)
        tps.hour_bucket AS start_date,
        tps.hour_bucket AS end_date,
        
        -- División por selecciones con validación
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.open_stakes / tc.selections, 3)
            ELSE 0.0
        END AS open_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.won_stakes / tc.selections, 3)
            ELSE 0.0
        END AS won_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.lost_stakes / tc.selections, 3)
            ELSE 0.0
        END AS lost_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.cancelled_stakes / tc.selections, 3)
            ELSE 0.0
        END AS cancelled_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.open_bonus_stakes / tc.selections, 3)
            ELSE 0.0
        END AS open_bonus_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.won_bonus_stakes / tc.selections, 3)
            ELSE 0.0
        END AS won_bonus_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.lost_bonus_stakes / tc.selections, 3)
            ELSE 0.0
        END AS lost_bonus_stakes,
        
        CASE 
            WHEN tc.selections > 0 THEN ROUND(tps.cancelled_bonus_stakes / tc.selections, 3)
            ELSE 0.0
        END AS cancelled_bonus_stakes,
        
        CASE 
            WHEN tc.selections >= 1 THEN ROUND(tps.won_amount / tc.selections, 3)
            ELSE tps.won_amount 
        END AS won_amount,
        
        CASE 
            WHEN tc.selections > 0 THEN tps.cancelled_amount / tc.selections
            ELSE 0.0
        END AS cancelled_amount
        
    FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
    INNER JOIN {TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO} tc
        ON tps.system_id = tc.src_system_id 
        AND tps.bet_id = tc.bet_ticket_id
    """)
    
    log.info("Vista 2: Join transacciones con tickets creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Identificar tickets sin patas (descuadres)

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Tickets sin patas (descuadres)")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_descuadres AS
    SELECT 
        tps.transaction_date,
        tps.bet_id AS ticket_without_leg,
        tps.id_system
    FROM {TABLE_TRANSACCIONES_PLAYTECH_MEXICO} tps
    LEFT JOIN {TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO} tc
        ON tps.bet_id = tc.bet_ticket_id 
        AND tps.id_system = tc.src_system_id
    WHERE tps.transaction_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
        AND tps.transaction_date < CAST('{fecha_fin}' AS TIMESTAMP)
        AND tc.bet_ticket_id IS NULL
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
        '{fecha_fin}' AS day_hour,
        COUNT(DISTINCT t.bet_id) AS total_transaction_tickets,
        COUNT(DISTINCT tc.bet_ticket_id) AS total_header_leg_tickets,
        COUNT(DISTINCT td.ticket_without_leg) AS total_tickets_without_leg,
        COUNT(DISTINCT CASE WHEN tc.bet_ticket_id IS NOT NULL THEN t.bet_id END) AS total_tickets_with_leg
    FROM {TABLE_TRANSACCIONES_PLAYTECH_MEXICO} t
    LEFT JOIN {TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO} tc
        ON t.bet_id = tc.bet_ticket_id AND t.id_system = tc.src_system_id
    LEFT JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_descuadres td
        ON t.bet_id = td.ticket_without_leg
    WHERE t.transaction_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
        AND t.transaction_date < CAST('{fecha_fin}' AS TIMESTAMP)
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
    log.info(f"START READ FINAL DATA FROM tmp_transacciones_pata_result")
    
    # Leer los datos de la vista final (grano: ticket-pata x hora, ya calculado en Vista 2)
    df_source = spark.sql(f"SELECT * FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_pata_result")
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    
    # Leer métricas de control
    df_metricas = spark.sql(f"SELECT * FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_metricas_control")
    metricas = df_metricas.collect()[0]
    log.info(f"Control Metrics - Total Tickets Transacciones: {metricas['total_transaction_tickets']}")
    log.info(f"Control Metrics - Total Tickets con Pata: {metricas['total_tickets_with_leg']}")
    log.info(f"Control Metrics - Total Tickets sin Pata: {metricas['total_tickets_without_leg']}")
    
except Exception as e:
    log.error(f"ERROR READING FINAL DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    
    # Aplicamos función para crear las columnas de auditoría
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
        
        # Replica el patron 'delete trans by date' + insert del SSIS: se borra el rango
        # horario [fecha_inicio, fecha_fin) ya procesado y se reinsertan las filas recalculadas.
        # No se usa MERGE por clave de ticket-pata para no colapsar/perder filas de horas distintas.
        log.info(f"DELETE range [{fecha_inicio}, {fecha_fin}) IN TABLE {DST_FULL_TABLE_NAME} before insert")
        spark.sql(f"""
            DELETE FROM {DST_FULL_TABLE_NAME}
            WHERE end_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
              AND end_date < CAST('{fecha_fin}' AS TIMESTAMP)
        """)
        
        functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_source)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully inserted {record_count} records (delete+insert por rango horario)")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Corrección as-of de settlement_multiplier (solo Full / ByDate)
# MAGIC
# MAGIC En modo Incremental, `settlement_multiplier` ya queda correcto porque cada hora se calcula
# MAGIC y persiste en tiempo real (igual que hacía el SP legacy). En Full/ByDate se reprocesan buckets
# MAGIC horarios antiguos contra el estado ACTUAL de la cabecera, lo que pierde la "foto" histórica
# MAGIC cuando el ticket sufrió un resettlement/anulación posterior.
# MAGIC
# MAGIC El legacy NO ancla en la hora de negocio truncada, sino en el instante real en que reescribió
# MAGIC la fila (su ejecución). Por eso esta celda usa como ancla `event_ts` (= `MAX(transaction_date)`
# MAGIC del bucket, SIN truncar) y aplica la regla as-of por `(bet, leg, part, end_date)`:
# MAGIC
# MAGIC - Si existe alguna liquidación con `settled_at <= event_ts` → se usa la ÚLTIMA de ellas
# MAGIC   (point-in-time real).
# MAGIC - Si el evento es anterior a cualquier liquidación (fila abierta antes de liquidar) → se usa
# MAGIC   la PRIMERA liquidación conocida, replicando la reescritura retroactiva del SP.
# MAGIC - Si la pata nunca se liquidó → se deja el valor existente (no se sobreescribe).
# MAGIC
# MAGIC El multiplicador por liquidación se calcula con la MISMA fórmula que la tabla cabecera-pata,
# MAGIC por lo que apuestas simples (SGL) y combinadas (ACC) usan la misma lógica, sin bifurcación.

# COMMAND ----------

try:
    if MODE != 'Incremental' and record_count > 0:
        log.info("MODE != Incremental: aplicando corrección as-of de settlement_multiplier sobre tabla final")

        spark.sql(f"""
        CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_settlement_multiplier_asof AS
        WITH bet_totals AS (
            SELECT bet_id,
                   COUNT(*) AS NumLegs
            FROM {TABLE_PLACED_BETS}
            GROUP BY bet_id
        ),
        -- Una fila por liquidacion (bet, leg, part, cust, settled_at) con su multiplicador ya
        -- resuelto usando EXACTAMENTE la misma formula que la tabla de cabecera-pata.
        settlements AS (
            SELECT
                sb.bet_id, sb.leg_no, sb.part_no, sb.cust_id, sb.settled_at,
                CASE
                    WHEN sb.dec_prc > 0.0 THEN sb.dec_prc
                    ELSE (
                        (COALESCE(sb.cash_ret,0.0) - COALESCE(sb.cash_rfd,0.0) + COALESCE(sb.cash_out_win,0.0))
                        / CASE WHEN (pb.stake - pb.bonus_stake_used) > 0.0
                               THEN (pb.stake - pb.bonus_stake_used) ELSE 1.0 END
                    ) / NULLIF(bt.NumLegs, 0)
                END AS settlement_mult
            FROM {TABLE_SETTLED_BETS} sb
            JOIN {TABLE_PLACED_BETS} pb
                ON pb.bet_id = sb.bet_id AND pb.leg_no = sb.leg_no
               AND pb.part_no = sb.part_no AND pb.cust_id = sb.cust_id
            JOIN bet_totals bt
                ON bt.bet_id = sb.bet_id
        ),
        -- Ancla as-of recalculada desde la fuente PERSISTENTE (misma agregacion que la Vista 1):
        -- event_ts = instante real del ultimo evento del bucket, sin truncar. Evita depender de
        -- la tabla temporal (que ya no existe cuando se relanza la celda o tras la limpieza).
        event_anchor AS (
            SELECT
                bet_id,
                id_system AS system_id,
                date_trunc('HOUR', transaction_date) AS hour_bucket,
                MAX(transaction_date) AS event_ts
            FROM {TABLE_TRANSACCIONES_PLAYTECH_MEXICO}
            WHERE transaction_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
              AND transaction_date <  CAST('{fecha_fin}' AS TIMESTAMP)
            GROUP BY bet_id, id_system, date_trunc('HOUR', transaction_date)
        ),
        -- Filas-estado a corregir: se leen de la tabla final (persistente) y se les asigna su
        -- ancla event_ts uniendo por (bet, system, hora del bucket = end_date).
        base AS (
            SELECT
                t.bet_ticket_id, t.system_id, t.betslip_id, t.leg_number, t.part_number, t.end_date,
                ea.event_ts,
                t.won_stakes,
                pb.cust_id
            FROM {DST_FULL_TABLE_NAME} t
            JOIN {TABLE_PLACED_BETS} pb
                ON pb.bet_id = t.bet_ticket_id AND pb.leg_no = t.leg_number AND pb.part_no = t.part_number
            LEFT JOIN event_anchor ea
                ON ea.bet_id = t.bet_ticket_id AND ea.system_id = t.system_id
               AND ea.hour_bucket = t.end_date
            WHERE t.end_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
              AND t.end_date <  CAST('{fecha_fin}' AS TIMESTAMP)
        ),
        asof AS (
            SELECT b.*,
                   s.settled_at, s.settlement_mult,
                   -- Orden as-of: 1) liquidaciones con settled_at <= event_ts (la mas reciente primero);
                   --              2) si ninguna es anterior, la PRIMERA liquidacion (retroactivo).
                   ROW_NUMBER() OVER (
                       PARTITION BY b.bet_ticket_id, b.leg_number, b.part_number, b.end_date
                       ORDER BY
                           CASE WHEN s.settled_at <= b.event_ts THEN 0 ELSE 1 END,
                           CASE WHEN s.settled_at <= b.event_ts THEN s.settled_at END DESC,
                           s.settled_at ASC
                   ) AS rn,
                   COUNT(s.settled_at) OVER (
                       PARTITION BY b.bet_ticket_id, b.leg_number, b.part_number, b.end_date
                   ) AS any_settlement_count
            FROM base b
            LEFT JOIN settlements s
                ON s.bet_id = b.bet_ticket_id AND s.leg_no = b.leg_number
               AND s.part_no = b.part_number AND s.cust_id = b.cust_id
        )
        SELECT bet_ticket_id, system_id, betslip_id, leg_number, part_number, end_date,
            CASE
                -- Pata nunca liquidada: no tocar (se conserva el valor existente en el MERGE).
                WHEN any_settlement_count = 0 THEN NULL
                -- Reverso de anulacion (won_stakes negativo): multiplicador 0.
                WHEN won_stakes < 0.0 THEN 0.0
                ELSE settlement_mult
            END AS settlement_multiplier_asof
        FROM asof WHERE rn = 1
        """)

        spark.sql(f"""
        MERGE INTO {DST_FULL_TABLE_NAME} t
        USING {DST_CATALOG}.etl.aux_{DST_TABLE}_settlement_multiplier_asof c
        ON  t.bet_ticket_id = c.bet_ticket_id AND t.system_id = c.system_id
        AND t.betslip_id = c.betslip_id AND t.leg_number = c.leg_number
        AND t.part_number = c.part_number AND t.end_date = c.end_date
        WHEN MATCHED AND c.settlement_multiplier_asof IS NOT NULL
            THEN UPDATE SET t.settlement_multiplier = c.settlement_multiplier_asof
        """)

        log.info("Corrección as-of de settlement_multiplier aplicada sobre tabla final")
    else:
        log.info("MODE == Incremental o sin registros: no se aplica corrección as-of")

except Exception as e:
    print(f"ERROR aplicando corrección as-of de settlement_multiplier: {e}")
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
        
        # Create summary metrics dataframe
        df_discrepancy_summary = spark.sql(f"""
            SELECT 
                CAST('{fecha_fin}' AS TIMESTAMP) as day_hour,
                COUNT(DISTINCT tc.bet_ticket_id) AS header_leg_ticket_number,
                COUNT(DISTINCT tps.bet_id) AS transaction_ticket_number,
                COUNT(DISTINCT CASE WHEN tc.bet_ticket_id IS NULL THEN tps.bet_id END) AS transaction_ticket_without_leg_number
            FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_transacciones_agregadas tps
            LEFT JOIN {TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO} tc
                ON tps.bet_id = tc.bet_ticket_id 
                AND tps.system_id = tc.src_system_id
        """)
        
        # Add audit columns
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
        # Create summary table if not exists
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, 
            DST_CATALOG, 
            DST_SCHEMA, 
            DST_DISCREPANCY_TABLE_SUMMARY, 
            df_discrepancy_summary
        )
        
        # Write summary data using merge
        functions_delta.insert_data_uc_schema_evolution_append(
            spark, 
            DST_DISCREPANCY_SUMMARY_FULL_NAME, 
            df_discrepancy_summary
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
        
        # Create details dataframe for tickets without legs
        df_discrepancy_details = spark.sql(f"""
            SELECT 
                tps.transaction_date as day_hour_transaction_creation,
                tps.bet_id,
                tps.id_system as system_id,
                '{fecha_inicio}' AS start_date,
                '{fecha_fin}' AS end_date
            FROM {TABLE_TRANSACCIONES_PLAYTECH_MEXICO} tps
            LEFT JOIN {TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO} tc
                ON tps.bet_id = tc.bet_ticket_id 
                AND tps.id_system = tc.src_system_id
            WHERE tps.transaction_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
                AND tps.transaction_date < CAST('{fecha_fin}' AS TIMESTAMP)
                AND tc.bet_ticket_id IS NULL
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
        
        # Add audit columns to details table
        df_discrepancy_details = functions_delta.add_audit_columns(spark, df_discrepancy_details)
        
        # Create details table if not exists
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, 
            DST_CATALOG, 
            DST_SCHEMA, 
            DST_DISCREPANCY_TABLE_DETAILS, 
            df_discrepancy_details
        )
        
        # Write details data using merge
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, 
            DST_DISCREPANCY_DETAILS_FULL_NAME, 
            df_discrepancy_details, 
            LST_KEY_DETAILS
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
        
        # Registrar checkpoint con fecha_fin (última hora completa procesada)
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_TRANSACCIONES_PLAYTECH_MEXICO}, {TABLE_TICKETS_CABECERA_PATA_PLAYTECH_MEXICO}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=fecha_fin,
            column_name_data_date="transaction_date",
            load_type=MODE,
            type_key=f"Hourly window processing"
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

# Limpiar tablas temporales
try:
    log.info("Cleaning up temporary tables")
    for step in TMP_STEPS:
        spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")
    log.info("Temporary tables cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary tables: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
