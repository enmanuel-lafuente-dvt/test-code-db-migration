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

CATALOG_PREFIX = "pr_"

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_PLACED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets"
TABLE_SETTLED_BETS = f"{CATALOG_PREFIX}silver_playtech.genbet.settled_bets"
TABLE_PLACED_BETS_FEED = f"{CATALOG_PREFIX}silver_playtech.genbet.placed_bets_feed"
TABLE_BET_TYPE_CODES = f"{CATALOG_PREFIX}silver_playtech.genbet.bet_type_codes"

# Tablas de traducción
TABLE_TRADUCCION_SPORTS = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sports_mapping_mx"
TABLE_TRADUCCION_PRODUCTO_FEED = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_product_feed_mapping_mx"
TABLE_TRADUCCION_TIPO_PATA = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_leg_type_mapping_mx"
TABLE_TRADUCCION_GAME_TYPES = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_game_type_mapping_mx"
TABLE_PLAYTECH_NODES = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"
TABLE_PLAYTECH_TICKETS = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_sport_bet_tickets_mx"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "playtech"
DST_TABLE = "playtech_sport_bet_leg_tickets_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['bet_ticket_id', 'betslip_id', 'leg_number', 'part_number', 'cust_bet_id']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
PRIMARY_KEY = "bet_ticket_id"  # Campo para el checkpoint

# Definir valores constantes
NODO_ROOT_ID = 23749  # Nodo Online Mexico
SISTEMA_ID = 13  # Sistema ID para México
SISTEMA_ID_SPAIN = 1 # Sistema ID para España - Madrid

# Crear schema etl si no existe
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DST_CATALOG}.etl")

# Borrar tablas temporales de runs anteriores (sin bloques: borrado al inicio)
TMP_STEPS = ["bet_aggregations", "tipo_pata", "ultima_liquidacion", "producto_subproducto", "tickets_cabecera_pata", "tickets_patas_final"]
for step in TMP_STEPS:
    spark.sql(f"DROP TABLE IF EXISTS {DST_CATALOG}.etl.aux_{DST_TABLE}_{step}")

# COMMAND ----------

# Obtener parámetros de zona horaria con comillas incluidas
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# Para España (sistema 1)
SPAIN_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID_SPAIN}
""").collect()[0]['tz']

# Para América/México (sistema 13)  
MEXICO_TIME = spark.sql(f"""
    SELECT CONCAT("'", src_system_time_zone, "'") as tz
    FROM {TABLE_SYSTEM_ROOT}
    WHERE src_system_id = {SISTEMA_ID}
""").collect()[0]['tz']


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
        
        # Obtener último checkpoint
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            --SELECT IFNULL(MAX(last_data_date), '2025-06-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        fecha_inicio = str(last_checkpoint_value)
        
        # Obtener fecha máxima de las tablas origen
        fecha_fin = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS} 
                WHERE cr_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
                WHERE modification_bets_date >= CAST('{fecha_inicio}' AS TIMESTAMP)
                UNION ALL
                SELECT MAX(settled_at) as fecha FROM {TABLE_SETTLED_BETS}
                WHERE settled_at >= CAST('{fecha_inicio}' AS TIMESTAMP)
            )
        """).first().max_date
        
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
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
            fecha_inicio = DATE_INI_str
            fecha_fin = DATE_FIN_str
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        fecha_inicio = '1900-01-01'
        
        # Para Full: obtener toda la data
        fecha_fin = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(cr_date) as fecha FROM {TABLE_PLACED_BETS}
                UNION ALL
                SELECT MAX(modification_bets_date) as fecha FROM {TABLE_PLACED_BETS}
                UNION ALL
                SELECT MAX(settled_at) as fecha FROM {TABLE_SETTLED_BETS}
            )
        """).first().max_date
    
    # Convertir a string si es necesario
    fecha_fin = str(fecha_fin) if fecha_fin else str(datetime.now().date())
    
    log.info(f"Processing data from {fecha_inicio} to {fecha_fin}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Agregaciones por apuesta

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Agregaciones por apuesta")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations AS
    SELECT 
        bet_id,
        COUNT(DISTINCT ev_id) as NumEvents,
        COUNT(*) as NumLegs,
        COUNT(*) as NumLineas
    FROM {TABLE_PLACED_BETS}
    GROUP BY bet_id
    """)
    
    log.info("Vista 1: Agregaciones por apuesta creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 1: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Tipo de Pata

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Tipo de Pata")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_tipo_pata AS
    SELECT DISTINCT
        pbf.bet_id,
        pbf.betslip_id,
        pbf.leg_no,
        pbf.part_no,
        FIRST_VALUE(tf.leg_type_code) OVER (
            PARTITION BY pbf.bet_id, pbf.betslip_id, pbf.leg_no, pbf.part_no 
            ORDER BY 
                CASE 
                    WHEN tf.leg_sort = 'BB' THEN 1
                    WHEN pbf.seln_sort = 'RUN' AND pbf.ew_sort = tf.ew_sort THEN 2
                    ELSE 3
                END
        ) as CodTipoPata,
        FIRST_VALUE(tf.is_combined) OVER (
            PARTITION BY pbf.bet_id, pbf.betslip_id, pbf.leg_no, pbf.part_no 
            ORDER BY 
                CASE 
                    WHEN tf.leg_sort = 'BB' THEN 1
                    WHEN pbf.seln_sort = 'RUN' AND pbf.ew_sort = tf.ew_sort THEN 2
                    ELSE 3
                END
        ) as Combinada
    FROM {TABLE_PLACED_BETS_FEED} pbf
    INNER JOIN {TABLE_TRADUCCION_TIPO_PATA} tf
        ON pbf.leg_sort = tf.leg_sort
    INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
        ON pbf.bet_id = ba.bet_id
    WHERE 
        -- Condición 1: Banker Bets
        (tf.leg_sort = 'BB')
        -- Condición 2: Carreras con Each Way
        OR (pbf.seln_sort = 'RUN' AND pbf.ew_sort = tf.ew_sort)
        -- Condición 3: Resto de casos estándar
        OR (tf.leg_sort <> 'BB' AND (tf.seln_sort IS NULL OR tf.seln_sort <> 'RUN'))
    """)
    
    log.info("Vista 2: Tipo de pata creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 2: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Última Liquidación

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Última Liquidación")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_ultima_liquidacion AS
    WITH liquidacion_con_ranking AS (
        SELECT 
            sb.bet_id,
            sb.leg_no,
            sb.part_no,
            sb.cust_id,
            sb.dec_prc,
            sb.cash_ret,
            sb.cash_rfd,
            sb.cash_out_stake,
            sb.cash_out_win,
            sb.num_lines_win,
            sb.num_lines_lose,
            sb.num_lines_void,
            sb.settled_at,
            ROW_NUMBER() OVER (
                PARTITION BY sb.bet_id, sb.leg_no, sb.part_no, sb.cust_id 
                ORDER BY sb.settled_at DESC
            ) as rn
        FROM {TABLE_SETTLED_BETS} sb
    INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
        ON sb.bet_id = ba.bet_id
    )
    SELECT 
        bet_id,
        leg_no,
        part_no,
        cust_id,
        -- IsPayback
        CASE 
            WHEN COALESCE(cash_out_stake, 0.0) + COALESCE(cash_out_win, 0.0) > 0 
            THEN true 
            ELSE false 
        END as IsPayback,
        -- Status
        CASE 
            WHEN num_lines_win > 0 OR cash_out_stake > 0.0 OR cash_out_win > 0.0 THEN 3001
            WHEN num_lines_lose > 0 THEN 3002
            WHEN num_lines_void > 0 THEN 3003
            ELSE 3000
        END as Status,
        -- Valores para cálculo de multiplicador
        dec_prc as dec_prc_settled,
        cash_ret,
        cash_rfd,
        cash_out_win,
        settled_at
    FROM liquidacion_con_ranking
    WHERE rn = 1
    """)
    
    log.info("Vista 3: Última liquidación creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Producto/Subproducto

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Producto/Subproducto")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_producto_subproducto AS
    WITH clasificacion_tickets AS (
        -- Orden 1: Match por Class_Id
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            1 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON tf.class_id = pbf.sb_class_id
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id

        UNION ALL

        -- Orden 2: GREY/HORS - prc_feeds NOT NULL, mng_feed NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            2 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON pbf.prc_feeds = tf.prc_feeds
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
            AND COALESCE(pbf.sport_code, '1') = COALESCE(tf.sport_code, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') IN ('GREY', 'HORS')
            AND pbf.prc_feeds IS NOT NULL
            AND pbf.mng_feed IS NULL

        UNION ALL

        -- Orden 3: GREY/HORS - mng_feed NOT NULL, prc_feeds NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            3 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON pbf.mng_feed = tf.mng_feed
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
            AND COALESCE(pbf.sport_code, '1') = COALESCE(tf.sport_code, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') IN ('GREY', 'HORS')
            AND pbf.mng_feed IS NOT NULL
            AND pbf.prc_feeds IS NULL

        UNION ALL

        -- Orden 4: GREY/HORS - prc_feeds & mng_feed NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            4 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
            AND COALESCE(pbf.sport_code, '1') = COALESCE(tf.sport_code, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') IN ('GREY', 'HORS')
            AND pbf.mng_feed IS NULL
            AND pbf.prc_feeds IS NULL
            AND tf.mng_feed IS NULL
            AND tf.prc_feeds IS NULL

        UNION ALL

        -- Orden 5: GREY/HORS - prc_feeds & mng_feed NOT NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            5 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON pbf.prc_feeds = tf.prc_feeds
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
            AND COALESCE(pbf.sport_code, '1') = COALESCE(tf.sport_code, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') IN ('GREY', 'HORS')
            AND pbf.mng_feed IS NOT NULL
            AND pbf.prc_feeds IS NOT NULL

        UNION ALL

        -- Orden 6: Otros deportes - prc_feeds & mng_feed NOT NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            6 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON pbf.prc_feeds = tf.prc_feeds
            AND pbf.mng_feed = tf.mng_feed
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND pbf.mng_feed IS NOT NULL
            AND pbf.prc_feeds IS NOT NULL

        UNION ALL

        -- Orden 7: Otros deportes - prc_feeds NOT NULL, tf.mng_feed NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            7 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON pbf.prc_feeds = tf.prc_feeds
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND pbf.prc_feeds IS NOT NULL
            AND tf.mng_feed IS NULL

        UNION ALL

        -- Orden 8: Otros deportes - mng_feed NOT NULL, tf.prc_feeds NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            8 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON pbf.mng_feed = tf.mng_feed
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND pbf.mng_feed IS NOT NULL
            AND tf.prc_feeds IS NULL

        UNION ALL

        -- Orden 9: Otros deportes - prc_feeds & mng_feed NULL
        SELECT 
            tf.product_code,
            tf.subproduct_code,
            pbf.bet_id,
            pbf.betslip_id,
            pbf.leg_no,
            pbf.part_no,
            9 AS Orden
        FROM {TABLE_PLACED_BETS_FEED} pbf
        INNER JOIN {TABLE_TRADUCCION_PRODUCTO_FEED} tf
            ON COALESCE(pbf.prc_feeds, '1') = COALESCE(tf.prc_feeds, '1')
            AND COALESCE(pbf.mng_feed, '1') = COALESCE(tf.mng_feed, '1')
            AND COALESCE(pbf.is_inplay, '1') = COALESCE(tf.is_inplay, '1')
        INNER JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
            ON pbf.bet_id = ba.bet_id
        WHERE COALESCE(pbf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND COALESCE(tf.sport_code, '1') NOT IN ('GREY', 'HORS')
            AND pbf.mng_feed IS NULL
            AND pbf.prc_feeds IS NULL
    ),
    producto_priorizado AS (
        SELECT 
            bet_id,
            betslip_id,
            leg_no,
            part_no,
            product_code,
            subproduct_code,
            ROW_NUMBER() OVER (
                PARTITION BY bet_id, betslip_id, leg_no, part_no 
                ORDER BY Orden
            ) as rn
        FROM clasificacion_tickets
        WHERE Orden IS NOT NULL
    )
    SELECT 
        bet_id,
        betslip_id,
        leg_no,
        part_no,
        COALESCE(product_code, 0) as product_code,
        COALESCE(subproduct_code, 0) as subproduct_code
    FROM producto_priorizado
    WHERE rn = 1
    """)
    
    log.info("Vista 4: Producto/Subproducto creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 4: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 5: Query Principal de Tickets Cabecera Pata

# COMMAND ----------

try:
    log.info("START - Creating Vista 5: Query Principal")
    
    spark.sql(f""" 
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_cabecera_pata AS           
    SELECT 
        -- Fechas (mantenemos los nombres originales para conversión posterior)
        pb.cr_date,
        pb.modification_bets_date,
        liq.settled_at,
        
        -- IDs principales  
        pb.bet_id,
        pb.betslip_id,
        pb.leg_no,
        pb.part_no,
        pb.cust_id,
        
        -- Códigos de resultado  
        pb.seln_id as cod_results,
        -1 as results_id,
        -1 as cod_bet_leg_types,
        
        -- Producto/Subproducto  
        COALESCE(prod.product_code, 0) as cod_product,
        COALESCE(prod.subproduct_code, 0) as cod_subproduct,
        
        -- Jerarquía deportiva  
        pb.sb_class_id as cod_country,
        CAST(pb.class_name as STRING) as country,
        pb.sb_type_id as cod_league,
        CAST(pb.type_name as STRING) as league,
        pb.mkt_id as cod_game,
        CAST(pb.mkt_name as STRING) as game,
        CAST(pb.mkt_sort as STRING) as game_short_name,
        
        -- Deportes con traducción especial  
        CASE 
            WHEN pb.sport_code = 'SPEC' THEN 1844138800
            ELSE COALESCE(ts.sport_playtech_genbet_code, 0)
        END as sport_id,
        CASE 
            WHEN pb.sport_code = 'SPEC' THEN 40
            ELSE COALESCE(ts.dim_sport_id, 0)
        END as cod_sport,
        COALESCE(CAST(ts.dim_sport_name as STRING), '') as sport,
        
        -- Evento  
        pb.ev_id as cod_event,
        CAST(pb.entity_name as STRING) as event,
        pb.start_time as event_start_date_utc,
        
        -- Pronóstico  
        pb.seln_id as cod_forecast,
        CAST(pb.seln_name as STRING) as forecast,
        
        -- Multiplicador Inicial (caso especial para carreras SP) (YA TRADUCIDO)
        CASE 
            WHEN pb.seln_sort = 'RUN' AND pb.prc_type = 'SP' AND pb.dec_prc = 0.00 
            THEN -1 
            ELSE COALESCE(pb.dec_prc, 0.0) 
        END as initial_multiplier,
        
        -- Multiplicador Resolución (YA TRADUCIDO)
        CASE 
            WHEN liq.dec_prc_settled > 0.0 THEN COALESCE(liq.dec_prc_settled, 0.0)
            ELSE 
                ((liq.cash_ret - liq.cash_rfd + liq.cash_out_win) / 
                 CASE 
                     WHEN (pb.stake - pb.bonus_stake_used) > 0.0 
                     THEN (pb.stake - pb.bonus_stake_used) 
                     ELSE 1.0 
                 END) / NULLIF(ba.NumLegs, 0)
        END as settlement_multiplier,
        
        -- Estado y flags  
        COALESCE(liq.Status, 3000) as cod_status,
        0 as bank_legs,
        0 as complexity_type,
        COALESCE(liq.IsPayback, false) as is_payback,
        COALESCE(tp.Combinada, 0) as cod_combined_leg_type,
        1 as cod_custom,  -- BrandCodere
        COALESCE(tp.CodTipoPata, 13000) as cod_market_type,  -- Default: Pata Estandar
        
        -- Tipo de mercado - subconsulta 
        (SELECT gt.game_type_code 
         FROM {TABLE_TRADUCCION_GAME_TYPES} gt
         WHERE gt.sport_gebet_code = pb.sport_code 
           AND gt.market_gebet_code = pb.mkt_sort 
         LIMIT 1) as cod_market_type_alt,
        
        -- Líneas y selecciones  
        ba.NumLineas as lines,
        ba.NumLegs as selections,
        
        -- Clasificación y otros 
        btc.tipoticket as ticket_classification_id,
        CASE WHEN pb.is_inplay = 'Y' THEN true ELSE false END as is_live
        
    FROM {TABLE_PLACED_BETS} pb
    
    -- Agregaciones por apuesta
    LEFT JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_bet_aggregations ba
        ON pb.bet_id = ba.bet_id
    
    -- Producto/Subproducto con lógica compleja
    LEFT JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_producto_subproducto prod
        ON pb.bet_id = prod.bet_id 
        AND pb.betslip_id = prod.betslip_id 
        AND pb.leg_no = prod.leg_no 
        AND pb.part_no = prod.part_no
    
    -- Tipo de pata
    LEFT JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_tipo_pata tp
        ON pb.bet_id = tp.bet_id 
        AND pb.betslip_id = tp.betslip_id 
        AND pb.leg_no = tp.leg_no 
        AND pb.part_no = tp.part_no
    
    -- Última liquidación
    LEFT JOIN {DST_CATALOG}.etl.aux_{DST_TABLE}_ultima_liquidacion liq
        ON pb.bet_id = liq.bet_id 
        AND pb.leg_no = liq.leg_no 
        AND pb.part_no = liq.part_no
        AND pb.cust_id = liq.cust_id
    
    -- Tablas de traducción directas (sin vistas intermedias)
    LEFT JOIN {TABLE_TRADUCCION_SPORTS} ts
        ON pb.sport_code = ts.sport_playtech_code
    
    LEFT JOIN {TABLE_BET_TYPE_CODES} btc
        ON pb.bet_type = btc.code
    
    -- Filtros principales
    WHERE pb.bet_status <> 'X'  -- Excluir canceladas
      AND (COALESCE(pb.stake, 0.0) - COALESCE(pb.bonus_bal_stake, 0.0)) <> 0.0  -- Excluir solo bonus
      AND (
          (pb.cr_date >= CAST('{fecha_inicio}' AS TIMESTAMP) AND pb.cr_date <= CAST('{fecha_fin}' AS TIMESTAMP))
          OR (pb.modification_bets_date >= CAST('{fecha_inicio}' AS TIMESTAMP) AND pb.modification_bets_date <= CAST('{fecha_fin}' AS TIMESTAMP))
      )
    """)
    
    log.info("Vista 5: Query principal creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 5: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 6: Vista Final con Nodos y Conversiones de Timezone

# COMMAND ----------

try:
    log.info("START - Creating Vista 6: Vista Final con Nodos")
    
    spark.sql(f"""
    CREATE OR REPLACE TABLE {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_patas_final AS
    SELECT DISTINCT
        -- Identificadores principales 
        t.bet_id as bet_ticket_id,
        t.betslip_id,
        t.leg_no as leg_number,
        t.part_no as part_number,
               
        -- Fechas UTC originales
        t.cr_date as bet_ticket_creation_date,
        t.modification_bets_date as bet_ticket_modification_date,
        
        -- Fechas México (America/Mexico_City)
        convert_timezone('UTC', {MEXICO_TIME}, t.cr_date) AS bet_ticket_local_creation_date,
        convert_timezone('UTC', {MEXICO_TIME}, t.modification_bets_date) AS bet_ticket_local_modification_date,
        
        -- Fechas Jornada de Negocio (México - 7 horas)
        CAST(convert_timezone('UTC', {MEXICO_TIME}, t.cr_date) - INTERVAL 7 HOURS AS TIMESTAMP) AS bet_ticket_local_business_creation_date,
        CAST(convert_timezone('UTC', {MEXICO_TIME}, t.modification_bets_date) - INTERVAL 7 HOURS AS TIMESTAMP) AS bet_ticket_local_business_modification_date,
        
        -- Horas de Emisión
        -- Campos a ser eliminados según el Excel
        -- HOUR(CAST(convert_timezone('UTC', {MEXICO_TIME}, t.cr_date) - INTERVAL 7 HOURS AS TIMESTAMP)) AS placement_business_time,
        -- HOUR(convert_timezone('UTC', {MEXICO_TIME}, t.cr_date)) AS placement_time,
                
        -- Fechas UTC de Resolución/Pago
        -- Campos a ser eliminados según el Excel
        -- t.settled_at as settlement_utc_date,
        -- t.settled_at as payment_utc_date,
        
        -- Fechas México de Resolución/Pago
        convert_timezone('UTC', {MEXICO_TIME}, t.settled_at) AS settlement_date,
        convert_timezone('UTC', {MEXICO_TIME}, t.settled_at) AS payment_date,
        
        -- Fechas Jornada de Negocio de Resolución/Pago
        CAST(convert_timezone('UTC', {MEXICO_TIME}, t.settled_at) - INTERVAL 7 HOURS AS TIMESTAMP) AS settlement_business_day_date,
        CAST(convert_timezone('UTC', {MEXICO_TIME}, t.settled_at) - INTERVAL 7 HOURS AS TIMESTAMP) AS payment_business_day_date,
        
        -- Horas de Resolución/Pago
        -- Campos a ser eliminados según el Excel
        -- HOUR(CAST(convert_timezone('UTC', {MEXICO_TIME}, t.settled_at) - INTERVAL 7 HOURS AS TIMESTAMP)) AS payment_business_time,
        -- HOUR(convert_timezone('UTC', {MEXICO_TIME}, t.settled_at)) AS settlement_time,
        -- HOUR(convert_timezone('UTC', {MEXICO_TIME}, t.settled_at)) AS payment_time,
        
        -- Subkeys 
        -- Campos a ser eliminados según el Excel
        -- CAST(DATE_FORMAT(convert_timezone('UTC', {SPAIN_TIME}, t.cr_date), 'yyyyMMdd') AS INT) as placement_subkey_date,
        -- CAST(DATE_FORMAT(convert_timezone('UTC', {SPAIN_TIME}, t.cr_date), 'yyyyMMdd') AS INT) * 100 + HOUR(convert_timezone('UTC', {SPAIN_TIME}, t.cr_date)) as placement_subkey_hour,
        
        -- Todos los demás campos ya vienen traducidos de Vista 5
        t.cod_results,
        t.results_id,
        t.cod_bet_leg_types,
        t.cod_product,
        t.cod_subproduct,
        
        -- Cliente y nodos
        t.cust_id as cust_bet_id,
        {NODO_ROOT_ID} as root_node_id,
        {SISTEMA_ID} as src_system_id,
        COALESCE(n.customer_system_id, 3) as customer_system_id,
        n.customer_node_id as customer_node_id,
        n.customer_cdrid as customer_cdrid,
        n.username as username,
        n.src_license_id as src_license_id,
        n.license_system_id as license_system_id,
        
        -- Campos de cálculo 
        t.initial_multiplier,
        t.settlement_multiplier,
        t.is_payback,
        t.cod_status,
        t.lines,
        t.selections,
        t.bank_legs,
        t.complexity_type,
        t.cod_combined_leg_type,
        t.cod_market_type,
        t.cod_market_type_alt,
        t.ticket_classification_id,
        t.cod_custom,
        
        -- Información del juego/mercado  
        t.cod_game,
        t.game,
        t.game_short_name,
        
        -- Información del evento 
        t.cod_event,
        t.event,
        convert_timezone('UTC', {MEXICO_TIME}, t.event_start_date_utc) as event_start_date,
        
        -- Información geográfica 
        t.cod_country,
        t.country,
        
        -- Deportes 
        t.sport_id,
        t.cod_sport,
        t.sport,
        
        -- Liga  
        t.cod_league,
        t.league,
        
        -- En directo (ya traducido)
        t.is_live,
        
        -- Pronóstico 
        t.cod_forecast,
        t.forecast,

        -- Campos hash
        0 as ticket_id_hash,
        0 as event_id_hash,

        -- Campos tabla tickets
        tc.bet_ticket_x,
        tc.bet_ticket_y,
        tc.unit_bets_number,
        tc.bet_ticket_stake as bet_ticket_amount,
        tc.won_amount,
        tc.cancelled_amount,
        tc.bonus_used_amount,
        
        -- Campos para checkpoint tracking
        GREATEST(
            t.cr_date,
            t.modification_bets_date,
            COALESCE(t.settled_at, t.cr_date)
        ) AS max_checkpoint_date
        
    FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_cabecera_pata t
    INNER JOIN {TABLE_PLAYTECH_NODES} n
        ON t.cust_id = n.cust_bet_id
        AND n.is_test = 0
    LEFT JOIN {TABLE_PLAYTECH_TICKETS} tc
        ON t.bet_id = tc.bet_ticket_id 
		AND {SISTEMA_ID}  = tc.id_system -- src_system_id
    WHERE 
        (
            (t.cr_date >= CAST('{fecha_inicio}' AS TIMESTAMP) AND t.cr_date <= CAST('{fecha_fin}' AS TIMESTAMP))
            OR (t.modification_bets_date >= CAST('{fecha_inicio}' AS TIMESTAMP) AND t.modification_bets_date <= CAST('{fecha_fin}' AS TIMESTAMP))
            OR (t.settled_at IS NOT NULL AND t.settled_at >= CAST('{fecha_inicio}' AS TIMESTAMP) AND t.settled_at <= CAST('{fecha_fin}' AS TIMESTAMP))
        )
    
    """)
    
    
    log.info("Vista 6: Vista final con nodos creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista 6: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM v_ticket_patas_final")
    
    # Leer los datos de la vista final
    df_source = spark.sql(f"SELECT * FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_patas_final")
    
    # Obtener el máximo checkpoint_date
    max_checkpoint_date = df_source.agg(max("max_checkpoint_date").alias("max_date")).collect()[0]['max_date']
    
    # Eliminar la columna temporal max_checkpoint_date antes de guardar
    df_source = df_source.drop("max_checkpoint_date")
    
    record_count = df_source.count()
    log.info(f"Total records to process: {record_count}")
    log.info(f"Max checkpoint date found: {max_checkpoint_date}")  
    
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
        
        # Usar MERGE para actualizar registros existentes
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
        log.info(f"Successfully merged {record_count} records")
    
except Exception as e:
    log.error(f"ERROR WRITING DATA IN TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Update Checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate' and record_count > 0 and max_checkpoint_date:  
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")
        
        # Obtener también el máximo ID para el checkpoint
        max_id_df = spark.sql(f"""
            SELECT MAX(bet_ticket_id) as max_id 
            FROM {DST_CATALOG}.etl.aux_{DST_TABLE}_tickets_patas_final
        """)
        max_id = max_id_df.collect()[0]['max_id']
        
        # Registrar checkpoint con el máximo checkpoint_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_PLACED_BETS}, {TABLE_PLACED_BETS_FEED}, {TABLE_SETTLED_BETS}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id=str(max_id) if max_id else '',
            last_data_date=max_checkpoint_date, 
            column_name_data_date="cr_date OR modification_bets_date", 
            load_type=MODE,
            type_key=f"Por columnas cr_date y modification_bets_date" 
        )
        
        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_checkpoint_date}, Last ID: {max_id}") 
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed or no max_checkpoint_date - Checkpoint not updated") 
        
except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.info(f"Total records processed: {record_count}")
log.info(f"Processing mode: {MODE}")
log.info(f"Date range: {fecha_inicio} to {fecha_fin}")
log.close()
        

# COMMAND ----------


