# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from utils.logs import Log
from utils import functions_util, functions_delta
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType,StructField,LongType,StringType,BooleanType)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/gold_products/dim/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Incremental")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "")  # Para modo ByDate
dbutils.widgets.text("DATE_FIN", "")  # Para modo ByDate

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos 
MAPPING_EVENTS = f"{CATALOG_PREFIX}silver_staging.bgt.mapping_bgt_gentbet_events"

DIM_SPORT_EVENT = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_sports_event"
DIM_LEAGUE = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_league"
DIM_COUNTRY = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_country"

SPORTS_LEG_TICKETS_VALENCIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_valencia"
SPORTS_LEG_TICKETS_VICTORIA = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_victoria"
SPORTS_LEG_TICKETS_MADRID = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_madrid"
SPORTS_LEG_TICKETS_PLAYTECH = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.playtech_sport_bet_leg_tickets_mx"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}enrch_products"  # Catálogo de destino
DST_SCHEMA= "sportbook" # Esquema de destino
DST_TABLE = "dim_events"  # Nombre de tabla destino 
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

LST_KEY = ["id_country","id_league","id_sport_event","cod_event_bgt","cod_event_genbet","txt_name_event"]

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
PRIMARY_KEY = "dim_events"  # Campo para el checkpoint

# COMMAND ----------

# MAGIC %md
# MAGIC ###Create Table Checkpoint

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
# MAGIC ###Create table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE FOR {DST_FULL_TABLE_NAME}")
    tabla = spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME} (
                id_event BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0),
                id_country INT,
                id_league INT,
                id_sport_event INT,
                cod_event_bgt BIGINT,
                cod_event_genbet BIGINT,
                txt_name_event STRING,
                txt_name_event_date STRING,
                date_event TIMESTAMP,
                int_date_event INT,
                b_bgt BOOLEAN,
                b_genbet BOOLEAN,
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

    log.info(f"FINISH CREATE TABLE FOR {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR CREATING TABLE FOR {DST_FULL_TABLE_NAME}  --> {ex}")
    raise


# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Last Value Checkpoint and Date Range

# COMMAND ----------

try:
    if MODE == 'Incremental':
        log.info(f"GET LAST VALUE CHECKPOINT FOR {DST_FULL_TABLE_NAME}")
        
        last_checkpoint_value = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '1900-01-01') AS last_data_date 
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        START_DATE = str(last_checkpoint_value)
        END_DATE = str(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        log.info(f"PROCESSING DATA INCREMENTAL FROM {START_DATE} TO {END_DATE}")
        
    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        # Validar primero
        if (DATE_INI_str in ('null', '')) or (DATE_FIN_str in ('null', '')):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")

        # Ajustar hora si solo viene fecha
        if len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
        END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")

        if START_DATE > END_DATE:
            raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")

        START_DATE = str(START_DATE)
        END_DATE = str(END_DATE)

        log.info(f"PROCESSING DATA BY DATE FROM {START_DATE} TO {END_DATE}")
        
    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        START_DATE = '1900-01-01'
        
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(bet_ticket_creation_date) as fecha FROM {SPORTS_LEG_TICKETS_VALENCIA}
                    UNION ALL
                SELECT MAX(bet_ticket_creation_date) as fecha FROM {SPORTS_LEG_TICKETS_VICTORIA}
                    UNION ALL
                SELECT MAX(bet_ticket_creation_date) as fecha FROM {SPORTS_LEG_TICKETS_MADRID}
                    UNION ALL 
                SELECT MAX(bet_ticket_creation_date) as fecha FROM {SPORTS_LEG_TICKETS_PLAYTECH}
            )
        """).first().max_date
        
        END_DATE = str(END_DATE)
        log.info(f"PROCESSING DATA FULL TO THE LAST DATE FOUND {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Querying data

# COMMAND ----------

# MAGIC %md
# MAGIC ###Valencia

# COMMAND ----------

try:
    log.info("GENERATING DATA QUERY")

    df_valencia  = spark.sql(f"""
        SELECT DISTINCT
            ct.id_country,
            lg.id_league,
            dp.id_sport_event,
            event.eventsid_bgt as cod_event_bgt,
            event.eventsid_genbet as cod_event_genbet,
            betleg.event as txt_name_event,
            concat(betleg.event," -.- ",cast(date_format(event.eventstartdate, 'yyyyMMdd') as string)) as txt_name_event_date,
            event.eventstartdate as date_event,
            cast(date_format(event.eventstartdate, 'yyyyMMddHH') as int) as int_date_event,
            CASE WHEN event.eventsid_bgt    IS NOT NULL THEN true ELSE false END as b_bgt,
            CASE WHEN event.eventsid_genbet IS NOT NULL THEN true ELSE false END as b_genbet
        FROM {MAPPING_EVENTS} as event
        INNER JOIN {SPORTS_LEG_TICKETS_VALENCIA} as betleg
            on (betleg.cod_event = event.eventsid_bgt)
        INNER JOIN {DIM_SPORT_EVENT} as dp
            on (betleg.cod_sport = dp.cod_sport_bgt)
        INNER JOIN {DIM_LEAGUE} as lg
            on (betleg.cod_league = lg.cod_league_bgt)
        INNER JOIN {DIM_COUNTRY} as ct
            on (betleg.cod_country = ct.cod_country_bgt)
        where betleg.bet_ticket_creation_date >= '{START_DATE}' AND betleg.bet_ticket_creation_date < '{END_DATE}'
    """)
    log.info(f"FINISHED GENERATING QUERY")
except Exception as ex:
    log.error(f"ERROR GENERATING QUERY --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Victoria

# COMMAND ----------

try:
    log.info("GENERATING DATA QUERY")

    df_victoria = spark.sql(f"""
        SELECT DISTINCT
            ct.id_country,
            lg.id_league,
            dp.id_sport_event,
            event.eventsid_bgt as cod_event_bgt,
            event.eventsid_genbet as cod_event_genbet,
            betleg.event as txt_name_event,
            concat(betleg.event," -.- ",cast(date_format(event.eventstartdate, 'yyyyMMdd') as string)) as txt_name_event_date,
            event.eventstartdate as date_event,
            cast(date_format(event.eventstartdate, 'yyyyMMddHH') as int) as int_date_event,
            CASE WHEN event.eventsid_bgt    IS NOT NULL THEN true ELSE false END as b_bgt,
            CASE WHEN event.eventsid_genbet IS NOT NULL THEN true ELSE false END as b_genbet
        FROM {MAPPING_EVENTS} as event
        INNER JOIN {SPORTS_LEG_TICKETS_VICTORIA} as betleg
            on (betleg.cod_event = event.eventsid_bgt)
        INNER JOIN {DIM_SPORT_EVENT} as dp
            on (betleg.cod_sport = dp.cod_sport_bgt)
        INNER JOIN {DIM_LEAGUE} as lg
            on (betleg.cod_league = lg.cod_league_bgt)
        INNER JOIN {DIM_COUNTRY} as ct
            on (betleg.cod_country = ct.cod_country_bgt)
        where betleg.bet_ticket_creation_date >= '{START_DATE}' AND betleg.bet_ticket_creation_date < '{END_DATE}'
    """)
    log.info(f"FINISHED GENERATING QUERY")
except Exception as ex:
    log.error(f"ERROR GENERATING QUERY --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Madrid

# COMMAND ----------

try:
    log.info("GENERATING DATA QUERY")

    df_madrid = spark.sql(f"""
        SELECT DISTINCT
            ct.id_country,
            lg.id_league,
            dp.id_sport_event,
            event.eventsid_bgt as cod_event_bgt,
            event.eventsid_genbet as cod_event_genbet,
            betleg.event as txt_name_event,
            concat(betleg.event," -.- ",cast(date_format(event.eventstartdate, 'yyyyMMdd') as string)) as txt_name_event_date,
            event.eventstartdate as date_event,
            cast(date_format(event.eventstartdate, 'yyyyMMddHH') as int) as int_date_event,
            CASE WHEN event.eventsid_bgt    IS NOT NULL THEN true ELSE false END as b_bgt,
            CASE WHEN event.eventsid_genbet IS NOT NULL THEN true ELSE false END as b_genbet
        FROM {MAPPING_EVENTS} as event
        INNER JOIN {SPORTS_LEG_TICKETS_MADRID} as betleg
            on (betleg.cod_event = event.eventsid_bgt)
        INNER JOIN {DIM_SPORT_EVENT} as dp
            on (betleg.cod_sport = dp.cod_sport_bgt)
        INNER JOIN {DIM_LEAGUE} as lg
            on (betleg.cod_league = lg.cod_league_bgt)
        INNER JOIN {DIM_COUNTRY} as ct
            on (betleg.cod_country = ct.cod_country_bgt)
        where betleg.bet_ticket_creation_date >= '{START_DATE}' AND betleg.bet_ticket_creation_date < '{END_DATE}'
    """)
    log.info(f"FINISHED GENERATING QUERY")
except Exception as ex:
    log.error(f"ERROR GENERATING QUERY --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ###Playtech

# COMMAND ----------

try:
    log.info("GENERATING DATA QUERY")

    df_playtech = spark.sql(f"""
        SELECT DISTINCT
            ct.id_country,
            lg.id_league,
            dp.id_sport_event,
            event.eventsid_bgt AS cod_event_bgt,
            event.eventsid_genbet AS cod_event_genbet,
            betleg.event as txt_name_event,
            concat(betleg.event," -.- ",cast(date_format(event.eventstartdate, 'yyyyMMdd') as string)) as txt_name_event_date,
            event.eventstartdate as date_event,
            cast(date_format(event.eventstartdate, 'yyyyMMddHH') as int) as int_date_event,
            CASE WHEN event.eventsid_bgt    IS NOT NULL THEN true ELSE false END as b_bgt,
            CASE WHEN event.eventsid_genbet IS NOT NULL THEN true ELSE false END as b_genbet
        FROM dv_silver_staging.bgt.mapping_bgt_gentbet_events as event
        INNER JOIN dv_pre_enrch_codata.aadd.playtech_sport_bet_leg_tickets_mx as betleg
            ON (betleg.cod_event = event.eventsid_genbet)
        INNER JOIN dv_enrch_products.sportbook.dim_sports_event as dp
            ON (betleg.sport_id = dp.cod_sport_bgt)
        INNER JOIN dv_enrch_products.sportbook.dim_league as lg
            ON (betleg.cod_league = lg.cod_league_genbet)
        INNER JOIN dv_enrch_products.sportbook.dim_country as ct
            ON (betleg.cod_country = ct.cod_country_genbet)
        where betleg.bet_ticket_creation_date >= '{START_DATE}' AND betleg.bet_ticket_creation_date < '{END_DATE}'
    """)
    log.info(f"FINISHED GENERATING QUERY")
except Exception as ex:
    log.error(f"ERROR GENERATING QUERY --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Union 

# COMMAND ----------

try:
    log.info("JOINING DATAFRAMES")
    df_events = (df_valencia
        .union(df_victoria)
        .union(df_madrid)
        .union(df_playtech)
        .distinct()
    )
    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR MERGING DATAFRAMES AND ADDING AUDIT COLUMNS --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Dataframe and Add Audit Column

# COMMAND ----------

try:
    log.info("ADDING AUDIT COLUMNS TO MAIN")
    df_final = functions_delta.add_audit_columns(spark, df_events)
    log.info("PROCESS FINISHED")
except Exception as ex:
    log.error(f"ERROR ADDING AUDIT COLUMNS --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Write table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_final, LST_KEY)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR IN WRITE DATA IN TABLE --> {ex}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ##Update Checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate':
        log.info(f"START REGISTER CHECKPOINT LAST VALUES: {DST_FULL_TABLE_NAME}")

        max_checkpoint_date = df_final.agg(F.max("update_date")).first()[0]

        if max_checkpoint_date is not None:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=f"{MAPPING_EVENTS},{DIM_SPORT_EVENT},{DIM_LEAGUE},{DIM_COUNTRY},{SPORTS_LEG_TICKETS_VALENCIA},{SPORTS_LEG_TICKETS_VICTORIA},{SPORTS_LEG_TICKETS_MADRID},{SPORTS_LEG_TICKETS_PLAYTECH}",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=max_checkpoint_date,
                column_name_data_date="update_date",
                load_type=MODE,
                type_key="Por columnas bet_ticket_creation_date y update_date"
            )
            log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_checkpoint_date}")
        else:
            log.info("No records processed or no max_checkpoint_date - Checkpoint not updated")
    elif MODE == 'ByDate':
        log.info("Mode ByDate - Checkpoint not updated")
    else:
        log.info("No records processed or no max_checkpoint_date - Checkpoint not updated")

except Exception as ex:
    log.error(f"ERROR UPDATING CHECKPOINT: {ex}")
    raise ex

# COMMAND ----------

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.info(f"Processing mode: {MODE}")
log.info(f"Date range: {START_DATE} TO {END_DATE}")
log.close()
