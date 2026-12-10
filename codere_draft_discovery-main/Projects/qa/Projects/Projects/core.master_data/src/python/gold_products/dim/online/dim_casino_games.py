# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE - PLAYTECH
TABLE_GAMES_PLAYTECH = f"{CATALOG_PREFIX}silver_playtech.coderemex.games"
TABLE_GAMELIST_PLAYTECH = f"{CATALOG_PREFIX}silver_playtech.coderemex.gamelist"

# PARÁMETROS DE TABLAS FUENTE - CABA
TABLE_CABA_GAME_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_gamebase"
TABLE_CABA_STRINGMAP = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.stringmapbase"

# PARÁMETROS DE TABLAS FUENTE - CDRID
TABLE_CDRID_GAME_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gamebase"
TABLE_CDRID_STRINGMAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase" 

# TABLA DE PROVEEDORES
TABLE_PROVEEDOR_SLOTS = f"{CATALOG_PREFIX}gold_products.online.dim_casino_game_providers" 

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"

# Tabla destino final unificada
DST_TABLE_FINAL = "dim_casino_games"
DST_FULL_TABLE_NAME_FINAL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_FINAL}"
LST_KEY_FINAL = ["source_code", "external_id", "subprovider_name"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 1: Actualizar Games Active de Playtech

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Games Active

# COMMAND ----------

try:
    log.info("START - Creating Games Active table for Playtech")
    
    # Crear vista temporal con los games activos
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW tmp_games_active AS
    SELECT 
        TYPE,
        MAX(der_update_time) as der_update_time,
        MAX(audit_creation_date) as audit_creation_date,
        MAX(audit_modification_date) as audit_modification_date
    FROM {TABLE_GAMES_PLAYTECH} s 
    GROUP BY TYPE
    """)
    
    log.info(f"Games Active table created successfully")
    
except Exception as e:
    log.error(f"Error updating Games Active table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 2: Procesar PLAYTECH

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Dimension Juego Slots Playtech

# COMMAND ----------

try:
    log.info("START - Creating Vista Dimension Juego Slots Playtech")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW dimension_juego_slots_playtech AS
    SELECT 
        -- src_game_id como UUID vacío
        CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS src_game_id,
        
        CAST(gm.NAME AS STRING) AS game,
        
        CAST(0 AS STRING) AS cod_game_type,
        
        -- game_type con lógica CASE WHEN anidada
        CAST(
            CASE 
                WHEN gm.NAME LIKE '%Bingo%' THEN 'Bingo' 
                WHEN gm.NAME LIKE '%Ruleta%' OR gm.NAME LIKE '%Roulette%' THEN 'Ruleta'
                WHEN gm.NAME LIKE '%Slots%' OR gm.NAME LIKE '%Spin%' OR gm.NAME LIKE '%reel%' THEN 'Slots'
                WHEN gm.NAME LIKE '%BlackJack%' OR gm.NAME LIKE '%Black Jack%' OR gm.NAME LIKE '%Baccarat%' OR gm.NAME LIKE '%Card%' OR gm.NAME LIKE '%Poker%' THEN 'Cartas'
                WHEN gm.NAME LIKE '%Jackpot%' THEN 'Jackpot'
                WHEN gm.NAME LIKE '%pop_%' OR gm.NAME LIKE '%_pop%' THEN 'Slots'
                ELSE 
                    CASE 
                        WHEN gm.GAMETYPE LIKE '%Multi line%' OR gm.GAMETYPE LIKE '%reel%' THEN 'Slots' 
                        WHEN gm.GAMETYPE LIKE '%Dog%' THEN 'Virtual Dogs'
                        WHEN gm.GAMETYPE LIKE '%Horse%' THEN 'Virtual Dogs'
                        WHEN gm.GAMETYPE LIKE '%Arcade%' THEN 'Arcade Games'
                        WHEN gm.GAMETYPE LIKE '%Card%' THEN 'Cartas'
                        WHEN gm.GAMETYPE LIKE '%Multi line%' THEN 'Slots'
                        WHEN gm.DESCRIPTION LIKE '%Slots%' OR gm.DESCRIPTION LIKE '%reel%' THEN 'Slots' 
                        WHEN gm.DESCRIPTION LIKE '%Baccarat%' OR gm.DESCRIPTION LIKE '%Casino%' OR gm.DESCRIPTION LIKE '%Card%' OR gm.DESCRIPTION LIKE '%Poker%' THEN 'Cartas'
                        WHEN gm.DESCRIPTION LIKE '%Table%' THEN 'Mesas'
                        WHEN gm.DESCRIPTION LIKE '%Keno%' THEN 'Loteria'
                        ELSE 'Slots' 
                    END 
            END AS STRING
        ) AS game_type,

        -- family_name con lógica CASE WHEN anidada
        CAST(
            CASE 
                WHEN gm.NAME LIKE '%Bingo%' THEN 'Bingo' 
                WHEN gm.NAME LIKE '%BlackJack%' OR gm.NAME LIKE '%Black Jack%' THEN 'BlackJack' 
                WHEN gm.NAME LIKE '%Ruleta%' OR gm.NAME LIKE '%Roulette%' THEN 'Ruleta'
                WHEN gm.NAME LIKE '%Slots%' OR gm.NAME LIKE '%Spin%' OR gm.NAME LIKE '%reel%' THEN 'Slots'
                WHEN gm.NAME LIKE '%Baccarat%' OR gm.NAME LIKE '%Casino%' OR gm.NAME LIKE '%Card%' THEN 'Mesas'
                WHEN gm.NAME LIKE '%Jackpot%' THEN 'Jackpot'
                WHEN UPPER(gm.NAME) RLIKE '(^|[^A-Z])POP($|[^A-Z])' THEN 'Playtech Open Platform'
                ELSE 
                    CASE 
                        WHEN gm.GAMETYPE LIKE '%Multi line%' OR gm.GAMETYPE LIKE '%reel%' THEN 'Slots' 
                        WHEN gm.GAMETYPE LIKE '%Dices%' OR gm.GAMETYPE LIKE '%Card%' OR gm.GAMETYPE LIKE '%Baccarat%' OR gm.GAMETYPE LIKE '%Poker%' THEN 'Mesas'
                        WHEN gm.GAMETYPE LIKE '%Dog%' THEN 'Virtual Dogs'
                        WHEN gm.GAMETYPE LIKE '%Horse%' THEN 'Virtual Dogs'
                        WHEN gm.GAMETYPE LIKE '%Arcade%' THEN 'Arcade Games'
                        WHEN gm.DESCRIPTION LIKE '%Slots%' OR gm.DESCRIPTION LIKE '%reel%' THEN 'Slots' 
                        WHEN gm.DESCRIPTION LIKE '%Baccarat%' OR gm.DESCRIPTION LIKE '%Casino%' OR gm.DESCRIPTION LIKE '%Card%' OR gm.DESCRIPTION LIKE '%Poker%' OR gm.DESCRIPTION LIKE '%Table%' THEN 'Mesas'
                        WHEN gm.DESCRIPTION LIKE '%Keno%' THEN 'Loteria'
                        ELSE 'DESCONOCIDO' 
                    END 
            END AS STRING
        ) AS family_name,
        
        CAST(
            CASE 
                WHEN gm.NAME LIKE '%Bingo%' OR gm.NAME LIKE '%Slots%' OR gm.NAME LIKE '%Spin%' OR gm.NAME LIKE '%reel%' OR gm.NAME LIKE '%Jackpot%' THEN 'Azar'
                WHEN gm.NAME LIKE '%BlackJack%' OR gm.NAME LIKE '%Black Jack%' THEN 'BlackJack'
                WHEN gm.NAME LIKE '%Ruleta%' OR gm.NAME LIKE '%Roulette%' THEN 'Ruleta'
                WHEN gm.NAME LIKE '%Baccarat%' OR gm.NAME LIKE '%Casino%' OR gm.NAME LIKE '%Card%' OR gm.NAME LIKE '%Poker%' THEN 'Mesas'
                ELSE 'DESCONOCIDO'
            END AS STRING
        ) AS game_type_cdon,

        -- subprovider_name con lógica CASE WHEN
        CAST(
            CASE 
                WHEN gm.NAME LIKE '%(Habanero)%' THEN 'Habanero' 
                WHEN gm.NAME LIKE '%(PlayNGo via iForium)%' THEN 'PlayNGo'
                WHEN gm.NAME LIKE '%(Quickspin)%' THEN 'Quickspin'
                WHEN gm.NAME LIKE '%(Skywind)%' THEN 'Skywind'
                WHEN gm.NAME LIKE '%(Pragmatic)%' THEN 'Pragmatic'
                WHEN gm.NAME LIKE '%(Yggdrasil via Iforium)%' THEN 'Yggdrasil'
                WHEN gm.NAME LIKE '%(Eyecon)%' THEN 'Eyecon'
                WHEN gm.NAME LIKE '%(NetEnt via iForium)%' THEN 'NetEnt'
                WHEN gm.NAME LIKE '%(ZIT)%' THEN 'ZIT'
                WHEN gm.NAME LIKE '%(Zitro)%' THEN 'Zitro'
                WHEN gm.NAME LIKE '%(Pariplay)%' THEN 'Pariplay'
                WHEN gm.NAME LIKE '%(Spribe)%' THEN 'Spribe'
                WHEN gm.NAME LIKE '%(EGT via iForium)%' THEN 'EGT'
                WHEN gm.NAME LIKE '%(IGT)%' THEN 'IGT'
                WHEN gm.NAME LIKE '%(Spinomenal)%' THEN 'Spinomenal'
                WHEN gm.NAME LIKE '%(GPAS)%' THEN 'Playtech'
                ELSE 'Playtech' 
            END AS STRING
        ) AS subprovider_name,

        CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS src_gameprovider_id,
        
        CAST(-2 AS BIGINT) AS id_game_provider,
        
        CAST(CASE WHEN gm.FROZEN = 0 THEN 1 ELSE 2 END AS STRING) AS cod_status,
        
        CAST(CASE WHEN gm.FROZEN = 0 THEN 'Activo' ELSE 'Inactivo' END AS STRING) AS status,
        
        CAST(NULL AS STRING) AS game_help_url,
        
        CAST(NULL AS STRING) AS id_payment_table,
        
        CAST(NULL AS DOUBLE) AS rtp,
        
        CAST(gm.TYPE AS STRING) AS external_id,
        
        6 as source_code,
        
        gm.der_update_time AS insert_date,
        
        gm.der_update_time AS update_date,
        
        -- Campos adicionales para compatibilidad
        CAST(NULL AS STRING) AS sci_type,
        CAST(NULL AS STRING) AS sci_subtype,
        CAST(NULL AS DECIMAL(23,10)) AS min_bet,
        CAST(NULL AS STRING) AS lines_number,
        CAST(NULL AS STRING) AS reels_number,
        CAST(NULL AS STRING) AS rows_number,
        CAST(NULL AS STRING) AS omni_channel,
        CAST(NULL AS STRING) AS real_provider_name,
        CAST(NULL AS STRING) AS volatility,
        CAST(NULL AS STRING) AS notes,
        CAST(NULL AS STRING) AS special_features,
        CAST(NULL AS STRING) AS themes,
        CAST(NULL AS STRING) AS cod_category,
        CAST(NULL AS STRING) AS category,
        CAST(NULL AS STRING) AS is_live_game,
        CAST(NULL AS STRING) AS is_new_game,
        CAST(NULL AS STRING) AS jackpot,
        CAST(NULL AS STRING) AS expiration_date
        
    FROM {TABLE_GAMELIST_PLAYTECH} gm
    WHERE 1=1
        AND gm.TYPE IN (
            SELECT TYPE 
            FROM tmp_games_active
        )
        AND gm.NAME IS NOT NULL
    """)
    
    log.info("Vista Dimension Juego Slots Playtech creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista Dimension Juego Slots Playtech: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Procesar CABA

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Dimension Juego Slots CABA con Proveedor

# COMMAND ----------

try:
    log.info("START - Creating Vista Dimension Juego Slots CABA with Provider lookup")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW dimension_juego_slots_caba AS
    SELECT 
        CAST(gm.cdr_gameId AS STRING) as src_game_id, 
        CAST(gm.cdr_name AS STRING) as game,
        CAST(gm.cdr_gametype AS STRING) as cod_game_type,
        CAST(smb_gmtp.Value AS STRING) as game_type,
        
        CAST(CASE 
            WHEN gm.cdr_gametype IN (754310012, 754310013) THEN 'Bingo' 
            WHEN gm.cdr_gametype IN (754310010, 754310011) THEN 'BlackJack' 
            WHEN gm.cdr_gametype IN (754310008, 754310009) THEN 'Ruleta'
            WHEN gm.cdr_gametype IN (754310000, 754310003, 754310006) THEN 'Slots'
            WHEN gm.cdr_gametype IN (754310002, 754310004, 754310007) THEN 'Mesas'
            WHEN gm.cdr_gametype IN (754310005) THEN 'Jackpot'
            ELSE 'DESCONOCIDO' 
        END AS STRING) as family_name,
        
        CAST(CASE 
            WHEN gm.cdr_gametype IN (754310012, 754310013, 754310000, 754310003, 754310006) THEN 'Azar' 
            WHEN gm.cdr_gametype IN (754310010, 754310011) THEN 'BlackJack' 
            WHEN gm.cdr_gametype IN (754310008, 754310009) THEN 'Ruleta'
            WHEN gm.cdr_gametype IN (754310002, 754310004, 754310007) THEN 'Mesas'
            WHEN gm.cdr_gametype IN (754310005) THEN 'Jackpot'
            ELSE 'DESCONOCIDO' 
        END AS STRING) as game_type_cdon,
        
        CAST(NULL AS STRING) AS subprovider_name,
        
        CAST(gm.cdr_GameProviderId AS STRING) as src_gameprovider_id,
        
        -- Lookup del proveedor
        CAST(COALESCE(prov.id_game_provider, -1) AS BIGINT) as id_game_provider,
        
        CAST(gm.statuscode AS STRING) as cod_status, 
        CAST(smb_sts.Value as STRING) as status,
        CAST(gm.cdr_GameHelpUrl as STRING) as game_help_url,
        CAST(NULL as STRING) as id_payment_table,
        CAST(gm.cdr_rtp as DOUBLE) as rtp,
        5 as source_code,
        CAST(gm.cdr_gameId as STRING) as external_id, 

        gm.CreatedOn as insert_date,
        gm.CreatedOn as update_date,
        
        -- Campos adicionales BAUBIAADD-1652
        CAST(gm.cdr_scitype AS STRING) as sci_type, 
        CAST(gm.cdr_csitype AS STRING) as sci_subtype,

        -- Campos adicionales BAUBIAADD-2255
        CAST(gm.cdr_minbet AS DECIMAL(23,10)) as min_bet,
        CAST(gm.cdr_numberoflines AS STRING) as lines_number,
        CAST(gm.cdr_numberofreels AS STRING) as reels_number,
        CAST(gm.cdr_numberofrows AS STRING) as rows_number,
        -- omni_channel es BOOLEAN nativo en cdr_gamebase; no tiene entrada en stringmapbase
        -- (0 filas para AttributeName='cdr_omniChannel'), por eso se castea directo en vez
        -- de unir contra el stringmap (evita DATATYPE_MISMATCH BOOLEAN vs INT).
        CAST(gm.cdr_omniChannel AS STRING) as omni_channel,
        CAST(smb_realprovider.Value as STRING) as real_provider_name,
        CAST(smb_volatility.Value as STRING) as volatility,
        CAST(gm.cdr_notes as STRING) as notes,
        CAST(gm.cdr_specialfeatures as STRING) as special_features,
        CAST(gm.cdr_themes as STRING) as themes,

        -- Campos adicionales BAUBIAADD-2458 / BAUBIAADD-2521
        CAST(gm.cdr_gamecategory AS STRING) as cod_category,
        CAST(smb_category.Value as STRING) as category,
        CAST(NULL AS STRING) as is_live_game,
        CAST(gm.cdr_flagnewgame AS STRING) as is_new_game,
        CAST(gm.cdr_jackpot AS STRING) as jackpot,

        -- Campo adicional BAUBIAADD-2590 / BAUBIAADD-2604
        CAST(gm.cdr_newgameexpirationdate AS STRING) as expiration_date

    FROM {TABLE_CABA_GAME_BASE} as gm
    LEFT OUTER JOIN {TABLE_CABA_STRINGMAP} AS smb_sts  
        ON gm.statuscode = smb_sts.AttributeValue 
        AND smb_sts.ObjectTypeCode = 10027 
        AND smb_sts.AttributeName = 'statuscode'
    LEFT OUTER JOIN {TABLE_CABA_STRINGMAP} AS smb_gmtp  
        ON gm.cdr_gametype = smb_gmtp.AttributeValue 
        AND smb_gmtp.ObjectTypeCode = 10027 
        AND smb_gmtp.AttributeName = 'cdr_gametype'
    LEFT OUTER JOIN {TABLE_CABA_STRINGMAP} AS smb_realprovider  
        ON gm.cdr_realprovider = smb_realprovider.AttributeValue 
        AND smb_realprovider.ObjectTypeCode = 10027 
        AND smb_realprovider.AttributeName = 'cdr_realprovider'
    LEFT OUTER JOIN {TABLE_CABA_STRINGMAP} AS smb_volatility  
        ON gm.cdr_volatility = smb_volatility.AttributeValue 
        AND smb_volatility.ObjectTypeCode = 10027 
        AND smb_volatility.AttributeName = 'cdr_volatility'
    LEFT OUTER JOIN {TABLE_CABA_STRINGMAP} AS smb_category  
        ON gm.cdr_gamecategory = smb_category.AttributeValue 
        AND smb_category.ObjectTypeCode = 10027 
        AND smb_category.AttributeName = 'cdr_gamecategory'
    -- Join con tabla de proveedores
    LEFT OUTER JOIN {TABLE_PROVEEDOR_SLOTS} AS prov
        ON gm.cdr_GameProviderId = prov.src_game_provider_id
        AND prov.source_code = 5
    WHERE gm.cdr_GameProviderId IS NOT NULL
    """)
    
    log.info("Vista Dimension Juego Slots CABA creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista Dimension Juego Slots CABA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4: Procesar CDRID

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Dimension Juego Slots CDRID con Proveedor

# COMMAND ----------

try:
    log.info("START - Creating Vista Dimension Juego Slots CDRID with Provider lookup")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW dimension_juego_slots_cdrid AS
    SELECT 
        CAST(gm.cdr_gameId AS STRING) as src_game_id, 
        CAST(gm.cdr_name AS STRING) as game,
        CAST(gm.cdr_gametype AS STRING) as cod_game_type,
        CAST(smb_gmtp.Value AS STRING) as game_type,
        
        CAST(CASE 
            WHEN gm.cdr_gametype IN (754310012, 754310013) THEN 'Bingo' 
            WHEN gm.cdr_gametype IN (754310010, 754310011) THEN 'BlackJack' 
            WHEN gm.cdr_gametype IN (754310008, 754310009) THEN 'Ruleta'
            WHEN gm.cdr_gametype IN (754310000, 754310003, 754310006) THEN 'Slots'
            WHEN gm.cdr_gametype IN (754310002, 754310004, 754310007) THEN 'Mesas'
            WHEN gm.cdr_gametype IN (754310005) THEN 'Jackpot'
            ELSE 'DESCONOCIDO' 
        END AS STRING) as family_name,
        
        CAST(CASE 
            WHEN gm.cdr_gametype IN (754310012, 754310013, 754310000, 754310003, 754310006) THEN 'Azar' 
            WHEN gm.cdr_gametype IN (754310010, 754310011) THEN 'BlackJack' 
            WHEN gm.cdr_gametype IN (754310008, 754310009) THEN 'Ruleta'
            WHEN gm.cdr_gametype IN (754310002, 754310004, 754310007) THEN 'Mesas'
            WHEN gm.cdr_gametype IN (754310005) THEN 'Jackpot'
            ELSE 'DESCONOCIDO' 
        END AS STRING) as game_type_cdon,
        
        CAST(NULL AS STRING) AS subprovider_name,
        
        CAST(gm.cdr_GameProviderId AS STRING) as src_gameprovider_id,
        
        -- Lookup del proveedor
        CAST(COALESCE(prov.id_game_provider, -1) AS BIGINT) as id_game_provider,
        
        CAST(gm.statuscode AS STRING) as cod_status, 
        CAST(smb_sts.Value as STRING) as status,
        CAST(gm.cdr_GameHelpUrl as STRING) as game_help_url,
        CAST(NULL as STRING) as id_payment_table,
        CAST(gm.cdr_rtp AS DOUBLE) as rtp,
        2 as source_code,
        CAST(gm.cdr_gameId as STRING) as external_id, 

        gm.CreatedOn as insert_date,
        gm.CreatedOn as update_date,
        
        -- Campos adicionales BAUBIAADD-1652
        CAST(gm.cdr_scitype AS STRING) as sci_type, 
        CAST(gm.cdr_csitype AS STRING) as sci_subtype,

        -- Campos adicionales BAUBIAADD-2255
        CAST(gm.cdr_minbet AS DECIMAL(23,10)) as min_bet,
        CAST(gm.cdr_numberoflines AS STRING) as lines_number,
        CAST(gm.cdr_numberofreels AS STRING) as reels_number,
        CAST(gm.cdr_numberofrows AS STRING) as rows_number,
        -- omni_channel: mismo fix que en CABA (BOOLEAN nativo, sin entrada en stringmapbase)
        CAST(gm.cdr_omniChannel AS STRING) as omni_channel,
        CAST(smb_realprovider.Value as STRING) as real_provider_name,
        CAST(smb_volatility.Value as STRING) as volatility,
        CAST(gm.cdr_notes as STRING) as notes,
        CAST(gm.cdr_specialfeatures as STRING) as special_features,
        CAST(gm.cdr_themes as STRING) as themes,

        -- Campos adicionales BAUBIAADD-2458 / BAUBIAADD-2521
        CAST(gm.cdr_gamecategory AS STRING) as cod_category,
        CAST(smb_category.Value as STRING) as category,
        CAST(gm.cdr_Juegoenvivo AS STRING) as is_live_game,
        CAST(gm.cdr_flagnewgame AS STRING) as is_new_game,
        CAST(gm.cdr_jackpot AS STRING) as jackpot,

        -- Campo adicional BAUBIAADD-2590 / BAUBIAADD-2604
        CAST(gm.cdr_newgameexpirationdate AS STRING) as expiration_date

    FROM {TABLE_CDRID_GAME_BASE} as gm
    LEFT OUTER JOIN {TABLE_CDRID_STRINGMAP} AS smb_sts  
        ON gm.statuscode = smb_sts.AttributeValue 
        AND smb_sts.ObjectTypeCode = 10016 
        AND smb_sts.AttributeName = 'statuscode'
    LEFT OUTER JOIN {TABLE_CDRID_STRINGMAP} AS smb_gmtp  
        ON gm.cdr_gametype = smb_gmtp.AttributeValue 
        AND smb_gmtp.ObjectTypeCode = 10016 
        AND smb_gmtp.AttributeName = 'cdr_gametype'
    LEFT OUTER JOIN {TABLE_CDRID_STRINGMAP} AS smb_realprovider  
        ON gm.cdr_realprovider = smb_realprovider.AttributeValue 
        AND smb_realprovider.ObjectTypeCode = 10016 
        AND smb_realprovider.AttributeName = 'cdr_realprovider'
    LEFT OUTER JOIN {TABLE_CDRID_STRINGMAP} AS smb_volatility  
        ON gm.cdr_volatility = smb_volatility.AttributeValue 
        AND smb_volatility.ObjectTypeCode = 10016 
        AND smb_volatility.AttributeName = 'cdr_volatility'
    LEFT OUTER JOIN {TABLE_CDRID_STRINGMAP} AS smb_category  
        ON gm.cdr_gamecategory = smb_category.AttributeValue 
        AND smb_category.ObjectTypeCode = 10016 
        AND smb_category.AttributeName = 'cdr_gamecategory'
    -- Join con tabla de proveedores
    LEFT OUTER JOIN {TABLE_PROVEEDOR_SLOTS} AS prov
        ON gm.cdr_GameProviderId = prov.src_game_provider_id
        AND prov.source_code = 2
    WHERE gm.cdr_GameProviderId IS NOT NULL
    """)
    
    log.info("Vista Dimension Juego Slots CDRID creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista Dimension Juego Slots CDRID: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 5: Crear Dimensión Final Unificada

# COMMAND ----------

# MAGIC %md
# MAGIC ### Unir las tres fuentes en tabla final

# COMMAND ----------

try:
    log.info("START - Creating unified Dimension Juego Slots")
    
    # Crear vista unificada (sin calcular id_game; el Id se generará por identidad en tabla final)
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW dimension_juego_slots_unified AS
    WITH union_all AS (
        -- PLAYTECH
        SELECT 
            src_game_id,
            game,
            id_game_provider,
            src_gameprovider_id,
            cod_game_type,
            game_type,
            cod_status,
            status,
            family_name,
            game_type_cdon,
            game_help_url,
            id_payment_table,
            rtp,
            source_code,
            external_id,
            subprovider_name,
            sci_type,
            sci_subtype,
            min_bet,
            lines_number,
            reels_number,
            rows_number,
            omni_channel,
            real_provider_name,
            volatility,
            notes,
            special_features,
            themes,
            cod_category,
            category,
            is_live_game,
            is_new_game,
            jackpot,
            expiration_date,
            insert_date
            -- CAST(NULL AS TIMESTAMP) as delete_date
        FROM dimension_juego_slots_playtech
        
        UNION ALL
        
        -- CABA
        SELECT 
            src_game_id,
            game,
            id_game_provider,
            src_gameprovider_id,
            cod_game_type,
            game_type,
            cod_status,
            status,
            family_name,
            game_type_cdon,
            game_help_url,
            id_payment_table,
            rtp,
            source_code,
            external_id,
            subprovider_name,
            sci_type,
            sci_subtype,
            min_bet,
            lines_number,
            reels_number,
            rows_number,
            omni_channel,
            real_provider_name,
            volatility,
            notes,
            special_features,
            themes,
            cod_category,
            category,
            is_live_game,
            is_new_game,
            jackpot,
            expiration_date,
            insert_date
            -- CAST(NULL AS TIMESTAMP) as delete_date
        FROM dimension_juego_slots_caba
        
        UNION ALL
        
        -- CDRID
        SELECT 
            src_game_id,
            game,
            id_game_provider,
            src_gameprovider_id,
            cod_game_type,
            game_type,
            cod_status,
            status,
            family_name,
            game_type_cdon,
            game_help_url,
            id_payment_table,
            rtp,
            source_code,
            external_id,
            subprovider_name,
            sci_type,
            sci_subtype,
            min_bet,
            lines_number,
            reels_number,
            rows_number,
            omni_channel,
            real_provider_name,
            volatility,
            notes,
            special_features,
            themes,
            cod_category,
            category,
            is_live_game,
            is_new_game,
            jackpot,
            expiration_date,
            insert_date
            -- CAST(NULL AS TIMESTAMP) as delete_date
        FROM dimension_juego_slots_cdrid
    )
    SELECT 
        src_game_id,
        game,
        id_game_provider,
        src_gameprovider_id,
        cod_game_type,
        game_type,
        cod_status,
        status,
        insert_date,
        family_name,
        -- delete_date,
        game_type_cdon,
        game_help_url,
        id_payment_table,
        rtp,
        source_code,
        external_id,
        subprovider_name,
        sci_type,
        sci_subtype,
        min_bet,
        lines_number,
        reels_number,
        rows_number,
        omni_channel,
        real_provider_name,
        volatility,
        notes,
        special_features,
        themes,
        cod_category,
        category,
        is_live_game,
        is_new_game,
        jackpot,
        expiration_date
    FROM union_all
    """)
    
    log.info("Vista unificada creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating unified view: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Dimension Juego Slots View Data

# COMMAND ----------

try:
    log.info(f"START READ UNIFIED DATA FROM dimension_juego_slots_unified")
    
    df_juegp_slots_unified = spark.sql("SELECT * FROM dimension_juego_slots_unified")
    
    record_count_unified = df_juegp_slots_unified.count()
    log.info(f"Total unified records to process: {record_count_unified}")
    
except Exception as e:
    log.error(f"ERROR READING UNIFIED DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    
    # Aplicamos función para crear las columnas de auditoría
    df_final = functions_delta.add_audit_columns(spark, df_juegp_slots_unified)
    # drop_duplicates alineado EXACTAMENTE a la clave del MERGE (LST_KEY_FINAL). Si se
    # deduplica por más columnas que las del MERGE, pueden llegar varias filas con la misma
    # clave destino y el MERGE se vuelve no determinista (duplicados / reconciliaciones fantasma).
    df_final = df_final.drop_duplicates(LST_KEY_FINAL)
    log.info(f"FINISH - Audit columns added successfully")
    
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Guardar tabla final unificada

# COMMAND ----------

try:
    log.info(f"START CREATING FINAL UNIFIED TABLE")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME_FINAL} (
            id_game BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            src_game_id STRING,
            game STRING,
            id_game_provider BIGINT,
            src_gameprovider_id STRING,
            cod_game_type STRING,
            game_type STRING,
            cod_status STRING,
            status STRING,
            fecha_utc_carga STRING,
            family_name STRING,
            delete_date STRING,
            game_type_cdon STRING,
            game_help_url STRING,
            id_payment_table STRING,
            rtp DOUBLE,
            source_code INT,
            external_id STRING,
            subprovider_name STRING,
            sci_type STRING,
            sci_subtype STRING,
            min_bet DECIMAL(23,10),
            lines_number STRING,
            reels_number STRING,
            rows_number STRING,
            omni_channel STRING,
            real_provider_name STRING,
            volatility STRING,
            notes STRING,
            special_features STRING,
            themes STRING,
            cod_category STRING,
            category STRING,
            is_live_game STRING,
            is_new_game STRING,
            jackpot STRING,
            expiration_date STRING,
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

    if record_count_unified > 0:
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME_FINAL, df_final, LST_KEY_FINAL
        )
        log.info(f"Successfully merged unified table with {record_count_unified} records")
    
except Exception as e:
    log.error(f"ERROR CREATING UNIFIED TABLE: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Insertar registro DESCONOCIDO

# COMMAND ----------

try:
    log.info("START - Inserting DESCONOCIDO record")
    
    # Verificar si el registro DESCONOCIDO ya existe
    exists = spark.sql(f"""
        SELECT COUNT(*) as cnt 
        FROM {DST_FULL_TABLE_NAME_FINAL} 
        WHERE id_game = 0
    """).collect()[0]['cnt']
    
    if exists == 0:
        # Insertar registro DESCONOCIDO con columnas mínimas seguras
        spark.sql(f"""
            INSERT INTO {DST_FULL_TABLE_NAME_FINAL} 
            (id_game, src_game_id, game, cod_game_type, game_type, id_game_provider, src_gameprovider_id, family_name, cod_status, status, insert_date, update_date)
            VALUES (0, '00000000-0000-0000-0000-000000000000', 'DESCONOCIDO', '0', 'DESCONOCIDO', 0, '00000000-0000-0000-0000-000000000000', 'DESCONOCIDO', '0', 'DESCONOCIDO', current_timestamp(), current_timestamp())
        """)
        log.info("DESCONOCIDO record inserted successfully")
    else:
        log.info("DESCONOCIDO record already exists")
        
except Exception as e:
    log.error(f"Error inserting DESCONOCIDO record: {e}")
    # Continue execution even if this fails

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS tmp_games_active")
    spark.sql("DROP VIEW IF EXISTS dimension_juego_slots_playtech")
    spark.sql("DROP VIEW IF EXISTS dimension_juego_slots_caba")
    spark.sql("DROP VIEW IF EXISTS dimension_juego_slots_cdrid")
    spark.sql("DROP VIEW IF EXISTS dimension_juego_slots_unified")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


