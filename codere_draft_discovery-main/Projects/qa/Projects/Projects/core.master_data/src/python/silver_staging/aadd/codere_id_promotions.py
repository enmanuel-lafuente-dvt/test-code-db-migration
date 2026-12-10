# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta
import builtins

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/pre_enrch/aadd/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"Processing player eligibility for PROMO and VIP")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

TABLE_CDRID_CONTACTBASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_CDRID_PARTNERCONFIG = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_partnerconfigurationbase"
TABLE_CDRID_LIMITCHANGES = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_limitchangesbase"
TABLE_CDRID_TRANSACTION = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Business Parameters

# COMMAND ----------

# Parámetro opcional - Si se especifica, filtra por un jugador concreto
PLAYER_ID = ""  # Dejar vacío para calcular todos los jugadores

# Partner ID de Nacional
PARTNER_ID_NACIONAL = "05FA5195-9219-E511-941F-005056AB1B85"

# Fecha de referencia (hoy) - Cambiar aquí para simular otra fecha
# FECHA_HOY_STR = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
FECHA_HOY_STR = "2025-01-01 00:00:00"  # Descomenta para usar fecha específica

log.info(f"Fecha de referencia: {FECHA_HOY_STR}")

# Preparar filtro de jugador para SQL
if PLAYER_ID and PLAYER_ID.strip() != "":
    PLAYER_FILTER = f"AND c.ContactId = '{PLAYER_ID}'"
    log.info(f"Procesando jugador individual: {PLAYER_ID}")
else:
    PLAYER_FILTER = ""
    log.info("Procesando TODOS los jugadores")

# Constantes de negocio
LIMIT_TYPE_DAILY = 754310000
LIMIT_TYPE_WEEKLY = 754310001
LIMIT_TYPE_MONTHLY = 754310002
TRANSACTION_TYPE_WITHDRAWAL = 754310000
STATUS_CODE_PENDING = 754310001
STATUS_CODE_PROHIBITED = 754310012
STATUS_CODE_WITHDRAWAL_PENDING = 1
SCORING_CPR_RISK = 3

PAYMENT_METHODS_WITHDRAWAL = [754310022, 754310002, 754310007, 754310001, 754310004, 754310005]
PAYMENT_METHODS_STR = ','.join(map(str, PAYMENT_METHODS_WITHDRAWAL))

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 1: Obtener límites generales del partner

# COMMAND ----------

try:
    log.info("START - Obteniendo límites generales del partner")
    
    df_limits = spark.sql(f"""
        SELECT 
            MAX(CASE WHEN cdr_name = 'DayLimit' THEN CAST(cdr_value AS INT) END) as LimiteDiarioGeneral,
            MAX(CASE WHEN cdr_name = 'WeekLimit' THEN CAST(cdr_value AS INT) END) as LimiteSemanalGeneral,
            MAX(CASE WHEN cdr_name = 'MonthLimit' THEN CAST(cdr_value AS INT) END) as LimiteMensualGeneral
        FROM {TABLE_CDRID_PARTNERCONFIG}
        WHERE (cdr_PartnerId = '{PARTNER_ID_NACIONAL}' OR cdr_PartnerId = '')
            AND cdr_name IN ('DayLimit', 'WeekLimit', 'MonthLimit')
    """)
    
    limits = df_limits.collect()[0]
    LIMITE_DIARIO = limits['LimiteDiarioGeneral'] if limits['LimiteDiarioGeneral'] else 0
    LIMITE_SEMANAL = limits['LimiteSemanalGeneral'] if limits['LimiteSemanalGeneral'] else 0
    LIMITE_MENSUAL = limits['LimiteMensualGeneral'] if limits['LimiteMensualGeneral'] else 0
    
    log.info(f"Límites generales - Diario: {LIMITE_DIARIO}, Semanal: {LIMITE_SEMANAL}, Mensual: {LIMITE_MENSUAL}")
    
except Exception as e:
    log.error(f"Error obteniendo límites generales: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 2: Calcular elegibilidad completa (PROMO y VIP)

# COMMAND ----------

try:
    log.info("START - Calculando elegibilidad completa")
    
    df_elegibles = spark.sql(f"""
        WITH base_contacts AS (
            -- Selección base de contactos elegibles
            SELECT
                c.ContactId,
                c.cdr_login,
                c.createdon,
                c.cdr_docverification as docVerification,
                c.statuscode,
                c.cdr_selfexclusiondate as selfExclusionDate,
                c.cdr_scoringcpr as scoringCPR
            FROM {TABLE_CDRID_CONTACTBASE} c
            WHERE c.cdr_PartnerId = '{PARTNER_ID_NACIONAL}'
                AND c.cdr_playernodeid IS NOT NULL
                AND c.cdr_playernodeid <> 0
                AND c.statuscode IS NOT NULL
                AND c.statuscode <> {STATUS_CODE_PENDING}
                AND c.cdr_IsTestAccount = 0
                AND c.lastname NOT LIKE '%X_TEST%'
                AND c.cdr_login IS NOT NULL
                AND c.cdr_login <> ''
                AND (c.cdr_licensechangedate IS NULL 
                     OR c.cdr_licensechangedate < CAST('{FECHA_HOY_STR}' AS TIMESTAMP))
                {PLAYER_FILTER}
        ),
        promo_calculation AS (
            -- Calcular elegibilidad PROMO y razones
            SELECT
                ContactId,
                cdr_login,
                createdon,
                docVerification,
                statuscode,
                selfExclusionDate,
                scoringCPR,
                CASE 
                    WHEN createdon > date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30) THEN 0
                    WHEN docVerification IS NULL OR docVerification = 0 THEN 0
                    WHEN statuscode = {STATUS_CODE_PROHIBITED} THEN 0
                    WHEN selfExclusionDate IS NOT NULL AND selfExclusionDate > CAST('{FECHA_HOY_STR}' AS TIMESTAMP) THEN 0
                    WHEN scoringCPR = {SCORING_CPR_RISK} THEN 0
                    ELSE 1
                END AS promo,
                CASE
                    WHEN createdon > date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30) THEN '30'
                    WHEN docVerification IS NULL OR docVerification = 0 THEN 'documents'
                    WHEN statuscode = {STATUS_CODE_PROHIBITED} THEN 'prohibited'
                    WHEN selfExclusionDate IS NOT NULL AND selfExclusionDate > CAST('{FECHA_HOY_STR}' AS TIMESTAMP) THEN 'selfexcluded'
                    WHEN scoringCPR = {SCORING_CPR_RISK} THEN 'risk'
                    ELSE ''
                END AS reason_promo
            FROM base_contacts
        )
        -- Resultado final con VIP
        SELECT
            p.ContactId,
            p.cdr_login,
            p.promo,
            CASE
                WHEN p.promo = 0 THEN 0
                -- Verificar aumentos de límites
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_LIMITCHANGES} lc
                    WHERE lc.cdr_Playerid = p.ContactId
                        AND lc.cdr_type IN ({LIMIT_TYPE_DAILY}, {LIMIT_TYPE_WEEKLY}, {LIMIT_TYPE_MONTHLY})
                        AND lc.createdOn >= date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30)
                        AND (
                            (lc.cdr_type = {LIMIT_TYPE_DAILY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_DIARIO} AND lc.cdr_newvalue > {LIMITE_DIARIO}) OR
                              (lc.cdr_oldvalue > {LIMITE_DIARIO} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_WEEKLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_SEMANAL} AND lc.cdr_newvalue > {LIMITE_SEMANAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_SEMANAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_MONTHLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_MENSUAL} AND lc.cdr_newvalue > {LIMITE_MENSUAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_MENSUAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                        )
                ) THEN 0
                -- Verificar retiros pendientes
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_TRANSACTION} t
                    WHERE t.cdr_TranactionId = p.ContactId
                        AND t.cdr_TransactionType = {TRANSACTION_TYPE_WITHDRAWAL}
                        AND t.cdr_paymentMethod IN ({PAYMENT_METHODS_STR})
                        AND t.statuscode = {STATUS_CODE_WITHDRAWAL_PENDING}
                ) THEN 0
                ELSE 1
            END AS promoVIP,
            CASE
                WHEN p.reason_promo <> '' THEN p.reason_promo
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_LIMITCHANGES} lc
                    WHERE lc.cdr_Playerid = p.ContactId
                        AND lc.cdr_type IN ({LIMIT_TYPE_DAILY}, {LIMIT_TYPE_WEEKLY}, {LIMIT_TYPE_MONTHLY})
                        AND lc.createdOn >= date_sub(CAST('{FECHA_HOY_STR}' AS TIMESTAMP), 30)
                        AND (
                            (lc.cdr_type = {LIMIT_TYPE_DAILY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_DIARIO} AND lc.cdr_newvalue > {LIMITE_DIARIO}) OR
                              (lc.cdr_oldvalue > {LIMITE_DIARIO} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_WEEKLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_SEMANAL} AND lc.cdr_newvalue > {LIMITE_SEMANAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_SEMANAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                            OR
                            (lc.cdr_type = {LIMIT_TYPE_MONTHLY} AND 
                             ((lc.cdr_oldvalue <= {LIMITE_MENSUAL} AND lc.cdr_newvalue > {LIMITE_MENSUAL}) OR
                              (lc.cdr_oldvalue > {LIMITE_MENSUAL} AND lc.cdr_newvalue > lc.cdr_oldvalue)))
                        )
                ) THEN CONCAT(
                    CASE WHEN p.reason_promo <> '' THEN CONCAT(p.reason_promo, ';') ELSE '' END,
                    'limits')
                WHEN EXISTS (
                    SELECT 1
                    FROM {TABLE_CDRID_TRANSACTION} t
                    WHERE t.cdr_TranactionId = p.ContactId
                        AND t.cdr_TransactionType = {TRANSACTION_TYPE_WITHDRAWAL}
                        AND t.cdr_paymentMethod IN ({PAYMENT_METHODS_STR})
                        AND t.statuscode = {STATUS_CODE_WITHDRAWAL_PENDING}
                ) THEN CONCAT(
                    CASE WHEN p.reason_promo <> '' THEN CONCAT(p.reason_promo, ';') ELSE '' END,
                    'withdrawals')
                ELSE ''
            END AS Reasons
        FROM promo_calculation p
    """)
    
    # Registrar como vista temporal para análisis
    df_elegibles.createOrReplaceTempView("vw_elegibles_final")
    
    # Estadísticas finales
    final_stats = spark.sql("""
        SELECT 
            COUNT(*) as total_players,
            SUM(CASE WHEN promo = 1 THEN 1 ELSE 0 END) as elegibles_promo,
            SUM(CASE WHEN promo = 0 THEN 1 ELSE 0 END) as no_elegibles_promo,
            SUM(CASE WHEN promoVIP = 1 THEN 1 ELSE 0 END) as elegibles_vip,
            SUM(CASE WHEN promo = 1 AND promoVIP = 0 THEN 1 ELSE 0 END) as promo_pero_no_vip
        FROM vw_elegibles_final
    """).collect()[0]
    
    log.info("=" * 80)
    log.info("RESUMEN FINAL DE ELEGIBILIDAD")
    log.info("=" * 80)
    log.info(f"Total jugadores procesados: {final_stats['total_players']}")
    log.info(f"Elegibles para PROMO: {final_stats['elegibles_promo']}")
    log.info(f"NO elegibles para PROMO: {final_stats['no_elegibles_promo']}")
    log.info(f"Elegibles para VIP: {final_stats['elegibles_vip']}")
    log.info(f"Elegibles PROMO pero NO VIP: {final_stats['promo_pero_no_vip']}")
    log.info("=" * 80)
    
    # Mostrar muestra de resultados
    log.info("Muestra de resultados:")
    df_elegibles.show(10, truncate=False)
    
    # Distribución de razones de exclusión
    log.info("Distribución de razones de exclusión:")
    spark.sql("""
        SELECT Reasons, COUNT(*) as cantidad 
        FROM vw_elegibles_final 
        WHERE promo = 0 OR promoVIP = 0
        GROUP BY Reasons 
        ORDER BY cantidad DESC
    """).show(truncate=False)
    
    log.info("## END PROCESS ##")
    
except Exception as e:
    log.error(f"Error en el proceso de elegibilidad: {e}")
    raise e
