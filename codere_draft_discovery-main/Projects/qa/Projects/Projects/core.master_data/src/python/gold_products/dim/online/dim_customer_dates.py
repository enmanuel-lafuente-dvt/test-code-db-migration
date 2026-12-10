# Databricks notebook source
# MAGIC %md
# MAGIC ### dim_customer_dates
# MAGIC
# MAGIC Notebook que construye la tabla dimensión `dim_customer_dates`, separando las fechas
# MAGIC que antiguamente se calculaban dentro del proceso principal de `dim_customer` en SSIS.
# MAGIC
# MAGIC **Fechas calculadas:**
# MAGIC - Primer Login / Último Login (fuentes: CDRID + CABA - `cdr_logintracebase`)
# MAGIC - Última Apuesta (fuentes: CDRID + CABA - `cdr_bettingactivitybase`)
# MAGIC - Último Depósito Hall (fuentes: CDRID + CABA - `cdr_transactionbase`)
# MAGIC - Último Cobro Hall (fuentes: CDRID + CABA - `cdr_transactionbase`)
# MAGIC - Primer/Último Depósito Online (fuente: `gold.facts_online_deposits` — si la tabla existe)
# MAGIC
# MAGIC **Equivalencia con SPs del SSIS:**
# MAGIC | SP SSIS | Vista en este notebook |
# MAGIC |---------|----------------------|
# MAGIC | `sp_DimContactos_TablaCacheLogin` | Vista 1: Login Dates |
# MAGIC | `sp_DimContactos_TablaCacheUltimaApuesta` | Vista 2: Last Bet |
# MAGIC | `sp_DimContactos_TablaCacheUltimoDepositoSala` | Vista 3: Last Hall Deposit |
# MAGIC | `sp_DimContactos_TablaCacheUltimoCobroSala` | Vista 4: Last Hall Collection |
# MAGIC | `sp_DimContactos_TablaCachePrimerDeposito` / `vCacheDimContacto_FechaUltimoDeposito` | Vista 5: Online Deposits |
# MAGIC

# COMMAND ----------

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
# MAGIC ### Parameters configuration - Widgets

# COMMAND ----------

# Crear widgets para parametrización
dbutils.widgets.text("MODE", "Incremental")  # Incremental, Full, ByDate
dbutils.widgets.text("DATE_INI", "")  # Para modo ByDate
dbutils.widgets.text("DATE_FIN", "")  # Para modo ByDate
dbutils.widgets.text("DAYS_BACK", "4")  # Días hacia atrás para incremental

# Obtener valores de los widgets
MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = int(dbutils.widgets.get("DAYS_BACK"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# ============================================================
# SOURCE CODES
# ============================================================
SOURCE_CODE_CDRID = 2   # Codere ID
SOURCE_CODE_CABA = 5    # CABA (Buenos Aires, Argentina)

# ============================================================
# TABLAS FUENTE - LOGIN TRACE
# Equivalencia SSIS: stg.CDRID_cdr_logintraceBase / stg.caba_cdr_logintraceBase
# Usadas en: sp_DimContactos_TablaCacheLogin → vCacheDimContacto_FechaUltimoLogin
# NOTA: Las vistas SSIS (CDRID_vLoginStatus / caba_vLoginStatus) hacían JOINs con
#       StringMapBase para decodificar statuscode/logofftype/loginresponse, pero esos
#       campos no se usan para las fechas. Aquí vamos directo a la tabla base.
# ============================================================
TABLE_CDRID_LOGIN_TRACE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_logintracebase"
TABLE_CABA_LOGIN_TRACE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_logintracebase"

# ============================================================
# TABLAS FUENTE - ACTIVIDAD DE APUESTAS (BETTING ACTIVITY)
# Equivalencia SSIS: stg.CDRID_cdr_bettingactivityBase / stg.caba_cdr_bettingactivityBase
# Usadas en: sp_DimContactos_TablaCacheUltimaApuesta → vCacheDimContacto_FechaUltimaApuesta
# ============================================================
TABLE_CDRID_BETTING = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_bettingactivitybase"
TABLE_CABA_BETTING = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_bettingactivitybase"

# Tablas auxiliares para JOINs de betting (contactos, partners, sistemas)
TABLE_CDRID_CONTACT = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_CDRID_PARTNER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_CDRID_SISTEMA = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"

TABLE_CABA_CONTACT = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"
TABLE_CABA_PARTNER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_partnerbase"
TABLE_CABA_SISTEMA = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_sistemabase"

# ============================================================
TABLE_CDRID_TRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"
TABLE_CABA_TRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_transactionbase"

# ============================================================
# TABLAS DE REFERENCIA
# ============================================================
TABLE_SISTEMA_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# Tabla de nodos activos (nodo hoja/cliente → nodo raíz)
# Cruce: dim_customer.customer_node_id = active_nodes_bgt.bgt_nodes_id
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# Tabla de nodos raíz con países y timezone
# Cruce: active_nodes_bgt.node_root_bgt_id = nodes_root_countries_calendar.node_root_bgt_id
TABLE_NODES_COUNTRIES_CAL = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# Tabla dim_customer para obtener id_customer y customer_node_id
TABLE_DIM_CUSTOMER = f"{CATALOG_PREFIX}gold_products.online.dim_customer"

# ============================================================
# TABLA GOLD - DEPÓSITOS ONLINE (Vista 5)
# Equivalencia SSIS: [CODERE_BI_TABULAR_READER].[CodereBI].[Hechos].[DepositosOnline]
# Se verifica con IF EXISTS en tiempo de ejecución. Si la tabla no existe, se salta.
# ============================================================
TABLE_GOLD_DEPOSITS = f"{CATALOG_PREFIX}gold_products.online.fact_deposits_transactions"

# ============================================================
# PARÁMETROS DE DESTINO
# ============================================================
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = "dim_customer_dates"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Timezone por defecto (equivalente a TimeZoneCode=105 del SSIS)
# Se usa como fallback cuando no se encuentra timezone por nodo/país
DEFAULT_TIMEZONE = "Europe/Madrid"

# Claves de negocio para el merge
# Misma granularidad que dim_customer: 1 fila por source_code + customer_id
LST_KEY = ['source_code', 'customer_id']

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE: {MODE}")
log.info(f"DAYS_BACK for incremental: {DAYS_BACK}")
log.info(f"Destination table: {DST_FULL_TABLE_NAME}")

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
# MAGIC
# MAGIC **NOTA IMPORTANTE:** Este notebook calcula fechas agregadas (MIN/MAX) que requieren
# MAGIC el historial completo de datos fuente para ser correctas. Por ello, NO se aplica
# MAGIC filtro de rango de fechas sobre las tablas fuente, independientemente del MODE.
# MAGIC
# MAGIC El rango de fechas se usa únicamente para:
# MAGIC - Tracking del checkpoint (monitorización)
# MAGIC - Compatibilidad con la parametrización estándar de los notebooks
# MAGIC
# MAGIC El MERGE se encarga de actualizar solo las filas cuyos valores hayan cambiado.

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

        last_checkpoint_str = str(last_checkpoint_value)
        if ' ' in last_checkpoint_str:
            checkpoint_base = datetime.strptime(last_checkpoint_str, '%Y-%m-%d %H:%M:%S')
        else:
            checkpoint_base = datetime.strptime(last_checkpoint_str, '%Y-%m-%d')
        START_DATE = (checkpoint_base - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        log.info(f"Last checkpoint: {last_checkpoint_str}")
        log.info(f"START_DATE (for monitoring): {START_DATE}")

    elif MODE == 'ByDate':
        log.info(f"MODE = {MODE}")

        DATE_INI_str = dbutils.widgets.get("DATE_INI")
        DATE_FIN_str = dbutils.widgets.get("DATE_FIN")

        if DATE_INI_str and len(DATE_INI_str) == 10:
            DATE_INI_str += " 00:00:00"
        if DATE_FIN_str and len(DATE_FIN_str) == 10:
            DATE_FIN_str += " 23:59:59"

        if DATE_INI_str and DATE_INI_str != '' and DATE_FIN_str and DATE_FIN_str != '':
            START_DATE = datetime.strptime(DATE_INI_str, "%Y-%m-%d %H:%M:%S")
            END_DATE = datetime.strptime(DATE_FIN_str, "%Y-%m-%d %H:%M:%S")
            if START_DATE > END_DATE:
                raise ValueError("THE START DATE CANNOT BE GREATER THAN THE END DATE.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        else:
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")

    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        START_DATE = '1900-01-01 00:00:00'

    if isinstance(START_DATE, datetime):
        START_DATE = START_DATE.strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Mode: {MODE} - Full source computation will be performed (aggregations require full history)")

except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 1: Login Dates (Primer Login + Último Login)
# MAGIC
# MAGIC **Equivalencia SSIS:** `sp_DimContactos_TablaCacheLogin`
# MAGIC
# MAGIC Calcula `MIN(CreatedOn)` (primer login UTC) y `MAX(CreatedOn)` (último login UTC)
# MAGIC por jugador, filtrando solo logins exitosos (`statuscode = 1`).
# MAGIC
# MAGIC Fuentes: `cdr_logintracebase` de CDRID y CABA (UNION ALL).
# MAGIC
# MAGIC **Corrección vs SSIS:** El SSIS calculaba `FechaUtcPrimerLogin` pero luego no lo usaba
# MAGIC en el SP de consolidación. Aquí sí se incluye.

# COMMAND ----------

try:
    log.info("START - Creating Vista 1: Login Dates (CDRID + CABA)")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_login_dates AS

        SELECT
            customer_id,
            source_code,
            MIN(login_date) AS first_login_utc_date,
            MAX(login_date) AS last_login_utc_date
        FROM (
            -- Datos de CDRID (source_code = 2)
            SELECT
                cdr_JugadorId AS customer_id,
                {SOURCE_CODE_CDRID} AS source_code,
                CreatedOn AS login_date
            FROM {TABLE_CDRID_LOGIN_TRACE}
            WHERE cdr_JugadorId IS NOT NULL
            AND statuscode = 1  -- Solo logins exitosos

            UNION ALL

            -- Datos de CABA (source_code = 5)
            SELECT
                cdr_JugadorId AS customer_id,
                {SOURCE_CODE_CABA} AS source_code,
                CreatedOn AS login_date
            FROM {TABLE_CABA_LOGIN_TRACE}
            WHERE cdr_JugadorId IS NOT NULL
            AND statuscode = 1  -- Solo logins exitosos
        )
        GROUP BY customer_id, source_code
    """)

    count_login = spark.sql("SELECT COUNT(*) as cnt FROM tmp_login_dates").first().cnt
    log.info(f"Vista 1: {count_login} contactos con datos de login")

except Exception as e:
    log.error(f"Error creating Vista 1 (Login Dates): {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 2: Última Apuesta (Last Bet)
# MAGIC
# MAGIC **Equivalencia SSIS:** `sp_DimContactos_TablaCacheUltimaApuesta`
# MAGIC
# MAGIC Calcula `MAX(CreatedOn)` de la actividad de apuestas por contacto + sistema + nodo.
# MAGIC Filtros: `statuscode = 754310000` (apuesta válida), `cdr_amount > 0`.
# MAGIC
# MAGIC Fuentes: `cdr_bettingactivitybase` de CDRID y CABA, con JOINs a contactbase,
# MAGIC partnerbase, sistemabase y sistema_root para obtener el id_system correcto.
# MAGIC
# MAGIC **Corrección vs SSIS:**
# MAGIC - El SSIS usaba un CASE hardcodeado para mapear iav_name → IdSistema con errores:
# MAGIC   VALENCIA→2 (debería ser 1), PaisVasco no mapeado, código duplicado para VALENCIA.
# MAGIC   Aquí usamos `sistema_root.src_system_id` directamente (correcto).
# MAGIC
# MAGIC **GRANULARIDAD:** Misma que el SSIS original: 1 fila por customer_id + id_system + customer_node_id.
# MAGIC En la vista final, el JOIN con dim_customer se hace por esas 3 claves para que cada
# MAGIC id_customer obtenga la última apuesta de su sistema+nodo específico (no un MAX global).

# COMMAND ----------

try:
    log.info("START - Creating Vista 2: Last Bet (CDRID + CABA)")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_last_bet AS

        SELECT
            customer_id,
            source_code,
            id_system,
            customer_node_id,
            MAX(bet_date) AS last_bet_utc_date
        FROM (
            -- Datos de CDRID (source_code = 2)
            SELECT
                bta.cdr_contactid AS customer_id,
                {SOURCE_CODE_CDRID} AS source_code,
                COALESCE(CAST(sr.src_system_id AS STRING), '0') AS id_system,
                CAST(c.cdr_playernodeid AS STRING) AS customer_node_id,
                bta.CreatedOn AS bet_date
            FROM {TABLE_CDRID_BETTING} bta
            INNER JOIN {TABLE_CDRID_CONTACT} c
                ON bta.cdr_contactid = c.ContactId
            INNER JOIN {TABLE_CDRID_PARTNER} prtnr
                ON c.cdr_partnerid = prtnr.iav_partnerId
            LEFT JOIN {TABLE_CDRID_SISTEMA} sstm
                ON sstm.iav_sistemaid = prtnr.iav_sistemaid
            LEFT JOIN {TABLE_SISTEMA_ROOT} sr
                ON LOWER(TRIM(sr.src_system_dyn_cdr_id)) = LOWER(TRIM(sstm.iav_sistemaid))
                AND sr.src_system_dyn_cdr_id IS NOT NULL
            WHERE bta.statuscode = 754310000  -- Apuesta válida
            AND bta.cdr_amount > 0

            UNION ALL

            -- Datos de CABA (source_code = 5)
            SELECT
                bta.cdr_contactid AS customer_id,
                {SOURCE_CODE_CABA} AS source_code,
                COALESCE(CAST(sr.src_system_id AS STRING), '0') AS id_system,
                CAST(c.cdr_playernodeid AS STRING) AS customer_node_id,
                bta.CreatedOn AS bet_date
            FROM {TABLE_CABA_BETTING} bta
            INNER JOIN {TABLE_CABA_CONTACT} c
                ON bta.cdr_contactid = c.ContactId
            INNER JOIN {TABLE_CABA_PARTNER} prtnr
                ON c.cdr_partnerid = prtnr.iav_partnerId
            LEFT JOIN {TABLE_CABA_SISTEMA} sstm
                ON sstm.iav_sistemaid = prtnr.iav_sistemaid
            LEFT JOIN {TABLE_SISTEMA_ROOT} sr
                ON LOWER(TRIM(sr.src_system_dyn_cdr_id)) = LOWER(TRIM(sstm.iav_sistemaid))
                AND sr.src_system_dyn_cdr_id IS NOT NULL
            WHERE bta.statuscode = 754310000  -- Apuesta válida
            AND bta.cdr_amount > 0
        )
        GROUP BY customer_id, source_code, id_system, customer_node_id
    """)

    count_bet = spark.sql("SELECT COUNT(*) as cnt FROM tmp_last_bet").first().cnt
    log.info(f"Vista 2: {count_bet} registros de última apuesta (por contacto+sistema+nodo)")

except Exception as e:
    log.error(f"Error creating Vista 2 (Last Bet): {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 3: Último Depósito Hall (Last Hall Deposit)
# MAGIC
# MAGIC **Equivalencia SSIS:** `sp_DimContactos_TablaCacheUltimoDepositoSala`
# MAGIC
# MAGIC Calcula `MAX(CreatedOn)` de depósitos en hall (sala) por contacto.
# MAGIC
# MAGIC Filtros:
# MAGIC - `cdr_TransactionType = 754310001` → Depósitos
# MAGIC - `statuscode = 754310001` → Completado
# MAGIC - `cdr_amount > 0`
# MAGIC - `cdr_PaymentMethod IN (754310013, 754310005, 754310004)`:
# MAGIC   - 754310013 = Depósito ticket premiado
# MAGIC   - 754310005 = Transacción en punto de venta
# MAGIC   - 754310004 = Tarjeta nominativa
# MAGIC
# MAGIC **NOTA:** El campo `cdr_TranactionId` (con typo "Tranaction" en el CRM) contiene
# MAGIC el ID del contacto/jugador, NO un ID de transacción. Nombre engañoso del campo origen.

# COMMAND ----------

try:
    log.info("START - Creating Vista 3: Last Hall Deposit (CDRID + CABA)")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_last_hall_deposit AS

        SELECT
            customer_id,
            source_code,
            MAX(deposit_date) AS last_hall_deposit_utc_date
        FROM (
            -- Datos de CDRID (source_code = 2)
            SELECT
                d.cdr_TranactionId AS customer_id,
                {SOURCE_CODE_CDRID} AS source_code,
                d.CreatedOn AS deposit_date
            FROM {TABLE_CDRID_TRANSACTION} d
            WHERE d.cdr_TransactionType = 754310001  -- Depósitos
            AND d.statuscode = 754310001              -- Completado
            AND d.cdr_amount > 0
            AND d.cdr_PaymentMethod IN (754310013, 754310005, 754310004)
            AND d.cdr_TranactionId IS NOT NULL

            UNION ALL

            -- Datos de CABA (source_code = 5)
            SELECT
                d.cdr_TranactionId AS customer_id,
                {SOURCE_CODE_CABA} AS source_code,
                d.CreatedOn AS deposit_date
            FROM {TABLE_CABA_TRANSACTION} d
            WHERE d.cdr_TransactionType = 754310001  -- Depósitos
            AND d.statuscode = 754310001              -- Completado
            AND d.cdr_amount > 0
            AND d.cdr_PaymentMethod IN (754310013, 754310005, 754310004)
            AND d.cdr_TranactionId IS NOT NULL
        )
        GROUP BY customer_id, source_code
    """)

    count_hall_dep = spark.sql("SELECT COUNT(*) as cnt FROM tmp_last_hall_deposit").first().cnt
    log.info(f"Vista 3: {count_hall_dep} contactos con último depósito hall")

except Exception as e:
    log.error(f"Error creating Vista 3 (Last Hall Deposit): {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 4: Último Cobro Hall (Last Hall Collection)
# MAGIC
# MAGIC **Equivalencia SSIS:** `sp_DimContactos_TablaCacheUltimoCobroSala`
# MAGIC
# MAGIC Calcula `MAX(CreatedOn)` de cobros/retiradas en hall (sala) por contacto.
# MAGIC
# MAGIC Filtros:
# MAGIC - `cdr_TransactionType = 754310000` → Cobros/Retiradas
# MAGIC - `statuscode = 754310001` → Completado
# MAGIC - `cdr_amount > 0`
# MAGIC - `cdr_PaymentMethod IN (754310005, 754310004)`:
# MAGIC   - 754310005 = Transacción en punto de venta
# MAGIC   - 754310004 = Tarjeta nominativa

# COMMAND ----------

try:
    log.info("START - Creating Vista 4: Last Hall Collection (CDRID + CABA)")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_last_hall_collection AS

        SELECT
            customer_id,
            source_code,
            MAX(collection_date) AS last_hall_collection_utc_date
        FROM (
            -- Datos de CDRID (source_code = 2)
            SELECT
                d.cdr_TranactionId AS customer_id,
                {SOURCE_CODE_CDRID} AS source_code,
                d.CreatedOn AS collection_date
            FROM {TABLE_CDRID_TRANSACTION} d
            WHERE d.cdr_TransactionType = 754310000  -- Cobros/Retiradas
            AND d.statuscode = 754310001              -- Completado
            AND d.cdr_amount > 0
            AND d.cdr_PaymentMethod IN (754310005, 754310004)
            AND d.cdr_TranactionId IS NOT NULL

            UNION ALL

            -- Datos de CABA (source_code = 5)
            SELECT
                d.cdr_TranactionId AS customer_id,
                {SOURCE_CODE_CABA} AS source_code,
                d.CreatedOn AS collection_date
            FROM {TABLE_CABA_TRANSACTION} d
            WHERE d.cdr_TransactionType = 754310000  -- Cobros/Retiradas
            AND d.statuscode = 754310001              -- Completado
            AND d.cdr_amount > 0
            AND d.cdr_PaymentMethod IN (754310005, 754310004)
            AND d.cdr_TranactionId IS NOT NULL
        )
        GROUP BY customer_id, source_code
    """)

    count_hall_col = spark.sql("SELECT COUNT(*) as cnt FROM tmp_last_hall_collection").first().cnt
    log.info(f"Vista 4: {count_hall_col} contactos con último cobro hall")

except Exception as e:
    log.error(f"Error creating Vista 4 (Last Hall Collection): {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 5: Primer Depósito Online + Último Depósito Online
# MAGIC
# MAGIC **Equivalencia SSIS:**
# MAGIC - `sp_DimContactos_TablaCachePrimerDeposito` → `vCacheDimContacto_FechaPrimerDeposito`
# MAGIC - `vCacheDimContacto_FechaUltimoDeposito`
# MAGIC
# MAGIC Se lee de `gold.facts_online_deposits` (equivalente a `Hechos.DepositosOnline` del SSIS).
# MAGIC Si la tabla no existe aún (primera ejecución), se salta automáticamente.
# MAGIC
# MAGIC **TODO - REVISIÓN DE MAPEO:**
# MAGIC Los IDs de `IdMedioDeposito` e `IdEstado` provienen del modelo BI del SSIS.
# MAGIC Es necesario verificar que coincidan con los valores reales de las columnas
# MAGIC en la tabla gold de Databricks. Los nombres de columna también podrían diferir.
# MAGIC Revisar el esquema real de `gold.facts_online_deposits` y ajustar si es necesario.
# MAGIC
# MAGIC **REGLA DE NEGOCIO "BONO SALA PRE-2016" (Primer Depósito):**
# MAGIC Antes de 2016, existían depósitos en punto de venta que eran realmente bonos
# MAGIC promocionales disfrazados como depósitos reales. Para identificarlos:
# MAGIC 1. Se calcula la "cantidad media" de depósitos por transferencia interna y bono
# MAGIC    (`IdMedioDeposito IN (6,10)`) con importe ≤ 30€, agrupado por partner.
# MAGIC 2. Si un depósito fue por punto de venta (`IdMedioDeposito = 4`), antes de 2016,
# MAGIC    y su importe menos esa cantidad media es ≤ 0, se considera un bono
# MAGIC    promocional y NO se cuenta como "primer depósito real".
# MAGIC Esto evita que la fecha de primer depósito sea un bono promocional en sala
# MAGIC en vez de un depósito genuino del jugador.

# COMMAND ----------

# Verificar si la tabla gold de depósitos online existe
gold_deposits_exists = False
try:
    gold_deposits_exists = spark.catalog.tableExists(TABLE_GOLD_DEPOSITS)
except Exception:
    gold_deposits_exists = False

if gold_deposits_exists:
    log.info(f"Gold deposits table {TABLE_GOLD_DEPOSITS} found - processing online deposits")
else:
    log.warning(f"Gold deposits table {TABLE_GOLD_DEPOSITS} does not exist yet - skipping Vista 5 (Online Deposits)")

# COMMAND ----------

# ====================================================================================
# Vista 5: Primer/Último Depósito Online
# Se ejecuta SOLO si la tabla gold existe.
#
# TODO - REVISIÓN DE MAPEO REQUERIDA:
# Los nombres de columna y los IDs de filtro (IdEstado, IdMedioDeposito, IdContacto,
# IdPartner, FechaCreacionLocalNatural, FechaCreacionUtc, Cantidad) corresponden al
# modelo BI del SSIS (Hechos.DepositosOnline / Dimensiones.Contacto).
# Verificar que en gold.facts_online_deposits los nombres y valores sean los mismos.
# Si difieren, actualizar las queries a continuación.
# ====================================================================================

if gold_deposits_exists:
    try:
        log.info("START - Creating Vista 5: Online Deposits (First + Last)")

        # ----------------------------------------------------------------------
        # ÚLTIMO DEPÓSITO ONLINE
        # Equivalencia SSIS: vCacheDimContacto_FechaUltimoDeposito
        # Lógica: MAX fecha de depósitos completados excluyendo ciertos medios de pago
        #
        # TODO: Verificar nombres de columnas contra esquema real de gold table.
        # Los nombres IdEstado, IdMedioDeposito, IdContacto, FechaCreacionLocalNatural
        # son los del modelo SSIS. Pueden llamarse diferente en la tabla gold de Databricks.
        # ----------------------------------------------------------------------
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW tmp_last_online_deposit AS
            SELECT
                c.contact_id AS customer_id,
                CAST(c.source_code AS INT) AS source_code,
                MAX(d.creation_date_local_natural) AS last_online_deposit_date
            FROM {TABLE_GOLD_DEPOSITS} d
            INNER JOIN {TABLE_DIM_CUSTOMER} c
                ON d.id_contact = c.id_customer
            WHERE d.id_status = 1                                -- Completado
            AND d.id_deposit_method NOT IN (1, 2, 6, 9, 10, 19)  -- Excluir medios específicos
            -- TODO: Verificar que estos IDs de IdMedioDeposito mapean correctamente.
            -- En SSIS: 1=?, 2=?, 6=Transferencia interna, 9=?, 10=Bono, 19=?
            -- Revisar contra la dimensión de medios de depósito real.
            AND c.deletion_date IS NULL
            GROUP BY c.contact_id, c.source_code
        """)

        # ----------------------------------------------------------------------
        # PRIMER DEPÓSITO ONLINE
        # Equivalencia SSIS: vCacheDimContacto_FechaPrimerDeposito
        # Lógica: MIN fecha de depósitos completados, con regla especial de bono sala pre-2016.
        #
        # REGLA DE NEGOCIO "BONO SALA PRE-2016" (activa en SSIS, se mantiene):
        # Antes de 2016 existían depósitos por punto de venta (IdMedioDeposito=4) que
        # eran en realidad bonos promocionales. Para detectarlos:
        #   1. Se calcula la cantidad media de depósitos tipo transferencia interna/bono
        #      (IdMedioDeposito IN (6,10)) con importe ≤ 30€, agrupada por partner.
        #   2. Si un depósito por punto de venta (IdMedioDeposito=4) anterior a 2016
        #      tiene un importe que, una vez restada esa cantidad media, queda ≤ 0,
        #      se descarta como primer depósito (es un bono, no un depósito genuino).
        # ----------------------------------------------------------------------
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW tmp_first_online_deposit AS

            WITH average_amount_cte  AS (
                -- Cantidad media de depósitos por transferencia interna y bono con importe <= 30€
                -- Agrupado por partner. Se usa para detectar bonos disfrazados de depósitos.
                SELECT
                    d.id_partner,
                    CAST(ROUND(AVG(d.amount), 0) AS INT) AS average_amount
                FROM {TABLE_GOLD_DEPOSITS} d
                WHERE d.id_status = 1                    -- Completado
                AND d.id_deposit_method IN (6, 10)        -- 6=Transferencia interna, 10=Bono
                AND d.amount <= 30.0
                GROUP BY d.id_partner
            ),
            first_pos_bonus AS (
                -- Primer depósito en punto de venta antes de 2016 por contacto+partner.
                -- Estos son candidatos a ser bonos promocionales disfrazados.
                SELECT
                    d.id_partner,
                    d.id_contact,
                    1 AS bonus_classification,
                    MIN(d.creation_date_utc) AS pos_bonus_transaction_date_utc
                FROM {TABLE_GOLD_DEPOSITS} d
                WHERE d.id_status = 1                    -- Completado
                AND d.id_deposit_method = 4               -- Transacción en punto de venta
                AND d.creation_date_utc < '2016-01-01'   -- Solo antes de 2016
                GROUP BY d.id_partner, d.id_contact
            )

            SELECT
                c.contact_id AS customer_id,
                CAST(c.source_code AS INT) AS source_code,
                MIN(
                    CASE
                        -- Si es un bono sala pre-2016 (importe - media <= 0): descartar
                        WHEN (d.amount - COALESCE(cm.average_amount, 0) <= 0)
                             AND COALESCE(pbs.bonus_classification , 0) = 1
                        THEN NULL
                        -- Si no, es un depósito legítimo
                        ELSE d.creation_date_local_natural 
                    END
                ) AS first_online_deposit_date
            FROM {TABLE_GOLD_DEPOSITS} d
            INNER JOIN {TABLE_DIM_CUSTOMER} c
                ON d.id_contact = c.id_customer
            LEFT JOIN average_amount_cte  cm
                ON d.id_partner = cm.id_partner
            LEFT JOIN first_pos_bonus pbs
                ON d.id_partner = pbs.id_partner
                AND d.id_contact = pbs.id_contact
                AND d.creation_date_utc = pbs.pos_bonus_transaction_date_utc
            WHERE d.id_status = 1                                -- Completado
            AND d.id_deposit_method NOT IN (1, 2, 6, 9, 10, 19)  -- Excluir medios específicos
            AND c.deletion_date IS NULL
            GROUP BY c.contact_id, c.source_code
        """)

        count_online_last = spark.sql("SELECT COUNT(*) as cnt FROM tmp_last_online_deposit").first().cnt
        count_online_first = spark.sql("SELECT COUNT(*) as cnt FROM tmp_first_online_deposit").first().cnt
        log.info(f"Vista 5: {count_online_last} contactos con último depósito online")
        log.info(f"Vista 5: {count_online_first} contactos con primer depósito online")

    except Exception as e:
        log.error(f"Error creating Vista 5 (Online Deposits): {e}")
        raise e
else:
    log.info("Vista 5 (Online Deposits): SKIPPED - Gold table does not exist yet")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista 6: Lookup de Timezone por nodo de cliente
# MAGIC
# MAGIC Cadena de cruce para obtener el timezone correcto de cada contacto:
# MAGIC
# MAGIC **Corrección vs SSIS:** El SSIS usaba `TimeZoneCode = 105` (España/CET) para TODOS
# MAGIC los contactos, incluyendo CABA (Argentina). Aquí cada contacto obtiene su timezone
# MAGIC real basado en su nodo → nodo raíz → país.

# COMMAND ----------

try:
    log.info("START - Creating Vista 6: Timezone Lookup (active_nodes → nodes_root_countries)")

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_timezone_lookup AS
        SELECT DISTINCT
            CAST(an.bgt_nodes_id AS STRING) AS customer_node_id,
            nrc.time_zone
        FROM {TABLE_ACTIVE_NODES} an
        INNER JOIN {TABLE_NODES_COUNTRIES_CAL} nrc
            ON an.node_root_bgt_id = nrc.node_root_bgt_id
            AND an.src_system_id = nrc.src_system_id
        WHERE nrc.time_zone IS NOT NULL
            AND an.is_test = false
    """)

    count_tz = spark.sql("SELECT COUNT(*) as cnt FROM tmp_timezone_lookup").first().cnt
    log.info(f"Vista 6: {count_tz} nodos con timezone lookup")

except Exception as e:
    log.error(f"Error creating Vista 6 (Timezone Lookup): {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vista Final: Consolidación de todas las fechas
# MAGIC
# MAGIC JOIN de todas las vistas de fechas con `dim_customer` para obtener el `id_customer`,
# MAGIC y con el timezone lookup para convertir fechas UTC → hora local.
# MAGIC
# MAGIC **Granularidad:** 1 fila por `source_code + customer_id` (misma que `dim_customer`).
# MAGIC El `id_customer` se trae de `dim_customer`.
# MAGIC
# MAGIC **Última Apuesta:** El JOIN se hace por `customer_id + id_system + customer_node_id`
# MAGIC (misma granularidad que el SSIS original) para que cada id_customer obtenga la
# MAGIC última apuesta de su sistema+nodo específico.

# COMMAND ----------

try:
    log.info("START - Creating Vista Final: Consolidated Customer Dates")

    # Construir las partes opcionales del SELECT y JOINs para Vista 5 (si gold existe)
    if gold_deposits_exists:
        # FechaCreacionLocalNatural ya es fecha local en el SSIS original.
        select_online_deposits = """
            ,fod.first_online_deposit_date AS first_online_deposit_local_date
            ,lod.last_online_deposit_date AS last_online_deposit_local_date
        """
        join_online_deposits = f"""
            LEFT JOIN tmp_first_online_deposit fod
                ON bc.customer_id = fod.customer_id
                AND bc.source_code = fod.source_code

            LEFT JOIN tmp_last_online_deposit lod
                ON bc.customer_id = lod.customer_id
                AND bc.source_code = lod.source_code
        """
        union_online_deposits = """
            UNION
            SELECT DISTINCT customer_id, source_code FROM tmp_first_online_deposit
            UNION
            SELECT DISTINCT customer_id, source_code FROM tmp_last_online_deposit
        """
        greatest_online = """,COALESCE(lod.last_online_deposit_date, CAST('1900-01-01' AS TIMESTAMP))"""
    else:
        select_online_deposits = ""
        join_online_deposits = ""
        union_online_deposits = ""
        greatest_online = ""

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_customer_dates_final AS

        WITH base_contacts AS (
            -- Unión de todos los contactos que tienen al menos una fecha
            SELECT DISTINCT customer_id, source_code FROM tmp_login_dates
            UNION
            SELECT DISTINCT customer_id, source_code FROM tmp_last_bet
            UNION
            SELECT DISTINCT customer_id, source_code FROM tmp_last_hall_deposit
            UNION
            SELECT DISTINCT customer_id, source_code FROM tmp_last_hall_collection
            {union_online_deposits}
        )

        SELECT
            -- Identificadores (traídos de dim_customer)
            dc.id_customer,
            CAST(bc.source_code AS STRING) AS source_code,
            bc.customer_id,

            -- ============================================================
            -- FECHAS UTC (valores originales sin conversión)
            -- ============================================================
            l.first_login_utc_date,
            l.last_login_utc_date,
            b.last_bet_utc_date,
            hd.last_hall_deposit_utc_date,
            hc.last_hall_collection_utc_date
            {select_online_deposits}

            -- ============================================================
            -- FECHAS LOCALES (convertidas según timezone del nodo/sistema)
            -- Usa from_utc_timestamp con el timezone obtenido de:
            --   active_nodes_bgt (nodo hoja) → nodes_root_countries_calendar (nodo raíz → país)
            -- Default a 'UTC' si no se encuentra timezone (para no perder datos)
            -- ============================================================
            ,from_utc_timestamp(l.first_login_utc_date, COALESCE(tz.time_zone, '{DEFAULT_TIMEZONE}')) AS first_login_local_date
            ,from_utc_timestamp(l.last_login_utc_date, COALESCE(tz.time_zone, '{DEFAULT_TIMEZONE}')) AS last_login_local_date
            ,from_utc_timestamp(b.last_bet_utc_date, COALESCE(tz.time_zone, '{DEFAULT_TIMEZONE}')) AS last_bet_local_date
            ,from_utc_timestamp(hd.last_hall_deposit_utc_date, COALESCE(tz.time_zone, '{DEFAULT_TIMEZONE}')) AS last_hall_deposit_local_date
            ,from_utc_timestamp(hc.last_hall_collection_utc_date, COALESCE(tz.time_zone, '{DEFAULT_TIMEZONE}')) AS last_hall_collection_local_date

            -- Timezone aplicado (para auditoría/debug)
            ,COALESCE(tz.time_zone, '{DEFAULT_TIMEZONE}') AS applied_time_zone

            -- Campo para tracking de checkpoint: max fecha de todas las fuentes
            ,GREATEST(
                COALESCE(l.last_login_utc_date, CAST('1900-01-01' AS TIMESTAMP)),
                COALESCE(b.last_bet_utc_date, CAST('1900-01-01' AS TIMESTAMP)),
                COALESCE(hd.last_hall_deposit_utc_date, CAST('1900-01-01' AS TIMESTAMP)),
                COALESCE(hc.last_hall_collection_utc_date, CAST('1900-01-01' AS TIMESTAMP))
                {greatest_online}
            ) AS max_checkpoint_date

        FROM base_contacts bc

        -- JOIN con dim_customer para obtener id_customer y customer_node_id (para timezone)
        INNER JOIN {TABLE_DIM_CUSTOMER} dc
            ON bc.customer_id = dc.contact_id
            AND CAST(bc.source_code AS STRING) = dc.source_code
            AND dc.deletion_date IS NULL

        -- LEFT JOINs con cada vista de fechas
        LEFT JOIN tmp_login_dates l
            ON bc.customer_id = l.customer_id
            AND bc.source_code = l.source_code

        -- Última apuesta: JOIN por customer_id + id_system + customer_node_id
        -- (misma granularidad que el SSIS original, para obtener la última apuesta
        -- del sistema+nodo específico del contacto en dim_customer)
        LEFT JOIN tmp_last_bet b
            ON bc.customer_id = b.customer_id
            AND bc.source_code = b.source_code
            AND dc.id_system = b.id_system
            AND dc.customer_node_id = b.customer_node_id

        LEFT JOIN tmp_last_hall_deposit hd
            ON bc.customer_id = hd.customer_id
            AND bc.source_code = hd.source_code

        LEFT JOIN tmp_last_hall_collection hc
            ON bc.customer_id = hc.customer_id
            AND bc.source_code = hc.source_code

        {join_online_deposits}

        -- Lookup de timezone: customer_node_id → active_nodes_bgt → nodes_root_countries_calendar
        LEFT JOIN tmp_timezone_lookup tz
            ON dc.customer_node_id = tz.customer_node_id
    """)

    count_final = spark.sql("SELECT COUNT(*) as cnt FROM tmp_customer_dates_final").first().cnt
    log.info(f"Vista Final: {count_final} registros de fechas consolidados")

except Exception as e:
    log.error(f"Error creating Vista Final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read final data

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM tmp_customer_dates_final")

    df_source = spark.sql("SELECT * FROM tmp_customer_dates_final")

    # Obtener el máximo checkpoint_date para actualizar el checkpoint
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
# MAGIC ### Add audit columns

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
# MAGIC ### Create destination table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME}")

    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)

    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN CREATED OR ALREADY EXISTS")

except Exception as e:
    log.error(f"ERROR CREATING TABLE {DST_FULL_TABLE_NAME}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write destination table (MERGE)

# COMMAND ----------

try:
    if record_count == 0:
        log.info(f"NO DATA TO WRITE IN TABLE {DST_FULL_TABLE_NAME}")
    else:
        log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark,
            DST_FULL_TABLE_NAME,
            df_source,
            LST_KEY
        )

        log.info(f"Successfully merged {record_count} records")
        log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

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

        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_CDRID_LOGIN_TRACE},{TABLE_CDRID_BETTING},{TABLE_CDRID_TRANSACTION},{TABLE_CABA_LOGIN_TRACE},{TABLE_CABA_BETTING},{TABLE_CABA_TRANSACTION}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=max_checkpoint_date,
            column_name_data_date="CreatedOn (login/betting/transaction)",
            load_type=MODE,
            type_key=f"Fechas agregadas MIN/MAX desde historial completo - DAYS_BACK={DAYS_BACK}"
        )

        log.info(f"FINISH REGISTER CHECKPOINT - Last checkpoint date: {max_checkpoint_date}")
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

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS tmp_login_dates")
    spark.sql("DROP VIEW IF EXISTS tmp_last_bet")
    spark.sql("DROP VIEW IF EXISTS tmp_last_hall_deposit")
    spark.sql("DROP VIEW IF EXISTS tmp_last_hall_collection")
    if gold_deposits_exists:
        spark.sql("DROP VIEW IF EXISTS tmp_first_online_deposit")
        spark.sql("DROP VIEW IF EXISTS tmp_last_online_deposit")
    spark.sql("DROP VIEW IF EXISTS tmp_timezone_lookup")
    spark.sql("DROP VIEW IF EXISTS tmp_customer_dates_final")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Resumen final
log.info("=" * 50)
log.info("PROCESS SUMMARY")
log.info("=" * 50)
log.info(f"Destination table: {DST_FULL_TABLE_NAME}")
log.info(f"Total records processed: {record_count}")
log.info(f"Max checkpoint date: {max_checkpoint_date}")
log.info(f"Gold deposits table available: {gold_deposits_exists}")
log.info(f"Process completed successfully")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


