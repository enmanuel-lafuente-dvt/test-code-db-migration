# Databricks notebook source
# MAGIC %md
# MAGIC ### Depósitos Playtech MX - Proceso Incremental
# MAGIC
# MAGIC Migración del proceso SSIS a Databricks.
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - playerpayments: depósitos base
# MAGIC - playerpaymentadjustments: ajustes (C/CB/R)
# MAGIC - transactions (middleware): ShopNode, TerminalNode, CardNode
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Setup y checkpoint
# MAGIC 2. Vistas auxiliares (sistema, device labels, traducción medios)
# MAGIC 3. Cache middleware (ShopNode, TerminalNode, CardNode)
# MAGIC 4. CTEs de depósitos base + ajustes
# MAGIC 5. UNION con joins a:
# MAGIC    - Nodos activos
# MAGIC    - Middleware cache
# MAGIC    - 8 dimensiones DWH (Contacto, Sala, Socio, Terminal, Tarjeta, Medio, Estado, Dispositivo)
# MAGIC 6. Lógica "Asignar Sala" (prioriza punto venta sobre contacto)
# MAGIC 7. Merge a playtech_depositos
# MAGIC
# MAGIC **Destino:** silver_staging.etl.aux_fact_deposits_playtech

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

dbutils.widgets.text("MODE", "Incremental")  # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")         # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS
dbutils.widgets.text("DATE_FIN", "")         # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE={MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# === TABLAS ORIGEN PLAYTECH (Unity Catalog) ===
TABLE_PLAYERPAYMENTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.playerpayments"
TABLE_PLAYERPAYMENTADJ = f"{CATALOG_PREFIX}silver_playtech.coderemex.playerpaymentadjustments"
TABLE_PAYMENTMETHODS = f"{CATALOG_PREFIX}silver_playtech.coderemex.paymentmethods"
TABLE_PLAYERACCOUNTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.playeraccounts"
TABLE_PLAYER_ACCOUNT = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_account"
TABLE_DEVICECONTEXTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.devicecontexts"
TABLE_TRANSACTIONS = f"{CATALOG_PREFIX}silver_playtech.coderemex.transactions"

# === TABLAS AUXILIARES ===
TABLE_PM_TRANSLATION = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_payment_method_mapping_mx"
TABLE_NODOS_ACTIVOS = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"
TABLE_TRANSACTIONS_MW = f"{CATALOG_PREFIX}silver_dynamics.codereid_playtechmx.transactions"

# === DIMENSIONES DWH (Lookups para IDs surrogate) ===
TABLE_DIM_CONTACTO = f"{CATALOG_PREFIX}gold_products.online.dim_customer"
TABLE_DIM_SALA = f"{CATALOG_PREFIX}gold_products.corporate.dim_hall" 
TABLE_DIM_SOCIEDAD = f"{CATALOG_PREFIX}gold_products.sportbook.dim_partnership" 
TABLE_DIM_TERMINAL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_terminals"
TABLE_DIM_TARJETA = f"{CATALOG_PREFIX}gold_products.sportbook.dim_customercard"
TABLE_DIM_MEDIO = f"{CATALOG_PREFIX}gold_products.online.dim_deposit_method"
TABLE_DIM_ESTADO = f"{CATALOG_PREFIX}gold_products.online.dim_transaction_status"
TABLE_DIM_DISPOSITIVO_ONLINE = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"

# Destino
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_deposits_playtech"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves merge
LST_KEY = ["id_deposit"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_CHECKPOINT = "load_checkpoint"

# Constantes
COD_SISTEMA = 'MX_PLAYTECH'
SOURCE_CODE = 6              # Playtech MX
CONTACT_SOURCE_CODE = 2      # CodereId
COD_PROVEEDOR_DINERO = -2    # Playtech

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y rango de fechas

# COMMAND ----------

try:
    functions_delta.create_checkpoint_table_if_not_exists(spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT)

    if MODE == 'Incremental':
        last_cp = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' AND table_name = '{DST_TABLE}'
        """).first().last_data_date
        START_DATE = str(last_cp)

        # Máxima fecha entre ambas fuentes (payments y adjustments)
        END_DATE = spark.sql(f"""
            WITH max_dates AS (
                SELECT MAX(GREATEST(CAST(SYNCDATE AS TIMESTAMP), CAST(REQUESTDATE AS TIMESTAMP))) AS mx
                FROM {TABLE_PLAYERPAYMENTS}
                WHERE TYPE = 'deposit' AND GREATEST(CAST(SYNCDATE AS TIMESTAMP), CAST(REQUESTDATE AS TIMESTAMP)) >= '{START_DATE}'
                UNION ALL
                SELECT MAX(GREATEST(CAST(tb.SYNCDATE AS TIMESTAMP), CAST(ppa.CREATEDATE AS TIMESTAMP))) AS mx
                FROM {TABLE_PLAYERPAYMENTADJ} ppa
                JOIN {TABLE_PLAYERPAYMENTS} tb ON ppa.PLAYERPAYMENTCODE = tb.CODE
                WHERE tb.TYPE = 'deposit' AND GREATEST(CAST(tb.SYNCDATE AS TIMESTAMP), CAST(ppa.CREATEDATE AS TIMESTAMP)) >= '{START_DATE}'
            )
            SELECT MAX(mx) AS max_date FROM max_dates
        """).first().max_date
        END_DATE = str(END_DATE) if END_DATE else datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    elif MODE == 'ByDate':
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10: ini += " 00:00:00"
        if fin and len(fin) == 10: fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        START_DATE = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        END_DATE = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        if START_DATE > END_DATE:
            raise ValueError("START_DATE > END_DATE")
    else:  # Full
        START_DATE = '2021-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Rango de proceso: {START_DATE} -> {END_DATE}")
except Exception as ex:
    log.error(f"ERROR checkpoint/rango fechas: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vistas auxiliares

# COMMAND ----------

# Del SSIS: vistas de sistema, dispositivos y traducción medios

try:
    log.info("Creando vistas auxiliares")
    
    # id_system por código
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sistema AS
        SELECT MAX(src_system_id) AS id_system
        FROM {TABLE_SYSTEM_ROOT}
        WHERE src_system_cd = '{COD_SISTEMA}'
    """)

    # Transactions (opcional) - puede no existir
    if spark.catalog.tableExists(TABLE_TRANSACTIONS):
        spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW v_transactions AS SELECT PlaytechCode, PaymentMethod FROM {TABLE_TRANSACTIONS}")
        log.info(f"Vista transactions creada")
    else:
        spark.sql("CREATE OR REPLACE TEMPORARY VIEW v_transactions AS SELECT CAST(NULL AS STRING) PlaytechCode, CAST(NULL AS STRING) PaymentMethod WHERE 1=0")
        log.info(f"Tabla transactions no encontrada - vista vacía creada")

    # Traducción de payment methods (opcional)
    if spark.catalog.tableExists(TABLE_PM_TRANSLATION):
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_pm_trad AS
            SELECT 
                CAST(cdrid_payment_method_id AS INT) AS PaymentMethodCodePlaytech,
                CAST(cdrid_payment_method_code AS INT) AS PaymentMethodCodeCdrid,
                CAST(cdrid_payment_method AS INT) AS PaymentMethodSourceCodeCdrid
            FROM {TABLE_PM_TRANSLATION}
        """)
        log.info(f"Vista traducción PM creada")
    else:
        spark.sql("""
            CREATE OR REPLACE TEMPORARY VIEW v_pm_trad AS
            SELECT CAST(NULL AS INT) PaymentMethodCodePlaytech,
                   CAST(NULL AS INT) PaymentMethodCodeCdrid,
                   CAST(NULL AS INT) PaymentMethodSourceCodeCdrid
            WHERE 1=0
        """)
        log.info(f"Tabla traducción PM no encontrada - vista vacía creada")

    # Clasificación dispositivos por hardware type
    # Prioridad: PRIMARYHARDWARETYPE > DEVICETYPE > OSNAME
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_device_label AS
        SELECT 
            devicecontextcode,
            COALESCE(
                CASE PRIMARYHARDWARETYPE
                    WHEN 'Desktop' THEN 'Desktop'
                    WHEN 'Mobile Phone' THEN 'Mobile'
                    WHEN 'Tablet' THEN 'Tablet'
                    WHEN 'TV' THEN 'Smart-TV'
                    WHEN 'Wristwatch' THEN 'Mobile'
                    WHEN 'Digital Home Assistant' THEN 'Tablet'
                    WHEN 'Vehicle Multimedia System' THEN 'Tablet'
                    WHEN 'Data Collection Terminal' THEN 'Mobile'
                    WHEN 'Games Console' THEN 'Smart-TV'
                    WHEN 'VR Headset' THEN 'Smart-TV'
                    WHEN 'Set Top Box' THEN 'Smart-TV'
                    WHEN 'Media Player' THEN 'Tablet'
                END,
                CASE 
                    WHEN LOWER(DEVICETYPE) LIKE '%desktop%' THEN 'Desktop'
                    WHEN LOWER(DEVICETYPE) LIKE '%tablet%' OR LOWER(DEVICETYPE) LIKE '%ipad%' OR LOWER(DEVICETYPE) LIKE '%note%' THEN 'Tablet'
                    WHEN LOWER(DEVICETYPE) LIKE '%tv%' THEN 'Smart-TV'
                    WHEN LOWER(DEVICETYPE) LIKE '%native%' THEN 'Native'
                    WHEN LOWER(DEVICETYPE) LIKE '%mobile%' OR LOWER(DEVICETYPE) LIKE '%iphone%' OR LOWER(DEVICETYPE) LIKE '%blackberry%' OR LOWER(DEVICETYPE) LIKE '%galaxy_s%' THEN 'Mobile'
                END,
                CASE 
                    WHEN LOWER(OSNAME) LIKE '%windows%' OR LOWER(OSNAME) LIKE '%mac%' OR LOWER(OSNAME) LIKE '%os x%' OR LOWER(OSNAME) LIKE '%linux%' THEN 'Desktop'
                    WHEN LOWER(OSNAME) LIKE '%ios%' OR LOWER(OSNAME) LIKE '%android%' OR LOWER(OSNAME) LIKE '%rim%' THEN 'Mobile'
                END,
                'Desconocido'
            ) AS online_device
        FROM {TABLE_DEVICECONTEXTS}
    """)

    log.info("Vistas auxiliares listas")
except Exception as e:
    log.error(f"ERROR creando vistas auxiliares: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache Middleware

# COMMAND ----------

# Del SSIS: Cache Trans-Middleware
# Extrae datos de middleware (ShopNode, TerminalNode, CardNode) para lookup

try:
    log.info("Creando caché de middleware")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_middleware_cache AS
        SELECT
            Id,
            CAST(BarCode AS STRING) AS cdrid_code,
            CAST(ShopNode AS INT) AS shop_node,
            CAST(TerminalNode AS INT) AS terminal_node,
            CAST(CardNode AS INT) AS card_node
        FROM {TABLE_TRANSACTIONS_MW}
        WHERE TransactionType = 'Deposit'
            AND (
                (CreationDate >= '{START_DATE}' AND CreationDate <= '{END_DATE}')
                OR (ConfirmDate >= '{START_DATE}' AND ConfirmDate <= '{END_DATE}')
            )
    """)
    
    cnt_mw = spark.sql("SELECT COUNT(*) cnt FROM v_middleware_cache").first().cnt
    log.info(f"Cache middleware: {cnt_mw} registros")
    
except Exception as e:
    log.error(f"ERROR creando cache middleware: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Deduplicar nodos

# COMMAND ----------

try:
    # Verificar duplicados por CustCasinoId
    dup_count = spark.sql(f"""
        SELECT COUNT(*) cnt FROM (
            SELECT cust_casino_id
            FROM {TABLE_NODOS_ACTIVOS}
            GROUP BY cust_casino_id
            HAVING COUNT(*) > 1
        ) d
    """).first().cnt

    if dup_count and dup_count > 0:
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_nodos_unique AS
            SELECT * FROM (
                SELECT 
                    *,
                    ROW_NUMBER() OVER (PARTITION BY CustCasinoId ORDER BY id_contact_node DESC) rn
                FROM {TABLE_NODOS_ACTIVOS}
            ) WHERE rn = 1
        """)
        NODOS_VIEW = "v_nodos_unique"
    else:
        NODOS_VIEW = TABLE_NODOS_ACTIVOS

    log.info(f"Vista de nodos: {NODOS_VIEW}")
except Exception as e:
    log.warning(f"No se pudo verificar/deduplicar nodos: {e}")
    NODOS_VIEW = TABLE_NODOS_ACTIVOS

# COMMAND ----------

# MAGIC %md
# MAGIC ### CTEs: depósitos base y ajustes

# COMMAND ----------

# Del SSIS: depósitos base (playerpayments) y ajustes (playerpaymentadjustments)
# Calcula saldos con CTE pos (último balance antes del depósito)

try:
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_depositos_base AS
        WITH pos AS (
            SELECT deposit_code, BALANCE
            FROM (
                SELECT 
                    tb.CODE AS deposit_code,
                    pa.BALANCE,
                    ROW_NUMBER() OVER (PARTITION BY tb.CODE ORDER BY pa.LASTACTIONDATE ASC) rn
                FROM {TABLE_PLAYERPAYMENTS} tb
                JOIN {TABLE_PLAYERACCOUNTS} pa
                    ON pa.PLAYERCODE = tb.PLAYERCODE
                   AND pa.ACCOUNTTYPECODE = 63
                   AND pa.LASTACTIONDATE >= tb.ACCEPTDATE
                WHERE tb.TYPE = 'deposit'
            ) x WHERE rn = 1
        )
        SELECT 
            tb.PLAYERCODE AS cust_casino_id,
            pa.CASINOCODE AS casino_code,
            tb.CODE AS deposit_id,
            'FALTA CAMPO' as id_deposit_dyn,
            CAST(tb.REQUESTDATE AS TIMESTAMP) AS creation_date_utc,
            CAST(tb.SYNCDATE AS TIMESTAMP) AS modification_date_utc,
            CAST(tb.ACCEPTDATE AS TIMESTAMP) AS confirmation_date_utc,
            -- Regla medio: si Tarjeta o TarjetaNominativaDP → 274, sino código del método
            CASE WHEN tb.SUBMETHOD = 'Tarjeta' OR t.PaymentMethod = 'TarjetaNominativaDP' THEN 274 ELSE CAST(met.CODE AS INT) END AS deposit_method_code,
            dl.online_device,
            tb.PAYPALTRANID AS middleware_transaction_id,
            tb.AMOUNT AS amount,
            COALESCE(pos.BALANCE, 0.0) AS initial_balance,
            COALESCE(pos.BALANCE, 0.0) + tb.AMOUNT AS final_balance,
            tb.STATUS AS playtech_status,
            CAST(tb.EXTRAMERCHANTINFO AS STRING) AS deposit_comment
        FROM {TABLE_PLAYERPAYMENTS} tb
        JOIN {TABLE_PAYMENTMETHODS} met ON met.METHOD = tb.METHOD
        LEFT JOIN v_transactions t ON CAST(tb.CODE AS STRING) = t.PlaytechCode
        LEFT JOIN pos ON pos.deposit_code = tb.CODE
        JOIN {TABLE_PLAYER_ACCOUNT} pa ON pa.CODE = tb.PLAYERCODE
        LEFT JOIN (
            SELECT dc.devicecontextcode, dl.online_device
            FROM {TABLE_DEVICECONTEXTS} dc
            LEFT JOIN v_device_label dl ON dl.devicecontextcode = dc.devicecontextcode
        ) dl ON tb.devicecontextcode = dl.devicecontextcode
        WHERE tb.TYPE = 'deposit'
    """)

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_depositos_ajustes AS
        WITH pos AS (
            SELECT deposit_code, BALANCE
            FROM (
                SELECT 
                    tb.CODE AS deposit_code,
                    pa.BALANCE,
                    ROW_NUMBER() OVER (PARTITION BY tb.CODE ORDER BY pa.LASTACTIONDATE ASC) rn
                FROM {TABLE_PLAYERPAYMENTS} tb
                JOIN {TABLE_PLAYERACCOUNTS} pa
                    ON pa.PLAYERCODE = tb.PLAYERCODE
                   AND pa.ACCOUNTTYPECODE = 63
                   AND pa.LASTACTIONDATE >= tb.ACCEPTDATE
                WHERE tb.TYPE = 'deposit'
            ) x WHERE rn = 1
        )
        SELECT 
            ppa.PLAYERCODE AS cust_casino_id,
            pa.CASINOCODE AS casino_code,
            ppa.CODE AS deposit_id,
            ppa.PAYMENT_ADJUSTMENT_STG_ID AS id_deposit_dyn,
            CAST(ppa.CREATEDATE AS TIMESTAMP) AS creation_date_utc,
            CAST(tb.SYNCDATE AS TIMESTAMP) AS modification_date_utc,
            CAST(ppa.CREATEDATE AS TIMESTAMP) AS confirmation_date_utc,
            -- Código medio según tipo ajuste: C=-5, CB=-6, R=-7
            CASE WHEN ppa.TYPE = 'C' THEN -5 WHEN ppa.TYPE = 'CB' THEN -6 ELSE -7 END AS deposit_method_code,
            dl.online_device,
            tb.PAYPALTRANID AS middleware_transaction_id,
            ppa.AMOUNT AS amount,
            CAST(0.0 AS DOUBLE) AS initial_balance,
            (CASE WHEN ppa.DIRECTION = 'C' THEN -1 ELSE 1 END) * ppa.AMOUNT AS final_balance,
            'approved' AS playtech_status,
            CAST(
                CONCAT(
                    'Deposit ',
                    CASE 
                        WHEN ppa.TYPE = 'C' THEN CASE WHEN ppa.balanceamount <> 0.00 THEN ' credit with player balance change' ELSE ' credit, no balance change' END
                        WHEN ppa.TYPE = 'CB' THEN CASE WHEN ppa.balanceamount <> 0.00 THEN ' chargeback with player balance change' ELSE ' chargeback, no balance change' END
                        ELSE 'Return'
                    END
                ) AS STRING
            ) AS deposit_comment,

            -- Transacción origen
            CAST(tb.CODE AS STRING) AS external_transaction_id,
            CAST(ppa.PLAYERPAYMENTCODE AS STRING) AS transaction_ref,
        --    'FALTA CAMPO' AS id_original_transaction_dyn,
            CAST(CASE WHEN tb.TYPE = 'deposit' THEN 754310000 ELSE 754310001 END AS INT) AS original_transaction_type_code,
            CASE WHEN tb.SUBMETHOD = 'Tarjeta' THEN 274 ELSE CAST(met.CODE AS INT) END AS original_transaction_method,
            CAST(tb.AMOUNT AS DECIMAL(23,6)) AS original_transaction_amount,
            COALESCE(pos.BALANCE, 0.0) AS original_initial_balance,
            COALESCE(pos.BALANCE, 0.0) + tb.AMOUNT AS original_final_balance,
            CAST(NULL AS STRING) AS original_transaction_ref
        FROM {TABLE_PLAYERPAYMENTADJ} ppa
        JOIN {TABLE_PLAYERPAYMENTS} tb ON ppa.PLAYERPAYMENTCODE = tb.CODE
        JOIN {TABLE_PAYMENTMETHODS} met ON met.METHOD = tb.METHOD
        JOIN {TABLE_PLAYER_ACCOUNT} pa ON pa.CODE = tb.PLAYERCODE
        LEFT JOIN pos ON pos.deposit_code = tb.CODE
        LEFT JOIN (
            SELECT dc.devicecontextcode, dl.online_device
            FROM {TABLE_DEVICECONTEXTS} dc
            LEFT JOIN v_device_label dl ON dl.devicecontextcode = dc.devicecontextcode
        ) dl ON tb.devicecontextcode = dl.devicecontextcode
        WHERE ppa.DIRECTION = 'C' AND tb.TYPE = 'deposit'
    """)

    log.info("CTEs de depósitos creadas")
    cnt = spark.sql("SELECT COUNT(*) cnt FROM v_depositos_base").first().cnt
    log.info(f"Vista final: {cnt} registros")
    cnt_2 = spark.sql("SELECT COUNT(*) cnt_2 FROM v_depositos_ajustes").first().cnt_2
    log.info(f"Vista final: {cnt_2} registros")
except Exception as e:
    log.error(f"ERROR creando CTEs: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION final con join a nodos

# COMMAND ----------

try:
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_playtech_depositos AS
        WITH sistema AS (SELECT id_system FROM v_sistema),
        base_union AS (
            SELECT 
                CAST(d.deposit_id AS STRING) AS id_deposit,
                {SOURCE_CODE} AS source_code,
                d.deposit_id,
                COALESCE(CAST(d.id_deposit_dyn AS STRING), '00000000-0000-0000-0000-000000000000') AS id_deposit_dyn,
                TRY_CAST(d.middleware_transaction_id AS STRING) AS middleware_transaction_id,
                d.creation_date_utc,
                d.modification_date_utc,
                d.confirmation_date_utc,
            
                
                -- Del SSIS: fechas locales (sin timezone conversion)
                CAST(NULL AS TIMESTAMP) AS creation_date_local_business_day,
                CAST(NULL AS TIMESTAMP) AS creation_date_local_natural,
                CAST(NULL AS TIMESTAMP) AS modification_date_local_business_day,
                CAST(NULL AS TIMESTAMP) AS modification_date_local_natural,
                CAST(NULL AS TIMESTAMP) AS confirmation_date_local_business_day,
                CAST(NULL AS TIMESTAMP) AS confirmation_date_local_natural,

                -- Del SSIS: Lookup Contacto - IDs del contacto y sala inicial
                COALESCE(cnt.id_customer, 0) AS id_contact,
                COALESCE(CAST(cnt.contact_dyn_id AS STRING), '00000000-0000-0000-0000-000000000000') AS id_contact_dyn,
                CASE WHEN n.customer_cdrid IS NOT NULL THEN CAST(n.customer_cdrid AS STRING) ELSE CAST(d.cust_casino_id AS STRING) END AS contact_id,
                CASE WHEN n.customer_cdrid IS NOT NULL THEN {CONTACT_SOURCE_CODE} ELSE {SOURCE_CODE} END AS contact_source_code,
                n.customer_node_id AS id_contact_node,
                n.customer_system_id AS id_contact_system,
                CAST((SELECT id_system FROM sistema) AS INT) AS id_system,
                COALESCE(cnt.id_license, 0) AS id_partner,
                {SOURCE_CODE} AS id_provider,

                -- Del SSIS: Trans-Middleware - datos de middleware (ShopNode, TerminalNode, CardNode)
                COALESCE(mw.shop_node, 0) AS shop_node,
                COALESCE(mw.terminal_node, 0) AS terminal_node,
                COALESCE(mw.card_node, 0) AS card_node,

                -- Del SSIS: Asignar Sala - prioriza sala PV sobre sala contacto
                COALESCE(sala_pv.id_hall, cnt.id_hall, 0) AS id_hall,
                
                -- Del SSIS: Lookup Sala - IDs de la sala final
                COALESCE(sala_final.id_partnership, 0) AS id_partnership,
                COALESCE(sala_final.id_geography, 0) AS id_geography,
                
                -- Del SSIS: Lookup Socio
                COALESCE(soc.id_thirdparties, 0) AS id_license,
                
                -- Del SSIS: Lookup Terminal-PV
                COALESCE(ter.id_terminal, 0) AS id_terminal,
                
                -- Del SSIS: Lookup Tarjeta
                COALESCE(tar.id_customercard, 0) AS id_card,

                -- Medio traducido cuando existe
                COALESCE(pm.PaymentMethodCodeCdrid, d.deposit_method_code) AS deposit_method_code,
                COALESCE(pm.PaymentMethodSourceCodeCdrid, {SOURCE_CODE}) AS deposit_method_source_code,
                
                -- Del SSIS: Lookup Medio Deposito
                COALESCE(dim_medio.id_deposit_method, 0) AS id_deposit_method,
                
                -- Del SSIS: Lookup Estado
                COALESCE(dim_estado.id_transaction_status, 0) AS id_status,

                -- Del SSIS: Lookup Dispositivo Online
                COALESCE(dim_disp.id_online_device, 0) AS id_online_device,
                --d.online_device,
                
                CAST(d.deposit_id AS STRING) AS cdrid_code,
                d.amount,
                d.initial_balance,
                d.final_balance,
                d.playtech_status,
                CAST(NULL AS STRING) AS bank_account,
                CAST(NULL AS STRING) AS account_owner,
                d.deposit_comment,
                CAST(NULL AS STRING) AS bonus_desc,

                -- Transacción origen (nula para base)
                CAST(NULL AS STRING) AS external_transaction_id,
                CAST(NULL AS STRING) AS transaction_ref,
                CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS id_original_transaction_dyn,
                CAST(NULL AS INT) AS original_transaction_type_code,
                CAST(NULL AS INT) AS original_transaction_method,
                CAST(NULL AS DECIMAL(23,6)) AS original_transaction_amount,
                CAST(NULL AS DECIMAL(23,6)) AS original_initial_balance,
                CAST(NULL AS DECIMAL(23,6)) AS original_final_balance,
                CAST(NULL AS STRING) AS original_transaction_ref,

                {COD_PROVEEDOR_DINERO} AS payment_provider_code,
                CAST(0.0 AS DOUBLE) AS tax,
                d.amount AS net_amount,
                CAST(NULL AS INT) AS fixed_fee,
                CAST(NULL AS INT) AS percentage_fee,

                GREATEST(d.modification_date_utc, d.creation_date_utc) AS filter_date
                
            FROM v_depositos_base d
            LEFT JOIN v_pm_trad pm ON d.deposit_method_code = pm.PaymentMethodCodePlaytech
            JOIN {NODOS_VIEW} n ON d.cust_casino_id = n.cust_casino_id
            
            -- Del SSIS: Trans-Middleware - trae ShopNode, TerminalNode, CardNode
            LEFT JOIN v_middleware_cache mw
                ON CAST(d.deposit_id AS STRING) = mw.cdrid_code
            
            -- Del SSIS: Lookup Contacto - trae id_contact e id_hall del jugador
            LEFT JOIN {TABLE_DIM_CONTACTO} cnt
                ON n.customer_node_id = cnt.contact_node_id
                AND (SELECT id_system FROM sistema) = cnt.id_system
            
            -- Del SSIS: LKP Sala PV - sala física para punto de venta
            LEFT JOIN {TABLE_DIM_SALA} sala_pv
                ON mw.shop_node = sala_pv.hall_node_id
                AND sala_pv.hall_type = 'PuntoVenta'
            
            -- Del SSIS: Lookup Sala - usando id_hall final (prioriza PV sobre contacto)
            LEFT JOIN {TABLE_DIM_SALA} sala_final
                ON COALESCE(sala_pv.src_hall_id, cnt.id_hall) = sala_final.id_hall
            
            -- Del SSIS: Lookup Socio
            LEFT JOIN {TABLE_DIM_SOCIEDAD} soc
                ON sala_final.id_partnership = soc.id_partnership
            
            -- Del SSIS: Lookup Terminal-PV
            LEFT JOIN {TABLE_DIM_TERMINAL} ter
                ON mw.terminal_node = ter.terminal_node_id
                AND ter.id_terminal = 3
                AND ter.id_license IN (21, 7)
            
            -- Del SSIS: Lookup Tarjeta
            LEFT JOIN {TABLE_DIM_TARJETA} tar
                ON mw.card_node = tar.customercard_node_id
                AND tar.id_system = 3
                AND tar.id_license  IN (21, 7)
            
            -- Del SSIS: Lookup Medio Deposito
            LEFT JOIN {TABLE_DIM_MEDIO} dim_medio
                ON d.deposit_method_code = dim_medio.deposit_method
                AND {SOURCE_CODE} = dim_medio.source_code
            
            -- Del SSIS: Lookup Estado
            LEFT JOIN {TABLE_DIM_ESTADO} dim_estado
                ON d.playtech_status = dim_estado.cod_playtech_status
            
            -- Del SSIS: Lookup Dispositivo Online
            LEFT JOIN {TABLE_DIM_DISPOSITIVO_ONLINE} dim_disp
                ON d.online_device = dim_disp.online_device

            UNION ALL

            SELECT 
                CAST(a.deposit_id AS STRING) AS id_deposit,
                {SOURCE_CODE} AS source_code,
                a.deposit_id,
                COALESCE(CAST(a.id_deposit_dyn AS STRING), '00000000-0000-0000-0000-000000000000') AS deposit_dyn_id,
                TRY_CAST(a.external_transaction_id AS STRING) AS middleware_transaction_id,
                -- a.FechaCreacionUtc,
                -- a.FechaModificacionUtc,
                -- a.FechaConfirmacionUtc,
                a.creation_date_utc,
                a.modification_date_utc,
                a.confirmation_date_utc,
                
                -- Del SSIS: fechas locales (sin timezone conversion)
                CAST(NULL AS TIMESTAMP) AS creation_date_local_business_day,
                CAST(NULL AS TIMESTAMP) AS creation_date_local_natural,
                CAST(NULL AS TIMESTAMP) AS modification_date_local_business_day,
                CAST(NULL AS TIMESTAMP) AS modification_date_local_natural,
                CAST(NULL AS TIMESTAMP) AS confirmation_date_local_business_day,
                CAST(NULL AS TIMESTAMP) AS confirmation_date_local_natural,

                -- Del SSIS: Lookup Contacto - IDs del contacto y sala inicial
                COALESCE(cnt.id_customer, 0) AS id_contact,
                COALESCE(CAST(cnt.contact_dyn_id AS STRING), '00000000-0000-0000-0000-000000000000') AS contact_dyn_id,
                CASE WHEN n.customer_cdrid IS NOT NULL THEN CAST(n.customer_cdrid AS STRING) ELSE CAST(a.cust_casino_id AS STRING) END AS contact_id,
                CASE WHEN n.customer_cdrid IS NOT NULL THEN {CONTACT_SOURCE_CODE} ELSE {SOURCE_CODE} END AS contact_source_code,
                n.customer_node_id AS contact_node_id,
                n.customer_system_id AS contact_sistem_id,
                CAST((SELECT id_system FROM sistema) AS INT) AS id_system,
                COALESCE(cnt.id_license, 0) AS id_partner,
                {SOURCE_CODE} AS id_provider,


                -- Del SSIS: Trans-Middleware - datos de middleware (ShopNode, TerminalNode, CardNode)
                COALESCE(mw.shop_node, 0) AS shop_node,
                COALESCE(mw.terminal_node, 0) AS terminal_node,
                COALESCE(mw.card_node, 0) AS card_node,

                -- Del SSIS: Asignar Sala - prioriza sala PV sobre sala contacto
                COALESCE(sala_pv.src_hall_id, cnt.id_hall, 0) AS id_hall,
                
                -- Del SSIS: Lookup Sala - IDs de la sala final
                COALESCE(sala_final.id_partnership, 0) AS id_partnership,
                COALESCE(sala_final.id_geography, 0) AS id_geography,
                
                -- Del SSIS: Lookup Socio
                COALESCE(soc.id_thirdparties, 0) AS id_thirdparties,
                
                -- Del SSIS: Lookup Terminal-PV
                COALESCE(ter.id_terminal, 0) AS id_terminal,
                
                -- Del SSIS: Lookup Tarjeta
                COALESCE(tar.id_customercard, 0) AS id_customercard,

                -- Medio de ajuste no se traduce
                a.deposit_method_code,
                {SOURCE_CODE} AS deposit_method_source_code,
                
                -- Del SSIS: Lookup Medio Deposito
                COALESCE(dim_medio.id_deposit_method, 0) AS id_deposit_method,
                
                -- Del SSIS: Lookup Estado
                COALESCE(dim_estado.id_transaction_status, 0) AS id_status,

                -- Del SSIS: Lookup Dispositivo Online
                COALESCE(dim_disp.id_online_device, 0) AS id_online_device,
                
                CAST(a.deposit_id AS STRING) AS cdrid_code,
                a.amount,
                a.initial_balance,
                a.final_balance,
                a.playtech_status,
                CAST(NULL AS STRING) AS bank_account,
                CAST(NULL AS STRING) AS account_owner,
                a.deposit_comment,
                CAST(NULL AS STRING) AS bonus_desc,

                -- Transacción origen
                a.external_transaction_id,
                a.transaction_ref,
                CAST(a.original_transaction_type_code AS STRING) AS id_original_transaction_dyn,
                a.original_transaction_type_code,
                a.original_transaction_method,
                a.original_transaction_amount,
                a.original_initial_balance,
                a.original_final_balance,
                a.original_transaction_ref,

                {COD_PROVEEDOR_DINERO} AS payment_provider_code,
                CAST(0.0 AS DOUBLE) AS tax,
                a.amount AS net_amount,
                CAST(NULL AS INT) AS fixed_fee,
                CAST(NULL AS INT) AS percentage_fee,

                GREATEST(a.modification_date_utc, a.creation_date_utc) AS filter_date
                
            FROM v_depositos_ajustes a
            LEFT JOIN {NODOS_VIEW} n ON a.cust_casino_id = n.cust_casino_id
            
            -- Del SSIS: Trans-Middleware
            LEFT JOIN v_middleware_cache mw
                ON CAST(a.deposit_id AS STRING) = mw.cdrid_code
            
            -- Del SSIS: Lookup Contacto
            LEFT JOIN {TABLE_DIM_CONTACTO} cnt
                ON n.customer_node_id = cnt.contact_node_id
                AND (SELECT id_system FROM sistema) = cnt.id_system
            
            -- Del SSIS: LKP Sala PV
            LEFT JOIN {TABLE_DIM_SALA} sala_pv
                ON mw.shop_node = sala_pv.hall_node_id
                AND sala_pv.hall_type = 'PuntoVenta'
            
            -- Del SSIS: Lookup Sala
            LEFT JOIN {TABLE_DIM_SALA} sala_final
                 ON COALESCE(sala_pv.id_hall, cnt.id_hall) = sala_final.id_hall
            
            -- Del SSIS: Lookup Socio
            LEFT JOIN {TABLE_DIM_SOCIEDAD} soc
                ON sala_final.id_partnership = soc.id_partnership
            
            -- Del SSIS: Lookup Terminal-PV
            LEFT JOIN {TABLE_DIM_TERMINAL} ter
                ON mw.terminal_node = ter.terminal_node_id
                AND ter.id_terminal = 3
                AND ter.id_license IN (21, 7)
            
            -- Del SSIS: Lookup Tarjeta
            LEFT JOIN {TABLE_DIM_TARJETA} tar
                ON mw.card_node = tar.customercard_node_id
                AND tar.id_system = 3
                AND tar.id_license  IN (21, 7)
            
            -- Del SSIS: Lookup Medio Deposito
            LEFT JOIN {TABLE_DIM_MEDIO} dim_medio
                ON a.deposit_method_code = dim_medio.cd_deposit_method
                AND {SOURCE_CODE} = dim_medio.source_code
            
            -- Del SSIS: Lookup Estado
            LEFT JOIN {TABLE_DIM_ESTADO} dim_estado
                ON a.playtech_status = dim_estado.cod_playtech_status
            
            -- Del SSIS: Lookup Dispositivo Online
            LEFT JOIN {TABLE_DIM_DISPOSITIVO_ONLINE} dim_disp
                ON a.online_device = dim_disp.online_device

        -- WHERE (FechaModificacionUtc BETWEEN '{START_DATE}' AND '{END_DATE}')
        --    OR (FechaCreacionUtc BETWEEN '{START_DATE}' AND '{END_DATE}')
        )
       SELECT * FROM base_union

    """)

    cnt = spark.sql("SELECT COUNT(*) cnt FROM tmp_playtech_depositos").first().cnt
    log.info(f"Vista final: {cnt} registros")
except Exception as e:
    log.error(f"ERROR creando vista final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lectura y escritura

# COMMAND ----------

try:
    log.info("Leyendo vista final")
    df_source = spark.sql("SELECT * FROM tmp_playtech_depositos")
    
    record_count = df_source.count()
    log.info(f"Registros a procesar: {record_count}")

    max_checkpoint_date = spark.sql("SELECT MAX(filter_date) AS mx FROM tmp_playtech_depositos").first().mx

    if record_count > 0:
        df_source = df_source.repartition(200, *LST_KEY)

    df_source = functions_delta.add_audit_columns(spark, df_source)

    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)

    if record_count > 0:
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
        )
        log.info(f"Merge completado: {record_count} registros")
    else:
        log.info("No hay datos para escribir")

except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optimize y checkpoint

# COMMAND ----------

try:
    if MODE != 'ByDate' and max_checkpoint_date is not None:
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_CHECKPOINT,
            source_name=f"{TABLE_PLAYERPAYMENTS},{TABLE_PLAYERPAYMENTADJ}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_checkpoint_date),
            column_name_data_date="greatest dates",
            load_type=MODE,
            type_key="Multiple date columns"
        )
        log.info(f"Checkpoint actualizado: {max_checkpoint_date}")
    elif MODE == 'ByDate':
        log.info("Modo ByDate - checkpoint no actualizado")
    else:
        log.info("Sin datos - checkpoint no actualizado")
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas")
    for v in [
        "v_sistema","v_transactions","v_pm_trad","v_device_label","v_middleware_cache",
        "v_nodos_unique","v_depositos_base","v_depositos_ajustes","tmp_playtech_depositos"
    ]:
        spark.sql(f"DROP VIEW IF EXISTS {v}")
    log.info("Limpieza completada")
except Exception as e:
    log.warning(f"Warning limpiando: {e}")

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


