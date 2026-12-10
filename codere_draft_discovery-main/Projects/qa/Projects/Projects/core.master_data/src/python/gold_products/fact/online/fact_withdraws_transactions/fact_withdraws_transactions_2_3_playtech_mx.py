# Databricks notebook source
# MAGIC %md
# MAGIC ### Cobros Playtech México - Migración SSIS
# MAGIC
# MAGIC Proceso de cobros/retiradas desde Playtech México. Soporta Full, Incremental y ByDate.
# MAGIC
# MAGIC **DIFERENCIAS vs CDRID:**
# MAGIC - SourceCode = 6 (Playtech MX)
# MAGIC - Origen: vista vCobros (paymentrequests + playerpayments + otros)
# MAGIC - Filtro fecha: FechaModificacionUtc OR FechaCreacionUtc (no usa ActionCode)
# MAGIC - ContactId condicional: usa CDRID si existe mapeo, sino usa CustCasinoId de Playtech
# MAGIC - Múltiples SourceCodes (contacto, sala, gestor, medio)
# MAGIC - Muchos campos NULL (no tiene trans origen, comisiones, etc)
# MAGIC - FechaConfirmacionCobroCompletadoAnterior ya viene calculada en vCobros
# MAGIC
# MAGIC Flujo: checkpoint → calcular SistemaId → crear vCobros (CTE) → joins → lookups → merge
# MAGIC
# MAGIC Destino: silver_staging.etl.aux_fact_withdraws_transactions_playtech_mx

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

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución (SIN ACTION_CODE - Playtech usa OR en filtro de fechas)
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS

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
# MAGIC ### Config de tablas

# COMMAND ----------

# Tablas base de Playtech México
TABLE_PAYMENT_REQUESTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.paymentrequests"
TABLE_PLAYER_PAYMENTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.playerpayments"
TABLE_PAYMENT_METHODS = f"{CATALOG_PREFIX}silver_playtech.coderemex.paymentmethods"
TABLE_PLAYER_ACCOUNTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.playeraccounts"
TABLE_PLAYER_ACCOUNT = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_account"
TABLE_DEVICE_CONTEXTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.devicecontexts"

# Middleware
TABLE_MIDDLEWARE_TRANSACTIONS = f"{CATALOG_PREFIX}silver_dynamics.codereid_playtechmx.transactions"

# Config y auxiliares
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"
TABLE_TRADUCCION_PAYMENT = f"{CATALOG_PREFIX}silver_staging.online.playtech_payment_method_mapping_mx"
TABLE_NODOS_ACTIVOS_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx" 


# Dimensiones para los lookups
TABLE_DIM_ESTADO = f"{CATALOG_PREFIX}gold_products.online.dim_withdraw_deposit_status"
TABLE_DIM_MEDIO = f"{CATALOG_PREFIX}gold_products.online.dim_withdraw_method"
TABLE_DIM_PROVEEDOR = f"{CATALOG_PREFIX}gold_products.online.dim_payment_provider"
TABLE_DIM_DISPOSITIVO_ONLINE = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"
TABLE_DIM_CONTACTO = f"{CATALOG_PREFIX}gold_products.online.dim_customer"
TABLE_DIM_NODOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_SALA = f"{CATALOG_PREFIX}gold_products.corporate.dim_hall"


# Destino
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_withdraws_transactions_playtech_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge key
LST_KEY = ['id_withdraw_dyn', 'id_withdraw_method']  # Playtech usa id_withdraw en vez de id_withdraw_dyn

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_CHECKPOINT = "load_checkpoint"

# Constantes del negocio - Playtech MX
NODO_ROOT_ID = 23749
COD_SISTEMA = 'MX_PLAYTECH'
SOURCE_CODE_PLAYTECH = 6         # Playtech MX
SOURCE_CODE_CONTACTO = 2         # ContactoId viene de CodereId
SOURCE_CODE_SALA = 2             # SalaId viene de CodereId
SOURCE_CODE_GESTOR = 2           # GestorId viene de CodereId
COD_PROVEEDOR_DINERO = -2        # Playtech hardcoded
WITHDRAWAL_TYPE = 'withdraw'     # En Playtech es texto, no código numérico
DEPOSIT_TYPE = 'deposit'
ACCOUNT_TYPE_CODE = 63           # Para saldos

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y rango de fechas

# COMMAND ----------

try:
    log.info("CREATE TABLE CHECKPOINT IF NOT EXISTS")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    # Playtech NO usa ACTION_CODE, usa OR en ambas fechas
    # Usamos ModifiedOn como referencia para checkpoint por defecto

    if MODE == "Incremental":
        last_cp = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' AND table_name = '{DST_TABLE}'
        """).first().last_data_date

        START_DATE = str(last_cp) if last_cp else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        # Playtech: busca MAX de cualquiera de las dos fechas
        END_DATE = spark.sql(f"""
            SELECT GREATEST(
                MAX(CAST(SYNCDATE AS TIMESTAMP)),
                MAX(CAST(REQUESTDATE AS TIMESTAMP))
            ) AS max_date
            FROM {TABLE_PAYMENT_REQUESTS}
            WHERE CAST(SYNCDATE AS TIMESTAMP) >= '{START_DATE}'
               OR CAST(REQUESTDATE AS TIMESTAMP) >= '{START_DATE}'
        """).first().max_date

        END_DATE = str(END_DATE) if END_DATE else datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    elif MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        START_DATE = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        END_DATE = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        if START_DATE > END_DATE:
            raise ValueError("START_DATE > END_DATE")

    else:  # Full
        START_DATE = '1900-01-01 00:00:00'
        END_DATE = '2099-12-31 23:59:59'

    log.info(f"Rango de proceso: {START_DATE} -> {END_DATE}")
    log.info("Playtech usa filtro: (FechaModificacionUtc >= fecha) OR (FechaCreacionUtc >= fecha)")
except Exception as ex:
    log.error(f"ERROR checkpoint/rango fechas: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Calcular SistemaId dinámicamente

# COMMAND ----------

# El SP calcula SistemaId desde SistemaRoot según CodSistema
try:
    log.info(f"Calculando SistemaId para {COD_SISTEMA}")
    
    sistema_id = spark.sql(f"""
        SELECT MAX(src_system_id) AS sistema_id
        FROM {TABLE_SYSTEM_ROOT}
        WHERE src_system_cd = '{COD_SISTEMA}'
    """).first().sistema_id
    
    if sistema_id is None:
        raise ValueError(f"No se encontró SistemaId para CodSistema = {COD_SISTEMA}")
    
    SISTEMA_ID = int(sistema_id)
    log.info(f"SistemaId calculado: {SISTEMA_ID}")
    
except Exception as e:
    log.error(f"ERROR calculando SistemaId: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache: Trans-Middleware

# COMMAND ----------

# SSIS: "Trans-Middleware" lookup
# Busca transacciones del middleware que tienen datos de sala física (punto de venta)
# Join por MiddlewareTransactionId

try:
    log.info("Creando caché de Trans-Middleware")
    
    # Filtro de fechas según MODE
    if MODE == "Full":
        filtro_fecha_mw = ""
    else:
        filtro_fecha_mw = f"""
            AND (creationdate >= '{START_DATE}'
                 OR confirmdate >= '{START_DATE}')
        """
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_trans_middleware AS
        SELECT 
            id,
            CAST(barcode AS STRING) as cdrid_code,
            CAST(shopnode AS INT) as shop_node,
            CAST(terminalnode AS INT) as terminal_node,
            CAST(3 AS TINYINT) as id_system,
            CAST(cardnode AS INT) as card_node
        FROM {TABLE_MIDDLEWARE_TRANSACTIONS}
        WHERE transactiontype = 'Withdrawal'
        {filtro_fecha_mw}
    """)
    
    has_mw = len(spark.sql("SELECT 1 FROM v_trans_middleware LIMIT 1").take(1)) > 0
    log.info(f"Cache Trans-Middleware: {'con registros' if has_mw else 'sin registros'}")
    
except Exception as e:
    log.error(f"ERROR creando cache Trans-Middleware: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista vCobros (réplica de der_stg.vCobros)

# COMMAND ----------

# Replica de la vista vCobros del SQL Server
# Esta vista hace TODO el trabajo pesado: joins, outer apply, cálculos complejos

try:
    log.info("Creando vista vCobros (réplica de der_stg.vCobros)")
    
    # Filtro de fechas según MODE
    if MODE == "Full":
        filtro_fecha = ""
    else:
        filtro_fecha = f"""
            WHERE (CAST(COALESCE(pr.syncdate, tb.requestdate) AS TIMESTAMP) >= '{START_DATE}')
               OR (CAST(tb.requestdate AS TIMESTAMP) >= '{START_DATE}')
        """
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cobros AS
        WITH withdrawals_distinct AS (
            SELECT
                playercode,
                CAST(acceptdate AS TIMESTAMP) AS withdraw_date
            FROM {TABLE_PLAYER_PAYMENTS}
            WHERE type = 'withdraw'
              AND status = 'approved'
              AND acceptdate IS NOT NULL
            GROUP BY playercode, CAST(acceptdate AS TIMESTAMP)
        ),
        withdrawals_prev AS (
            SELECT
                playercode,
                withdraw_date,
                LAG(withdraw_date) OVER (
                    PARTITION BY playercode
                    ORDER BY withdraw_date
                ) AS prev_withdraw_date
            FROM withdrawals_distinct
        ),
        first_deposit AS (
            SELECT
                playercode,
                MIN(CAST(acceptdate AS TIMESTAMP)) AS first_deposit_date
            FROM {TABLE_PLAYER_PAYMENTS}
            WHERE type = 'deposit'
              AND status = 'approved'
              AND acceptdate IS NOT NULL
            GROUP BY playercode
        )
        SELECT 
            tb.playercode as cust_casino_id,
            pa.casinocode as casino_code,
            tb.code AS withdraw_id,
            tb.payment_stg_id as id_withdraw_dyn,
            
            -- Fechas
            CAST(tb.requestdate AS TIMESTAMP) as creation_date_utc,
            CAST(COALESCE(pr.syncdate, tb.requestdate) AS TIMESTAMP) as modification_date_utc,
            
            -- FechaConfirmacionUtc: lógica compleja según estado y fecha
            CASE 
                WHEN COALESCE(pr.status, tb.status) IN ('declined','cancelled') 
                THEN CAST(COALESCE(pr.acceptdate, tb.acceptdate) AS TIMESTAMP)
                ELSE CAST(
                    CASE 
                        WHEN COALESCE(pr.acceptdate, tb.acceptdate) >= TIMESTAMP('2025-09-01') 
                        THEN COALESCE(pr.acceptdate, tb.acceptdate)
                        ELSE tb.acceptdate
                    END AS TIMESTAMP)
            END as confirmation_date_utc,
            
            
            -- Medio de cobro
            CAST(met.code as INT) AS withdraw_method_code,
            
            -- Dispositivo usando función (simplificada, en SQL usa f_getDispositivoOnline)
            CAST(CASE 
                WHEN dc.devicetype IS NULL THEN 'Mobile'
                WHEN LOWER(dc.devicetype) LIKE '%desktop%' THEN 'Desktop'
                WHEN LOWER(dc.devicetype) LIKE '%tablet%' OR LOWER(dc.devicetype) LIKE '%ipad%' THEN 'Tablet'
                WHEN LOWER(dc.devicetype) LIKE '%tv%' THEN 'Smart-TV'
                WHEN LOWER(dc.devicetype) LIKE '%native%' THEN 'Native'
                WHEN LOWER(dc.devicetype) LIKE '%mobile%' OR LOWER(dc.devicetype) LIKE '%iphone%' THEN 'Mobile'
                ELSE 
                    CASE 
                        WHEN LOWER(dc.osname) LIKE '%windows%' OR LOWER(dc.osname) LIKE '%mac%' OR LOWER(dc.osname) LIKE '%linux%' THEN 'Desktop'
                        WHEN LOWER(dc.osname) LIKE '%ios%' OR LOWER(dc.osname) LIKE '%android%' THEN 'Mobile'
                        ELSE 'Mobile'
                    END
            END AS STRING) as online_device,
            
            -- MiddlewareTransactionId
            pr.paypaltranid as middleware_transaction_id,
            
            -- Montos
            tb.amount AS amount,
            
            -- Saldos (OUTER APPLY playeraccounts)
            COALESCE(pos.balance, 0.0) + tb.amount as initial_balance,
            COALESCE(pos.balance, 0.0) as final_balance,
            
            -- Estado combinado entre paymentrequests y playerpayments
            CASE 
                WHEN COALESCE(pr.status, tb.status) IN ('declined','cancelled') THEN 'declined'
                ELSE COALESCE(pr.status, tb.status)
            END AS playtech_status,
            
            -- Comentario
            CAST(pr.extramerchantinfo AS STRING) AS withdraw_comment,
            
            -- FechaConfirmacionCobroCompletadoAnterior (lógica del SP, igual que CDRID pero en tablas Playtech)
            CASE 
                WHEN tb.acceptdate IS NOT NULL THEN COALESCE(wp.prev_withdraw_date, fd.first_deposit_date)
                ELSE NULL
            END AS previous_completed_withdraw_confirmation_date,
            
            0 as completed_deposits_count_since_previous_withdraw,
            0 as gross_win_in_out
            
        FROM {TABLE_PAYMENT_REQUESTS} tb
        
        -- playerpayments: trans finalizadas (tienen estado final)
        LEFT JOIN {TABLE_PLAYER_PAYMENTS} pr
            ON tb.code = pr.paymentrequestcode
            AND pr.type = 'withdraw'
        
        -- paymentmethods: métodos de pago
        JOIN {TABLE_PAYMENT_METHODS} met
            ON met.method = tb.method
        
        -- player_account: cuenta del jugador
        INNER JOIN {TABLE_PLAYER_ACCOUNT} pa
            ON pa.code = tb.playercode
        
        -- Previous withdraw y primer depósito (sin subqueries correlacionadas)
        LEFT JOIN withdrawals_prev wp
            ON wp.playercode = tb.playercode
           AND wp.withdraw_date = CAST(tb.acceptdate AS TIMESTAMP)
        LEFT JOIN first_deposit fd
            ON fd.playercode = tb.playercode
        
        -- OUTER APPLY saldos: busca balance más cercano
        LEFT JOIN LATERAL (
            SELECT balance
            FROM {TABLE_PLAYER_ACCOUNTS} pa_bal
            WHERE pa_bal.accounttypecode = {ACCOUNT_TYPE_CODE}
              AND pa_bal.playercode = tb.playercode
              AND pa_bal.lastactiondate >= tb.acceptdate
            ORDER BY pa_bal.lastactiondate ASC
            LIMIT 1
        ) pos ON TRUE
        
        -- OUTER APPLY dispositivo
        LEFT JOIN LATERAL (
            SELECT devicetype, osname, primaryhardwaretype
            FROM {TABLE_DEVICE_CONTEXTS} dc_ctx
            WHERE tb.devicecontextcode = dc_ctx.devicecontextcode
            LIMIT 1
        ) dc ON TRUE
        
        {filtro_fecha}
    """)
    
    has_cobros = len(spark.sql("SELECT 1 FROM v_cobros LIMIT 1").take(1)) > 0
    log.info(f"Vista vCobros creada: {'con registros' if has_cobros else 'sin registros'}")
    
except Exception as e:
    log.error(f"ERROR creando vista vCobros: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Query principal

# COMMAND ----------

try:
    log.info("Creando vista final de cobros Playtech")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_cobros_playtech AS
        SELECT 
            -- IDs principales (diferentes a CDRID)
            CAST(tb.withdraw_id AS STRING) AS id_withdraw,
            {SOURCE_CODE_PLAYTECH} AS source_code,
            tb.withdraw_id AS withdraw_id,
            COALESCE(tb.id_withdraw_dyn, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS id_withdraw_dyn,
            
            -- MiddlewareTransactionId (campo específico Playtech)
            CAST(tb.middleware_transaction_id AS STRING) AS middleware_transaction_id,
            
            -- Fechas UTC
            tb.creation_date_utc AS creation_date_utc,
            tb.modification_date_utc AS modification_date_utc,
            tb.confirmation_date_utc AS confirmation_date_utc,
            
            -- Fechas locales: NULL
            CAST(NULL AS TIMESTAMP) AS creation_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS creation_date_local_natural,
            CAST(NULL AS TIMESTAMP) AS modification_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS modification_date_local_natural,
            CAST(NULL AS TIMESTAMP) AS confirmation_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS confirmation_date_local_natural,
            
            -- ContactId: condicional según si existe mapeo a CDRID
            CASE 
                WHEN n.customer_cdrid IS NOT NULL THEN CAST(n.customer_cdrid AS STRING)
                ELSE CAST(tb.cust_casino_id AS STRING)
            END AS contact_id,
            
            -- ContactSourceCode: 2 si viene de CDRID, 6 si es Playtech
            CASE 
                WHEN n.customer_cdrid IS NOT NULL THEN {SOURCE_CODE_CONTACTO}
                ELSE {SOURCE_CODE_PLAYTECH}
            END AS contact_source_code,
            
            -- Nodo del contacto (viene de vNodosActivosPlaytechMexico)
            COALESCE(n.customer_node_id, 0) AS id_contact_node,
            COALESCE(n.customer_system_id, {SISTEMA_ID}) AS id_contact_system,
            
            -- Campos específicos Playtech
            -- COALESCE(n.NexosPlayerCode, '') AS external_player_id, ## Faltan campos porque no se dispone de NexosPlayerCode
            -- COALESCE(CAST(n.NexosPlayerCode AS STRING), '') AS player_internal_code,
            
            -- Sistema (variable precalculada)
            {SISTEMA_ID} AS id_system,
            
            -- Proveedor hardcoded
            {SOURCE_CODE_PLAYTECH} AS id_provider,
            
            -- Medio de cobro: traducido si existe, sino el original
            COALESCE(tpm.cdrid_payment_method_code, tb.withdraw_method_code) AS withdraw_method_code,
            COALESCE(tpm.cdrid_payment_method_id, {SOURCE_CODE_PLAYTECH}) AS withdraw_method_source_code,
            
            -- DispositivoOnline (ya viene calculado de vCobros)
            COALESCE(tb.online_device, 'Mobile') AS online_device,
            
            -- CDRID_Code: prioriza del middleware, sino withdraw_id
            COALESCE(mw.cdrid_code, CAST(tb.withdraw_id AS STRING)) AS cdrid_code,
            
            -- Montos
            COALESCE(tb.amount, 0.0) AS amount,
            
            -- Saldos (ya vienen calculados de vCobros)
            COALESCE(tb.initial_balance, 0.0) AS initial_balance,
            COALESCE(tb.final_balance, 0.0) AS final_balance,
            
            -- Estado (texto, no código numérico como CDRID)
            COALESCE(tb.playtech_status, '') AS playtech_status,
            
            -- Datos bancarios: NULL en Playtech
            CAST(NULL AS STRING) AS bank_account,
            CAST(NULL AS STRING) AS account_owner,
            
            -- Comentario
            COALESCE(tb.withdraw_comment, '') AS withdraw_comment,
            
            -- SSIS: Datos del Middleware (ShopNode, TerminalNode, CardNode)
            COALESCE(mw.shop_node, 0) AS shop_node,
            COALESCE(mw.terminal_node, 0) AS terminal_node,
            COALESCE(mw.card_node, 0) AS card_node,
            
            -- TransaccionRef: NULL
            CAST(NULL AS STRING) AS external_transaction_id,
            CAST(NULL AS STRING) AS transaction_ref,
            
            -- Transacción origen: TODO NULL/vacío en Playtech
            CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS id_original_transaction_dyn,
            CAST(NULL AS INT) AS original_transaction_type_code,
            CAST(NULL AS INT) AS original_transaction_method,
            CAST(NULL AS DECIMAL(23,6)) AS original_transaction_amount,
            CAST(NULL AS DECIMAL(23,6)) AS original_initial_balance,
            CAST(NULL AS DECIMAL(23,6)) AS original_final_balance,
            CAST(NULL AS STRING) AS original_transaction_ref,
            CAST(NULL AS INT) AS original_transaction_fixed_fee,
            CAST(NULL AS INT) AS original_transaction_percentage_fee,
            
            -- Proveedor: hardcoded
            {COD_PROVEEDOR_DINERO} AS payment_provider_code,
            
            -- Impuesto: 0 en Playtech
            0.0 AS tax,
            
            -- CantidadNeta = amount (no hay impuestos)
            COALESCE(tb.amount, 0.0) AS net_amount,
            
            -- Comisiones: NULL en Playtech
            CAST(NULL AS DECIMAL(18,2)) AS fixed_fee,
            CAST(NULL AS DECIMAL(18,2)) AS percentage_fee,
            
            -- Estos ya vienen calculados de vCobros
            tb.previous_completed_withdraw_confirmation_date AS previous_completed_withdraw_confirmation_date,
            tb.completed_deposits_count_since_previous_withdraw AS completed_deposits_count_since_previous_withdraw,
            tb.gross_win_in_out AS gross_win_in_out,
            
            -- SSIS: Lookup "Contacto" - dimensión de contactos
            COALESCE(dim_contacto.id_customer, 0) AS id_contact,
            COALESCE(dim_contacto.contact_dyn_id, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS id_contact_dyn,
            COALESCE(dim_contacto.partner_id, 0) AS id_partner,
            COALESCE(dim_contacto.id_hall, 0) AS id_hall_contact,
            
            -- SSIS: Lookup "Sala PV" - sala de punto de venta (si existe en middleware)
            COALESCE(sala_pv.id_hall, 0) AS ih_hall_pv,
            COALESCE(sala_pv.id_partnership, 0) AS id_partnership_pv,
            COALESCE(sala_pv.id_geography, 0) AS id_geography_pv,
            COALESCE(sala_pv.id_thirdparties, 0) AS id_thirdparties_pv,
            
            -- SSIS: "Asignar Sala" (Derived Column)
            -- Lógica: si hay sala PV (punto venta) usa esa, sino usa la del contacto
            COALESCE(sala_pv.id_hall, dim_contacto.id_hall, 0) AS id_hall,
            COALESCE(sala_pv.id_license, 0) AS id_license,
            COALESCE(sala_pv.id_geography, 0) AS id_geography,
            COALESCE(sala_pv.id_thirdparties, 0) AS id_thirdparties,
            
            -- IDs de dimensiones (lookups finales)
            COALESCE(dim_medio.id_withdraw_method, 0) AS id_withdraw_method,
            COALESCE(dim_prov.id_payment_provider, 0) AS id_payment_provider,

            COALESCE(dim_disp_online.id_online_device, 0) AS id_online_device,
            
            -- Para checkpoint: tomamos la mayor de las dos fechas
            GREATEST(tb.modification_date_utc, tb.creation_date_utc) AS filter_date
            
        FROM v_cobros tb
        
        -- Traducción de medios de pago Playtech → CDRID
        LEFT JOIN {TABLE_TRADUCCION_PAYMENT} tpm
            ON tb.withdraw_method_code = tpm.playtechmx_payment_method
        
        -- Nodos activos con mapeo a CDRID
        INNER JOIN {TABLE_NODOS_ACTIVOS_PLAYTECH} n
            ON tb.cust_casino_id = n.cust_casino_id
        
        -- SSIS: "Trans-Middleware" lookup - trae ShopNode, TerminalNode, CardNode, CDRID_Code
        LEFT JOIN v_trans_middleware mw
            ON tb.middleware_transaction_id = mw.id
        
        -- SSIS: "Contacto" lookup - dimensión de contactos
        LEFT JOIN {TABLE_DIM_CONTACTO} dim_contacto
            ON n.customer_node_id = dim_contacto.contact_node_id
            AND n.src_system_id = dim_contacto.id_system
        
        -- SSIS: "LKP Sala PV" lookup - sala de punto de venta
        -- Join por ShopNode (del middleware) + SistemaId
        LEFT JOIN {TABLE_DIM_NODOS} sala_pv
            ON mw.shop_node = sala_pv.id_terminal
            AND mw.id_system = sala_pv.system_id
            AND sala_pv.id_node <> 0 
            AND sala_pv.cod_node_type = 102
        
        -- Lookups a dimensiones
        LEFT JOIN {TABLE_DIM_MEDIO} dim_medio
            ON COALESCE(tpm.cdrid_payment_method, tb.withdraw_method_code) = dim_medio.cod_withdraw_method
        
        LEFT JOIN {TABLE_DIM_PROVEEDOR} dim_prov
            ON {COD_PROVEEDOR_DINERO} = dim_prov.cod_payment_provider
        
        LEFT JOIN {TABLE_DIM_DISPOSITIVO_ONLINE} dim_disp_online
            ON tb.online_device = dim_disp_online.online_device
    """)
    
    has_rows = len(spark.sql("SELECT 1 FROM tmp_cobros_playtech LIMIT 1").take(1)) > 0
    log.info(f"Vista final Playtech: {'con registros' if has_rows else 'sin registros'}")
    
except Exception as e:
    log.error(f"ERROR creando vista final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Escritura a Delta

# COMMAND ----------

try:
    log.info("Leyendo vista final")
    df_source = spark.sql("SELECT * FROM tmp_cobros_playtech")

    log.info(f"Registros a procesar: {'> 0' if has_rows else '0'}")
    log.info(f"Rango: {START_DATE} -> {END_DATE}")

    max_checkpoint_date = None
    if has_rows:
        max_checkpoint_date = spark.sql("SELECT MAX(filter_date) AS mx FROM tmp_cobros_playtech").first().mx

    # Agregar columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info("Columnas de auditoría añadidas")

    # Crear tabla si no existe
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)

    # SSIS: "Delta Insert + Delta Update"
    if has_rows:
        log.info(f"START - MERGE en {DST_FULL_TABLE_NAME}")
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_source, LST_KEY)
        log.info("MERGE completado: filas escritas/actualizadas")
    else:
        log.info("No hay datos para escribir")
except Exception as e:
    log.error(f"ERROR escribiendo datos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

# Actualizar checkpoint
try:
    if MODE != 'ByDate' and max_checkpoint_date is not None:
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_CHECKPOINT,
            source_name=TABLE_PAYMENT_REQUESTS,
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_checkpoint_date),
            column_name_data_date='modification_date_utc',  # Referencia principal
            load_type=MODE,
            type_key="Multiple date columns OR"
        )
        log.info(f"Checkpoint actualizado: {max_checkpoint_date}")
    else:
        log.info("Checkpoint no actualizado (ByDate o sin datos)")
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

try:
    log.info("START - Limpieza de cachés y vistas temporales")
    
    # Liberar memoria de los cachés
    cache_tables = [
        "v_trans_middleware",
        "v_cache_salas"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
            log.info(f"Uncached: {table}")
        except Exception as e:
            log.warning(f"Warning uncaching {table}: {e}")
    
    # Limpiar vistas temporales
    temp_views = [
        "v_trans_middleware",
        "v_cache_salas",
        "v_cobros",
        "tmp_cobros_playtech"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except Exception as e:
            log.warning(f"Warning dropping view {view}: {e}")
    
    log.info("Limpieza de vistas y cachés completada")
    log.info(f"Total cachés limpiadas: {len(cache_tables)}")
    log.info(f"Total vistas eliminadas: {len(temp_views)}")

except Exception as e:
    log.warning(f"Limpieza con warnings: {e}")

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------


