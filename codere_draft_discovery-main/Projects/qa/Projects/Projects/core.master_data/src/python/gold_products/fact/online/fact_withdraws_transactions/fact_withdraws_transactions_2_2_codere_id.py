# Databricks notebook source
# MAGIC %md
# MAGIC ### Cobros CDRID - Migración SSIS
# MAGIC
# MAGIC Proceso de cobros/retiradas desde Dynamics CRM. Soporta Full, Incremental y ByDate.
# MAGIC
# MAGIC Cachés:
# MAGIC - StringMaps y Sistema Root
# MAGIC - Comisiones y Gestores VIP
# MAGIC - Nodos del jugador y Salas
# MAGIC - Dispositivos online y códigos Siebel
# MAGIC
# MAGIC Dimensiones:
# MAGIC - estado, medio, proveedor, dispositivo, gestor_vip
# MAGIC - v_nodos_v2, cache_salas_siebel
# MAGIC
# MAGIC Flujo: checkpoint → cachés → query → merge → optimize
# MAGIC
# MAGIC Nota: El Conditional Split del SSIS (trans punto venta) está implementado con LEFT JOIN + COALESCE.
# MAGIC Si hay sala física usa esos IDs, sino usa los del jugador.
# MAGIC
# MAGIC Destino: silver_staging.etl.aux_fact_withdrawal_codere_id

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

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS
dbutils.widgets.text("ACTION_CODE", "U")             # 'U' => ModifiedOn; otro => CreatedOn

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
ACTION_CODE = dbutils.widgets.get("ACTION_CODE")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE={MODE} | ACTION_CODE={ACTION_CODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Config de tablas

# COMMAND ----------

# Tablas de Dynamics CDRID
TABLE_TRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"
TABLE_CONTACT = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_PARTNER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_SISTEMA = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"
TABLE_STRINGMAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase"
TABLE_ACCOUNT = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.accountbase"
TABLE_VIP_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_PLAYER_MANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"
TABLE_LOGIN_TRACE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_logintracebase"

# Config y auxiliares
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"
TABLE_COMMISSIONS = f"{CATALOG_PREFIX}silver_staging.online.deposit_payment_method_fees_mapping"

# Dimensiones para los lookups
TABLE_DIM_ESTADO = f"{CATALOG_PREFIX}gold_products.online.dim_withdraw_deposit_status"
TABLE_DIM_MEDIO = f"{CATALOG_PREFIX}gold_products.online.dim_withdraw_method"
TABLE_DIM_PROVEEDOR = f"{CATALOG_PREFIX}gold_products.online.dim_payment_provider"
TABLE_DIM_DISPOSITIVO_ONLINE = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"
TABLE_DIM_GESTOR = f"{CATALOG_PREFIX}gold_products.online.dim_managers_online"
TABLE_DIM_NODOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_SALA = f"{CATALOG_PREFIX}gold_products.corporate.dim_hall"

# Cachés
TABLE_CACHE_SIEBEL = f"{CATALOG_PREFIX}silver_staging.etl.aux_fact_deposits_siebel"

# Destino
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_withdraws_transactions_codere_id"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge key
LST_KEY = ["id_withdraw_dyn", "id_withdraw_method"]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_CHECKPOINT = "load_checkpoint"

# Constantes del negocio
SOURCE_CODE_DEFAULT = 0          # El SP devuelve 0
SOURCE_CODE_CDRID = 2            # pero lo convertimos a 2 (identificador CDRID)
WITHDRAWAL_TYPE = 754310000      # Tipo = Retirada/Cobro
DEPOSIT_TYPE = 754310001         # Tipo = Depósito (lo usamos en subqueries)
STRINGMAP_OBJECTTYPE = 10030     # ObjectType de CDRID en Dynamics

# Estos medios usan ModifiedOn en vez de CreatedOn para la regla de cambio de licencia
PAYMENT_METHODS_BY_MODIFIED = [754310007, 754310002, 754310017]  # Transf bancaria, Paypal, Skrill

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y rango de fechas

# COMMAND ----------

try:
    log.info("CREATE TABLE CHECKPOINT IF NOT EXISTS")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    date_column = "ModifiedOn" if ACTION_CODE == "U" else "CreatedOn"

    if MODE == "Incremental":
        last_cp = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_data_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' AND table_name = '{DST_TABLE}'
        """).first().last_data_date

        START_DATE = str(last_cp) if last_cp else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')

        END_DATE = spark.sql(f"""
            SELECT MAX({date_column}) AS max_date
            FROM {TABLE_TRANSACTION}
            WHERE cdr_TransactionType = {WITHDRAWAL_TYPE}
              AND cdr_PaymentMethod IS NOT NULL
              AND {date_column} >= '{START_DATE}'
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

    log.info(f"Rango de proceso: {START_DATE} -> {END_DATE} usando {date_column}")
except Exception as ex:
    log.error(f"ERROR checkpoint/rango fechas: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cachés de catálogos

# COMMAND ----------

try:
    log.info("Creando cachés de catálogos")
    
    # StringMaps: convierte los códigos de Dynamics a texto legible
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_stringmaps_tx AS
        SELECT AttributeName, AttributeValue, Value
        FROM {TABLE_STRINGMAP}
        WHERE ObjectTypeCode = {STRINGMAP_OBJECTTYPE}
    """)
    spark.sql("CACHE TABLE v_stringmaps_tx")
    log.info("Cache stringmaps creada")

    # Sistema root: mapea IDs de Dynamics a nuestros IDs internos
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_sistema_root AS
        SELECT src_system_id, LOWER(TRIM(src_system_dyn_cdr_id)) AS dyn_id
        FROM {TABLE_SYSTEM_ROOT}
        WHERE src_system_dyn_cdr_id IS NOT NULL
    """)
    spark.sql("CACHE TABLE v_sistema_root")
    log.info("Cache sistema_root creada")

    log.info("Cachés de catálogos listos")
except Exception as e:
    log.error(f"ERROR creando caches de catálogos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Comisiones y Gestores VIP

# COMMAND ----------

try:
    # Comisiones por medio de cobro (viene de tabla auxiliar)
    log.info("Creando vista de comisiones")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_comisiones AS
        SELECT 
            CAST(method_value AS INT) AS method_value,
            CAST(type_code AS INT) AS type_code,
            CAST(partner_id AS STRING) AS id_partner,
            CAST(start_date AS TIMESTAMP) AS start_date,
            CAST(end_date AS TIMESTAMP) AS end_date,
            CAST(fixed_fee AS DECIMAL(18,4)) AS fixed_fee,
            CAST(percentage_fee AS DECIMAL(18,4)) AS percentage_fee
        FROM {TABLE_COMMISSIONS}
    """)

    # SSIS: "Buscar Gestor" - trae el gestor VIP asignado al jugador en esa fecha
    log.info("Creando vista de gestores")
    
    # En Full procesamos todo, en Incremental solo el rango
    if MODE == "Full":
        fecha_filtro = ""
    else:
        fecha_filtro = f"AND tb.{date_column} BETWEEN '{START_DATE}' AND '{END_DATE}'"
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_gestor_tx AS
        SELECT cdr_transactionId, id_manager
        FROM (
            SELECT 
                tb.cdr_transactionId,
                -- mgr.cdr_vipmanagerIdPK AS id_manager,
                mgr.cdr_vipmanagerId AS id_manager,
                ROW_NUMBER() OVER (
                    PARTITION BY tb.cdr_transactionId
                    ORDER BY ply.cdr_stardate DESC
                ) rn
            FROM {TABLE_TRANSACTION} tb
            INNER JOIN {TABLE_PLAYER_MANAGER} ply
                ON tb.cdr_TranactionId = ply.cdr_playerid
            INNER JOIN {TABLE_VIP_MANAGER} mgr
                ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
            WHERE tb.cdr_TransactionType = {WITHDRAWAL_TYPE}
              {fecha_filtro}
              AND tb.CreatedOn BETWEEN ply.cdr_stardate AND COALESCE(ply.cdr_FechaFin, current_timestamp())
        ) q
        WHERE rn = 1
    """)
    
    has_gestor = len(spark.sql("SELECT 1 FROM v_gestor_tx LIMIT 1").take(1)) > 0
    log.info(f"Vista gestores: {'con registros' if has_gestor else 'sin registros'}")
    log.info("Comisiones y gestor listos")
except Exception as e:
    log.error(f"ERROR creando vistas comisiones/gestor: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dispositivos (desde LoginTrace)

# COMMAND ----------

# SSIS: Cache "Dispositivo-CDRID" 
# Clasifica el dispositivo según el browser del login (Mobile/Desktop/Tablet/etc)

try:
    log.info("Creando caché de dispositivos para cobros")
    
    if MODE == "Full":
        filtro_fecha = ""
    else:
        filtro_fecha = f"WHERE t.{date_column} BETWEEN '{START_DATE}' AND '{END_DATE}'"
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_dispositivo_cobros AS
        SELECT 
            t.cdr_transactionId AS id_withdraw_dyn,
            COALESCE(lt.cdr_browser, 'Unknown') AS browser,
            -- Clasificación del dispositivo según el browser
            CAST(CASE 
                WHEN lt.cdr_browser IS NULL THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%mobile%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%phone%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%tactil%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) LIKE '%robot%' THEN 'Mobile'
                WHEN LOWER(lt.cdr_browser) IN ('pc','desktop') THEN 'Desktop'
                WHEN LOWER(lt.cdr_browser) = 'smart-tv' THEN 'Smart-TV'
                WHEN LOWER(lt.cdr_browser) LIKE '%tv%' THEN 'Smart-TV'
                WHEN LOWER(lt.cdr_browser) = 'tablet' THEN 'Tablet'
                WHEN LOWER(lt.cdr_browser) IN ('native','android','ios') THEN 'Native'
                ELSE 'Mobile' 
            END AS STRING) AS online_device,
            {SOURCE_CODE_CDRID} AS source_code
        FROM {TABLE_TRANSACTION} t
        LEFT JOIN {TABLE_LOGIN_TRACE} lt
            ON t.cdr_logintraceid = lt.cdr_logintraceId 
            AND t.cdr_TransactionType = {WITHDRAWAL_TYPE}
        {filtro_fecha}
    """)
    # spark.sql("CACHE TABLE v_dispositivo_cobros")
    
    has_disp = len(spark.sql("SELECT 1 FROM v_dispositivo_cobros LIMIT 1").take(1)) > 0
    log.info(f"Cache dispositivos: {'con registros' if has_disp else 'sin registros'}")
    
except Exception as e:
    log.error(f"ERROR creando cache de dispositivos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Códigos Siebel

# COMMAND ----------

# SSIS: "Buscar Sala Siebel ID" 
# Lookup alternativo por código Siebel cuando Dynamics no trae la sala

try:
    log.info("Creando caché de Sala Siebel ID")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_siebel AS
        SELECT 
            id_siebel,
            id_system,
            code_node,
            hall_node_id
        FROM {TABLE_CACHE_SIEBEL}
    """)
    
    has_siebel = len(spark.sql("SELECT 1 FROM v_cache_siebel LIMIT 1").take(1)) > 0
    log.info(f"Cache Siebel: {'con registros' if has_siebel else 'sin registros'}")
    
except Exception as e:
    log.warning(f"WARNING - Cache Siebel no disponible: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Query principal

# COMMAND ----------

try:
    log.info("Creando vista final de cobros")
    
    # Diferencia Full vs Incremental: Full trae todo, Incremental filtra por fecha y excluye NULLs en PaymentMethod
    if MODE == "Full":
        where_clause = f"""
            WHERE tb.cdr_TransactionType = {WITHDRAWAL_TYPE}
        """
    else:
        where_clause = f"""
            WHERE tb.cdr_TransactionType = {WITHDRAWAL_TYPE}
              AND tb.cdr_PaymentMethod IS NOT NULL
              AND tb.{date_column} BETWEEN '{START_DATE}' AND '{END_DATE}'
        """
    
    # SSIS: OUTER APPLY "Transacción Origen" - trae datos de la transacción original referenciada
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_cobros_cdrid AS
        WITH transaccion_origen AS (
            SELECT 
                tbo.cdr_transactionId,
                tbo.cdr_TransactionType,
                tbo.cdr_amount,
                tbo.cdr_PaymentMethod,
                tbo.cdr_transactionreference,
                CASE WHEN ccd.start_date IS NOT NULL AND ccd.end_date IS NOT NULL
                     AND tbo.CreatedOn BETWEEN ccd.start_date AND ccd.end_date 
                     THEN ccd.fixed_fee 
                END AS CuotaFijaOrigen,
                CASE WHEN ccd.start_date IS NOT NULL AND ccd.end_date IS NOT NULL
                     AND tbo.CreatedOn BETWEEN ccd.start_date AND ccd.end_date 
                     THEN ccd.percentage_fee 
                END AS CuotaPorcentajeOrigen,
                ccd.fixed_fee,
                ccd.percentage_fee
            FROM {TABLE_TRANSACTION} tbo
            LEFT JOIN {TABLE_CONTACT} cb 
                ON tbo.cdr_TranactionId = cb.ContactId
            INNER JOIN {TABLE_PARTNER} prtnrb 
                ON cb.cdr_partnerid = prtnrb.iav_partnerId
            LEFT JOIN v_comisiones ccd 
                ON tbo.cdr_PaymentMethod = ccd.method_value
               AND ccd.type_code = tbo.cdr_TransactionType
               AND prtnrb.iav_partnerId = ccd.id_partner

        ),
        cobros_anteriores AS (
            -- Primero obtenemos el MAX de cobros previos
            SELECT 
                tb.cdr_transactionId,
                tb.cdr_TranactionId AS id_contact_dyn,
                tb.cdr_dateconfirmed AS current_confirmation_date,
                tb.statuscode,
                MAX(trans_prev.cdr_dateconfirmed) AS max_previous_withdraw
            FROM {TABLE_TRANSACTION} tb
            LEFT JOIN {TABLE_TRANSACTION} trans_prev
                ON trans_prev.cdr_dateconfirmed < tb.cdr_dateconfirmed
               AND trans_prev.cdr_TransactionType = {WITHDRAWAL_TYPE}
               AND trans_prev.statuscode = 754310001
               AND trans_prev.cdr_TranactionId = tb.cdr_TranactionId
            {where_clause}
            GROUP BY tb.cdr_transactionId, tb.cdr_TranactionId, tb.cdr_dateconfirmed, tb.statuscode
        ),
        primer_deposito AS (
            -- CTE adicional para obtener el primer depósito por contacto
            SELECT 
                cdr_TranactionId,
                MIN(cdr_dateconfirmed) AS first_deposit_date
            FROM {TABLE_TRANSACTION}
            WHERE cdr_TransactionType = {DEPOSIT_TYPE}
              AND statuscode = 754310001
            GROUP BY cdr_TranactionId
        ),
        cobros_anteriores_final AS (
            -- CTE final que combina ambos
            SELECT 
                ca.cdr_transactionId,
                ca.id_contact_dyn,
                ca.current_confirmation_date,
                ca.statuscode,
                COALESCE(ca.max_previous_withdraw, pd.first_deposit_date) AS previous_completed_withdraw_confirmation_date
            FROM cobros_anteriores ca
            LEFT JOIN primer_deposito pd
                ON ca.id_contact_dyn = pd.cdr_TranactionId
        )
        SELECT 
            -- IDs principales
            tb.cdr_transactionId AS id_withdraw_dyn,
            -- tb.cdr_transactionPK AS id_withdraw,

            -- Fechas UTC
            tb.CreatedOn AS creation_date_utc,
            tb.ModifiedOn AS modification_date_utc,
            tb.cdr_dateconfirmed AS confirmation_date_utc,

            -- Fechas locales: por ahora NULL (en SSIS estaba "Buscar TimeZone-Pais" pero está deshabilitado)
            CAST(NULL AS TIMESTAMP) AS creation_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS creation_date_local_natural,
            CAST(NULL AS TIMESTAMP) AS modification_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS modification_date_local_natural,
            CAST(NULL AS TIMESTAMP) AS confirmation_date_local_business_day,
            CAST(NULL AS TIMESTAMP) AS confirmation_date_local_natural,

            -- SourceCode: el SP devuelve 0, pero en SSIS hay un "Derived Column" que lo cambia a 2
            CASE 
                WHEN COALESCE(disp.source_code, {SOURCE_CODE_DEFAULT}) = 0 THEN {SOURCE_CODE_CDRID}
                ELSE COALESCE(disp.source_code, {SOURCE_CODE_CDRID})
            END AS source_code,

            -- Contacto
            tb.cdr_TranactionId AS id_contact,
            
            -- Regla del cambio de licencia Madrid→Nacional (2019-05-16)
            -- Algunos medios usan ModifiedOn, otros CreatedOn para decidir qué nodo usar
            CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE 
                    CASE 
                        WHEN tb.cdr_PaymentMethod IN ({','.join(map(str, PAYMENT_METHODS_BY_MODIFIED))}) THEN
                            CASE WHEN tb.ModifiedOn >= c.cdr_licensechangedate 
                                 THEN c.cdr_playernodeid 
                                 ELSE c.cdr_oldplayernodeid 
                            END
                        ELSE 
                            CASE WHEN tb.CreatedOn >= c.cdr_licensechangedate 
                                 THEN c.cdr_playernodeid 
                                 ELSE c.cdr_oldplayernodeid 
                            END
                    END
            END AS id_contact_node,

            -- Sala desde Dynamics (si existe)
            COALESCE(a.AccountId, '') AS id_hall,
            COALESCE(CAST(a.iav_nodo AS INT), 0) AS id_hall_node,
            COALESCE(sl_sr.src_system_id, 0) AS id_hall_system,

            -- SSIS: "Buscar Sala Siebel ID" - lookup alternativo por código cuando no hay sala en Dynamics
            COALESCE(siebel.code_node, 0) AS id_hall_node_siebel,
            COALESCE(siebel.hall_node_id, 0) AS id_hall_node_siebel_lookup,

            -- SSIS: "Buscar Gestor" - gestor VIP del jugador
            COALESCE(g.id_manager, 0) AS id_manager,
            COALESCE(dim_gestor.id_manager_online, 0) AS id_manager_dwh,

            -- SSIS: "Buscar Nodo Jugador" - todos los IDs de dimensiones del contacto
            COALESCE(nodo_jug.id_node, 0) AS id_node_dwh,
            COALESCE(nodo_jug.id_customer, 0) AS id_customer,
            COALESCE(nodo_jug.id_terminal, 0) AS id_terminal,
            COALESCE(nodo_jug.id_thirdparties, 0) AS id_thirdparties,
            COALESCE(nodo_jug.id_customercard, 0) AS id_customercard,
            COALESCE(nodo_jug.id_hall, 0) AS id_player_hall_dwh,
            COALESCE(nodo_jug.id_partnership, 0) AS id_player_partnership_dwh,
            COALESCE(nodo_jug.id_geography, 0) AS id_player_geography_dwh,

            -- SSIS: "Conditional Split + Buscar Sala + Union All"
            -- Si es trans punto de venta usa sala física, sino usa los valores del jugador
            COALESCE(sala_dim.id_hall, nodo_jug.id_hall, 0) AS id_hall_dwh,
            COALESCE(sala_dim.id_thirdparty_integration, nodo_jug.id_thirdparties, 0) AS id_thirdparty_integration_dwh,
            COALESCE(sala_dim.id_partnership, nodo_jug.id_partnership, 0) AS id_partnership_dwh,
            COALESCE(sala_dim.id_geography, nodo_jug.id_geography, 0) AS id_geography_dwh,
            COALESCE(sala_dim.id_license, nodo_jug.id_license, 0) AS id_license_dwh,

            -- Sistema
            COALESCE(sstm.iav_name, '') AS system_name,
            COALESCE(sr.src_system_id, 0) AS id_system,

            -- Medio de cobro
            COALESCE(tb.cdr_PaymentMethod, 0) AS withdraw_method_value,
            COALESCE(smb_pmt.Value, 'Desconocido') AS withdraw_method_desc,
            COALESCE(tb.cdr_Code, '') AS cdrid_code,
            COALESCE(tb.cdr_amount, 0.0) AS amount,
            
            -- Estado
            COALESCE(tb.statuscode, 0) AS status_value,
            COALESCE(smb_sts.Value, 'Desconocido') AS status_desc,

            -- Datos bancarios y comentarios
            COALESCE(CAST(tb.cdr_bankAccount AS STRING), '') AS bank_account,
            COALESCE(CAST(tb.cdr_bankAccountOwner AS STRING), '') AS account_owner,
            COALESCE(CAST(tb.cdr_details AS STRING), '') AS withdraw_comment,
            COALESCE(CAST(tb.cdr_transactionreference AS STRING), '') AS transaction_ref,

            -- SSIS: OUTER APPLY "Transacción Origen" - datos de la trans original (si existe)
            tb.cdr_originaltransactionid AS id_original_transaction_dyn,
            COALESCE(o.cdr_TransactionType, 0) AS original_transaction_type_code,
            COALESCE(o.cdr_PaymentMethod, 0) AS original_transaction_method,
            COALESCE(o.cdr_amount, 0.0) AS original_transaction_amount,
            COALESCE(CAST(o.cdr_transactionreference AS STRING), '') AS original_transaction_ref,
            COALESCE(o.fixed_fee, 0.0) AS original_transaction_fixed_fee,
            COALESCE(o.percentage_fee, 0.0) AS original_transaction_percentage_fee,

            -- Proveedor
            COALESCE(tb.cdr_paymentProvider, 0) AS provider_value,
            COALESCE(smb_tppr.Value, 'Desconocido') AS provider_desc,

            -- Cálculo de impuestos (lógica del SP: prioriza withholding, sino calcula diferencia)
            CASE 
                WHEN COALESCE(tb.cdr_withholding, 0.0) > 0 THEN tb.cdr_withholding
                WHEN COALESCE(tb.cdr_withholding, 0.0) = 0 
                     AND (COALESCE(tb.cdr_amount, 0.0) - COALESCE(tb.cdr_netamount, COALESCE(tb.cdr_amount, 0.0))) > 0.0 
                     THEN COALESCE(tb.cdr_amount, 0.0) - COALESCE(tb.cdr_netamount, 0.0)
                ELSE 0.0 
            END AS tax,
            
            CASE 
                WHEN tb.cdr_netamount IS NULL AND tb.cdr_withholding IS NULL 
                     THEN COALESCE(tb.cdr_amount, 0.0) 
                ELSE COALESCE(tb.cdr_netamount, 0.0)
            END AS net_amount,

            -- Comisiones: solo si la fecha cae dentro del rango de vigencia
            COALESCE(
                CASE WHEN cm.start_date IS NOT NULL AND cm.end_date IS NOT NULL 
                     AND tb.CreatedOn BETWEEN cm.start_date AND cm.end_date 
                     THEN cm.fixed_fee 
                END, 0.0
            ) AS fixed_fee,
            COALESCE(
                CASE WHEN cm.start_date IS NOT NULL AND cm.end_date IS NOT NULL 
                     AND tb.CreatedOn BETWEEN cm.start_date AND cm.end_date 
                     THEN cm.percentage_fee 
                END, 0.0
            ) AS percentage_fee,

            -- Saldos
            COALESCE(tb.cdr_previousbalanace, 0.0) AS initial_balance,
            COALESCE(tb.cdr_postbalance, 0.0) AS final_balance,

            -- Fecha del cobro anterior completado (lógica del SP, bastante compleja)
            CASE 
                WHEN tb.statuscode = 754310001 THEN ca.previous_completed_withdraw_confirmation_date
                ELSE NULL 
            END AS previous_completed_withdraw_confirmation_date,

            -- Estos vienen del SP pero siempre son 0 (placeholders)
            0 AS completed_deposits_count_since_previous_withdraw,
            0.0 AS gross_win_in_out,

            -- Dispositivo desde el login trace
            COALESCE(disp.online_device, 'Mobile') AS online_device,
            COALESCE(disp.browser, 'Unknown') AS browser,

            -- IDs de dimensiones (lookups finales)
            COALESCE(dim_medio.id_withdraw_method, 0) AS id_withdraw_method,
            COALESCE(dim_prov.id_payment_provider, 0) AS id_payment_provider,
            COALESCE(dim_estado.id_status, 0) AS id_status,
            COALESCE(dim_disp_online.id_online_device, 0) AS id_online_device,

            -- Para el checkpoint
            tb.{date_column} AS filter_date

        FROM {TABLE_TRANSACTION} tb
        
        -- Datos del jugador
        LEFT JOIN {TABLE_CONTACT} c
            ON tb.cdr_TranactionId = c.ContactId
           AND c.cdr_IsTestAccount = 0
        INNER JOIN {TABLE_PARTNER} prtnr
            ON c.cdr_partnerid = prtnr.iav_partnerId
        INNER JOIN {TABLE_SISTEMA} sstm
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        INNER JOIN v_sistema_root sr
            ON LOWER(TRIM(sstm.iav_sistemaid)) = sr.dyn_id

        -- Datos de la sala (si es punto de venta)
        LEFT JOIN {TABLE_ACCOUNT} a
            ON tb.cdr_LocalId = a.AccountId
        LEFT JOIN {TABLE_PARTNER} sl_prtnr
            ON a.cdr_partnerid = sl_prtnr.iav_partnerId
        LEFT JOIN {TABLE_SISTEMA} sl_sstm
            ON sl_sstm.iav_sistemaid = sl_prtnr.iav_sistemaid
        LEFT JOIN v_sistema_root sl_sr
            ON LOWER(TRIM(sl_sstm.iav_sistemaid)) = sl_sr.dyn_id

        -- StringMaps: traducciones de códigos a texto
        LEFT JOIN v_stringmaps_tx smb_pmt
            ON tb.cdr_PaymentMethod = smb_pmt.AttributeValue 
           AND smb_pmt.AttributeName = 'cdr_paymentmethod'
        LEFT JOIN v_stringmaps_tx smb_sts
            ON tb.statuscode = smb_sts.AttributeValue 
           AND smb_sts.AttributeName = 'statuscode'
        LEFT JOIN v_stringmaps_tx smb_tppr
            ON tb.cdr_paymentprovider = smb_tppr.AttributeValue 
           AND smb_tppr.AttributeName = 'cdr_paymentprovider'

        -- Comisiones aplicables
        LEFT JOIN v_comisiones cm
            ON tb.cdr_PaymentMethod = cm.method_value
           AND cm.type_code = tb.cdr_TransactionType
           AND prtnr.iav_partnerId = cm.id_partner

        -- Gestor VIP asignado
        LEFT JOIN v_gestor_tx g
            ON g.cdr_transactionId = tb.cdr_transactionId

        -- Transacción origen (del OUTER APPLY del SP)
        LEFT JOIN transaccion_origen o
            ON o.cdr_transactionId = tb.cdr_originaltransactionid

        -- Cobros anteriores (para ese campo raro de fecha del cobro anterior)
        LEFT JOIN cobros_anteriores_final ca
            ON ca.cdr_transactionId = tb.cdr_transactionId

        -- Cache dispositivos
        LEFT JOIN v_dispositivo_cobros disp
            ON tb.cdr_transactionId = disp.id_withdraw_dyn

        -- SSIS: "Buscar Nodo Jugador" - trae todos los IDs del jugador
        LEFT JOIN {TABLE_DIM_NODOS} nodo_jug
            ON CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid
                ELSE 
                    CASE 
                        WHEN tb.cdr_PaymentMethod IN ({','.join(map(str, PAYMENT_METHODS_BY_MODIFIED))}) THEN
                            CASE WHEN tb.ModifiedOn >= c.cdr_licensechangedate 
                                 THEN c.cdr_playernodeid 
                                 ELSE c.cdr_oldplayernodeid 
                            END
                        ELSE 
                            CASE WHEN tb.CreatedOn >= c.cdr_licensechangedate 
                                 THEN c.cdr_playernodeid 
                                 ELSE c.cdr_oldplayernodeid 
                            END
                    END
            END = nodo_jug.nodes_id
            AND sr.src_system_id = nodo_jug.system_id

        -- SSIS: "Conditional Split + Buscar Sala"
        -- En el SSIS solo hace lookup si es punto de venta, aquí LEFT JOIN lo simula:
        -- si a.AccountId es NULL (no es punto de venta) no hay match y sala_dim.* queda NULL
        -- Luego el COALESCE prioriza sala sobre jugador (simula el Union All del SSIS)
        LEFT JOIN {TABLE_DIM_SALA} sala_dim
            ON CAST(a.iav_nodo AS INT) = sala_dim.hall_node_id
            AND sl_sr.src_system_id = sala_dim.id_system

        -- SSIS: "Buscar Sala Siebel ID" - lookup por código cuando Dynamics no trae la sala
        LEFT JOIN v_cache_siebel siebel
            ON tb.cdr_Code = siebel.id_siebel
            AND sr.src_system_id = siebel.id_system

        -- Lookups a dimensiones para sacar los IDs
        LEFT JOIN {TABLE_DIM_ESTADO} dim_estado
            ON tb.statuscode = dim_estado.id_status
        
        LEFT JOIN {TABLE_DIM_GESTOR} dim_gestor
            ON g.id_manager = dim_gestor.id_manager_online
        
        LEFT JOIN {TABLE_DIM_MEDIO} dim_medio
            ON tb.cdr_PaymentMethod = dim_medio.cod_withdraw_method
        
        LEFT JOIN {TABLE_DIM_PROVEEDOR} dim_prov
            ON tb.cdr_paymentProvider = dim_prov.cod_payment_provider
        
        LEFT JOIN {TABLE_DIM_DISPOSITIVO_ONLINE} dim_disp_online
            ON disp.online_device = dim_disp_online.online_device

        {where_clause}
    """)

    has_rows = len(spark.sql("SELECT 1 FROM tmp_cobros_cdrid LIMIT 1").take(1)) > 0
    log.info(f"Vista final: {'con registros' if has_rows else 'sin registros'}")
except Exception as e:
    log.error(f"ERROR creando vista final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Escritura a Delta

# COMMAND ----------

try:
    log.info("Leyendo vista final")
    df_source = spark.sql("SELECT * FROM tmp_cobros_cdrid")

    log.info(f"Registros a procesar: {'> 0' if has_rows else '0'}")
    log.info(f"Rango: {START_DATE} -> {END_DATE}, columna: {date_column}")

    max_checkpoint_date = None
    if has_rows:
        max_checkpoint_date = spark.sql("SELECT MAX(filter_date) AS mx FROM tmp_cobros_cdrid").first().mx

    # Agregar columnas de auditoría
    df_source = functions_delta.add_audit_columns(spark, df_source)
    log.info("Columnas de auditoría añadidas")
    df_source = df_source.drop_duplicates(["id_withdraw_dyn", "id_withdraw_method"])
    log.info("duplicados eliminados")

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

# Actualizar checkpoint (excepto en ByDate que es reproceso puntual)
try:
    if MODE != 'ByDate' and max_checkpoint_date is not None:
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_CHECKPOINT,
            source_name=TABLE_TRANSACTION,
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id='',
            last_data_date=str(max_checkpoint_date),
            column_name_data_date=date_column,
            load_type=MODE,
            type_key="Single date column"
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
        "v_stringmaps_tx",
        "v_sistema_root", 
        "v_dispositivo_cobros",
        "v_cache_nodos_jugador",
        "v_cache_salas",
        "v_cache_siebel"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
            log.info(f"Uncached: {table}")
        except Exception as e:
            log.warning(f"Warning uncaching {table}: {e}")
    
    # Limpiar vistas temporales
    temp_views = [
        "v_stringmaps_tx",
        "v_sistema_root",
        "v_comisiones",
        "v_gestor_tx",
        "v_dispositivo_cobros",
        "v_cache_nodos_jugador",
        "v_cache_salas",
        "v_cache_siebel",
        "tmp_cobros_cdrid"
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
