# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact CustomerCard Balances Online
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Calcula el balance de usuarios Online a una fecha/hora específica.
# MAGIC
# MAGIC **Países soportados:** ARG, COL, ESP, PAN, MEX
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Recibe transaction_date_hour como parámetro
# MAGIC 2. Calcula el último balance por nodo (Credit o Debit)
# MAGIC 3. Filtra balances > 0 y FechaRegistro <= transaction_date_hour
# MAGIC 4. Enriquece con dimensiones y timezone
# MAGIC 5. Delete + Insert en tabla destino
# MAGIC
# MAGIC **Fuente:** BGT Madrid (transactions, journalentries, accounts)
# MAGIC
# MAGIC **Destino:** gold_products.online.fact_customercard_balances_{country}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from utils.logs import Log
from utils import functions_util, functions_delta
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters Configuration

# COMMAND ----------

# Creating widgets for leveraging parameters
# dbutils.widgets.text("transaction_date_hour", "", "transaction_date_hour")
# dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
# dbutils.widgets.dropdown("COUNTRY", "ESP", ["ESP", "COL", "PAN", "MEX", "ARG"])
# dbutils.widgets.removeAll()

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
COUNTRY = dbutils.widgets.get("COUNTRY")
country = COUNTRY.lower()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# === TABLAS ORIGEN - BGT (Solo Madrid, SistemaId=3) ===
TABLE_TRANSACTIONS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.transactions"
TABLE_JOURNALENTRIES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.journalentries"
TABLE_ACCOUNTS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.accounts"

# === TABLAS ORIGEN - NODOS ===
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODES_ROOT_CALENDAR = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# === TABLAS AUXILIARES ===
AUX_CATALOG = f"{CATALOG_PREFIX}silver_staging"
AUX_SCHEMA = "etl"

# === TABLAS DESTINO ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = f"fact_customercard_balances_{country}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# === TABLAS AUXILIARES (nombres completos) ===
AUX_TABLE_NODES = f"aux_nodes_online_{DST_TABLE}"
AUX_TABLE_ACCOUNT = f"aux_account_online_{DST_TABLE}"
AUX_FULL_TABLE_NODES = f"{AUX_CATALOG}.{AUX_SCHEMA}.{AUX_TABLE_NODES}"
AUX_FULL_TABLE_ACCOUNT = f"{AUX_CATALOG}.{AUX_SCHEMA}.{AUX_TABLE_ACCOUNT}"

# === TABLAS ENRIQUECIMIENTO ===
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"

# === PARTNER IDS POR PAÍS (del SSIS) ===
PARTNER_IDS_MAP = {
    'ARG': [1721584],           # Argentina CABA
    'COL': [335110],            # Colombia Online
    'ESP': [5184, 11397],       # Madrid Online, Nacional
    'PAN': [404055],            # Panama Online
    'MEX': [23749]              # Mexico Online
}

PARTNER_IDS = PARTNER_IDS_MAP.get(COUNTRY, [])
PARTNER_IDS_STR = ','.join([str(p) for p in PARTNER_IDS])

# === SISTEMA ID (siempre Madrid = 3) ===
SISTEMA_ID = 3

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs Configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | MODE={MODE}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get transaction_date_hour

# COMMAND ----------

try:
    transaction_date_hour = dbutils.widgets.get("transaction_date_hour")
    transaction_date_hour = datetime.strptime(transaction_date_hour, "%Y-%m-%d %H:%M:%S")
    log.info(f"transaction_date_hour: {transaction_date_hour}")
    
except Exception as ex:
    log.error(f"ERROR GETTING transaction_date_hour --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Convert transaction_date_hour to UTC for filtering

# COMMAND ----------

try:
    log.info("START GETTING time_zone FOR UTC CONVERSION")

    tz_row = spark.sql(f"""
        SELECT time_zone
        FROM {TABLE_NODES_ROOT_CALENDAR}
        WHERE node_root_bgt_id IN ({PARTNER_IDS_STR})
          AND src_system_id = {SISTEMA_ID}
        QUALIFY ROW_NUMBER() OVER (ORDER BY time_zone) = 1
    """).first()

    if tz_row is None:
        raise ValueError("No time_zone found in nodes_root_countries_calendar for the given partner ids")

    tz_country = tz_row.time_zone
    transaction_date_hour_utc = spark.sql(
        f"SELECT to_utc_timestamp(timestamp('{transaction_date_hour}'), '{tz_country}') AS ts"
    ).first().ts

    transaction_date_hour_utc_str = transaction_date_hour_utc.strftime("%Y-%m-%d %H:%M:%S")
    log.info(f"transaction_date_hour_utc: {transaction_date_hour_utc_str} | time_zone={tz_country}")

except Exception as ex:
    log.error(f"ERROR CONVERTING transaction_date_hour TO UTC --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crear Vista de Balance (aux_view)

# COMMAND ----------

try:
    log.info(f"START CREATING aux_view")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW aux_view AS
        SELECT 
            a.*,
            -- =====================================================
            -- Row Number para obtener el último registro por nodo
            -- =====================================================
            ROW_NUMBER() OVER (
                PARTITION BY bgt_nodes_id 
                ORDER BY j_JournalEntryMax DESC
            ) AS RowNum
            
        FROM (
            -- =====================================================
            -- Subquery Credit: último journal entry por crédito
            -- =====================================================
            SELECT 
                a1.bgt_nodes_id,
                a1.j_JournalEntryMax,
                a2.j_CreditBalance AS Balance,
                a2.j_CreationDate
            FROM (
                SELECT 
                    acc.bgt_nodes_id,
                    MAX(j.j_JournalEntriesId) AS j_JournalEntryMax
                FROM {TABLE_TRANSACTIONS} t
                INNER JOIN {TABLE_JOURNALENTRIES} j 
                    ON j.j_TransactionsNr = t.t_TransactionsId
                INNER JOIN {AUX_FULL_TABLE_ACCOUNT} acc
                    ON acc.a_AccountsId = j.j_CreditAccountNr 
                   AND j.j_StatusNr = 100001
                WHERE t.t_CreationDate < '{transaction_date_hour_utc_str}'
                GROUP BY acc.bgt_nodes_id
            ) a1
            INNER JOIN {TABLE_JOURNALENTRIES} a2 
                ON a2.j_JournalEntriesId = a1.j_JournalEntryMax
            
            UNION ALL
            
            -- =====================================================
            -- Subquery Debit: último journal entry por débito
            -- =====================================================
            SELECT 
                a1.bgt_nodes_id,
                a1.j_JournalEntryMax,
                a2.j_DebitBalance AS Balance,
                a2.j_CreationDate
            FROM (
                SELECT 
                    acc.bgt_nodes_id,
                    MAX(j.j_JournalEntriesId) AS j_JournalEntryMax
                FROM {TABLE_TRANSACTIONS} t
                INNER JOIN {TABLE_JOURNALENTRIES} j 
                    ON j.j_TransactionsNr = t.t_TransactionsId
                INNER JOIN {AUX_FULL_TABLE_ACCOUNT} acc
                    ON acc.a_AccountsId = j.j_DebitAccountNr 
                   AND j.j_StatusNr = 100001
                WHERE t.t_CreationDate < '{transaction_date_hour_utc_str}'
                GROUP BY acc.bgt_nodes_id
            ) a1
            INNER JOIN {TABLE_JOURNALENTRIES} a2 
                ON a2.j_JournalEntriesId = a1.j_JournalEntryMax
        ) a
    """)
    
    log.info(f"aux_view created successfully")
    
except Exception as ex:
    log.error(f"ERROR CREATING aux_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crear Vista Filtrada (aux2_view)

# COMMAND ----------

try:
    log.info(f"START CREATING aux2_view")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW aux2_view AS
        SELECT 
            -- =====================================================
            -- Datos de Balance
            -- =====================================================
            a.bgt_nodes_id,
            a.j_JournalEntryMax,
            a.Balance,
            a.j_CreationDate,
            
            -- =====================================================
            -- Fecha de Transacción
            -- =====================================================
            CAST('{transaction_date_hour}' AS TIMESTAMP) AS transactions_date,
            
            -- =====================================================
            -- Clave de fecha/hora (YYYYMMDDHH)
            -- =====================================================
            CAST(
                ((YEAR(CAST('{transaction_date_hour}' AS TIMESTAMP)) * 100 + 
                  MONTH(CAST('{transaction_date_hour}' AS TIMESTAMP))) * 100 + 
                  DAY(CAST('{transaction_date_hour}' AS TIMESTAMP))) * 100 + 
                  HOUR(CAST('{transaction_date_hour}' AS TIMESTAMP))
                AS INT
            ) AS transactions_date_hour,
            
            -- =====================================================
            -- Metadatos de País y Sistema
            -- =====================================================
            '{COUNTRY}' AS cod_country,
            CAST({SISTEMA_ID} AS INT) AS src_system_id
            
        FROM aux_view a
        
        -- =====================================================
        -- Filtros: Balance > 0 y solo el último registro
        -- =====================================================
        WHERE ABS(a.Balance) > 0
          AND a.RowNum = 1
    """)
    
    log.info(f"aux2_view created successfully")
    
except Exception as ex:
    log.error(f"ERROR CREATING aux2_view --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crear DataFrame Final con Enriquecimiento

# COMMAND ----------

try:
    log.info(f"START CREATING df_final")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_final AS
        SELECT 
            -- =====================================================
            -- Identificadores
            -- =====================================================
            a.bgt_nodes_id,
            a.j_JournalEntryMax AS last_journal_id,
            
            -- =====================================================
            -- Balance
            -- =====================================================
            a.Balance AS balance_amount,
            a.j_CreationDate AS journal_creation_date,
            
            -- =====================================================
            -- Fechas de Transacción
            -- =====================================================
            a.transactions_date AS transactions_local_creation_date,
            a.transactions_date_hour AS transactions_local_creation_date_hour,
            
            -- =====================================================
            -- Metadatos
            -- =====================================================
            a.cod_country,
            a.src_system_id,
            
            -- =====================================================
            -- Enriquecimiento con Dim Nodes
            -- =====================================================
            dn.id_node AS id_node,
            dn.id_terminal,
            dn.id_customercard,
            dn.id_license,
            dn.id_hall,
            dn.id_partnership,
            dn.id_thirdparties,
            dn.id_geography,
            
            -- =====================================================
            -- Timezone y Fechas UTC
            -- =====================================================
            nrcc.time_zone,
            convert_timezone(nrcc.time_zone, 'UTC', a.transactions_date) AS transactions_creation_date,
            
            -- =====================================================
            -- Fecha de Jornada de Negocio
            -- =====================================================
            TIMESTAMPADD(HOUR, nrcc.offset_business_time, a.transactions_date) AS transactions_local_business_creation_date
            
        FROM aux2_view a
        
        -- =====================================================
        -- JOIN con Dim Nodes
        -- =====================================================
        LEFT JOIN {TABLE_DIM_NODES} dn
            ON dn.nodes_id = a.bgt_nodes_id 
           AND dn.system_id = a.src_system_id
        
        -- =====================================================
        -- JOIN con Nodos Activos y Calendario
        -- =====================================================
        INNER JOIN {TABLE_ACTIVE_NODES} an
            ON a.bgt_nodes_id = an.bgt_nodes_id 
           AND a.src_system_id = an.src_system_id
           AND an.is_test = false
           
        INNER JOIN {TABLE_NODES_ROOT_CALENDAR} nrcc
            ON an.node_root_bgt_id = nrcc.node_root_bgt_id 
           AND an.src_system_id = nrcc.src_system_id
        
        -- Filtro por registration_date (usuarios que ya existían)
        INNER JOIN {AUX_FULL_TABLE_NODES} n
            ON a.bgt_nodes_id = n.bgt_nodes_id
           AND a.src_system_id = n.src_system_id
           AND n.registration_date <= a.transactions_date
    """)
    
    df_final = spark.sql("SELECT * FROM v_final")
    log.info(f"df_final created successfully")
    
except Exception as ex:
    log.error(f"ERROR CREATING df_final --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Audit Columns

# COMMAND ----------

try:
    log.info(f"START CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
    df_final = functions_delta.add_audit_columns(spark, df_final)
    log.info(f"FINISH CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"ERROR CREATING AUDIT COLUMNS FOR {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Destination Table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_final)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREADY EXIST")
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Delete Records by Date

# COMMAND ----------

try:
    log.info(f"START DELETING RECORDS IN {DST_FULL_TABLE_NAME}")
    
    spark.sql(f"""
        DELETE FROM {DST_FULL_TABLE_NAME} 
        WHERE transactions_local_creation_date = '{transaction_date_hour}'
    """)
    
    log.info(f"RECORDS DELETED IN {DST_FULL_TABLE_NAME}")
    
except Exception as ex:
    log.error(f"ERROR DELETING RECORDS IN {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write Destination Table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
    functions_delta.insert_data_uc_schema_evolution_append(spark, DST_FULL_TABLE_NAME, df_final)
    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME} --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup and Close

# COMMAND ----------

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.catalog.dropTempView("aux_view")
    spark.catalog.dropTempView("aux2_view")
    spark.catalog.dropTempView("v_final")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
