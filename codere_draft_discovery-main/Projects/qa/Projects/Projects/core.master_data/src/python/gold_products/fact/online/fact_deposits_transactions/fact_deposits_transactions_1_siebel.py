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
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../../../constants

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
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE
TABLE_MADRID_JOURNAL_ENTRIES = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.journalentries"
TABLE_MADRID_TRANSACTIONS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.transactions"
TABLE_MADRID_ACCOUNTS = f"{CATALOG_PREFIX}silver_bgt_madrid.madrid_paymentservice.accounts"

TABLE_VICTORIA_JOURNAL_ENTRIES = f"{CATALOG_PREFIX}silver_bgt_victoria.victoria_paymentservice.journalentries"
TABLE_VICTORIA_TRANSACTIONS = f"{CATALOG_PREFIX}silver_bgt_victoria.victoria_paymentservice.transactions"
TABLE_VICTORIA_ACCOUNTS = f"{CATALOG_PREFIX}silver_bgt_victoria.victoria_paymentservice.accounts"

TABLE_VALENCIA_JOURNAL_ENTRIES = f"{CATALOG_PREFIX}silver_bgt_valencia.valencia_paymentservice.journalentries" 
TABLE_VALENCIA_TRANSACTIONS = f"{CATALOG_PREFIX}silver_bgt_valencia.valencia_paymentservice.transactions"
TABLE_VALENCIA_ACCOUNTS = f"{CATALOG_PREFIX}silver_bgt_valencia.valencia_paymentservice.accounts"

TABLE_ROOT_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt" 
TABLE_ACTIVES_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# PARÁMETROS PARA JOINS ADICIONALES
TABLE_DIM_SALAS = f"{CATALOG_PREFIX}gold_products.corporate.dim_hall"  
TABLE_DIM_TERMINAL = f"{CATALOG_PREFIX}gold_products.sportbook.dim_terminals"  

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"  
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_deposits_siebel"  
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['id_system', 'code_node', 'id_siebel']  # Claves para merge

# PARÁMETROS DE CHECKPOINT
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
PRIMARY_KEY = "id_siebel"  # Campo para el checkpoint

# Valores constantes para sistemas
SISTEMA_ID_MADRID = 3
SISTEMA_ID_VICTORIA = 2
SISTEMA_ID_VALENCIA = 2

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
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
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT} 
            WHERE table_name = '{DST_TABLE}' 
            AND schema_name = '{DST_SCHEMA}'
        """).first().last_data_date
        
        START_DATE = str(last_checkpoint_value)
        
        # Query para fecha máxima de creación en transacciones (ajustado a las tablas)
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(t_CreationDate) as fecha FROM {TABLE_MADRID_TRANSACTIONS} WHERE t_CreationDate >= '{START_DATE}'
                UNION ALL
                SELECT MAX(t_CreationDate) as fecha FROM {TABLE_VICTORIA_TRANSACTIONS} WHERE t_CreationDate >= '{START_DATE}'
                UNION ALL
                SELECT MAX(t_CreationDate) as fecha FROM {TABLE_VALENCIA_TRANSACTIONS} WHERE t_CreationDate >= '{START_DATE}'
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
            # Convertir a string para uso en queries SQL
            START_DATE = str(START_DATE)
            END_DATE = str(END_DATE)
            log.info(f"PROCESS DATA {DST_TABLE} FROM {START_DATE} TO {END_DATE}")
        elif (DATE_INI_str == 'null' or DATE_INI_str == '') and (DATE_FIN_str == 'null' or DATE_FIN_str == ''):
            raise ValueError("TO PROCESS DATA BY MODE 'BYDATE' VALUES NEED TO BE ENTERED")
        else:
            raise ValueError("ERROR IN DATE VALUES")
        
    else:  # Full mode
        log.info(f"MODE Full: Processing all data")
        START_DATE = '1900-01-01'
        
        # Para Full: sin filtro WHERE
        END_DATE = spark.sql(f"""
            SELECT MAX(fecha) as max_date FROM (
                SELECT MAX(t_CreationDate) as fecha FROM {TABLE_MADRID_TRANSACTIONS}
                UNION ALL
                SELECT MAX(t_CreationDate) as fecha FROM {TABLE_VICTORIA_TRANSACTIONS}
                UNION ALL
                SELECT MAX(t_CreationDate) as fecha FROM {TABLE_VALENCIA_TRANSACTIONS}
            )
        """).first().max_date
    
    # Convertir a string si es necesario
    END_DATE = str(END_DATE) if END_DATE else str(datetime.now().date())
    
    log.info(f"Processing data from {START_DATE} to {END_DATE}")
    
except Exception as ex:
    log.error(f"ERROR GETTING CHECKPOINT OR DATE RANGE --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Auxiliar: Nodos ALL

# COMMAND ----------

try:
    log.info("START - Creating Vista Auxiliar 3: Nodos ALL")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW tmp_nodos_all AS
    SELECT      nra.src_system_id AS id_system,
                nra.src_system_name AS system_desc,
                nra.node_root_bgt_id AS node_root_id,
                nra.node_root_bgt_name AS node_root_desc,
                na.bgt_nodes_id AS node_id, 
                na.bgt_node_name AS node_name, 
                nra.customer_cards_node_bgt_id AS customer_cards_node_id, 
                nra.customer_cards_node_bgt_name AS customer_cards_name, 
                nra.is_node_online AS node_online,
                na.bgt_node_types_cd AS node_type, 
                na.bgt_parent_nodes_id AS parent_node, 
                na.bgt_node_type_name AS node_type_name,
                na.src_system_id AS provider_id,
                nra.type_customer_card_name as card_type,
                na.bgt_creation_date as creation_date
                FROM  {TABLE_ROOT_ACTIVES_NODES_BGT} AS nra 
                LEFT JOIN
                {TABLE_ACTIVES_NODES_BGT} AS na 
                ON nra.node_root_bgt_id = na.node_root_bgt_id AND na.is_test = false
    """)
    
    log.info("Vista Auxiliar 3: Nodos created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Auxiliar 3: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista: Datos para Madrid (SistemaId=3)

# COMMAND ----------

try:
    log.info("START - Creating Vista: Datos para Madrid")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_madrid_data AS
        SELECT DISTINCT id_system, code_node, id_siebel, creation_date
        FROM (
            SELECT DISTINCT {SISTEMA_ID_MADRID} AS id_system, 
                a.a_NodesNr AS code_node,
                CASE 
                    WHEN charindex('Siebel ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, len('Siebel ID:')+1, len(t.t_Comment)-len('Siebel ID:')) AS STRING)
                    WHEN charindex('Transaction ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, charindex('Transaction ID:', t.t_Comment)+len('Transaction ID:')+1, 7) AS STRING)
                    WHEN charindex('Dynamics ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, len('Dynamics ID:')+1, len(t.t_Comment)-len('Dynamics ID:')) AS STRING)
                    ELSE NULL 
                END AS id_siebel,
                t.t_CreationDate AS creation_date
            FROM {TABLE_MADRID_JOURNAL_ENTRIES} j
            JOIN {TABLE_MADRID_TRANSACTIONS} t ON j.j_TransactionsNr = t.t_TransactionsId
            JOIN {TABLE_MADRID_ACCOUNTS} a ON j.j_DebitAccountNr = a.a_AccountsId
            JOIN tmp_nodos_all n ON a.a_NodesNr = n.node_id AND n.id_system = {SISTEMA_ID_MADRID}
            WHERE j.j_StatusNr = 100001
                AND n.node_type NOT IN (10111, 102)
                AND t.t_CreationDate >= '{START_DATE}' AND t.t_CreationDate <= '{END_DATE}'
                AND t.t_TransactionTypesNr IN (61,62,2008,2009)
                AND t.t_Comment IS NOT NULL
        ) t
        WHERE id_siebel IS NOT NULL
    """)
    
    log.info("Vista Madrid created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Madrid: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista: Datos para Victoria (SistemaId=2)

# COMMAND ----------

try:
    log.info("START - Creating Vista: Datos para Victoria")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_victoria_data AS
        SELECT DISTINCT id_system, code_node, id_siebel, creation_date
        FROM (
            SELECT DISTINCT {SISTEMA_ID_VICTORIA} AS id_system, 
                a.a_NodesNr AS code_node,
                CASE 
                    WHEN charindex('Siebel ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, len('Siebel ID:')+1, len(t.t_Comment)-len('Siebel ID:')) AS STRING)
                    WHEN charindex('Transaction ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, charindex('Transaction ID:', t.t_Comment)+len('Transaction ID:')+1, 7) AS STRING)
                    WHEN charindex('Dynamics ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, len('Dynamics ID:')+1, len(t.t_Comment)-len('Dynamics ID:')) AS STRING)
                    ELSE NULL 
                END AS id_siebel,
                t.t_CreationDate AS creation_date
            FROM {TABLE_VICTORIA_JOURNAL_ENTRIES} j
            JOIN {TABLE_VICTORIA_TRANSACTIONS} t ON j.j_TransactionsNr = t.t_TransactionsId
            JOIN {TABLE_VICTORIA_ACCOUNTS} a ON j.j_DebitAccountNr = a.a_AccountsId
            JOIN tmp_nodos_all n ON a.a_NodesNr = n.node_id AND n.id_system = {SISTEMA_ID_VICTORIA}
            WHERE j.j_StatusNr = 100001
                AND n.node_type NOT IN (10111, 102)
                AND t.t_CreationDate >= '{START_DATE}' AND t.t_CreationDate <= '{END_DATE}'
                AND t.t_TransactionTypesNr IN (61,62,2008,2009)
                AND t.t_Comment IS NOT NULL
        ) t
        WHERE id_siebel IS NOT NULL
    """)
    
    log.info("Vista Victoria created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Victoria: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista: Datos para Valencia (SistemaId=2)

# COMMAND ----------

try:
    log.info("START - Creating Vista: Datos para Valencia")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_Valencia_data AS
        SELECT DISTINCT id_system, code_node, id_siebel, creation_date
        FROM (
            SELECT DISTINCT {SISTEMA_ID_VALENCIA} AS id_system, 
                a.a_NodesNr AS code_node,
                CASE 
                    WHEN charindex('Siebel ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, len('Siebel ID:')+1, len(t.t_Comment)-len('Siebel ID:')) AS STRING)
                    WHEN charindex('Transaction ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, charindex('Transaction ID:', t.t_Comment)+len('Transaction ID:')+1, 7) AS STRING)
                    WHEN charindex('Dynamics ID:', t.t_Comment) <> 0 THEN CAST(substring(t.t_Comment, len('Dynamics ID:')+1, len(t.t_Comment)-len('Dynamics ID:')) AS STRING)
                    ELSE NULL 
                END AS id_siebel,
                t.t_CreationDate AS creation_date
            FROM {TABLE_VALENCIA_JOURNAL_ENTRIES} j
            JOIN {TABLE_VALENCIA_TRANSACTIONS} t ON j.j_TransactionsNr = t.t_TransactionsId
            JOIN {TABLE_VALENCIA_ACCOUNTS} a ON j.j_DebitAccountNr = a.a_AccountsId
            JOIN tmp_nodos_all n ON a.a_NodesNr = n.node_id AND n.id_system = {SISTEMA_ID_VALENCIA}
            WHERE j.j_StatusNr = 100001
                AND n.node_type NOT IN (10111, 102)
                AND t.t_CreationDate >= '{START_DATE}' AND t.t_CreationDate <= '{END_DATE}'
                AND t.t_TransactionTypesNr IN (61,62,2008,2009)
                AND t.t_Comment IS NOT NULL
        ) t
        WHERE id_siebel IS NOT NULL
    """)
    
    log.info("Vista Valencia created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Valencia: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista: Union de los tres sistemas

# COMMAND ----------

try:
    log.info("START - Creating Vista: Union de los tres sistemas")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_union_id_siebels AS
        SELECT id_system, code_node, id_siebel, creation_date
        FROM tmp_madrid_data
        UNION ALL
        SELECT id_system, code_node, id_siebel, creation_date
        FROM tmp_victoria_data
        UNION ALL
        SELECT id_system, code_node, id_siebel, creation_date
        FROM tmp_Valencia_data
    """)
    
    log.info("Vista Union created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Union: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista: Enriquecimiento con Nodos (join con tmp_nodos_all)

# COMMAND ----------

try:
    log.info("START - Creating Vista: Enriquecimiento con Nodos")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_enriched_with_nodes AS
        SELECT u.*,
            n.system_desc, n.node_root_id, n.node_root_desc, n.node_id, n.node_name,
            n.customer_cards_node_id, n.customer_cards_name, n.node_online, n.node_type,
            n.parent_node, n.node_type_name, n.provider_id, n.card_type
        FROM tmp_union_id_siebels u
        LEFT JOIN tmp_nodos_all n
            ON u.id_system = n.id_system AND u.code_node = n.node_id
    """)
    
    log.info("Vista Enriched with Nodes created successfully")
    
except Exception as e:
    log.error(f"Error creating Vista Enriched with Nodes: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista: Placeholder para joins con dim_salas y dim_terminal

# COMMAND ----------

try:
    log.info("START - Creating Vista: Joins con dim_salas y dim_terminal")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW tmp_final_with_joins AS

        SELECT e.*, t.terminal_node_id, s.hall_node_id
        FROM tmp_enriched_with_nodes e
        LEFT JOIN {TABLE_DIM_TERMINAL} t ON e.code_node = t.cod_node_type  
        LEFT JOIN {TABLE_DIM_SALAS} s ON t.id_hall = s.id_hall 
    """)
    
    log.info("Vista Final with Joins created successfully (placeholder - completa los joins)")
    
except Exception as e:
    log.error(f"Error creating Vista Final with Joins: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Final Data (usa tmp_final_with_joins o ajusta según completes arriba)

# COMMAND ----------

try:
    log.info(f"START READ FINAL DATA FROM tmp_final_with_joins")
    
    # Leer los datos de la vista final (ajusta a tmp_final_with_joins una vez completes)
    df_source = spark.sql("SELECT * FROM tmp_final_with_joins")  
    
    # Obtener el máximo CreationDate para checkpoint
    max_checkpoint_date = df_source.agg(max("creation_date").alias("max_date")).collect()[0]['max_date']
    
    # # Eliminar columna temporal si es necesario
    # df_source = df_source.drop("CreationDate")
    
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
        
        # Obtener también el máximo id_siebel para el checkpoint (ajustar si es necesario)
        max_id_df = spark.sql(f"""
            SELECT MAX(id_siebel) as max_id 
            FROM tmp_union_id_siebels  -- Ajusta a tu vista final
        """)
        max_id = max_id_df.collect()[0]['max_id']
        
        # Registrar checkpoint con el máximo creation_date encontrado
        functions_delta.register_checkpoint(
            spark=spark,
            catalog=DST_CATALOG,
            schema=SCHEMA_CHECKPOINT,
            table_name_control=TABLE_NAME_CHECKPOINT,
            source_name=f"{TABLE_MADRID_TRANSACTIONS}, {TABLE_VICTORIA_TRANSACTIONS}, {TABLE_VALENCIA_TRANSACTIONS}",
            schema_name=DST_SCHEMA,
            table_name=DST_TABLE,
            last_id=str(max_id) if max_id else '',
            last_data_date=max_checkpoint_date, 
            column_name_data_date="creation_date", 
            load_type=MODE,
            type_key="Por columna creation_date" 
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

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS tmp_nodos_all")
    spark.sql("DROP VIEW IF EXISTS tmp_madrid_data")
    spark.sql("DROP VIEW IF EXISTS tmp_victoria_data")
    spark.sql("DROP VIEW IF EXISTS tmp_valencia_data")
    spark.sql("DROP VIEW IF EXISTS tmp_union_id_siebels")
    spark.sql("DROP VIEW IF EXISTS tmp_enriched_with_nodes")
    spark.sql("DROP VIEW IF EXISTS tmp_final_with_joins")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
