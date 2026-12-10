# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

# This Notebook needs Cluster with Runtime 17 
from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="bgt" # Esquema de destino
DST_TABLE = "active_nodes_bgt"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

SRC_CATALOG_DYNAMICS = f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo fuente CRM Dynamics
SRC_SCHEMA_DYNAMICS  = "codereid_cdrid_mscrm"              # Esquema fuente CRM Dynamics
SRC_SCHEMA_DYNAMICS_CABA = "caba_mscrm"                       # Esquema fuente CRM CABA

LST_KEY =["src_system_id","bgt_nodes_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ###INITIAL QUERY

# COMMAND ----------

try:
    log.info(f"START CREATING INITIAL QUERY")
    query = f"""
    SELECT
    n.src_system_id
    ,s.bbdd_user_service
    ,n.node_root_bgt_id  
    ,n.node_root_bgt_name 
    ,coalesce(n.customer_cards_node_bgt_id,-1) as customer_cards_node_bgt_id 
    ,n.is_node_online  
    ,coalesce(n.rebook_node_bgt_id,-1) as rebook_node_bgt_id  
    ,coalesce(n.balance_container_user_node_bgt_id,-1) as balance_container_user_node_bgt_id 
    ,coalesce(n.qa_node_root_bgt_id,-1) as qa_node_root_bgt_id  
    ,coalesce(n.cc_balance_container_node_bgt_id,-1) as cc_balance_container_node_bgt_id

        --se agregan las columnas para completar los datos de sport_bet_ticket
    ,c.country     
    ,c.offset_business_time
    ,c.time_zone

    FROM {DST_CATALOG}.bgt.root_active_nodes_bgt n join
    {DST_CATALOG}.config.system_root s
    on( s.src_system_dyn_css_id = n.system_dyn_css_id )
    join {DST_CATALOG}.bgt.nodes_root_countries_calendar c
    on (
        n.src_system_id = c.src_system_id
        and n.node_root_bgt_id = c.node_root_bgt_id
        )

    """
except Exception as ex:
    log.error(f"ERROR CREATING INITIAL QUERY -->{ex}")    
    raise ex

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM INITIAL QUERY")
    df_initial = spark.sql(query)
    log.info(f"FINISH READ DATA FROM INITIAL QUERY")
except Exception as ex:
    log.error(f"READING DATA FROM INITIAL QUERY -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### TEST NODE MARKING
# MAGIC
# MAGIC Se marcan los nodos test con is_test = true según la lógica original del proceso SSIS.
# MAGIC Un nodo es considerado test si cumple CUALQUIERA de las condiciones siguientes (Pasos 1-4).

# COMMAND ----------

# MAGIC %md
# MAGIC #### Paso 1 — Nodos huérfanos (equivalente a n_NodesIdFK is null en SSIS)
# MAGIC
# MAGIC En el SSIS original, un nodo era test si no aparecía en el resultado de f_GetChildNodesIncl
# MAGIC (n_NodesIdFK era NULL en el Merge Join Left Outer).
# MAGIC En Databricks, esto se implementa como: nodos existentes en destino que NO aparecen en la
# MAGIC jerarquía fresca de su node_root_bgt_id. Se aplica dentro del bucle principal, post-merge.

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC #### Paso 2+3 — CuentaTestFlag = 1 en CRM (CDRID_ContactBase)
# MAGIC
# MAGIC Equivale a los pasos 2 y 3 del proceso SSIS original (CuentaTestFlag y CuentaTestOnline
# MAGIC son el mismo campo: cdr_IsTestAccount).
# MAGIC Se obtienen los node_ids de todos los contactos marcados como cuenta test en Dynamics.

# COMMAND ----------

try:
    log.info("START LOADING TEST NODES — Paso 2+3: CuentaTestFlag from CRM")
    query_test_crm = f"""
    SELECT
        c.ContactId                                         ,
        c.cdr_code                                          ,
        c.cdr_login                                         ,
        c.FirstName                                         ,
        c.LastName                                          ,
        c.emailaddress1                                     ,
        c.cdr_IsTestAccount                                 ,
        c.cdr_playernodeid                                  AS bgt_nodes_id,
        c.CreatedOn                                         ,
        c.ModifiedOn                                        ,
        c.statuscode                                        ,
        CASE 
            WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0 
        END                                                 AS crm_id_sistema

    FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.contactbase c

    INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId

    LEFT JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid

    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    -- CRM CABA: nodo actual (cdr_playernodeid)
    SELECT
        c.ContactId                                         ,
        c.cdr_code                                          ,
        c.cdr_login                                         ,
        c.FirstName                                         ,
        c.LastName                                          ,
        c.emailaddress1                                     ,
        c.cdr_IsTestAccount                                 ,
        c.cdr_playernodeid                                  AS bgt_nodes_id,
        c.CreatedOn                                         ,
        c.ModifiedOn                                        ,
        c.statuscode                                        ,
        CASE 
            WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0 
        END                                                 AS crm_id_sistema

    FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.contactbase c

    INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId

    LEFT JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid

    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    -- CRM CABA: nodo antiguo por cambio de licencia (cdr_oldplayernodeid)
    SELECT
        c.ContactId                                         ,
        c.cdr_code                                          ,
        c.cdr_login                                         ,
        c.FirstName                                         ,
        c.LastName                                          ,
        c.emailaddress1                                     ,
        c.cdr_IsTestAccount                                 ,
        c.cdr_oldplayernodeid                               AS bgt_nodes_id,
        c.CreatedOn                                         ,
        c.ModifiedOn                                        ,
        c.statuscode                                        ,
        CASE 
            WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0 
        END                                                 AS crm_id_sistema

    FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.contactbase c

    INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId

    LEFT JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid

    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_oldplayernodeid IS NOT NULL

    UNION ALL

    -- CRM CDRID: nodo antiguo por cambio de licencia (cdr_oldplayernodeid)
    SELECT
        c.ContactId                                         ,
        c.cdr_code                                          ,
        c.cdr_login                                         ,
        c.FirstName                                         ,
        c.LastName                                          ,
        c.emailaddress1                                     ,
        c.cdr_IsTestAccount                                 ,
        c.cdr_oldplayernodeid                               AS bgt_nodes_id,
        c.CreatedOn                                         ,
        c.ModifiedOn                                        ,
        c.statuscode                                        ,
        CASE 
            WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0 
        END                                                 AS crm_id_sistema

    FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.contactbase c

    INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId

    LEFT JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid

    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_oldplayernodeid IS NOT NULL
    """
    df_test_crm = spark.sql(query_test_crm)
    # DataFrame de (sistema, node_id) test por CRM para join eficiente en Spark.
    # FIX: se incluye crm_id_sistema porque los n_NodesId NO son globalmente únicos:
    # cada sistema (Valencia=1, Victoria=2, Madrid=3) tiene su propia secuencia en su
    # tabla umnodes. Joinar solo por n_NodesId producía contaminación cruzada entre
    # sistemas (un test en CRM Madrid marcaba como test también nodos homónimos de
    # Valencia/Victoria). Los contactos CRM con sistema 0 (desconocido) se descartan.
    df_test_ids = df_test_crm.select(
        col("bgt_nodes_id").cast("int").alias("n_NodesId"),
        col("crm_id_sistema").cast("int").alias("IdSistema")
    ).filter(col("IdSistema").isin(1, 2, 3)).distinct()
    log.info(f"TEST NODES from CRM (Paso 2+3): {df_test_ids.count()} (sistema, node) pairs")
except Exception as ex:
    log.error(f"ERROR LOADING TEST NODES (Paso 2+3) -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC #### Paso 4 — Nodo Online + nombre < 22 chars + contiene "TEST"
# MAGIC
# MAGIC Esta condición se aplica en Python sobre el DataFrame resultante de cada query dinámica,
# MAGIC ya que depende del tipo de nodo (Online) y del nombre. Ver función f_mark_test_nodes.

# COMMAND ----------

# MAGIC %md
# MAGIC #### Paso 5 — n_CreationTimestamp nulo → reemplazar por 1900-01-01
# MAGIC
# MAGIC No es un filtro de test, se aplica directamente con coalesce en el DataFrame final.
# MAGIC Ver sección READ AND INSERT DATA.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Func f_mark_test_nodes

# COMMAND ----------

def f_mark_test_nodes(df, df_test_ids):
    """
    Marca los nodos test con is_test = true sin eliminar filas.
    Aplica la lógica original SSIS (Pasos 2+3 y 4).
    
    Condiciones de test (OR entre todas):
        - Paso 2+3: n_NodesId está en df_test_ids (CuentaTestFlag=1 en CRM)
        - Paso 4 (Online):  nodoTipo == 'Online' AND len(n_Name) < 22 AND n_Name contiene 'TEST'
        - Paso 4 (Offline): nodoTipo != 'Online' AND n_Name contiene 'TEST'

    NOTA — Paso 1 (n_NodesIdFK IS NULL): se aplica por separado en el bucle principal.

    Args:
        df:            DataFrame con los nodos obtenidos por f_NodesDynamicQuery.
        df_test_ids:   DataFrame con columna n_NodesId de nodos test en CRM (Paso 2+3).
    Returns:
        DataFrame con columna is_test (boolean).
    """
    # Paso 2+3: marcar nodos cuyo (sistema, id) esté en la lista CRM test.
    # FIX: join por clave compuesta (n_NodesId, IdSistema) en lugar de solo n_NodesId,
    # para evitar contaminación cruzada entre sistemas (ver comentario en df_test_ids).
    df_test_ids_flagged = df_test_ids.withColumn("crm_test_flag", lit(True))
    df = df.join(df_test_ids_flagged, on=["n_NodesId", "IdSistema"], how="left")
    df = df.withColumn("is_crm_test", when(col("crm_test_flag").isNotNull(), lit(True)).otherwise(lit(False)))

    # Paso 4 (Online): marcar nodos Online con nombre corto que contengan TEST
    df = df.withColumn(
        "is_name_test_online",
        when(
            (upper(col("nodoTipo")) == "ONLINE") &
            (length(col("n_Name")) < 22) &
            (upper(col("n_Name")).contains("TEST")),
            lit(True)
        ).otherwise(lit(False))
    )

    # Paso 4 (Offline): marcar nodos NO Online cuyo nombre contenga TEST
    df = df.withColumn(
        "is_name_test_offline",
        when(
            (upper(col("nodoTipo")) != "ONLINE") &
            (upper(col("n_Name")).contains("TEST")),
            lit(True)
        ).otherwise(lit(False))
    )

    # Resultado final: OR entre todas las condiciones
    df = df.withColumn(
        "is_test",
        col("is_crm_test") | col("is_name_test_online") | col("is_name_test_offline")
    )
    df = df.drop("is_crm_test", "is_name_test_online", "is_name_test_offline", "crm_test_flag")

    return df

# COMMAND ----------

# MAGIC %md
# MAGIC ###Func f_GetChildNodesIncl

# COMMAND ----------

def f_GetChildNodesIncl( schema_name: str, node_id: int, view_name:str):
    """
    Crea una vista temporal con todos los nodos hijos.
    Args:
        spark (SparkSession): Sesión Spark activa.
        schema_name: nombre del esquema, se crea tambien catalogo a partir de eso.
        node_id: nodo padre.
        view_name: nombre de la vista temporal.
    Returns:
        vista temporal con todos los nodos hijos.
    """
    try:
        schema_name = schema_name.lower()

        if schema_name == 'valencia_userservice':
            catalog_name = f"{CATALOG_PREFIX}silver_bgt_valencia"
        elif schema_name == 'victoria_userservice':
            catalog_name = f"{CATALOG_PREFIX}silver_bgt_victoria"
        elif schema_name == 'madrid_userservice':
            catalog_name = f"{CATALOG_PREFIX}silver_bgt_madrid"
        else:
            raise ValueError(f"Schema {schema_name} not supported")

        query=f"""
        WITH RECURSIVE umNodes_rek (n_NodesId, n_Name, n_NodeTypesNr, n_ParentNodesNr, recursionStep) 
        AS (
        -- Base case: start with top-level parts for one bike
        SELECT n_NodesId, n_Name, n_NodeTypesNr,  n_ParentNodesNr, 1 as recursionStep
        FROM {catalog_name}.{schema_name}.umnodes 
        WHERE n_NodesId = {node_id}
        UNION ALL
        -- Recursive case: multiply quantity by parent's quantity
        SELECT child.n_NodesId, child.n_Name, child.n_NodeTypesNr, child.n_ParentNodesNr, recursionStep+1
        FROM {catalog_name}.{schema_name}.umnodes child  
        INNER JOIN umNodes_rek parent
        ON parent.n_NodesId=child.n_ParentNodesNr
        )
        SELECT * FROM umNodes_rek  LIMIT 5000000
        """
        df_nodes=spark.sql(query)
        df_nodes.createOrReplaceTempView(view_name)
    except Exception as ex:
        raise ValueError(f"Error in f_GetChildNodesIncl: {ex}")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Func f_NodesDynamicQuery

# COMMAND ----------

def f_NodesDynamicQuery( row ):
    """
    Crea consultas dinamicas para insertar los registros en la tabla actives_nodes_bgt.
    NOTA: el filtro 'upper(n_Name) not like '%TEST%'' se ha eliminado de las queries SQL
    ya que el marcado completo de nodos test se realiza en f_mark_test_nodes (Pasos 2-4).
    Args:
        row: fila de la tabla obtenida con initial_query.
    Returns:
        sql_GetNodos: string de la consulta dinamica.
    """
    try:
        sql_GetNodos = ""

        src_system_id= row.src_system_id
        node_root_bgt_id= row.node_root_bgt_id
        customer_cards_node_bgt_id= row.customer_cards_node_bgt_id
        is_node_online= row.is_node_online
        rebook_node_bgt_id= row.rebook_node_bgt_id
        balance_container_user_node_bgt_id=row.balance_container_user_node_bgt_id
        qa_node_root_bgt_id= row.qa_node_root_bgt_id
        cc_balance_container_node_bgt_id= row.cc_balance_container_node_bgt_id
        bbdd_user_service= row.bbdd_user_service

        if bbdd_user_service == 'Valencia_UserService':
            catalog_name = f"{CATALOG_PREFIX}silver_bgt_valencia"
        elif bbdd_user_service == 'Victoria_UserService':
            catalog_name = f"{CATALOG_PREFIX}silver_bgt_victoria"
        elif bbdd_user_service == 'Madrid_UserService':
            catalog_name = f"{CATALOG_PREFIX}silver_bgt_madrid"
        else:
            raise ValueError(f"Schema bbdd_user_service not supported")

        schema_name = bbdd_user_service.lower()

        f_GetChildNodesIncl(schema_name, node_root_bgt_id, "node_root_bgt_view")
        if customer_cards_node_bgt_id != -1:
            f_GetChildNodesIncl(schema_name, customer_cards_node_bgt_id, "customer_cards_node_bgt_view")
        if qa_node_root_bgt_id != -1:
            f_GetChildNodesIncl(schema_name, qa_node_root_bgt_id, "qa_node_root_bgt_view")

        if is_node_online == 0:
            # Nodos offline: Terminals, Shops, Rebook, BalanceContainer, CustomerCards, CCBalanceContainer
            # FIX (fiel al SSIS legacy): se REINTRODUCEN los filtros NOT LIKE TEST para Terminals
            # y Shops, replicando exactamente el comportamiento del SSIS original:
            #   - Terminales (10112,10115,10114,10118): NOT LIKE 'TEST%'   (solo los que EMPIEZAN por TEST)
            #   - Sala/Shops  (102):                    NOT LIKE '%TEST%'  (los que CONTIENEN TEST)
            # Se usa upper() para garantizar case-insensitive en Spark (en SQL Server era implícito
            # por la collation por defecto). El marcado por nombre en f_mark_test_nodes (Paso 4)
            # sigue aplicando solo a Online, como en el SSIS.
            sql_GetNodos = f"""
            SELECT a.*, u.n_CreationTimestamp from ( SELECT f.*, 'Terminals' nodoTipo, {src_system_id} IdSistema FROM node_root_bgt_view as f where f.n_NodeTypesNr in (10112,10115,10114,10118) and upper(f.n_Name) not like 'TEST%'
            """
            sql_GetNodos += f"""
            UNION ALL SELECT f.*, 'Shops' nodoTipo, {src_system_id} IdSistema FROM node_root_bgt_view as f where f.n_NodeTypesNr in (102) and upper(f.n_Name) not like '%TEST%'
            """
            if rebook_node_bgt_id != -1:
                sql_GetNodos += f""" UNION ALL SELECT f.n_NodesId, f.n_Name, f.n_NodeTypesNr, f.n_ParentNodesNr, 0 as n_RecursionStep, 'Rebook' nodoTipo, {src_system_id} IdSistema FROM {catalog_name}.{schema_name}.umNodes as f where f.n_NodesId = {rebook_node_bgt_id}
                """
            if balance_container_user_node_bgt_id != -1:
                sql_GetNodos += f""" UNION ALL SELECT f.n_NodesId, f.n_Name, f.n_NodeTypesNr, f.n_ParentNodesNr, 0 as n_RecursionStep, 'BalanceContainer' nodoTipo, {src_system_id} IdSistema FROM {catalog_name}.{schema_name}.umNodes as f where f.n_NodesId = {balance_container_user_node_bgt_id}
                """
            if customer_cards_node_bgt_id != -1:
                sql_GetNodos += f""" UNION ALL SELECT f.*, 'CustomerCards' nodoTipo, {src_system_id} IdSistema
                  FROM customer_cards_node_bgt_view as f where f.n_NodeTypesNr in (10111)
                """
                if cc_balance_container_node_bgt_id != -1:
                    sql_GetNodos += f" and f.n_NodesId != {cc_balance_container_node_bgt_id}"
            if cc_balance_container_node_bgt_id != -1:
                sql_GetNodos += f""" UNION ALL SELECT f.n_NodesId, f.n_Name, f.n_NodeTypesNr, f.n_ParentNodesNr, 0 as n_RecursionStep, 'CCBalanceContainer' nodoTipo, {src_system_id} IdSistema
                      FROM {catalog_name}.{schema_name}.umNodes as f
                      where f.n_NodesId = {cc_balance_container_node_bgt_id}
                    """
            sql_GetNodos += f") a join {catalog_name}.{schema_name}.umNodes u on( a.n_NodesId = u.n_NodesId )"
        else:
            # Nodos online: tipo Online, sin filtro de nombre en SQL (se marca en f_mark_test_nodes)
            sql_GetNodos = f""" SELECT a.*, u.n_CreationTimestamp from (SELECT f.*, 'Online' nodoTipo, {src_system_id} IdSistema FROM node_root_bgt_view as f where f.n_NodeTypesNr in (10111)
            """
            sql_GetNodos += f" ) a join {catalog_name}.{schema_name}.umNodes u on( a.n_NodesId = u.n_NodesId )"

        if qa_node_root_bgt_id != -1:
            sql_GetNodos += f" WHERE a.n_NodesId not in ("
            sql_GetNodos += f" SELECT fc.n_NodesId FROM qa_node_root_bgt_view as fc )"

        sql_GetNodos += " order by IdSistema, n_NodesId"

        return sql_GetNodos

    except Exception as ex:
        raise ValueError(f"Error in f_NodesDynamicQuery: {ex}")  

# COMMAND ----------

# MAGIC %md
# MAGIC ### BACKFILL is_test for historical data

# COMMAND ----------

try:
    if spark.catalog.tableExists(DST_FULL_TABLE_NAME):
        log.info(f"START BACKFILL is_test for historical data in {DST_FULL_TABLE_NAME}")
        
        # Ensure is_test column exists (ignore error if already exists)
        try:
            spark.sql(f"ALTER TABLE {DST_FULL_TABLE_NAME} ADD COLUMN is_test BOOLEAN")
        except Exception as alter_ex:
            if "already exists" in str(alter_ex).lower() or "duplicate" in str(alter_ex).lower():
                log.info("Column is_test already exists, skipping ALTER TABLE")
            else:
                raise alter_ex
        
        # Backfill Paso 2+3: CRM test accounts (estándar + CABA).
        # FIX: MERGE con clave compuesta (src_system_id, bgt_nodes_id). El sistema se
        # deriva del CRM mediante el join iav_partnerbase → iav_sistemabase.
        # Mapping iav_name: VALENCIA=1, VICTORIA=2, MADRID=3. Contactos con sistema 0
        # (desconocido) se descartan en el WHEN MATCHED.
        spark.sql(f"""
            MERGE INTO {DST_FULL_TABLE_NAME} target
            USING (
                SELECT DISTINCT
                    c.cdr_playernodeid AS bgt_nodes_id,
                    CASE
                        WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                        WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                        WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                        ELSE 0
                    END AS src_system_id
                FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.contactbase c
                INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_partnerbase prtnr
                    ON c.cdr_partnerid = prtnr.iav_partnerId
                LEFT  JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_sistemabase sstm
                    ON sstm.iav_sistemaid = prtnr.iav_sistemaid
                WHERE c.cdr_IsTestAccount = true AND c.cdr_playernodeid IS NOT NULL

                UNION ALL

                SELECT DISTINCT
                    c.cdr_playernodeid AS bgt_nodes_id,
                    CASE
                        WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                        WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                        WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                        ELSE 0
                    END AS src_system_id
                FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.contactbase c
                INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_partnerbase prtnr
                    ON c.cdr_partnerid = prtnr.iav_partnerId
                LEFT  JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_sistemabase sstm
                    ON sstm.iav_sistemaid = prtnr.iav_sistemaid
                WHERE c.cdr_IsTestAccount = true AND c.cdr_playernodeid IS NOT NULL

                UNION ALL

                SELECT DISTINCT
                    c.cdr_oldplayernodeid AS bgt_nodes_id,
                    CASE
                        WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                        WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                        WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                        ELSE 0
                    END AS src_system_id
                FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.contactbase c
                INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_partnerbase prtnr
                    ON c.cdr_partnerid = prtnr.iav_partnerId
                LEFT  JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS_CABA}.iav_sistemabase sstm
                    ON sstm.iav_sistemaid = prtnr.iav_sistemaid
                WHERE c.cdr_IsTestAccount = true AND c.cdr_oldplayernodeid IS NOT NULL

                UNION ALL

                SELECT DISTINCT
                    c.cdr_oldplayernodeid AS bgt_nodes_id,
                    CASE
                        WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                        WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                        WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                        ELSE 0
                    END AS src_system_id
                FROM {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.contactbase c
                INNER JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_partnerbase prtnr
                    ON c.cdr_partnerid = prtnr.iav_partnerId
                LEFT  JOIN {SRC_CATALOG_DYNAMICS}.{SRC_SCHEMA_DYNAMICS}.iav_sistemabase sstm
                    ON sstm.iav_sistemaid = prtnr.iav_sistemaid
                WHERE c.cdr_IsTestAccount = true AND c.cdr_oldplayernodeid IS NOT NULL
            ) source
            ON target.bgt_nodes_id   = source.bgt_nodes_id
               AND target.src_system_id = source.src_system_id
            WHEN MATCHED AND source.src_system_id IN (1, 2, 3) THEN UPDATE SET target.is_test = true
        """)
        
        # Backfill Paso 4 Online: Online nodes with short TEST name
        spark.sql(f"""
            UPDATE {DST_FULL_TABLE_NAME}
            SET is_test = true
            WHERE bgt_node_type_name = 'Online'
              AND length(bgt_node_name) < 22
              AND upper(bgt_node_name) LIKE '%TEST%'
              AND (is_test IS NULL OR is_test = false)
        """)

        # Backfill Paso 4 Offline: non-Online nodes whose name contains TEST
        spark.sql(f"""
            UPDATE {DST_FULL_TABLE_NAME}
            SET is_test = true
            WHERE bgt_node_type_name != 'Online'
              AND upper(bgt_node_name) LIKE '%TEST%'
              AND (is_test IS NULL OR is_test = false)
        """)
        
        log.info(f"FINISH BACKFILL is_test for historical data")
    else:
        log.info(f"BACKFILL SKIPPED: table {DST_FULL_TABLE_NAME} does not exist (first run)")
except Exception as ex:
    log.error(f"ERROR BACKFILL is_test -->{ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###READ AND INSERT DATA 

# COMMAND ----------

try:
    
    log.info(f"START READING DATA FOR {DST_FULL_TABLE_NAME}") 
    rows = df_initial.collect()

    for row in rows:
        query = f_NodesDynamicQuery(row)
        log.info(f"Generated Query: {query}") 
        df_dinamic_query = spark.sql(query)

        # ── MARCAJE DE NODOS TEST (Pasos 2-4) ───────────────────────────────────
        # Se aplica antes del rename para poder usar los nombres originales de columna
        # Guardar IDs frescos para el Paso 1 (huérfanos) post-merge
        df_fresh_ids = df_dinamic_query.select("n_NodesId").distinct()
        df_dinamic_query = f_mark_test_nodes(df_dinamic_query, df_test_ids)
        # ────────────────────────────────────────────────────────────────────────

        df_dinamic_query = df_dinamic_query.withColumnRenamed('n_NodesId', 'bgt_nodes_id') \
            .withColumnRenamed('n_Name', 'bgt_node_name') \
            .withColumnRenamed('n_NodeTypesNr', 'bgt_node_types_cd') \
            .withColumnRenamed('n_ParentNodesNr', 'bgt_parent_nodes_id') \
            .withColumnRenamed('recursionStep', 'bgt_recursion_step') \
            .withColumnRenamed('nodoTipo', 'bgt_node_type_name') \
            .withColumnRenamed('IdSistema', 'src_system_id') \
            .withColumnRenamed('n_CreationTimestamp', 'bgt_creation_date') \
            .withColumn("node_root_bgt_id", lit(row["node_root_bgt_id"])) \
            .withColumn("country", lit(row["country"])) \
            .withColumn("offset_business_time", lit(row["offset_business_time"])) \
            .withColumn("time_zone", lit(row["time_zone"]))

        # ── PASO 5 — n_CreationTimestamp nulo → 1900-01-01 ──────────────────────
        df_dinamic_query = df_dinamic_query.withColumn(
            "bgt_creation_date",
            coalesce(col("bgt_creation_date"), lit("1900-01-01 00:00:00.000").cast("timestamp"))
        )
        # ────────────────────────────────────────────────────────────────────────

        df_dinamic_query = functions_delta.add_audit_columns(spark, df_dinamic_query)
        functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_dinamic_query)

        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME, df_dinamic_query, LST_KEY)

        # ── PASO 1 — Nodos huérfanos para este root ─────────────────────────────
        # Detectar nodos existentes en destino que NO aparecen en la jerarquía fresca
        df_existing = spark.sql(f"""
            SELECT bgt_nodes_id as n_NodesId 
            FROM {DST_FULL_TABLE_NAME}
            WHERE src_system_id = {row['src_system_id']}
              AND node_root_bgt_id = {row['node_root_bgt_id']}
        """)
        
        df_orphan = df_existing.join(df_fresh_ids, on="n_NodesId", how="left_anti")
        
        orphan_count = df_orphan.count()
        if orphan_count > 0:
            df_orphan.createOrReplaceTempView("orphan_nodes")
            spark.sql(f"""
                MERGE INTO {DST_FULL_TABLE_NAME} target
                USING orphan_nodes source
                ON target.bgt_nodes_id = source.n_NodesId
                   AND target.src_system_id = {row['src_system_id']}
                WHEN MATCHED THEN UPDATE SET target.is_test = true
            """)
            log.info(f"ORPHAN nodes marked as test for root {row['node_root_bgt_id']}: {orphan_count}")
        # ────────────────────────────────────────────────────────────────────────

        spark.sql("DROP VIEW IF EXISTS node_root_bgt_view")
        spark.sql("DROP VIEW IF EXISTS customer_cards_node_bgt_view")
        spark.sql("DROP VIEW IF EXISTS qa_node_root_bgt_view")

    log.info(f"FINISH WRITING DATA IN {DST_FULL_TABLE_NAME}") 
except Exception as ex:
    log.error(f"ERROR INSERTING DATA IN {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

log.close()

# COMMAND ----------


