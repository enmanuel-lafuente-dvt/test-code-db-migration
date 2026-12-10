# Databricks notebook source
# MAGIC %md
# MAGIC # QA — Validación Nodos Activos: Origen vs Destino
# MAGIC
# MAGIC **Fecha de corte:** `2026-05-27`
# MAGIC
# MAGIC | Capa | Tabla |
# MAGIC |------|-------|
# MAGIC | Origen LHF | `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos` |
# MAGIC | Destino | `pr_silver_staging.bgt.active_nodes_bgt` |
# MAGIC | Root Destino | `pr_silver_staging.bgt.root_active_nodes_bgt` |
# MAGIC | CRM Estándar | `pr_silver_dynamics.codereid_cdrid_mscrm.contactbase` |
# MAGIC | CRM CABA | `pr_silver_dynamics.caba_mscrm.contactbase` |
# MAGIC
# MAGIC ### Conceptos separados en este notebook
# MAGIC 1. **Cuadratura de PKs** — conteos y gaps numéricos.
# MAGIC 2. **Análisis direccional** — origen sin destino y destino sin origen.
# MAGIC 3. **Diagnóstico de causas** — por qué faltan nodos (CRM test, sistema desconocido, filtro Paso 4).
# MAGIC 4. **Conciliación de flags `is_test`** — discrepancias entre origen (`IsTest`) y destino (`is_test`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parámetros de Validación

# COMMAND ----------

fecha_corte = '2026-05-27'
print(f"Fecha de corte: {fecha_corte}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inspección de Estructura y Muestras
# MAGIC
# MAGIC ### 2.1 Origen — `stg.nodosactivos`

# COMMAND ----------

query = """
SELECT * FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos LIMIT 5
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 Destino — `active_nodes_bgt`

# COMMAND ----------

query = """
SELECT * FROM pr_silver_staging.bgt.active_nodes_bgt LIMIT 5
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 Root Destino — `root_active_nodes_bgt`

# COMMAND ----------

query = """
SELECT * FROM pr_silver_staging.bgt.root_active_nodes_bgt --LIMIT 5
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ###2.4 Root Origen — `Nodos Root`

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosrootactivos --limit 5

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT a.idStgNodosRootActivos, a.SistemaDynCssId, b.src_system_id, b.system_dyn_css_id
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosrootactivos a
# MAGIC LEFT JOIN pr_silver_staging.bgt.root_active_nodes_bgt b
# MAGIC ON a.SistemaDynCssId=b.system_dyn_css_id
# MAGIC AND a.NodoRootId=b.node_root_bgt_id
# MAGIC WHERE b.system_dyn_css_id is null
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT a.idStgNodosRootActivos, a.SistemaDynCssId, b.src_system_id, b.system_dyn_css_id
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosrootactivos a
# MAGIC RIGHT JOIN pr_silver_staging.bgt.root_active_nodes_bgt b
# MAGIC ON a.SistemaDynCssId=b.system_dyn_css_id
# MAGIC AND a.NodoRootId=b.node_root_bgt_id
# MAGIC WHERE a.idStgNodosRootActivos is null
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosrootactivos

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table pr_silver_staging.bgt.root_active_nodes_bgt

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Cuadratura de Conteos (PKs Únicas)
# MAGIC
# MAGIC PK lógica: `(n_NodesId, IdSistema)` en origen = `(bgt_nodes_id, src_system_id)` en destino.
# MAGIC
# MAGIC ### 3.1 Conteo claves únicas en origen

# COMMAND ----------

query = """
SELECT COUNT(*) AS origen_unicos
FROM (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
    AND n_NodesId IS NOT NULL
    AND IdSistema IS NOT NULL
)
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 Conteo claves únicas en destino

# COMMAND ----------

query = """
SELECT COUNT(*) AS destino_unicos
FROM (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
    AND bgt_nodes_id IS NOT NULL
    AND src_system_id IS NOT NULL
)
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.3 Comparativa resumen (origen vs destino vs validación por join)

# COMMAND ----------

query = """
WITH origen AS (
  SELECT
    COUNT(DISTINCT CONCAT(n_NodesId, IdSistema)) AS distinct_concat,
    COUNT(DISTINCT n_NodesId, IdSistema)          AS distinct_real,
    SUM(CASE WHEN n_NodesId IS NULL OR IdSistema IS NULL THEN 1 ELSE 0 END) AS con_nulls
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
),
destino AS (
  SELECT
    COUNT(DISTINCT CONCAT(bgt_nodes_id, src_system_id)) AS distinct_concat,
    COUNT(DISTINCT bgt_nodes_id, src_system_id)          AS distinct_real,
    SUM(CASE WHEN bgt_nodes_id IS NULL OR src_system_id IS NULL THEN 1 ELSE 0 END) AS con_nulls
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
),
validacion AS (
  SELECT COUNT(*) AS no_matcheados
  FROM (
    SELECT DISTINCT a.n_NodesId, a.IdSistema
    FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
    WHERE a.AuditInsertUtcDate < '2026-05-27'
      AND a.n_NodesId IS NOT NULL AND a.IdSistema IS NOT NULL
  ) a
  LEFT JOIN (
    SELECT DISTINCT b.bgt_nodes_id, b.src_system_id
    FROM pr_silver_staging.bgt.active_nodes_bgt b
    WHERE b.bgt_creation_date < '2026-05-27'
      AND b.bgt_nodes_id IS NOT NULL AND b.src_system_id IS NOT NULL
  ) b ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE b.bgt_nodes_id IS NULL
)
SELECT
  o.distinct_concat  AS conteo_origen_concat,
  d.distinct_concat  AS conteo_destino_concat,
  o.distinct_concat - d.distinct_concat AS diferencia_concat,
  o.distinct_real    AS conteo_origen_real,
  d.distinct_real    AS conteo_destino_real,
  o.distinct_real - d.distinct_real   AS diferencia_real,
  v.no_matcheados    AS validacion_join_correcta,
  v.no_matcheados - (o.distinct_concat - d.distinct_concat) AS gap_explicado
FROM origen o, destino d, validacion v
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.4 Gap bidireccional (origen sin destino / destino sin origen)

# COMMAND ----------

query = """
WITH origen AS (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
    AND n_NodesId IS NOT NULL AND IdSistema IS NOT NULL
),
destino AS (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
    AND bgt_nodes_id IS NOT NULL AND src_system_id IS NOT NULL
)
SELECT 'Origen sin match en Destino' AS lado, COUNT(*) AS registros
FROM origen o
LEFT JOIN destino d ON o.n_NodesId = d.bgt_nodes_id AND o.IdSistema = d.src_system_id
WHERE d.bgt_nodes_id IS NULL

UNION ALL

SELECT 'Destino sin match en Origen' AS lado, COUNT(*) AS registros
FROM destino d
LEFT JOIN origen o ON d.bgt_nodes_id = o.n_NodesId AND d.src_system_id = o.IdSistema
WHERE o.n_NodesId IS NULL
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.5 Normalización de gaps (espacios, mayúsculas, tipos)

# COMMAND ----------

query = """
WITH origen AS (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
    AND n_NodesId IS NOT NULL AND IdSistema IS NOT NULL
),
destino AS (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
    AND bgt_nodes_id IS NOT NULL AND src_system_id IS NOT NULL
)
SELECT
  o.n_NodesId AS origen_nodo,
  LENGTH(o.n_NodesId) AS len_origen_nodo,
  o.IdSistema AS origen_sistema,
  LENGTH(o.IdSistema) AS len_origen_sistema,
  MAX(CASE
    WHEN TRIM(CAST(d.bgt_nodes_id AS STRING)) = TRIM(CAST(o.n_NodesId AS STRING))
     AND UPPER(TRIM(CAST(d.src_system_id AS STRING))) = UPPER(TRIM(CAST(o.IdSistema AS STRING)))
    THEN 'MATCH_CON_NORMALIZACION'
    ELSE 'SIN_MATCH_REAL'
  END) AS tipo_gap
FROM origen o
LEFT JOIN destino d
  ON o.n_NodesId = d.bgt_nodes_id AND o.IdSistema = d.src_system_id
WHERE d.bgt_nodes_id IS NULL
GROUP BY o.n_NodesId, o.IdSistema, LENGTH(o.n_NodesId), LENGTH(o.IdSistema)
LIMIT 10000
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Análisis Direccional: Origen → Destino
# MAGIC
# MAGIC ### 4.1 Nodos en origen que NO están en destino (excluyendo test del origen)

# COMMAND ----------

query = """
SELECT a.*, b.bgt_nodes_id, b.bgt_node_name
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE b.bgt_nodes_id IS NULL
  AND a.IsTest <> 1
  AND a.AuditInsertUtcDate < '2026-05-27'
ORDER BY a.AuditInsertUtcDate ASC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Análisis Direccional: Destino → Origen
# MAGIC
# MAGIC ### 5.1 Nodos en destino que NO están en origen

# COMMAND ----------

query = """
SELECT a.*, b.bgt_nodes_id, b.bgt_node_name
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
RIGHT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
 AND a.AuditInsertUtcDate < '2026-05-27'  
WHERE a.n_NodesId IS NULL
ORDER BY b.bgt_nodes_id ASC               
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Diagnóstico de Nodos Ausentes en Destino
# MAGIC
# MAGIC ¿Por qué nodos del origen (`IsTest <> 1`) no llegaron a destino?
# MAGIC
# MAGIC ### 6.1 Clasificación del problema (Pasos 2–4) — CRM Estándar + CABA

# COMMAND ----------

query = """
WITH crm_test_nodes_std AS (
    SELECT c.cdr_playernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL
),
crm_test_nodes_caba AS (
    SELECT c.cdr_playernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    SELECT c.cdr_oldplayernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_oldplayernodeid IS NOT NULL
),
crm_test_nodes AS (
    SELECT * FROM crm_test_nodes_std
    UNION
    SELECT * FROM crm_test_nodes_caba
)
SELECT
    a.n_NodesId,
    a.n_Name                                            AS nombre_nodo,
    a.n_NodeTypesNr                                     AS tipo_nodo_codigo,
    a.nodoTipo                                          AS tipo_nodo_nombre,
    CASE a.IdSistema
        WHEN 1 THEN 'Valencia'
        WHEN 2 THEN 'Victoria'
        WHEN 3 THEN 'Madrid'
        WHEN 0 THEN 'Sistema desconocido'
        ELSE 'Otro'
    END                                                 AS sistema,
    a.IsTest                                            AS is_test_origen,
    a.n_CreationTimestamp                               AS fecha_creacion_nodo,

    CASE WHEN crm.crm_player_node_id IS NOT NULL THEN 1 ELSE 0 END AS is_test_crm,
    CASE
        WHEN a.nodoTipo = 'Online'
         AND LENGTH(a.n_Name) < 22
         AND UPPER(a.n_Name) LIKE '%TEST%'
        THEN 1 ELSE 0
    END                                                 AS is_test_paso4,

    CASE
        WHEN a.IdSistema = 0
            THEN 'PROBLEMA 2 — Sistema no reconocido (IdSistema=0)'
        WHEN crm.crm_player_node_id IS NOT NULL AND a.IsTest <> 1
            THEN 'PROBLEMA 1 — Marcado test en CRM pero IsTest=0 en origen'
        WHEN a.nodoTipo = 'Online'
         AND LENGTH(a.n_Name) < 22
         AND UPPER(a.n_Name) LIKE '%TEST%'
            THEN 'CORRECTO — Filtrado por nombre (Paso 4)'
        ELSE 'SIN CLASIFICAR — Revisar manualmente'
    END                                                 AS tipo_problema,

    b.bgt_nodes_id                                      AS en_destino

FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a

LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON  a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id

LEFT JOIN crm_test_nodes crm
    ON  a.n_NodesId = crm.crm_player_node_id
   AND a.IdSistema = crm.crm_id_sistema

WHERE b.bgt_nodes_id IS NULL
  -- AND a.IsTest <> 1
  AND a.n_CreationTimestamp < '2026-05-26'

ORDER BY tipo_problema, a.IdSistema, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 Detalle completo CRM (estándar + CABA) para nodos faltantes

# COMMAND ----------

query = """
WITH crm_test_nodes AS (
    SELECT
        c.ContactId                                         AS crm_contact_id,
        c.cdr_code                                          AS crm_siebel_id,
        c.cdr_login                                         AS crm_usuario,
        c.FirstName                                         AS crm_nombre,
        c.LastName                                          AS crm_apellido,
        c.emailaddress1                                     AS crm_email,
        c.cdr_IsTestAccount                                 AS crm_is_test_account,
        c.cdr_playernodeid                                  AS crm_player_node_id,
        c.CreatedOn                                         AS crm_fecha_creacion_contacto,
        c.ModifiedOn                                        AS crm_fecha_modificacion_contacto,
        c.statuscode                                        AS crm_estado_code,
        CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
             WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
             WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
             ELSE 0
        END                                                 AS crm_id_sistema
    FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    -- CABA: nodo actual
    SELECT
        c.ContactId, c.cdr_code, c.cdr_login, c.FirstName, c.LastName,
        c.emailaddress1, c.cdr_IsTestAccount, c.cdr_playernodeid AS crm_player_node_id,
        c.CreatedOn, c.ModifiedOn, c.statuscode,
        CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
             WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
             WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
             ELSE 0
        END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    -- CABA: nodo antiguo por cambio de licencia
    SELECT
        c.ContactId, c.cdr_code, c.cdr_login, c.FirstName, c.LastName,
        c.emailaddress1, c.cdr_IsTestAccount, c.cdr_oldplayernodeid AS crm_player_node_id,
        c.CreatedOn, c.ModifiedOn, c.statuscode,
        CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
             WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
             WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
             ELSE 0
        END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_oldplayernodeid IS NOT NULL
)
SELECT
    a.n_NodesId,
    a.n_Name                                            AS nombre_nodo,
    a.nodoTipo                                          AS tipo_nodo_nombre,
    CASE a.IdSistema
        WHEN 1 THEN 'Valencia'
        WHEN 2 THEN 'Victoria'
        WHEN 3 THEN 'Madrid'
        ELSE 'Desconocido'
    END                                                 AS sistema,
    a.IsTest                                            AS is_test_origen,
    crm.crm_contact_id,
    crm.crm_siebel_id,
    crm.crm_usuario,
    crm.crm_email,
    crm.crm_is_test_account,
    crm.crm_fecha_creacion_contacto
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON  a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
INNER JOIN crm_test_nodes crm
    ON  a.n_NodesId   = crm.crm_player_node_id
   AND a.IdSistema   = crm.crm_id_sistema
WHERE b.bgt_nodes_id IS NULL
  -- AND a.IsTest <> 1
ORDER BY sistema, a.nodoTipo, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 Resumen de diagnóstico por categoría

# COMMAND ----------

query = """
WITH crm_test_nodes_std AS (
    SELECT c.cdr_playernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL
),
crm_test_nodes_caba AS (
    SELECT c.cdr_playernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    SELECT c.cdr_oldplayernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_oldplayernodeid IS NOT NULL
),
crm_test_nodes AS (
    SELECT * FROM crm_test_nodes_std
    UNION
    SELECT * FROM crm_test_nodes_caba
)
SELECT
    CASE
        WHEN a.IdSistema = 0
            THEN 'PROBLEMA 2 — Sistema no reconocido (IdSistema=0)'
        WHEN crm.crm_player_node_id IS NOT NULL AND a.IsTest <> 1
            THEN 'PROBLEMA 1 — Marcado test en CRM pero IsTest=0 en origen'
        WHEN a.nodoTipo = 'Online'
         AND LENGTH(a.n_Name) < 22
         AND UPPER(a.n_Name) LIKE '%TEST%'
            THEN 'CORRECTO — Filtrado por nombre (Paso 4)'
        ELSE 'SIN CLASIFICAR — Revisar manualmente'
    END                                                 AS tipo_problema,
    COUNT(*)                                            AS cantidad
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON  a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
LEFT JOIN crm_test_nodes crm
    ON  a.n_NodesId = crm.crm_player_node_id
   AND a.IdSistema = crm.crm_id_sistema
WHERE b.bgt_nodes_id IS NULL
  AND a.IsTest <> 1
GROUP BY
    CASE
        WHEN a.IdSistema = 0
            THEN 'PROBLEMA 2 — Sistema no reconocido (IdSistema=0)'
        WHEN crm.crm_player_node_id IS NOT NULL AND a.IsTest <> 1
            THEN 'PROBLEMA 1 — Marcado test en CRM pero IsTest=0 en origen'
        WHEN a.nodoTipo = 'Online'
         AND LENGTH(a.n_Name) < 22
         AND UPPER(a.n_Name) LIKE '%TEST%'
            THEN 'CORRECTO — Filtrado por nombre (Paso 4)'
        ELSE 'SIN CLASIFICAR — Revisar manualmente'
    END
ORDER BY cantidad DESC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Conciliación de Flags de Test (`IsTest` vs `is_test`)
# MAGIC
# MAGIC ### 7.1 Origen `IsTest = 1` pero Destino `is_test = false`

# COMMAND ----------

query = """
SELECT a.*, b.bgt_nodes_id, b.bgt_node_name, b.is_test
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE b.bgt_nodes_id IS NOT NULL
  AND a.IsTest = 1
  AND b.is_test = false
ORDER BY a.AuditInsertUtcDate ASC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.2 Origen `IsTest <> 1` pero Destino `is_test = true`

# COMMAND ----------

query = """
SELECT a.*, b.bgt_nodes_id, b.bgt_node_name, b.is_test
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE b.bgt_nodes_id IS NOT NULL
  AND a.IsTest <> 1
  AND b.is_test = true
ORDER BY a.AuditInsertUtcDate ASC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.3 Diagnóstico de discrepancias de test (por qué destino los marca test)

# COMMAND ----------

query = """
WITH crm_test_nodes_std AS (
    SELECT c.cdr_playernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL
),
crm_test_nodes_caba AS (
    SELECT c.cdr_playernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_playernodeid IS NOT NULL

    UNION ALL

    SELECT c.cdr_oldplayernodeid AS crm_player_node_id,
           CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
                WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
                WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
                ELSE 0
           END AS crm_id_sistema
    FROM pr_silver_dynamics.caba_mscrm.contactbase c
    INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
    LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    WHERE c.cdr_IsTestAccount = true
      AND c.cdr_oldplayernodeid IS NOT NULL
),
crm_test_nodes AS (
    SELECT * FROM crm_test_nodes_std
    UNION
    SELECT * FROM crm_test_nodes_caba
)
SELECT
    a.n_NodesId,
    a.n_Name                                            AS nombre_nodo,
    a.nodoTipo                                          AS tipo_nodo_nombre,
    CASE a.IdSistema
        WHEN 1 THEN 'Valencia'
        WHEN 2 THEN 'Victoria'
        WHEN 3 THEN 'Madrid'
        WHEN 0 THEN 'Sistema desconocido'
        ELSE 'Otro'
    END                                                 AS sistema,
    a.IsTest                                            AS is_test_origen,
    b.is_test                                           AS is_test_destino,
    CASE WHEN crm.crm_player_node_id IS NOT NULL THEN 1 ELSE 0 END AS is_test_crm,
    CASE
        WHEN a.nodoTipo = 'Online'
         AND LENGTH(a.n_Name) < 22
         AND UPPER(a.n_Name) LIKE '%TEST%'
        THEN 1 ELSE 0
    END                                                 AS is_test_paso4,
    CASE
        WHEN crm.crm_player_node_id IS NOT NULL
            THEN 'Marcado test en CRM (Paso 2+3)'
        WHEN a.nodoTipo = 'Online'
         AND LENGTH(a.n_Name) < 22
         AND UPPER(a.n_Name) LIKE '%TEST%'
            THEN 'Filtrado por nombre (Paso 4)'
        ELSE 'SIN EXPLICAR — Revisar manualmente'
    END                                                 AS razon_test_destino
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON  a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
LEFT JOIN crm_test_nodes crm
    ON  a.n_NodesId = crm.crm_player_node_id
   AND a.IdSistema = crm.crm_id_sistema
WHERE b.bgt_nodes_id IS NOT NULL
  AND a.IsTest <> 1
  AND b.is_test = true
ORDER BY razon_test_destino, a.IdSistema, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Acciones Correctivas (DDL / DML)
# MAGIC
# MAGIC > **ATENCIÓN:** Ejecutar solo si se decide aplicar corrección tras análisis.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.1 Recrear tabla destino desde backup de test

# COMMAND ----------

# query = """
# create table pr_silver_staging.bgt.active_nodes_bgt as
# select * from pr_silver_staging.bgt.active_nodes_bgt_test
# """
# spark.sql(query)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 Eliminar nodos marcados como test en destino

# COMMAND ----------

# query = """
# DELETE FROM pr_silver_staging.bgt.active_nodes_bgt WHERE is_test = true
# """
# spark.sql(query)
