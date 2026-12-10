# Databricks notebook source
# MAGIC %md
# MAGIC # QA Nodos Activos v3 — Validación Origen vs Destino (consolidado)
# MAGIC
# MAGIC **Fecha de corte:** `2026-05-27`
# MAGIC
# MAGIC | Capa | Tabla |
# MAGIC |------|-------|
# MAGIC | Origen LHF | `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos` |
# MAGIC | Destino    | `pr_silver_staging.bgt.active_nodes_bgt` |
# MAGIC | CRM Estándar | `pr_silver_dynamics.codereid_cdrid_mscrm.contactbase` |
# MAGIC | CRM CABA     | `pr_silver_dynamics.caba_mscrm.contactbase` |
# MAGIC
# MAGIC **PK lógica compuesta:** `(n_NodesId, IdSistema)` ⇔ `(bgt_nodes_id, src_system_id)`
# MAGIC
# MAGIC ## Qué cambia respecto a v2
# MAGIC Esta versión elimina las queries redundantes de v2 y centraliza la lógica común en
# MAGIC **vistas temporales reutilizables** (Capa 0). Cada capa de diagnóstico consume esas vistas
# MAGIC en lugar de reescribir los mismos JOINs y CTEs una y otra vez.
# MAGIC
# MAGIC - El CTE de gap (`gap` + `gap_universo` + `gap_qa`), repetido 5 veces en v2, ahora es la vista `gap_diag`.
# MAGIC - El universo D1 (origen test / destino no test), repetido ~10 veces en v2, ahora es la vista `d1_nodos`.
# MAGIC - Las dos vistas CRM de v2 (`crm_test_nodes_all` + `crm_test_nodes_full`) se unifican en `crm_test_nodes_full`.
# MAGIC - Capa A: solo el resumen compacto (+ detalle de duplicados condicional).
# MAGIC - Capa B: solo el resumen bidireccional (+ detalle de gaps).
# MAGIC - Capa G eliminada (su valor —proyección de impacto— vive en la Capa H reducida).
# MAGIC
# MAGIC ## Estructura
# MAGIC - **Capa 0** — Setup de vistas reutilizables.
# MAGIC - **Capa A** — Salud de cada tabla por separado.
# MAGIC - **Capa B** — Comparativa de presencia (gaps puros).
# MAGIC - **Capa C** — Diagnóstico de gaps NO test (lógica ETL).
# MAGIC - **Capa E** — Diagnóstico de gaps SÍ test (lógica ETL).
# MAGIC - **Capa D** — Descuadres del flag de test (`IsTest` vs `is_test`).
# MAGIC - **Capa F** — Huérfanos destino→origen.
# MAGIC - **Capa H** — Impacto proyectado de los fixes del ETL.
# MAGIC - **Capa I** — Causa raíz de las divergencias D1 (reporte al cliente).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parámetros

# COMMAND ----------

fecha_corte = '2026-05-27'
print(f"Fecha de corte aplicada en QA: {fecha_corte}")

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA 0 — Setup de vistas reutilizables
# MAGIC
# MAGIC Todas las vistas temporales que el resto del notebook consume. Ejecutar esta capa
# MAGIC **antes** que cualquier otra. Centralizar aquí evita reescribir los mismos JOINs/CTEs.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.1 — `umnodes_all`: unión de los 3 catálogos de nodos

# COMMAND ----------

query = """
-- 0.1: Vista temporal unificando umnodes de los 3 sistemas
CREATE OR REPLACE TEMP VIEW umnodes_all AS
SELECT 1 AS src_system_id, n_NodesId, n_Name, n_NodeTypesNr, n_ParentNodesNr
FROM pr_silver_bgt_valencia.valencia_userservice.umnodes
UNION ALL
SELECT 2 AS src_system_id, n_NodesId, n_Name, n_NodeTypesNr, n_ParentNodesNr
FROM pr_silver_bgt_victoria.victoria_userservice.umnodes
UNION ALL
SELECT 3 AS src_system_id, n_NodesId, n_Name, n_NodeTypesNr, n_ParentNodesNr
FROM pr_silver_bgt_madrid.madrid_userservice.umnodes
"""
spark.sql(query)

display(spark.sql("""
SELECT src_system_id, COUNT(*) AS total_umnodes
FROM umnodes_all
GROUP BY src_system_id
ORDER BY src_system_id
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.2 — `universo_root`: descendientes recursivos de cada `node_root_bgt_id`
# MAGIC
# MAGIC Todos los nodos que el ETL DEBERÍA considerar. Cada fila hereda el `is_node_online` de su root.

# COMMAND ----------

query = """
-- 0.2: Vista con todos los nodos descendientes de los roots operativos
CREATE OR REPLACE TEMP VIEW universo_root AS
WITH RECURSIVE descendientes (src_system_id, node_root_bgt_id, is_node_online, n_NodesId, n_Name, n_NodeTypesNr, n_ParentNodesNr, nivel) AS (
  SELECT
    r.src_system_id, r.node_root_bgt_id, r.is_node_online,
    u.n_NodesId, u.n_Name, u.n_NodeTypesNr, u.n_ParentNodesNr, 1 AS nivel
  FROM pr_silver_staging.bgt.root_active_nodes_bgt r
  INNER JOIN umnodes_all u
    ON r.src_system_id = u.src_system_id
   AND r.node_root_bgt_id = u.n_NodesId

  UNION ALL

  SELECT
    d.src_system_id, d.node_root_bgt_id, d.is_node_online,
    child.n_NodesId, child.n_Name, child.n_NodeTypesNr, child.n_ParentNodesNr, d.nivel + 1
  FROM descendientes d
  INNER JOIN umnodes_all child
    ON child.src_system_id = d.src_system_id
   AND child.n_ParentNodesNr = d.n_NodesId
)
SELECT * FROM descendientes
LIMIT 1000000
"""
spark.sql(query)

display(spark.sql("""
SELECT src_system_id, COUNT(DISTINCT n_NodesId) AS nodos_unicos_en_universo
FROM universo_root
GROUP BY src_system_id
ORDER BY src_system_id
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.3 — `universo_qa`: descendientes recursivos de cada `qa_node_root_bgt_id`
# MAGIC
# MAGIC Nodos excluidos explícitamente del ETL (rama de calidad).

# COMMAND ----------

query = """
-- 0.3: Vista con todos los nodos QA que el ETL EXCLUYE
CREATE OR REPLACE TEMP VIEW universo_qa AS
WITH RECURSIVE descendientes_qa (src_system_id, qa_root_id, n_NodesId, n_ParentNodesNr, nivel) AS (
  SELECT
    r.src_system_id,
    CAST(r.qa_node_root_bgt_id AS INT) AS qa_root_id,
    u.n_NodesId, u.n_ParentNodesNr, 1 AS nivel
  FROM pr_silver_staging.bgt.root_active_nodes_bgt r
  INNER JOIN umnodes_all u
    ON r.src_system_id = u.src_system_id
   AND u.n_NodesId = CAST(r.qa_node_root_bgt_id AS INT)
  WHERE r.qa_node_root_bgt_id IS NOT NULL
    AND r.qa_node_root_bgt_id NOT IN ('-1', '')

  UNION ALL

  SELECT
    d.src_system_id, d.qa_root_id,
    child.n_NodesId, child.n_ParentNodesNr, d.nivel + 1
  FROM descendientes_qa d
  INNER JOIN umnodes_all child
    ON child.src_system_id = d.src_system_id
   AND child.n_ParentNodesNr = d.n_NodesId
)
SELECT DISTINCT src_system_id, n_NodesId FROM descendientes_qa
LIMIT 1000000
"""
spark.sql(query)

display(spark.sql("""
SELECT src_system_id, COUNT(*) AS nodos_excluidos_qa
FROM universo_qa
GROUP BY src_system_id
ORDER BY src_system_id
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.4 — `gap_diag`: gap ORIGEN → DESTINO con TODAS las reglas ETL evaluadas
# MAGIC
# MAGIC Reemplaza el CTE `gap` + `gap_universo` + `gap_qa` que v2 repetía en C.4, C.5, C.6, E.1 y E.2.
# MAGIC Una fila por nodo del origen ausente en destino, con cada regla del ETL en columnas separadas
# MAGIC y el `motivo_descarte` clasificado. Las capas C (no test) y E (test) solo filtran por `IsTest`.

# COMMAND ----------

query = f"""
-- 0.4: Diagnóstico unificado del gap origen→destino (todos los nodos)
CREATE OR REPLACE TEMP VIEW gap_diag AS
WITH gap AS (
  SELECT
    a.n_NodesId, a.IdSistema, a.n_Name, a.n_NodeTypesNr, a.nodoTipo,
    a.IsTest, a.n_CreationTimestamp
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
   AND b.bgt_creation_date < '{fecha_corte}'
  WHERE a.AuditInsertUtcDate < '{fecha_corte}'
    AND a.n_NodesId IS NOT NULL
    AND a.IdSistema IS NOT NULL
    AND b.bgt_nodes_id IS NULL
),
gap_universo AS (
  SELECT
    g.n_NodesId, g.IdSistema,
    MAX(ur.is_node_online) AS is_node_online_root,
    MAX(CASE WHEN ur.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS esta_en_universo_root,
    MAX(ur.node_root_bgt_id) AS algun_node_root_que_lo_contiene
  FROM gap g
  LEFT JOIN universo_root ur
    ON ur.src_system_id = g.IdSistema AND ur.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
),
gap_qa AS (
  SELECT
    g.n_NodesId, g.IdSistema,
    MAX(CASE WHEN uq.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS excluido_por_qa
  FROM gap g
  LEFT JOIN universo_qa uq
    ON uq.src_system_id = g.IdSistema AND uq.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
)
SELECT
  g.n_NodesId,
  g.IdSistema,
  g.n_Name,
  g.n_NodeTypesNr,
  g.nodoTipo,
  g.IsTest,
  g.n_CreationTimestamp,
  CASE WHEN g.IdSistema IN (1,2,3) THEN 1 ELSE 0 END        AS sistema_valido,
  gu.esta_en_universo_root,
  gu.algun_node_root_que_lo_contiene,
  gu.is_node_online_root,
  CASE
    WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr = 10111 THEN 1
    WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102,10111) THEN 1
    ELSE 0
  END                                                       AS tipo_nodo_valido,
  CASE WHEN UPPER(g.n_Name) LIKE '%TEST%' THEN 1 ELSE 0 END AS nombre_contiene_test,
  gq.excluido_por_qa,
  -- Clasificación en cascada. Los motivos 5 y 6 son mutuamente excluyentes, así que
  -- esta numeración sirve por igual para nodos test y no test.
  CASE
    WHEN g.IdSistema NOT IN (1,2,3)
      THEN '1. Sistema no reconocido (IdSistema fuera de 1/2/3)'
    WHEN gu.esta_en_universo_root = 0
      THEN '2. Fuera de la jerarquía: no es descendiente de ningún node_root_bgt_id'
    WHEN gq.excluido_por_qa = 1
      THEN '3. Excluido por QA (descendiente de qa_node_root_bgt_id)'
    WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr <> 10111
      THEN '4. Root Online pero tipo de nodo no es 10111'
    WHEN gu.is_node_online_root = 0
     AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102)
     AND UPPER(g.n_Name) LIKE '%TEST%'
      THEN '5. Offline Terminal/Shop con nombre que contiene TEST (filtro legítimo del ETL)'
    WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr NOT IN (10112,10115,10114,10118,102,10111)
      THEN '6. Root Offline pero tipo de nodo no está en la whitelist'
    ELSE '99. Sin clasificar — revisar manualmente'
  END                                                       AS motivo_descarte
FROM gap g
LEFT JOIN gap_universo gu
  ON gu.n_NodesId = g.n_NodesId AND gu.IdSistema = g.IdSistema
LEFT JOIN gap_qa gq
  ON gq.n_NodesId = g.n_NodesId AND gq.IdSistema = g.IdSistema
"""
spark.sql(query)

display(spark.sql("""
SELECT
  CASE WHEN IsTest = 1 THEN 'test' ELSE 'no_test' END AS grupo,
  COUNT(*) AS nodos_en_gap
FROM gap_diag
GROUP BY CASE WHEN IsTest = 1 THEN 'test' ELSE 'no_test' END
ORDER BY grupo
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.5 — `d1_nodos` y `d2_nodos`: universos de descuadre del flag test
# MAGIC
# MAGIC Nodos presentes en AMBAS tablas con el flag de test divergente. Reemplazan el INNER JOIN
# MAGIC que v2 repetía ~10 veces (D.1, D.3, D.6, G.*, I.*).
# MAGIC - `d1_nodos`: origen `IsTest=1`, destino `is_test=false`.
# MAGIC - `d2_nodos`: origen `IsTest<>1`, destino `is_test=true`.

# COMMAND ----------

query = f"""
CREATE OR REPLACE TEMP VIEW d1_nodos AS
SELECT
  a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo, a.n_NodeTypesNr,
  a.IsTest             AS is_test_origen,
  b.is_test            AS is_test_destino,
  a.n_CreationTimestamp,
  a.AuditInsertUtcDate,
  b.bgt_creation_date
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE a.AuditInsertUtcDate < '{fecha_corte}'
  AND b.bgt_creation_date < '{fecha_corte}'
  AND a.IsTest = 1
  AND (b.is_test = false OR b.is_test IS NULL)
"""
spark.sql(query)

query = f"""
CREATE OR REPLACE TEMP VIEW d2_nodos AS
SELECT
  a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo, a.n_NodeTypesNr,
  a.IsTest             AS is_test_origen,
  b.is_test            AS is_test_destino,
  a.n_CreationTimestamp,
  a.AuditInsertUtcDate,
  b.bgt_creation_date
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE a.AuditInsertUtcDate < '{fecha_corte}'
  AND b.bgt_creation_date < '{fecha_corte}'
  AND (a.IsTest <> 1 OR a.IsTest IS NULL)
  AND b.is_test = true
"""
spark.sql(query)

display(spark.sql("""
SELECT 'D1 (origen test / destino no test)' AS universo, COUNT(*) AS nodos FROM d1_nodos
UNION ALL
SELECT 'D2 (origen no test / destino test)', COUNT(*) FROM d2_nodos
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.6 — `crm_test_nodes_full`: nodos test en CRM (4 bloques, permisiva)
# MAGIC
# MAGIC Vista única que sustituye a las dos vistas CRM de v2. Incluye CDRID (player + oldplayer) y
# MAGIC CABA (player + oldplayer), **no descarta** `crm_id_sistema = 0` y conserva metadata del partner
# MAGIC (`partner_name`, `partner_sistemaid`, `sistema_name`) para diagnosticar roturas de replicación.

# COMMAND ----------

query = """
-- 0.6: Vista CRM permisiva con metadata del partner/sistema
CREATE OR REPLACE TEMP VIEW crm_test_nodes_full AS

-- 1) CDRID player (nodo actual)
SELECT
  'cdrid_player'                            AS origen_crm,
  c.cdr_playernodeid                        AS crm_player_node_id,
  c.ContactId, c.cdr_login,
  prtnr.iav_name                            AS partner_name,
  prtnr.iav_sistemaid                       AS partner_sistemaid,
  sstm.iav_name                             AS sistema_name,
  CASE WHEN UPPER(sstm.iav_name)='MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name)='VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name)='VALENCIA' THEN 1
       ELSE 0
  END                                       AS crm_id_sistema
FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true AND c.cdr_playernodeid IS NOT NULL

UNION ALL

-- 2) CDRID oldplayer (nodo antiguo) — fix 2026-05-29
SELECT
  'cdrid_oldplayer', c.cdr_oldplayernodeid, c.ContactId, c.cdr_login,
  prtnr.iav_name, prtnr.iav_sistemaid, sstm.iav_name,
  CASE WHEN UPPER(sstm.iav_name)='MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name)='VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name)='VALENCIA' THEN 1
       ELSE 0
  END
FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true AND c.cdr_oldplayernodeid IS NOT NULL

UNION ALL

-- 3) CABA player
SELECT
  'caba_player', c.cdr_playernodeid, c.ContactId, c.cdr_login,
  prtnr.iav_name, prtnr.iav_sistemaid, sstm.iav_name,
  CASE WHEN UPPER(sstm.iav_name)='MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name)='VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name)='VALENCIA' THEN 1
       ELSE 0
  END
FROM pr_silver_dynamics.caba_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true AND c.cdr_playernodeid IS NOT NULL

UNION ALL

-- 4) CABA oldplayer
SELECT
  'caba_oldplayer', c.cdr_oldplayernodeid, c.ContactId, c.cdr_login,
  prtnr.iav_name, prtnr.iav_sistemaid, sstm.iav_name,
  CASE WHEN UPPER(sstm.iav_name)='MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name)='VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name)='VALENCIA' THEN 1
       ELSE 0
  END
FROM pr_silver_dynamics.caba_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true AND c.cdr_oldplayernodeid IS NOT NULL
"""
spark.sql(query)

display(spark.sql("""
SELECT origen_crm,
       SUM(CASE WHEN partner_sistemaid IS NULL THEN 1 ELSE 0 END) AS con_partner_sistema_null,
       SUM(CASE WHEN crm_id_sistema = 0 THEN 1 ELSE 0 END)        AS con_sistema_calculado_cero,
       COUNT(*) AS total_filas
FROM crm_test_nodes_full
GROUP BY origen_crm
ORDER BY origen_crm
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA A — Salud de cada tabla por separado
# MAGIC
# MAGIC Objetivo: validar que cada tabla está internamente sana ANTES de cruzarlas.
# MAGIC Si hubiera duplicados o nulls en la PK, los gaps de la Capa B podrían ser falsos positivos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.1 — Resumen de salud (total, PKs únicas, diff, nulls)
# MAGIC
# MAGIC Una fila por tabla. `diff_filas_vs_pks > 0` ⇒ hay duplicados de PK (ver A.2 / A.3).
# MAGIC Consolida en una sola query lo que v2 partía en A.1–A.4 + A.7 + A.8.

# COMMAND ----------

query = f"""
-- A.1: Resumen compacto de la salud de cada tabla
WITH origen AS (
  SELECT
    COUNT(*) AS total_filas,
    COUNT(DISTINCT n_NodesId, IdSistema) AS pks_unicas,
    SUM(CASE WHEN n_NodesId IS NULL OR IdSistema IS NULL THEN 1 ELSE 0 END) AS filas_con_pk_nula
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '{fecha_corte}'
),
destino AS (
  SELECT
    COUNT(*) AS total_filas,
    COUNT(DISTINCT bgt_nodes_id, src_system_id) AS pks_unicas,
    SUM(CASE WHEN bgt_nodes_id IS NULL OR src_system_id IS NULL THEN 1 ELSE 0 END) AS filas_con_pk_nula
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '{fecha_corte}'
)
SELECT
  'ORIGEN' AS tabla, o.total_filas, o.pks_unicas,
  o.total_filas - o.pks_unicas AS diff_filas_vs_pks, o.filas_con_pk_nula
FROM origen o
UNION ALL
SELECT
  'DESTINO', d.total_filas, d.pks_unicas,
  d.total_filas - d.pks_unicas, d.filas_con_pk_nula
FROM destino d
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.2 — Detalle de PKs duplicadas en ORIGEN (solo si A.1 muestra diff > 0)

# COMMAND ----------

query = f"""
-- A.2: PKs duplicadas en origen + detalle de cada fila duplicada
WITH duplicados AS (
  SELECT n_NodesId, IdSistema, COUNT(*) AS repeticiones
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '{fecha_corte}'
    AND n_NodesId IS NOT NULL
    AND IdSistema IS NOT NULL
  GROUP BY n_NodesId, IdSistema
  HAVING COUNT(*) > 1
)
SELECT d.repeticiones, a.*
FROM duplicados d
INNER JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId = d.n_NodesId
 AND a.IdSistema = d.IdSistema
WHERE a.AuditInsertUtcDate < '{fecha_corte}'
ORDER BY d.repeticiones DESC, a.n_NodesId, a.IdSistema, a.AuditInsertUtcDate
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.3 — Detalle de PKs duplicadas en DESTINO (solo si A.1 muestra diff > 0)

# COMMAND ----------

query = f"""
-- A.3: PKs duplicadas en destino + detalle de cada fila duplicada
WITH duplicados AS (
  SELECT bgt_nodes_id, src_system_id, COUNT(*) AS repeticiones
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '{fecha_corte}'
    AND bgt_nodes_id IS NOT NULL
    AND src_system_id IS NOT NULL
  GROUP BY bgt_nodes_id, src_system_id
  HAVING COUNT(*) > 1
)
SELECT d.repeticiones, b.*
FROM duplicados d
INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON b.bgt_nodes_id  = d.bgt_nodes_id
 AND b.src_system_id = d.src_system_id
WHERE b.bgt_creation_date < '{fecha_corte}'
ORDER BY d.repeticiones DESC, b.bgt_nodes_id, b.src_system_id, b.bgt_creation_date
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA B — Comparativa de presencia (gaps puros)
# MAGIC
# MAGIC Qué PKs existen en un lado y no en el otro. Sin entrar en el "por qué" (eso es Capa C/E).
# MAGIC PK compuesta: `(n_NodesId, IdSistema)` ⇔ `(bgt_nodes_id, src_system_id)`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.1 — Resumen de cuadratura bidireccional
# MAGIC
# MAGIC PKs únicas en cada lado, comunes y gaps en ambas direcciones. Consolida en una query
# MAGIC lo que v2 partía en B.1 (gap izq→der) + B.2 (gap der→izq) + B.3 (resumen).

# COMMAND ----------

query = f"""
-- B.1: Resumen de cuadratura bidireccional
WITH origen AS (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '{fecha_corte}'
    AND n_NodesId IS NOT NULL AND IdSistema IS NOT NULL
),
destino AS (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '{fecha_corte}'
    AND bgt_nodes_id IS NOT NULL AND src_system_id IS NOT NULL
),
comunes AS (
  SELECT COUNT(*) AS pks_comunes
  FROM origen o INNER JOIN destino d
    ON o.n_NodesId = d.bgt_nodes_id AND o.IdSistema = d.src_system_id
),
solo_origen AS (
  SELECT COUNT(*) AS pks_solo_origen
  FROM origen o LEFT JOIN destino d
    ON o.n_NodesId = d.bgt_nodes_id AND o.IdSistema = d.src_system_id
  WHERE d.bgt_nodes_id IS NULL
),
solo_destino AS (
  SELECT COUNT(*) AS pks_solo_destino
  FROM destino d LEFT JOIN origen o
    ON d.bgt_nodes_id = o.n_NodesId AND d.src_system_id = o.IdSistema
  WHERE o.n_NodesId IS NULL
)
SELECT
  (SELECT COUNT(*) FROM origen)  AS pks_unicas_origen,
  (SELECT COUNT(*) FROM destino) AS pks_unicas_destino,
  c.pks_comunes,
  so.pks_solo_origen   AS gap_origen_a_destino,
  sd.pks_solo_destino  AS gap_destino_a_origen
FROM comunes c, solo_origen so, solo_destino sd
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.2 — Detalle del gap ORIGEN → DESTINO (filas completas)
# MAGIC
# MAGIC Materia prima de las Capas C y E. El filtro de fecha del destino va en el `ON` (no en el
# MAGIC `WHERE`) para no romper el LEFT JOIN.

# COMMAND ----------

query = f"""
-- B.2: Detalle completo de filas presentes en origen y ausentes en destino
SELECT a.*
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId  = b.bgt_nodes_id
 AND a.IdSistema  = b.src_system_id
 AND b.bgt_creation_date < '{fecha_corte}'
WHERE a.AuditInsertUtcDate < '{fecha_corte}'
  AND a.n_NodesId IS NOT NULL
  AND a.IdSistema IS NOT NULL
  AND b.bgt_nodes_id IS NULL
ORDER BY a.IdSistema, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.3 — Detalle del gap DESTINO → ORIGEN (filas completas)

# COMMAND ----------

query = f"""
-- B.3: Detalle completo de filas presentes en destino y ausentes en origen
SELECT b.*
FROM pr_silver_staging.bgt.active_nodes_bgt b
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId  = b.bgt_nodes_id
 AND a.IdSistema  = b.src_system_id
 AND a.AuditInsertUtcDate < '{fecha_corte}'
WHERE b.bgt_creation_date < '{fecha_corte}'
  AND b.bgt_nodes_id IS NOT NULL
  AND b.src_system_id IS NOT NULL
  AND a.n_NodesId IS NULL
ORDER BY b.src_system_id, b.bgt_nodes_id
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA C — Diagnóstico de gaps NO test (¿por qué falta este nodo?)
# MAGIC
# MAGIC Aplica la lógica del ETL real `actives_nodes_bgt.py` para explicar, nodo a nodo del gap
# MAGIC **origen → destino** con `IsTest <> 1`, qué filtro del ETL lo deja fuera.
# MAGIC Toda la lógica está precalculada en la vista `gap_diag` (Capa 0.4); aquí solo se filtra `IsTest <> 1`.
# MAGIC
# MAGIC ### Reglas del ETL replicadas en `gap_diag`
# MAGIC 1. **Jerarquía**: descendiente recursivo de algún `node_root_bgt_id` (`esta_en_universo_root`).
# MAGIC 2. **Tipo de nodo** según Online/Offline del root (`tipo_nodo_valido`).
# MAGIC 3. **Nombre TEST** en Offline Terminals/Shops (`nombre_contiene_test`).
# MAGIC 4. **Exclusión QA** (`excluido_por_qa`).
# MAGIC 5. **Sistema válido** (`sistema_valido`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.1 — Diagnóstico nodo a nodo del gap no test

# COMMAND ----------

query = """
-- C.1: Detalle nodo a nodo del gap origen→destino (no test)
SELECT
  n_NodesId,
  IdSistema,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                  AS sistema,
  n_Name                               AS nombre_nodo,
  n_NodeTypesNr                        AS tipo_nodo_codigo,
  nodoTipo                             AS tipo_nodo_etl,
  IsTest                               AS is_test_origen,
  n_CreationTimestamp                  AS fecha_creacion,
  sistema_valido,
  esta_en_universo_root,
  algun_node_root_que_lo_contiene,
  is_node_online_root,
  tipo_nodo_valido,
  nombre_contiene_test,
  excluido_por_qa,
  motivo_descarte
FROM gap_diag
WHERE IsTest <> 1
ORDER BY motivo_descarte, IdSistema, n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.2 — Pivote motivo × sistema (no test)

# COMMAND ----------

query = """
-- C.2: Pivote motivo × sistema (no test)
SELECT
  motivo_descarte,
  SUM(CASE WHEN IdSistema = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN IdSistema = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN IdSistema = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN IdSistema NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM gap_diag
WHERE IsTest <> 1
GROUP BY motivo_descarte
ORDER BY motivo_descarte
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA E — Diagnóstico de gaps SÍ test (¿por qué falta este nodo test?)
# MAGIC
# MAGIC Mismas reglas que la Capa C pero sobre los nodos con `IsTest = 1` ausentes en destino.
# MAGIC El ETL no descarta nodos por `IsTest`; los descarta por jerarquía, tipo, QA, nombre TEST o sistema.
# MAGIC Cualquier nodo en el motivo "99. Sin clasificar" sería un posible bug a investigar.

# COMMAND ----------

# MAGIC %md
# MAGIC ## E.1 — Diagnóstico nodo a nodo del gap test

# COMMAND ----------

query = """
-- E.1: Detalle nodo a nodo del gap origen→destino (test)
SELECT
  n_NodesId,
  IdSistema,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                  AS sistema,
  n_Name                               AS nombre_nodo,
  n_NodeTypesNr                        AS tipo_nodo_codigo,
  nodoTipo                             AS tipo_nodo_etl,
  IsTest                               AS is_test_origen,
  n_CreationTimestamp                  AS fecha_creacion,
  sistema_valido,
  esta_en_universo_root,
  algun_node_root_que_lo_contiene,
  is_node_online_root,
  tipo_nodo_valido,
  nombre_contiene_test,
  excluido_por_qa,
  motivo_descarte
FROM gap_diag
WHERE IsTest = 1
ORDER BY motivo_descarte, IdSistema, n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## E.2 — Pivote motivo × sistema (test)
# MAGIC
# MAGIC Total esperado: **547** (= 127 Valencia + 60 Victoria + 360 Madrid).
# MAGIC Si la mayoría cae fuera de jerarquía o en exclusión QA → comportamiento esperado.

# COMMAND ----------

query = """
-- E.2: Pivote motivo × sistema (test)
SELECT
  motivo_descarte,
  SUM(CASE WHEN IdSistema = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN IdSistema = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN IdSistema = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN IdSistema NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM gap_diag
WHERE IsTest = 1
GROUP BY motivo_descarte
ORDER BY motivo_descarte
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA D — Descuadres del flag de test (`IsTest` vs `is_test`)
# MAGIC
# MAGIC Tanto el origen LHF como el silver Databricks deberían aplicar la **misma lógica** de marcado
# MAGIC de nodos test. Si difieren para el mismo nodo (presente en AMBAS tablas) → hay un descuadre.
# MAGIC Se apoya en las vistas `d1_nodos`, `d2_nodos` (Capa 0.5) y `crm_test_nodes_full` (Capa 0.6).
# MAGIC
# MAGIC ### Reglas de marcado test (del ETL)
# MAGIC - **CRM**: el nodo está en CRM con `cdr_IsTestAccount = true` (CDRID o CABA, considerando
# MAGIC   `cdr_playernodeid` Y `cdr_oldplayernodeid`).
# MAGIC - **Paso 4 (nombre)**: `nodoTipo = 'Online'` AND `LENGTH(n_Name) < 22` AND `UPPER(n_Name) LIKE '%TEST%'`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.1 — Detalle: origen test, destino NO test (`d1_nodos`)

# COMMAND ----------

query = """
-- D.1: Origen IsTest=1, destino is_test=false (ambos presentes)
SELECT
  n_NodesId,
  IdSistema,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                       AS sistema,
  n_Name                    AS nombre_nodo,
  nodoTipo                  AS tipo_nodo,
  is_test_origen,
  is_test_destino,
  n_CreationTimestamp       AS fecha_creacion,
  AuditInsertUtcDate        AS fecha_audit_origen,
  bgt_creation_date         AS fecha_creacion_destino
FROM d1_nodos
ORDER BY IdSistema, n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.2 — Detalle: origen NO test, destino TEST (`d2_nodos`)

# COMMAND ----------

query = """
-- D.2: Origen IsTest<>1, destino is_test=true (ambos presentes)
SELECT
  n_NodesId,
  IdSistema,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                       AS sistema,
  n_Name                    AS nombre_nodo,
  nodoTipo                  AS tipo_nodo,
  is_test_origen,
  is_test_destino,
  n_CreationTimestamp       AS fecha_creacion,
  AuditInsertUtcDate        AS fecha_audit_origen,
  bgt_creation_date         AS fecha_creacion_destino
FROM d2_nodos
ORDER BY IdSistema, n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.3 — Mega-diagnóstico de TODOS los descuadres (D.1 + D.2)
# MAGIC
# MAGIC Una fila por descuadre con cada regla evaluada en columnas separadas y un `tipo_divergencia` final.

# COMMAND ----------

query = """
-- D.3: Mega-diagnóstico de descuadres del flag test (ambos sentidos)
WITH descuadres AS (
  SELECT n_NodesId, IdSistema, n_Name, nodoTipo, is_test_origen, is_test_destino,
         'D1_origen_test_destino_no' AS caso
  FROM d1_nodos
  UNION ALL
  SELECT n_NodesId, IdSistema, n_Name, nodoTipo, is_test_origen, is_test_destino,
         'D2_origen_no_destino_test' AS caso
  FROM d2_nodos
),
descuadres_crm AS (
  SELECT
    d.*,
    MAX(CASE WHEN crm.origen_crm LIKE 'cdrid_%'        THEN 1 ELSE 0 END) AS deberia_ser_test_crm_cdrid,
    MAX(CASE WHEN crm.origen_crm = 'caba_player'       THEN 1 ELSE 0 END) AS deberia_ser_test_crm_caba_player,
    MAX(CASE WHEN crm.origen_crm = 'caba_oldplayer'    THEN 1 ELSE 0 END) AS deberia_ser_test_crm_caba_old
  FROM descuadres d
  LEFT JOIN crm_test_nodes_full crm
    ON crm.crm_player_node_id = d.n_NodesId
   AND crm.crm_id_sistema     = d.IdSistema
  GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo,
           d.is_test_origen, d.is_test_destino, d.caso
)
SELECT
  caso,
  n_NodesId,
  IdSistema,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                                  AS sistema,
  n_Name                                               AS nombre_nodo,
  nodoTipo                                             AS tipo_nodo,
  is_test_origen,
  is_test_destino,
  deberia_ser_test_crm_cdrid,
  deberia_ser_test_crm_caba_player,
  deberia_ser_test_crm_caba_old,
  GREATEST(deberia_ser_test_crm_cdrid,
           deberia_ser_test_crm_caba_player,
           deberia_ser_test_crm_caba_old)              AS deberia_ser_test_crm_alguno,
  CASE
    WHEN nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%'
    THEN 1 ELSE 0
  END                                                  AS deberia_ser_test_paso4,
  CASE
    WHEN caso = 'D1_origen_test_destino_no'
     AND GREATEST(deberia_ser_test_crm_cdrid, deberia_ser_test_crm_caba_player, deberia_ser_test_crm_caba_old) = 0
     AND NOT (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
      THEN 'D1.a — Origen marca test pero NINGUNA regla actual lo justificaría → bug en origen o regla legacy'
    WHEN caso = 'D1_origen_test_destino_no'
      THEN 'D1.b — Origen test y SÍ cumple alguna regla → silver debería haberlo marcado (bug silver)'
    WHEN caso = 'D2_origen_no_destino_test'
     AND GREATEST(deberia_ser_test_crm_cdrid, deberia_ser_test_crm_caba_player, deberia_ser_test_crm_caba_old) = 1
      THEN 'D2.a — Silver test por CRM, origen no lo detecta (bug origen)'
    WHEN caso = 'D2_origen_no_destino_test'
     AND (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
      THEN 'D2.b — Silver test por Paso 4 (nombre), origen no lo detecta (bug origen)'
    WHEN caso = 'D2_origen_no_destino_test'
      THEN 'D2.c — Silver test sin razón aparente → revisar manualmente'
    ELSE 'Sin clasificar'
  END                                                  AS tipo_divergencia
FROM descuadres_crm
ORDER BY tipo_divergencia, IdSistema, n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.4 — Resumen agregado de descuadres por `tipo_divergencia`

# COMMAND ----------

query = """
-- D.4: Resumen agregado de descuadres
WITH descuadres AS (
  SELECT n_NodesId, IdSistema, n_Name, nodoTipo, is_test_origen, is_test_destino,
         'D1_origen_test_destino_no' AS caso
  FROM d1_nodos
  UNION ALL
  SELECT n_NodesId, IdSistema, n_Name, nodoTipo, is_test_origen, is_test_destino,
         'D2_origen_no_destino_test' AS caso
  FROM d2_nodos
),
descuadres_crm AS (
  SELECT
    d.*,
    MAX(CASE WHEN crm.origen_crm LIKE 'cdrid_%'     THEN 1 ELSE 0 END) AS crm_cdrid,
    MAX(CASE WHEN crm.origen_crm = 'caba_player'    THEN 1 ELSE 0 END) AS crm_caba_p,
    MAX(CASE WHEN crm.origen_crm = 'caba_oldplayer' THEN 1 ELSE 0 END) AS crm_caba_o
  FROM descuadres d
  LEFT JOIN crm_test_nodes_full crm
    ON crm.crm_player_node_id = d.n_NodesId
   AND crm.crm_id_sistema     = d.IdSistema
  GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo, d.is_test_origen, d.is_test_destino, d.caso
),
clasificado AS (
  SELECT
    IdSistema,
    CASE
      WHEN caso = 'D1_origen_test_destino_no'
       AND GREATEST(crm_cdrid, crm_caba_p, crm_caba_o) = 0
       AND NOT (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
        THEN 'D1.a — Origen test, ninguna regla lo justifica'
      WHEN caso = 'D1_origen_test_destino_no'
        THEN 'D1.b — Origen test y SÍ cumple regla, silver no lo marcó'
      WHEN caso = 'D2_origen_no_destino_test' AND GREATEST(crm_cdrid, crm_caba_p, crm_caba_o) = 1
        THEN 'D2.a — Silver test por CRM, origen no'
      WHEN caso = 'D2_origen_no_destino_test'
       AND (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
        THEN 'D2.b — Silver test por Paso 4, origen no'
      WHEN caso = 'D2_origen_no_destino_test'
        THEN 'D2.c — Silver test sin razón aparente'
      ELSE 'Sin clasificar'
    END AS tipo_divergencia
  FROM descuadres_crm
)
SELECT
  tipo_divergencia,
  SUM(CASE WHEN IdSistema = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN IdSistema = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN IdSistema = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN IdSistema NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM clasificado
GROUP BY tipo_divergencia
ORDER BY tipo_divergencia
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA F — Gap DESTINO → ORIGEN (nodos huérfanos)
# MAGIC
# MAGIC Nodos que existen en `active_nodes_bgt` pero no en `nodosactivos` con el corte aplicado.
# MAGIC
# MAGIC ### Categorías
# MAGIC - **A — Descalce temporal**: el nodo SÍ existe en origen pero con `AuditInsertUtcDate >= corte`.
# MAGIC - **B — Huérfano real**: el nodo NO existe en origen en ninguna fecha (baja lógica o carga histórica previa a LHF).

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.1 — Detalle de los huérfanos con su categoría y fechas

# COMMAND ----------

query = f"""
-- F.1: Diagnóstico nodo a nodo del gap destino→origen
SELECT
  b.bgt_nodes_id,
  b.src_system_id,
  CASE b.src_system_id
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                            AS sistema,
  b.bgt_node_name                                AS nombre_nodo,
  b.bgt_node_type_name                           AS tipo_nodo,
  b.is_test                                      AS is_test_destino,
  b.bgt_creation_date                            AS fecha_creacion_silver,
  a_full.AuditInsertUtcDate                      AS fecha_audit_origen_actual,
  a_full.IsTest                                  AS is_test_origen_actual,
  CASE
    WHEN a_full.n_NodesId IS NULL
      THEN 'B. Huérfano real (no existe en origen)'
    WHEN a_full.AuditInsertUtcDate >= TIMESTAMP'{fecha_corte}'
      THEN 'A. Descalce temporal (existe en origen pero con audit >= corte)'
    ELSE 'C. Sin clasificar (revisar manualmente)'
  END                                            AS categoria,
  DATEDIFF(DAY, b.bgt_creation_date, a_full.AuditInsertUtcDate) AS dias_silver_a_origen
FROM pr_silver_staging.bgt.active_nodes_bgt b
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId   = b.bgt_nodes_id
 AND a.IdSistema   = b.src_system_id
 AND a.AuditInsertUtcDate < '{fecha_corte}'
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a_full
  ON a_full.n_NodesId = b.bgt_nodes_id
 AND a_full.IdSistema = b.src_system_id
WHERE b.bgt_creation_date < '{fecha_corte}'
  AND b.bgt_nodes_id IS NOT NULL
  AND b.src_system_id IS NOT NULL
  AND a.n_NodesId IS NULL
ORDER BY categoria, b.src_system_id, b.bgt_nodes_id
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.2 — Resumen agregado: categoría × sistema

# COMMAND ----------

query = f"""
-- F.2: Pivote categoría × sistema
WITH huerfanos AS (
  SELECT
    b.bgt_nodes_id,
    b.src_system_id,
    CASE
      WHEN a_full.n_NodesId IS NULL
        THEN 'B. Huérfano real (no existe en origen)'
      WHEN a_full.AuditInsertUtcDate >= TIMESTAMP'{fecha_corte}'
        THEN 'A. Descalce temporal (existe pero audit >= corte)'
      ELSE 'C. Sin clasificar'
    END AS categoria
  FROM pr_silver_staging.bgt.active_nodes_bgt b
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
   AND a.AuditInsertUtcDate < '{fecha_corte}'
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a_full
    ON a_full.n_NodesId = b.bgt_nodes_id
   AND a_full.IdSistema = b.src_system_id
  WHERE b.bgt_creation_date < '{fecha_corte}'
    AND b.bgt_nodes_id IS NOT NULL AND b.src_system_id IS NOT NULL
    AND a.n_NodesId IS NULL
)
SELECT
  categoria,
  SUM(CASE WHEN src_system_id = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN src_system_id = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN src_system_id = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN src_system_id NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM huerfanos
GROUP BY categoria
ORDER BY categoria
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.3 — Distribución temporal de huérfanos reales (Categoría B)
# MAGIC
# MAGIC Por año de `bgt_creation_date` para ver si son legacy antiguos o recientes.

# COMMAND ----------

query = f"""
-- F.3: Distribución por año de creación en silver de los huérfanos reales
WITH huerfanos_reales AS (
  SELECT b.bgt_nodes_id, b.src_system_id, b.bgt_creation_date
  FROM pr_silver_staging.bgt.active_nodes_bgt b
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
   AND a.AuditInsertUtcDate < '{fecha_corte}'
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a_full
    ON a_full.n_NodesId = b.bgt_nodes_id
   AND a_full.IdSistema = b.src_system_id
  WHERE b.bgt_creation_date < '{fecha_corte}'
    AND a.n_NodesId IS NULL
    AND a_full.n_NodesId IS NULL
)
SELECT
  YEAR(bgt_creation_date)                       AS anio_creacion_silver,
  SUM(CASE WHEN src_system_id = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN src_system_id = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN src_system_id = 3 THEN 1 ELSE 0 END) AS Madrid,
  COUNT(*) AS Total
FROM huerfanos_reales
GROUP BY YEAR(bgt_creation_date)
ORDER BY anio_creacion_silver
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA H — Impacto proyectado de los fixes del ETL
# MAGIC
# MAGIC Estimación del delta en `active_nodes_bgt` al re-ejecutar el ETL con los fixes aplicados a
# MAGIC `actives_nodes_bgt_test.py`:
# MAGIC 1. **CRM join por sistema**: el join CRM antiguo cruzaba solo por `bgt_nodes_id` (contaminación
# MAGIC    cross-system). El fix añade `src_system_id`.
# MAGIC 2. **Filtros TEST offline reintroducidos**: Terminals (`NOT LIKE 'TEST%'`) y Shops
# MAGIC    (`NOT LIKE '%TEST%'`) vuelven a excluirse del silver, fiel al SSIS legacy.
# MAGIC
# MAGIC Sustituye la Capa H de v2 (H.1 + H.2.1 + H.2.2 + H.2.3) por un único resumen consolidado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## H.1 — Resumen consolidado del delta

# COMMAND ----------

query = f"""
-- H.1: Resumen consolidado del impacto de los fixes
SELECT 'CRM cross-system corregido' AS fix_aplicado,
       CASE src_system_id
         WHEN 1 THEN 'Valencia'
         WHEN 2 THEN 'Victoria'
         WHEN 3 THEN 'Madrid'
         ELSE 'Desconocido'
       END AS sistema,
       COUNT(*) AS nodos_afectados,
       'Dejarian de ser is_test=true' AS impacto
FROM pr_silver_staging.bgt.active_nodes_bgt b
WHERE b.is_test = true
  AND NOT (b.bgt_node_type_name = 'Online'
           AND LENGTH(b.bgt_node_name) < 22
           AND UPPER(b.bgt_node_name) LIKE '%TEST%')
  AND EXISTS (SELECT 1 FROM crm_test_nodes_full crm
              WHERE crm.crm_player_node_id = b.bgt_nodes_id
                AND crm.crm_id_sistema    <> b.src_system_id)
  AND NOT EXISTS (SELECT 1 FROM crm_test_nodes_full crm
                  WHERE crm.crm_player_node_id = b.bgt_nodes_id
                    AND crm.crm_id_sistema     = b.src_system_id)
GROUP BY src_system_id

UNION ALL

SELECT 'Filtros TEST offline reintroducidos' AS fix_aplicado,
       CASE src_system_id
         WHEN 1 THEN 'Valencia'
         WHEN 2 THEN 'Victoria'
         WHEN 3 THEN 'Madrid'
         ELSE 'Desconocido'
       END AS sistema,
       COUNT(*) AS nodos_afectados,
       'Desaparecerian del silver' AS impacto
FROM pr_silver_staging.bgt.active_nodes_bgt
WHERE bgt_creation_date < '{fecha_corte}'
  AND (
       (bgt_node_type_name = 'Terminals' AND UPPER(bgt_node_name) LIKE 'TEST%')
    OR (bgt_node_type_name = 'Shops'     AND UPPER(bgt_node_name) LIKE '%TEST%')
  )
GROUP BY src_system_id

ORDER BY fix_aplicado, sistema
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA I — Causa raíz de las divergencias D1 (reporte al cliente)
# MAGIC
# MAGIC Refina el universo D1 (`d1_nodos`: origen `IsTest=1`, destino `is_test=false`) clasificando
# MAGIC cada nodo según su causa raíz:
# MAGIC 1. **Bug del ETL Databricks** — el CRM ya marca correctamente pero el silver no lo recoge.
# MAGIC 2. **Bug de replicación CABA** — partner con `iav_sistemaid` NULL en Databricks.
# MAGIC 3. **Divergencia CDRID** — contacto en CRM Databricks con `cdr_IsTestAccount = false` (vs true en SQL Server / SSIS legacy).

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.1 — Clasificación nodo a nodo del universo D1 por causa raíz

# COMMAND ----------

query = """
-- I.1: Clasificación del universo D1 por causa raíz
SELECT
  d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo,
  MAX(CASE WHEN c.origen_crm LIKE 'cdrid_%' THEN 1 ELSE 0 END) AS en_cdrid,
  MAX(CASE WHEN c.origen_crm LIKE 'caba_%'  THEN 1 ELSE 0 END) AS en_caba,
  MAX(CASE WHEN c.partner_sistemaid IS NULL THEN 1 ELSE 0 END) AS partner_sistema_null,
  MAX(CASE WHEN c.crm_id_sistema = d.IdSistema THEN 1 ELSE 0 END) AS sistema_coincide,
  COLLECT_SET(c.partner_name)   AS partners_implicados,
  COLLECT_SET(c.origen_crm)     AS origenes_crm,
  COLLECT_SET(c.crm_id_sistema) AS sistemas_calculados,
  CASE
    WHEN MAX(CASE WHEN c.crm_id_sistema = d.IdSistema THEN 1 ELSE 0 END) = 1
      THEN 'BUG ETL — CRM ya marca correctamente pero el silver no lo recoge'
    WHEN MAX(CASE WHEN c.partner_sistemaid IS NULL THEN 1 ELSE 0 END) = 1
     AND MAX(CASE WHEN c.origen_crm LIKE 'caba_%' THEN 1 ELSE 0 END) = 1
      THEN 'BUG REPLICACIÓN CABA — partner con iav_sistemaid NULL'
    WHEN MAX(CASE WHEN c.partner_sistemaid IS NULL THEN 1 ELSE 0 END) = 1
     AND MAX(CASE WHEN c.origen_crm LIKE 'cdrid_%' THEN 1 ELSE 0 END) = 1
      THEN 'BUG REPLICACIÓN CDRID — partner con iav_sistemaid NULL'
    WHEN MAX(CASE WHEN c.origen_crm IS NOT NULL THEN 1 ELSE 0 END) = 0
      THEN 'NO ESTÁ EN CRM Databricks — verificar divergencia con SQL Server'
    ELSE 'OTROS — revisar manualmente'
  END AS causa_raiz
FROM d1_nodos d
LEFT JOIN crm_test_nodes_full c
  ON c.crm_player_node_id = d.n_NodesId
GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
ORDER BY causa_raiz, d.IdSistema, d.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.2 — Conteo agregado por causa raíz × sistema

# COMMAND ----------

query = """
-- I.2: Resumen del universo D1 por causa y sistema
WITH clasificados AS (
  SELECT
    d.n_NodesId, d.IdSistema,
    CASE
      WHEN MAX(CASE WHEN c.crm_id_sistema = d.IdSistema THEN 1 ELSE 0 END) = 1
        THEN 'BUG ETL'
      WHEN MAX(CASE WHEN c.partner_sistemaid IS NULL THEN 1 ELSE 0 END) = 1
       AND MAX(CASE WHEN c.origen_crm LIKE 'caba_%' THEN 1 ELSE 0 END) = 1
        THEN 'BUG REPLICACIÓN CABA'
      WHEN MAX(CASE WHEN c.partner_sistemaid IS NULL THEN 1 ELSE 0 END) = 1
       AND MAX(CASE WHEN c.origen_crm LIKE 'cdrid_%' THEN 1 ELSE 0 END) = 1
        THEN 'BUG REPLICACIÓN CDRID'
      WHEN MAX(CASE WHEN c.origen_crm IS NOT NULL THEN 1 ELSE 0 END) = 0
        THEN 'NO ESTÁ EN CRM Databricks'
      ELSE 'OTROS'
    END AS causa_raiz
  FROM d1_nodos d
  LEFT JOIN crm_test_nodes_full c ON c.crm_player_node_id = d.n_NodesId
  GROUP BY d.n_NodesId, d.IdSistema
)
SELECT
  causa_raiz,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                       AS sistema,
  COUNT(*)                  AS nodos
FROM clasificados
GROUP BY causa_raiz, IdSistema
ORDER BY causa_raiz, sistema
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.3 — Pivote por partner (Categoría 2: detección de partners CABA rotos)

# COMMAND ----------

query = """
-- I.3: Pivote por partner × origen CRM × partner_sistema_null
WITH d1 AS (SELECT DISTINCT n_NodesId, IdSistema FROM d1_nodos)
SELECT
  c.origen_crm,
  c.partner_name,
  CASE WHEN c.partner_sistemaid IS NULL THEN 'NULL (ROTO)' ELSE 'OK' END AS partner_sistemaid_status,
  COUNT(DISTINCT c.crm_player_node_id)                       AS nodos_test_en_crm,
  COUNT(DISTINCT CASE WHEN d.n_NodesId IS NOT NULL
                      THEN c.crm_player_node_id END)         AS nodos_test_en_d1
FROM crm_test_nodes_full c
LEFT JOIN d1 d ON d.n_NodesId = c.crm_player_node_id
GROUP BY c.origen_crm, c.partner_name, c.partner_sistemaid IS NULL
ORDER BY c.origen_crm, nodos_test_en_d1 DESC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.4 — Lista de nodos "fantasma" (Categoría 3: divergencia CDRID)
# MAGIC
# MAGIC Nodos D1 que **no aparecen** en `crm_test_nodes_full`. Candidatos a contrastar contra SQL Server.

# COMMAND ----------

query = """
-- I.4: Nodos D1 sin presencia en CRM Databricks
SELECT d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
FROM d1_nodos d
LEFT JOIN crm_test_nodes_full c ON c.crm_player_node_id = d.n_NodesId
GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
HAVING MAX(CASE WHEN c.origen_crm IS NOT NULL THEN 1 ELSE 0 END) = 0
ORDER BY d.IdSistema, d.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.5 — Detalle CRM Databricks de los nodos "fantasma"

# COMMAND ----------

query = """
-- I.5: Datos del contacto en CRM Databricks (CDRID) para nodos fantasma
WITH fantasma AS (
  SELECT d.n_NodesId, d.IdSistema
  FROM d1_nodos d
  LEFT JOIN crm_test_nodes_full c ON c.crm_player_node_id = d.n_NodesId
  GROUP BY d.n_NodesId, d.IdSistema
  HAVING MAX(CASE WHEN c.origen_crm IS NOT NULL THEN 1 ELSE 0 END) = 0
)
SELECT
  f.n_NodesId, f.IdSistema,
  c.ContactId, c.cdr_login, c.cdr_playernodeid, c.cdr_oldplayernodeid,
  c.cdr_IsTestAccount,
  prtnr.iav_name AS partner, sstm.iav_name AS sistema,
  c.CreatedOn, c.ModifiedOn
FROM fantasma f
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
  ON c.cdr_playernodeid = f.n_NodesId
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
ORDER BY f.IdSistema, f.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.6 — Partners CABA con `iav_sistemaid` NULL (Categoría 2: bug replicación)

# COMMAND ----------

query = """
-- I.6: Partners CABA con iav_sistemaid NULL y su impacto
SELECT
  prtnr.iav_partnerId,
  prtnr.iav_name                                AS partner_name,
  prtnr.iav_sistemaid,
  prtnr.statecode, prtnr.statuscode,
  prtnr.ModifiedOn                              AS partner_modified_on,
  COUNT(DISTINCT c.ContactId)                   AS contactos_test_afectados,
  COUNT(DISTINCT c.cdr_playernodeid)            AS nodos_playerid_afectados,
  COUNT(DISTINCT c.cdr_oldplayernodeid)         AS nodos_oldplayerid_afectados
FROM pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
LEFT JOIN pr_silver_dynamics.caba_mscrm.contactbase c
  ON c.cdr_partnerid = prtnr.iav_partnerId
 AND c.cdr_IsTestAccount = true
WHERE prtnr.iav_sistemaid IS NULL
GROUP BY prtnr.iav_partnerId, prtnr.iav_name, prtnr.iav_sistemaid,
         prtnr.statecode, prtnr.statuscode, prtnr.ModifiedOn
ORDER BY contactos_test_afectados DESC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.7 — Partners CDRID con `iav_sistemaid` NULL (control simétrico)

# COMMAND ----------

query = """
-- I.7: Partners CDRID con iav_sistemaid NULL
SELECT
  prtnr.iav_partnerId,
  prtnr.iav_name                                AS partner_name,
  prtnr.iav_sistemaid,
  prtnr.statecode, prtnr.statuscode,
  prtnr.ModifiedOn                              AS partner_modified_on,
  COUNT(DISTINCT c.ContactId)                   AS contactos_test_afectados,
  COUNT(DISTINCT c.cdr_playernodeid)            AS nodos_playerid_afectados,
  COUNT(DISTINCT c.cdr_oldplayernodeid)         AS nodos_oldplayerid_afectados
FROM pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
  ON c.cdr_partnerid = prtnr.iav_partnerId
 AND c.cdr_IsTestAccount = true
WHERE prtnr.iav_sistemaid IS NULL
GROUP BY prtnr.iav_partnerId, prtnr.iav_name, prtnr.iav_sistemaid,
         prtnr.statecode, prtnr.statuscode, prtnr.ModifiedOn
ORDER BY contactos_test_afectados DESC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.8 — Validación final post-fix: nodos a recuperar tras corregir replicación CABA

# COMMAND ----------

query = """
-- I.8: Nodos D1 que dejarían de ser D1 si la replicación CABA se arregla
SELECT
  c.partner_name,
  CASE d.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                            AS sistema,
  COUNT(DISTINCT d.n_NodesId)                    AS nodos_a_recuperar
FROM d1_nodos d
INNER JOIN crm_test_nodes_full c
  ON c.crm_player_node_id = d.n_NodesId
WHERE c.partner_sistemaid IS NULL
  AND c.origen_crm LIKE 'caba_%'
GROUP BY c.partner_name, d.IdSistema
ORDER BY nodos_a_recuperar DESC
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC # 📋 CONCLUSIONES — Descuadres detectados y su justificación
# MAGIC
# MAGIC ## Gap origen→destino con `IsTest = 1` (547 nodos) — Capa E
# MAGIC
# MAGIC | Sistema | Total descartados | Fuera de jerarquía (motivo 2) | Excluido por QA (motivo 3) |
# MAGIC |---------|-------------------|-------------------------------|----------------------------|
# MAGIC | Valencia (1) | 127 | 127 | 0 |
# MAGIC | Victoria (2) | 60 | 60 | 0 |
# MAGIC | Madrid (3) | 360 | 359 | **1** |
# MAGIC | **Total** | **547** | **546** | **1** |
# MAGIC
# MAGIC ✅ **Todos los descartes están justificados por reglas legítimas del ETL.** 0 nodos en el motivo
# MAGIC "99. Sin clasificar". Los 546 "Fuera de jerarquía" no cuelgan de ningún `node_root_bgt_id`
# MAGIC operativo (el silver materializa solo las ramas operativas, no es un mirror del SQL Server).
# MAGIC El único nodo "Excluido por QA" (`3302769`, ENTORNO CALIDAD CLM) cuelga del root operativo
# MAGIC `8471` pero también del `qa_node_root_bgt_id = 105098`, así que se excluye por diseño.
# MAGIC
# MAGIC ## Gap destino→origen (huérfanos) — Capa F
# MAGIC
# MAGIC Se separan en **descalce temporal** (existen en origen con audit posterior al corte → falso
# MAGIC problema) y **huérfanos reales** (baja lógica en origen o carga histórica previa a LHF).
# MAGIC
# MAGIC ## Descuadres del flag test (D1) — Capas D e I
# MAGIC
# MAGIC El universo D1 (origen test / destino no test) se clasifica por causa raíz:
# MAGIC - **BUG ETL** — corregido (`actives_nodes_bgt_test.py`: join CRM por `(src_system_id, bgt_nodes_id)` + `cdr_oldplayernodeid`).
# MAGIC - **BUG REPLICACIÓN CABA** — partners con `iav_sistemaid` NULL en Databricks (escalado a replicación).
# MAGIC - **BUG REPLICACIÓN CDRID** — control simétrico (Capa I.7).
# MAGIC - **Divergencia CDRID** — contactos con `cdr_IsTestAccount=false` en Databricks vs true en SQL Server/SSIS.
# MAGIC
# MAGIC Documentación de cada bug en `docs/bugs/`:
# MAGIC - `bug_etl_cdrid_oldplayernodeid.md` — bug interno ETL (ya corregido).
# MAGIC - `bug_replicacion_caba_iav_partnerbase.md` — escalado a equipo de replicación.
# MAGIC - `bug_replicacion_cdrid_istestaccount.md` — escalado a replicación + SSIS.
# MAGIC
# MAGIC ---
# MAGIC **Fin del notebook QA v3 (consolidado: 0 → A → B → C → E → D → F → H → I).**
