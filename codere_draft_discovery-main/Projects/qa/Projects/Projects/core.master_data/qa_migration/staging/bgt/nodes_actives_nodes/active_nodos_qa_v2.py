# Databricks notebook source
# MAGIC %md
# MAGIC # QA Nodos Activos v2 — Validación Origen vs Destino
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
# MAGIC ## Estructura
# MAGIC - **Capa A** — Salud de cada tabla por separado (conteos, unicidad, duplicados, nulls).
# MAGIC - **Capa B** — Comparativa de presencia (gaps puros).
# MAGIC - **Capa C** — Diagnóstico de gaps para nodos NO test (usando lógica ETL `actives_nodes_bgt.py`).
# MAGIC - **Capa D** — Análisis de descuadres en el flag de test (`IsTest` vs `is_test`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parámetros

# COMMAND ----------

fecha_corte = '2026-05-27'
print(f"Fecha de corte aplicada en QA: {fecha_corte}")

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA A — Salud de cada tabla por separado
# MAGIC
# MAGIC Objetivo: validar que cada tabla está internamente sana ANTES de cruzarlas.
# MAGIC Si hubiera duplicados o nulls en la PK, los gaps de la Capa B podrían ser falsos positivos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.1 — Conteo total de filas en ORIGEN
# MAGIC
# MAGIC Cuenta todas las filas de `nodosactivos` con `AuditInsertUtcDate < fecha_corte`.
# MAGIC No aplica DISTINCT: muestra el bruto antes de hablar de unicidad.

# COMMAND ----------

query = """
-- A.1: Total bruto de filas en origen (sin DISTINCT) hasta la fecha de corte
SELECT COUNT(*) AS total_filas_origen
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
WHERE AuditInsertUtcDate < '2026-05-27'
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.2 — Conteo total de filas en DESTINO
# MAGIC
# MAGIC Cuenta todas las filas de `active_nodes_bgt` con `bgt_creation_date < fecha_corte`.
# MAGIC Bruto, sin DISTINCT.

# COMMAND ----------

query = """
-- A.2: Total bruto de filas en destino (sin DISTINCT) hasta la fecha de corte
SELECT COUNT(*) AS total_filas_destino
FROM pr_silver_staging.bgt.active_nodes_bgt
WHERE bgt_creation_date < '2026-05-27'
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.3 — Conteo de PKs únicas en ORIGEN
# MAGIC
# MAGIC PK compuesta `(n_NodesId, IdSistema)`.
# MAGIC Excluye filas con cualquier parte de la PK a NULL.
# MAGIC Si A.3 < A.1 → hay duplicados de PK (se analizan en A.5).

# COMMAND ----------

query = """
-- A.3: PKs únicas en origen (compuesta n_NodesId + IdSistema)
SELECT COUNT(*) AS pks_unicas_origen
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
# MAGIC ## A.4 — Conteo de PKs únicas en DESTINO
# MAGIC
# MAGIC PK compuesta `(bgt_nodes_id, src_system_id)`.
# MAGIC Excluye filas con cualquier parte de la PK a NULL.
# MAGIC Si A.4 < A.2 → hay duplicados de PK (se analizan en A.6).

# COMMAND ----------

query = """
-- A.4: PKs únicas en destino (compuesta bgt_nodes_id + src_system_id)
SELECT COUNT(*) AS pks_unicas_destino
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
# MAGIC ## A.5 — Duplicados de PK en ORIGEN (detalle)
# MAGIC
# MAGIC Para cada PK `(n_NodesId, IdSistema)` que aparece más de una vez,
# MAGIC muestra el nº de repeticiones y todas las filas implicadas.
# MAGIC Si no devuelve nada → origen libre de duplicados.

# COMMAND ----------

query = """
-- A.5: PKs duplicadas en origen + detalle de cada fila duplicada
WITH duplicados AS (
  SELECT n_NodesId, IdSistema, COUNT(*) AS repeticiones
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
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
WHERE a.AuditInsertUtcDate < '2026-05-27'
ORDER BY d.repeticiones DESC, a.n_NodesId, a.IdSistema, a.AuditInsertUtcDate
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.6 — Duplicados de PK en DESTINO (detalle)
# MAGIC
# MAGIC Mismo enfoque que A.5 pero sobre `active_nodes_bgt`.
# MAGIC Si no devuelve nada → destino libre de duplicados de PK.

# COMMAND ----------

query = """
-- A.6: PKs duplicadas en destino + detalle de cada fila duplicada
WITH duplicados AS (
  SELECT bgt_nodes_id, src_system_id, COUNT(*) AS repeticiones
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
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
WHERE b.bgt_creation_date < '2026-05-27'
ORDER BY d.repeticiones DESC, b.bgt_nodes_id, b.src_system_id, b.bgt_creation_date
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.7 — Filas con PK nula en ORIGEN y DESTINO
# MAGIC
# MAGIC Cuenta cuántas filas tienen `n_NodesId IS NULL` o `IdSistema IS NULL` (origen)
# MAGIC y cuántas tienen `bgt_nodes_id IS NULL` o `src_system_id IS NULL` (destino).
# MAGIC Estas filas son invisibles para cualquier JOIN por PK.

# COMMAND ----------

query = """
-- A.7: PK con nulls en cada tabla (no se pueden cruzar luego)
SELECT
  'ORIGEN' AS tabla,
  SUM(CASE WHEN n_NodesId IS NULL THEN 1 ELSE 0 END) AS pk_id_nulo,
  SUM(CASE WHEN IdSistema IS NULL THEN 1 ELSE 0 END) AS pk_sistema_nulo,
  SUM(CASE WHEN n_NodesId IS NULL OR IdSistema IS NULL THEN 1 ELSE 0 END) AS pk_cualquier_nulo
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
WHERE AuditInsertUtcDate < '2026-05-27'

UNION ALL

SELECT
  'DESTINO' AS tabla,
  SUM(CASE WHEN bgt_nodes_id IS NULL THEN 1 ELSE 0 END) AS pk_id_nulo,
  SUM(CASE WHEN src_system_id IS NULL THEN 1 ELSE 0 END) AS pk_sistema_nulo,
  SUM(CASE WHEN bgt_nodes_id IS NULL OR src_system_id IS NULL THEN 1 ELSE 0 END) AS pk_cualquier_nulo
FROM pr_silver_staging.bgt.active_nodes_bgt
WHERE bgt_creation_date < '2026-05-27'
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.8 — Resumen Capa A (tabla compacta)
# MAGIC
# MAGIC Una sola fila por tabla con: total bruto, PKs únicas, diff (= duplicados o nulls), nulls de PK.
# MAGIC Sirve para tener una foto rápida antes de pasar a la Capa B.

# COMMAND ----------

query = """
-- A.8: Resumen compacto de la salud de cada tabla
WITH origen AS (
  SELECT
    COUNT(*) AS total_filas,
    COUNT(DISTINCT n_NodesId, IdSistema) AS pks_unicas,
    SUM(CASE WHEN n_NodesId IS NULL OR IdSistema IS NULL THEN 1 ELSE 0 END) AS filas_con_pk_nula
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
),
destino AS (
  SELECT
    COUNT(*) AS total_filas,
    COUNT(DISTINCT bgt_nodes_id, src_system_id) AS pks_unicas,
    SUM(CASE WHEN bgt_nodes_id IS NULL OR src_system_id IS NULL THEN 1 ELSE 0 END) AS filas_con_pk_nula
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
)
SELECT
  'ORIGEN'        AS tabla,
  o.total_filas,
  o.pks_unicas,
  o.total_filas - o.pks_unicas AS diff_filas_vs_pks,
  o.filas_con_pk_nula
FROM origen o

UNION ALL

SELECT
  'DESTINO',
  d.total_filas,
  d.pks_unicas,
  d.total_filas - d.pks_unicas,
  d.filas_con_pk_nula
FROM destino d
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC **Fin Capa A.** Próximas capas (pendientes):
# MAGIC - **Capa C** — Diagnóstico de gaps no-test usando lógica ETL.
# MAGIC - **Capa D** — Descuadres de flag `IsTest` vs `is_test`.

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA B — Comparativa de presencia (gaps puros)
# MAGIC
# MAGIC Objetivo: identificar qué PKs existen en un lado y no en el otro.
# MAGIC Sin entrar en el "por qué" (eso es Capa C). Solo conteos y listados.
# MAGIC
# MAGIC PK compuesta: `(n_NodesId, IdSistema)` ⇔ `(bgt_nodes_id, src_system_id)`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.1 — Conteo: PKs en ORIGEN que NO están en DESTINO (gap izq→der)
# MAGIC
# MAGIC Cuántas combinaciones únicas `(n_NodesId, IdSistema)` del origen no aparecen en destino.

# COMMAND ----------

query = """
-- B.1: Conteo de PKs únicas presentes en origen pero ausentes en destino
WITH origen AS (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
    AND n_NodesId IS NOT NULL
    AND IdSistema IS NOT NULL
),
destino AS (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
    AND bgt_nodes_id IS NOT NULL
    AND src_system_id IS NOT NULL
)
SELECT COUNT(*) AS pks_solo_en_origen
FROM origen o
LEFT JOIN destino d
  ON o.n_NodesId = d.bgt_nodes_id
 AND o.IdSistema = d.src_system_id
WHERE d.bgt_nodes_id IS NULL
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.2 — Conteo: PKs en DESTINO que NO están en ORIGEN (gap der→izq)
# MAGIC
# MAGIC Cuántas combinaciones únicas `(bgt_nodes_id, src_system_id)` del destino no aparecen en origen.

# COMMAND ----------

query = """
-- B.2: Conteo de PKs únicas presentes en destino pero ausentes en origen
WITH origen AS (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
    AND n_NodesId IS NOT NULL
    AND IdSistema IS NOT NULL
),
destino AS (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
    AND bgt_nodes_id IS NOT NULL
    AND src_system_id IS NOT NULL
)
SELECT COUNT(*) AS pks_solo_en_destino
FROM destino d
LEFT JOIN origen o
  ON d.bgt_nodes_id  = o.n_NodesId
 AND d.src_system_id = o.IdSistema
WHERE o.n_NodesId IS NULL
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.3 — Resumen de cuadratura (origen, destino, gaps en ambas direcciones)
# MAGIC
# MAGIC Tabla compacta con:
# MAGIC - PKs únicas en origen.
# MAGIC - PKs únicas en destino.
# MAGIC - Gap origen→destino.
# MAGIC - Gap destino→origen.
# MAGIC - PKs comunes (intersección).

# COMMAND ----------

query = """
-- B.3: Resumen de cuadratura bidireccional
WITH origen AS (
  SELECT DISTINCT n_NodesId, IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos
  WHERE AuditInsertUtcDate < '2026-05-27'
    AND n_NodesId IS NOT NULL
    AND IdSistema IS NOT NULL
),
destino AS (
  SELECT DISTINCT bgt_nodes_id, src_system_id
  FROM pr_silver_staging.bgt.active_nodes_bgt
  WHERE bgt_creation_date < '2026-05-27'
    AND bgt_nodes_id IS NOT NULL
    AND src_system_id IS NOT NULL
),
comunes AS (
  SELECT COUNT(*) AS pks_comunes
  FROM origen o
  INNER JOIN destino d
    ON o.n_NodesId = d.bgt_nodes_id
   AND o.IdSistema = d.src_system_id
),
solo_origen AS (
  SELECT COUNT(*) AS pks_solo_origen
  FROM origen o
  LEFT JOIN destino d
    ON o.n_NodesId = d.bgt_nodes_id
   AND o.IdSistema = d.src_system_id
  WHERE d.bgt_nodes_id IS NULL
),
solo_destino AS (
  SELECT COUNT(*) AS pks_solo_destino
  FROM destino d
  LEFT JOIN origen o
    ON d.bgt_nodes_id  = o.n_NodesId
   AND d.src_system_id = o.IdSistema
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
# MAGIC ## B.4 — Detalle de gap ORIGEN → DESTINO (filas completas)
# MAGIC
# MAGIC Todas las columnas del origen para cada PK que no aparece en destino.
# MAGIC Esto es la materia prima de la Capa C (diagnóstico).

# COMMAND ----------

query = """
-- B.4: Detalle completo de filas presentes en origen y ausentes en destino
-- FIX: filtro fecha en destino dentro del ON (no en WHERE) para no romper el LEFT JOIN
SELECT a.*
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId  = b.bgt_nodes_id
 AND a.IdSistema  = b.src_system_id
 AND b.bgt_creation_date < '2026-05-27'
WHERE a.AuditInsertUtcDate < '2026-05-27'
  AND a.n_NodesId IS NOT NULL
  AND a.IdSistema IS NOT NULL
  AND b.bgt_nodes_id IS NULL
ORDER BY a.IdSistema, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.5 — Detalle de gap DESTINO → ORIGEN (filas completas)
# MAGIC
# MAGIC Todas las columnas del destino para cada PK que no aparece en origen.

# COMMAND ----------

query = """
-- B.5: Detalle completo de filas presentes en destino y ausentes en origen
-- FIX: filtro fecha en origen dentro del ON (no en WHERE) para no romper el LEFT JOIN
SELECT b.*
FROM pr_silver_staging.bgt.active_nodes_bgt b
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId  = b.bgt_nodes_id
 AND a.IdSistema  = b.src_system_id
 AND a.AuditInsertUtcDate < '2026-05-27'
WHERE b.bgt_creation_date < '2026-05-27'
  AND b.bgt_nodes_id IS NOT NULL
  AND b.src_system_id IS NOT NULL
  AND a.n_NodesId IS NULL
ORDER BY b.src_system_id, b.bgt_nodes_id
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.6 — Distribución del gap ORIGEN → DESTINO por sistema y por flag `IsTest`
# MAGIC
# MAGIC Útil para anticipar: ¿son nodos test (`IsTest=1`) que el ETL descartó a propósito,
# MAGIC o son nodos reales (`IsTest<>1`) que deberían estar?

# COMMAND ----------

query = """
-- B.6: Cuántos del gap origen→destino son test vs no-test, desglosado por sistema
-- FIX: filtro fecha en destino dentro del ON
SELECT
  CASE a.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    WHEN 0 THEN 'Sistema desconocido'
    ELSE CONCAT('Otro_', CAST(a.IdSistema AS STRING))
  END                                        AS sistema,
  a.IdSistema,
  a.IsTest                                   AS is_test_origen,
  COUNT(*)                                   AS cantidad
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId  = b.bgt_nodes_id
 AND a.IdSistema  = b.src_system_id
 AND b.bgt_creation_date < '2026-05-27'
WHERE a.AuditInsertUtcDate < '2026-05-27'
  AND a.n_NodesId IS NOT NULL
  AND a.IdSistema IS NOT NULL
  AND b.bgt_nodes_id IS NULL
GROUP BY a.IdSistema, a.IsTest
ORDER BY a.IdSistema, a.IsTest
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.7 — Distribución del gap DESTINO → ORIGEN por sistema y por flag `is_test`

# COMMAND ----------

query = """
-- B.7: Cuántos del gap destino→origen son test vs no-test, desglosado por sistema
-- FIX: filtro fecha en origen dentro del ON
SELECT
  CASE b.src_system_id
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    WHEN 0 THEN 'Sistema desconocido'
    ELSE CONCAT('Otro_', CAST(b.src_system_id AS STRING))
  END                                        AS sistema,
  b.src_system_id,
  b.is_test                                  AS is_test_destino,
  COUNT(*)                                   AS cantidad
FROM pr_silver_staging.bgt.active_nodes_bgt b
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId  = b.bgt_nodes_id
 AND a.IdSistema  = b.src_system_id
 AND a.AuditInsertUtcDate < '2026-05-27'
WHERE b.bgt_creation_date < '2026-05-27'
  AND b.bgt_nodes_id IS NOT NULL
  AND b.src_system_id IS NOT NULL
  AND a.n_NodesId IS NULL
GROUP BY b.src_system_id, b.is_test
ORDER BY b.src_system_id, b.is_test
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC **Fin Capa B.** Próximas capas (pendientes):
# MAGIC - **Capa D** — Descuadres de flag `IsTest` vs `is_test`.

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA C — Diagnóstico de gaps NO test (¿por qué falta este nodo?)
# MAGIC
# MAGIC Aplica la lógica del ETL real `actives_nodes_bgt.py` para explicar, nodo a nodo del gap
# MAGIC **origen → destino** con `IsTest <> 1`, qué filtro del ETL lo está dejando fuera.
# MAGIC
# MAGIC ### Reglas del ETL replicadas aquí
# MAGIC 1. **Jerarquía**: el nodo debe ser descendiente recursivo de algún `node_root_bgt_id`
# MAGIC    configurado en `root_active_nodes_bgt`, en el `umnodes` de su sistema.
# MAGIC 2. **Tipo de nodo (`n_NodeTypesNr`)** depende de si el root es Online u Offline:
# MAGIC    - Online (`is_node_online=1`): solo `10111` (CustomerCards).
# MAGIC    - Offline (`is_node_online=0`): `10112, 10115, 10114, 10118` (Terminals) + `102` (Shops)
# MAGIC      + `10111` bajo `customer_cards_node_bgt_id` + nodos puntuales (Rebook, BalanceContainer, CCBalanceContainer).
# MAGIC 3. **Filtro de nombre** en Offline Terminals/Shops: `UPPER(n_Name) NOT LIKE '%TEST%'`.
# MAGIC 4. **Exclusión QA**: descendientes de `qa_node_root_bgt_id` se excluyen.
# MAGIC 5. **Sistema válido**: `IdSistema` debe mapear a Valencia (1), Victoria (2) o Madrid (3).
# MAGIC
# MAGIC ### Mapeo de sistemas
# MAGIC | IdSistema | bbdd_user_service     | Catálogo `umnodes`            |
# MAGIC |-----------|-----------------------|-------------------------------|
# MAGIC | 1         | Valencia_UserService  | `pr_silver_bgt_valencia.valencia_userservice.umnodes` |
# MAGIC | 2         | Victoria_UserService  | `pr_silver_bgt_victoria.victoria_userservice.umnodes` |
# MAGIC | 3         | Madrid_UserService    | `pr_silver_bgt_madrid.madrid_userservice.umnodes`     |

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.1 — Universo `umnodes_all` (unión 3 catálogos)
# MAGIC
# MAGIC Construye una vista temporal con todos los `umnodes` de los 3 sistemas,
# MAGIC etiquetando cada fila con su `src_system_id` para poder hacer recursión multisistema.

# COMMAND ----------

query = """
-- C.1: Vista temporal unificando umnodes de los 3 sistemas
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

# Conteo rápido para validar
display(spark.sql("""
SELECT src_system_id, COUNT(*) AS total_umnodes
FROM umnodes_all
GROUP BY src_system_id
ORDER BY src_system_id
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.2 — Universo esperable: descendientes recursivos de cada `node_root_bgt_id`
# MAGIC
# MAGIC Para cada root configurado en `root_active_nodes_bgt`, expande recursivamente todos
# MAGIC sus nodos descendientes en `umnodes_all`. Cada fila lleva además el `is_node_online`
# MAGIC heredado del root, necesario después para validar el filtro de tipo.

# COMMAND ----------

query = """
-- C.2: Vista con todos los nodos que el ETL DEBERÍA considerar (descendientes de roots)
CREATE OR REPLACE TEMP VIEW universo_root AS
WITH RECURSIVE descendientes (src_system_id, node_root_bgt_id, is_node_online, n_NodesId, n_Name, n_NodeTypesNr, n_ParentNodesNr, nivel) AS (
  -- Caso base: cada root configurado
  SELECT
    r.src_system_id,
    r.node_root_bgt_id,
    r.is_node_online,
    u.n_NodesId,
    u.n_Name,
    u.n_NodeTypesNr,
    u.n_ParentNodesNr,
    1 AS nivel
  FROM pr_silver_staging.bgt.root_active_nodes_bgt r
  INNER JOIN umnodes_all u
    ON r.src_system_id = u.src_system_id
   AND r.node_root_bgt_id = u.n_NodesId

  UNION ALL

  -- Caso recursivo: hijos del nodo actual en el mismo sistema
  SELECT
    d.src_system_id,
    d.node_root_bgt_id,
    d.is_node_online,
    child.n_NodesId,
    child.n_Name,
    child.n_NodeTypesNr,
    child.n_ParentNodesNr,
    d.nivel + 1
  FROM descendientes d
  INNER JOIN umnodes_all child
    ON child.src_system_id = d.src_system_id
   AND child.n_ParentNodesNr = d.n_NodesId
)
SELECT * FROM descendientes
LIMIT 1000000
"""
spark.sql(query)

# Resumen del universo
display(spark.sql("""
SELECT src_system_id, COUNT(DISTINCT n_NodesId) AS nodos_unicos_en_universo
FROM universo_root
GROUP BY src_system_id
ORDER BY src_system_id
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.3 — Universo de exclusión QA: descendientes de cada `qa_node_root_bgt_id`
# MAGIC
# MAGIC Los nodos descendientes de un `qa_node_root_bgt_id` se excluyen explícitamente del ETL.
# MAGIC `qa_node_root_bgt_id` viene como string en `root_active_nodes_bgt` (puede ser NULL o '-1').

# COMMAND ----------

query = """
-- C.3: Vista con todos los nodos QA que el ETL EXCLUYE
CREATE OR REPLACE TEMP VIEW universo_qa AS
WITH RECURSIVE descendientes_qa (src_system_id, qa_root_id, n_NodesId, n_ParentNodesNr, nivel) AS (
  -- Caso base: cada qa_node_root configurado
  SELECT
    r.src_system_id,
    CAST(r.qa_node_root_bgt_id AS INT) AS qa_root_id,
    u.n_NodesId,
    u.n_ParentNodesNr,
    1 AS nivel
  FROM pr_silver_staging.bgt.root_active_nodes_bgt r
  INNER JOIN umnodes_all u
    ON r.src_system_id = u.src_system_id
   AND u.n_NodesId = CAST(r.qa_node_root_bgt_id AS INT)
  WHERE r.qa_node_root_bgt_id IS NOT NULL
    AND r.qa_node_root_bgt_id NOT IN ('-1', '')

  UNION ALL

  SELECT
    d.src_system_id,
    d.qa_root_id,
    child.n_NodesId,
    child.n_ParentNodesNr,
    d.nivel + 1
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
# MAGIC ## C.4 — Diagnóstico nodo a nodo del gap ORIGEN → DESTINO (no test)
# MAGIC
# MAGIC Para cada nodo presente en origen con `IsTest <> 1` y ausente en destino, evalúa
# MAGIC TODAS las reglas del ETL en columnas separadas para no perder información, y
# MAGIC clasifica al final con un `motivo_descarte` legible.
# MAGIC
# MAGIC Columnas de diagnóstico:
# MAGIC - `sistema_valido`: ¿IdSistema mapea a Valencia/Victoria/Madrid?
# MAGIC - `esta_en_universo_root`: ¿es descendiente de algún `node_root_bgt_id`?
# MAGIC - `is_node_online_root`: si está en el universo, ¿el root al que pertenece es Online u Offline?
# MAGIC - `tipo_nodo_valido`: ¿su `n_NodeTypesNr` está permitido dada la Online/Offline de su root?
# MAGIC - `nombre_contiene_test`: `UPPER(n_Name) LIKE '%TEST%'` (filtro solo aplicado en Offline Terminals/Shops).
# MAGIC - `excluido_por_qa`: ¿es descendiente de algún `qa_node_root_bgt_id`?

# COMMAND ----------

query = """
-- C.4: Mega-diagnóstico del gap origen→destino (no test)
-- FIX: filtro fecha en destino dentro del ON
WITH gap AS (
  -- Nodos del origen, no test, que NO están en destino
  SELECT a.*
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
   AND b.bgt_creation_date < '2026-05-27'
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND a.n_NodesId IS NOT NULL
    AND a.IdSistema IS NOT NULL
    AND a.IsTest <> 1
    AND b.bgt_nodes_id IS NULL
),
-- Para cada nodo del gap, ver si está en el universo de algún root (y con qué is_node_online)
gap_universo AS (
  SELECT
    g.n_NodesId,
    g.IdSistema,
    -- Si está en universo_root, agarra el is_node_online; si no, NULL
    MAX(ur.is_node_online) AS is_node_online_root,
    MAX(CASE WHEN ur.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS esta_en_universo_root,
    MAX(ur.node_root_bgt_id) AS algun_node_root_que_lo_contiene
  FROM gap g
  LEFT JOIN universo_root ur
    ON ur.src_system_id = g.IdSistema
   AND ur.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
),
-- Marcaje de exclusión QA
gap_qa AS (
  SELECT
    g.n_NodesId,
    g.IdSistema,
    MAX(CASE WHEN uq.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS excluido_por_qa
  FROM gap g
  LEFT JOIN universo_qa uq
    ON uq.src_system_id = g.IdSistema
   AND uq.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
)
SELECT
  g.n_NodesId,
  g.IdSistema,
  CASE g.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                                     AS sistema,
  g.n_Name                                                AS nombre_nodo,
  g.n_NodeTypesNr                                         AS tipo_nodo_codigo,
  g.nodoTipo                                              AS tipo_nodo_etl,
  g.IsTest                                                AS is_test_origen,
  g.n_CreationTimestamp                                   AS fecha_creacion,

  -- Regla 5: sistema válido
  CASE WHEN g.IdSistema IN (1,2,3) THEN 1 ELSE 0 END      AS sistema_valido,

  -- Regla 1: pertenece al universo de algún root
  gu.esta_en_universo_root,
  gu.algun_node_root_que_lo_contiene,
  gu.is_node_online_root,

  -- Regla 2: tipo de nodo válido según online/offline
  CASE
    WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr = 10111 THEN 1
    WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102,10111) THEN 1
    ELSE 0
  END                                                     AS tipo_nodo_valido,

  -- Regla 3: nombre contiene TEST (solo aplica en offline Terminals/Shops)
  CASE WHEN UPPER(g.n_Name) LIKE '%TEST%' THEN 1 ELSE 0 END AS nombre_contiene_test,

  -- Regla 4: excluido explícitamente por QA
  gq.excluido_por_qa,

  -- Clasificación final
  CASE
    WHEN g.IdSistema NOT IN (1,2,3)
      THEN '1. Sistema no reconocido (IdSistema fuera de 1/2/3)'
    WHEN gu.esta_en_universo_root = 0
      THEN '2. Fuera de la jerarquía: no es descendiente de ningún node_root_bgt_id'
    WHEN gq.excluido_por_qa = 1
      THEN '3. Excluido por QA (descendiente de qa_node_root_bgt_id)'
    WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr <> 10111
      THEN '4. Root Online pero tipo de nodo no es 10111'
    WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr NOT IN (10112,10115,10114,10118,102,10111)
      THEN '5. Root Offline pero tipo de nodo no está en la whitelist'
    WHEN gu.is_node_online_root = 0
     AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102)
     AND UPPER(g.n_Name) LIKE '%TEST%'
      THEN '6. Offline Terminal/Shop con nombre que contiene TEST'
    ELSE '99. Sin clasificar — revisar manualmente'
  END                                                     AS motivo_descarte

FROM gap g
LEFT JOIN gap_universo gu
  ON gu.n_NodesId = g.n_NodesId
 AND gu.IdSistema = g.IdSistema
LEFT JOIN gap_qa gq
  ON gq.n_NodesId = g.n_NodesId
 AND gq.IdSistema = g.IdSistema
ORDER BY motivo_descarte, g.IdSistema, g.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.5 — Resumen agregado del diagnóstico C.4
# MAGIC
# MAGIC Conteo por `motivo_descarte` y sistema. Te dice de un vistazo qué regla
# MAGIC está dejando fuera más nodos y dónde concentrar el esfuerzo de análisis.

# COMMAND ----------

query = """
-- C.5: Resumen agregado del diagnóstico
-- FIX: filtro fecha en destino dentro del ON
WITH gap AS (
  SELECT a.*
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
   AND b.bgt_creation_date < '2026-05-27'
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND a.n_NodesId IS NOT NULL
    AND a.IdSistema IS NOT NULL
    AND a.IsTest <> 1
    AND b.bgt_nodes_id IS NULL
),
gap_universo AS (
  SELECT
    g.n_NodesId, g.IdSistema,
    MAX(ur.is_node_online) AS is_node_online_root,
    MAX(CASE WHEN ur.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS esta_en_universo_root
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
),
clasificado AS (
  SELECT
    g.IdSistema,
    CASE
      WHEN g.IdSistema NOT IN (1,2,3)
        THEN '1. Sistema no reconocido'
      WHEN gu.esta_en_universo_root = 0
        THEN '2. Fuera de jerarquía'
      WHEN gq.excluido_por_qa = 1
        THEN '3. Excluido por QA'
      WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr <> 10111
        THEN '4. Root Online pero tipo de nodo distinto de 10111'
      WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr NOT IN (10112,10115,10114,10118,102,10111)
        THEN '5. Root Offline pero tipo no permitido'
      WHEN gu.is_node_online_root = 0
       AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102)
       AND UPPER(g.n_Name) LIKE '%TEST%'
        THEN '6. Offline Terminal/Shop con TEST en nombre'
      ELSE '99. Sin clasificar'
    END AS motivo_descarte
  FROM gap g
  LEFT JOIN gap_universo gu ON gu.n_NodesId = g.n_NodesId AND gu.IdSistema = g.IdSistema
  LEFT JOIN gap_qa gq ON gq.n_NodesId = g.n_NodesId AND gq.IdSistema = g.IdSistema
)
SELECT
  motivo_descarte,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                        AS sistema,
  COUNT(*)                   AS cantidad
FROM clasificado
GROUP BY motivo_descarte, IdSistema
ORDER BY motivo_descarte, sistema
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.6 — Pivote: cantidad por motivo × sistema
# MAGIC
# MAGIC Misma info que C.5 pero en formato cruzado para ver de un vistazo todos los sistemas en una fila por motivo.

# COMMAND ----------

query = """
-- C.6: Pivote motivo × sistema
-- FIX: filtro fecha en destino dentro del ON
WITH gap AS (
  SELECT a.*
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
   AND b.bgt_creation_date < '2026-05-27'
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND a.n_NodesId IS NOT NULL AND a.IdSistema IS NOT NULL
    AND a.IsTest <> 1
    AND b.bgt_nodes_id IS NULL
),
gap_universo AS (
  SELECT g.n_NodesId, g.IdSistema,
    MAX(ur.is_node_online) AS is_node_online_root,
    MAX(CASE WHEN ur.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS esta_en_universo_root
  FROM gap g
  LEFT JOIN universo_root ur
    ON ur.src_system_id = g.IdSistema AND ur.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
),
gap_qa AS (
  SELECT g.n_NodesId, g.IdSistema,
    MAX(CASE WHEN uq.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS excluido_por_qa
  FROM gap g
  LEFT JOIN universo_qa uq
    ON uq.src_system_id = g.IdSistema AND uq.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
),
clasificado AS (
  SELECT
    g.IdSistema,
    CASE
      WHEN g.IdSistema NOT IN (1,2,3) THEN '1. Sistema no reconocido'
      WHEN gu.esta_en_universo_root = 0 THEN '2. Fuera de jerarquía'
      WHEN gq.excluido_por_qa = 1 THEN '3. Excluido por QA'
      WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr <> 10111 THEN '4. Root Online, tipo != 10111'
      WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr NOT IN (10112,10115,10114,10118,102,10111) THEN '5. Root Offline, tipo no permitido'
      WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102) AND UPPER(g.n_Name) LIKE '%TEST%' THEN '6. Offline Term/Shop con TEST'
      ELSE '99. Sin clasificar'
    END AS motivo_descarte
  FROM gap g
  LEFT JOIN gap_universo gu ON gu.n_NodesId = g.n_NodesId AND gu.IdSistema = g.IdSistema
  LEFT JOIN gap_qa gq ON gq.n_NodesId = g.n_NodesId AND gq.IdSistema = g.IdSistema
)
SELECT
  motivo_descarte,
  SUM(CASE WHEN IdSistema = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN IdSistema = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN IdSistema = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN IdSistema NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM clasificado
GROUP BY motivo_descarte
ORDER BY motivo_descarte
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC **Fin Capa C.**

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA D — Descuadres del flag de test (`IsTest` vs `is_test`)
# MAGIC
# MAGIC Premisa: tanto el origen LHF como el silver Databricks deberían aplicar la **misma lógica**
# MAGIC de marcado de nodos test (Pasos 2+3+4). Si difieren para el mismo nodo → hay un descuadre
# MAGIC que hay que diagnosticar.
# MAGIC
# MAGIC ### Reglas de marcado test (del ETL)
# MAGIC - **Paso 2+3 (CRM)**: el nodo está en CRM como `cdr_IsTestAccount = true`, ya sea en
# MAGIC   `codereid_cdrid_mscrm.contactbase` (estándar) o en `caba_mscrm.contactbase` (CABA,
# MAGIC   considerando `cdr_playernodeid` Y `cdr_oldplayernodeid`).
# MAGIC - **Paso 4 (nombre)**: `nodoTipo = 'Online'` AND `LENGTH(n_Name) < 22` AND `UPPER(n_Name) LIKE '%TEST%'`.
# MAGIC
# MAGIC ### Casos analizados
# MAGIC - **D.1** Nodos en AMBAS tablas con `IsTest=1` (origen) y `is_test=false` (destino).
# MAGIC - **D.2** Nodos en AMBAS tablas con `IsTest<>1` (origen) y `is_test=true` (destino).
# MAGIC - **D.3** Diagnóstico mega-tabla para D.1 y D.2 con todas las reglas evaluadas.
# MAGIC - **D.4** Gap origen→destino: nodos con `IsTest=1` (¿el ETL los descartó correctamente?).
# MAGIC - **D.5** Gap destino→origen: nodos con `is_test=true` en destino.
# MAGIC - **D.6** Resumen agregado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.0 — Setup: vista `crm_test_nodes_all` (CRM estándar + CABA + oldplayernodeid)
# MAGIC
# MAGIC Unifica los nodos marcados como test en CRM desde las dos instancias.
# MAGIC Mapea cada uno a su `IdSistema` (1/2/3) según el partner/sistema en CRM.

# COMMAND ----------

query = """
-- D.0: Vista unificada de nodos test en CRM (std + CABA, incluyendo oldplayernodeid)
CREATE OR REPLACE TEMP VIEW crm_test_nodes_all AS

-- 1) CRM Estándar — cdr_playernodeid
SELECT
  'std_player'                              AS origen_crm,
  c.cdr_playernodeid                        AS crm_player_node_id,
  CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
       ELSE 0
  END                                       AS crm_id_sistema,
  c.ContactId                               AS crm_contact_id,
  c.cdr_code                                AS crm_siebel_id,
  c.cdr_login                               AS crm_usuario,
  c.emailaddress1                           AS crm_email
FROM pr_silver_dynamics.codereid_cdrid_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true
  AND c.cdr_playernodeid IS NOT NULL

UNION ALL

-- 2) CRM CABA — cdr_playernodeid (nodo actual)
SELECT
  'caba_player'                             AS origen_crm,
  c.cdr_playernodeid                        AS crm_player_node_id,
  CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
       ELSE 0
  END                                       AS crm_id_sistema,
  c.ContactId, c.cdr_code, c.cdr_login, c.emailaddress1
FROM pr_silver_dynamics.caba_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true
  AND c.cdr_playernodeid IS NOT NULL

UNION ALL

-- 3) CRM CABA — cdr_oldplayernodeid (nodo antiguo por cambio de licencia)
SELECT
  'caba_oldplayer'                          AS origen_crm,
  c.cdr_oldplayernodeid                     AS crm_player_node_id,
  CASE WHEN UPPER(sstm.iav_name) = 'MADRID'   THEN 3
       WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
       WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
       ELSE 0
  END                                       AS crm_id_sistema,
  c.ContactId, c.cdr_code, c.cdr_login, c.emailaddress1
FROM pr_silver_dynamics.caba_mscrm.contactbase c
INNER JOIN pr_silver_dynamics.caba_mscrm.iav_partnerbase prtnr
  ON c.cdr_partnerid = prtnr.iav_partnerId
LEFT JOIN pr_silver_dynamics.caba_mscrm.iav_sistemabase sstm
  ON sstm.iav_sistemaid = prtnr.iav_sistemaid
WHERE c.cdr_IsTestAccount = true
  AND c.cdr_oldplayernodeid IS NOT NULL
"""
spark.sql(query)

# Validar
display(spark.sql("""
SELECT origen_crm, crm_id_sistema, COUNT(*) AS nodos_test_crm
FROM crm_test_nodes_all
GROUP BY origen_crm, crm_id_sistema
ORDER BY origen_crm, crm_id_sistema
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.1 — Nodos en AMBAS tablas: origen test, destino NO test
# MAGIC
# MAGIC Caso problemático: el origen dice test pero el silver no lo marca.
# MAGIC Si el silver aplica los Pasos 2+3+4, debería marcarlo. ¿Qué falla?

# COMMAND ----------

query = """
-- D.1: Origen IsTest=1, destino is_test=false (ambos presentes)
SELECT
  a.n_NodesId,
  a.IdSistema,
  CASE a.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                       AS sistema,
  a.n_Name                  AS nombre_nodo,
  a.nodoTipo                AS tipo_nodo,
  a.IsTest                  AS is_test_origen,
  b.is_test                 AS is_test_destino,
  a.n_CreationTimestamp     AS fecha_creacion,
  a.AuditInsertUtcDate      AS fecha_audit_origen,
  b.bgt_creation_date       AS fecha_creacion_destino
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE a.AuditInsertUtcDate < '2026-05-27'
  AND b.bgt_creation_date < '2026-05-27'
  AND a.IsTest = 1
  AND (b.is_test = false OR b.is_test IS NULL)
ORDER BY a.IdSistema, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.2 — Nodos en AMBAS tablas: origen NO test, destino TEST
# MAGIC
# MAGIC Caso opuesto: el silver marca test pero el origen no.
# MAGIC ¿El silver lo marca por CRM, por Paso 4, o sin razón aparente?

# COMMAND ----------

query = """
-- D.2: Origen IsTest<>1, destino is_test=true (ambos presentes)
SELECT
  a.n_NodesId,
  a.IdSistema,
  CASE a.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                       AS sistema,
  a.n_Name                  AS nombre_nodo,
  a.nodoTipo                AS tipo_nodo,
  a.IsTest                  AS is_test_origen,
  b.is_test                 AS is_test_destino,
  a.n_CreationTimestamp     AS fecha_creacion,
  a.AuditInsertUtcDate      AS fecha_audit_origen,
  b.bgt_creation_date       AS fecha_creacion_destino
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE a.AuditInsertUtcDate < '2026-05-27'
  AND b.bgt_creation_date < '2026-05-27'
  AND (a.IsTest <> 1 OR a.IsTest IS NULL)
  AND b.is_test = true
ORDER BY a.IdSistema, a.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.3 — Diagnóstico mega-tabla de TODOS los descuadres (D.1 + D.2)
# MAGIC
# MAGIC Una fila por descuadre con columnas separadas para cada regla:
# MAGIC - `deberia_ser_test_crm_std` — coincide con CRM estándar (cdr_playernodeid).
# MAGIC - `deberia_ser_test_crm_caba_player` — coincide con CRM CABA (cdr_playernodeid).
# MAGIC - `deberia_ser_test_crm_caba_old` — coincide con CRM CABA (cdr_oldplayernodeid).
# MAGIC - `deberia_ser_test_paso4` — cumple regla de nombre Paso 4.
# MAGIC - `tipo_divergencia` — clasificación final del descuadre.

# COMMAND ----------

query = """
-- D.3: Mega-diagnóstico de descuadres del flag test (ambos sentidos)
WITH descuadres AS (
  -- D.1: origen test, destino no test
  SELECT
    a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo,
    a.IsTest      AS is_test_origen,
    b.is_test     AS is_test_destino,
    'D1_origen_test_destino_no' AS caso
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)

  UNION ALL

  -- D.2: origen no test, destino test
  SELECT
    a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo,
    a.IsTest      AS is_test_origen,
    b.is_test     AS is_test_destino,
    'D2_origen_no_destino_test' AS caso
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND (a.IsTest <> 1 OR a.IsTest IS NULL)
    AND b.is_test = true
),
-- Marcar coincidencias con cada fuente CRM por separado
descuadres_crm AS (
  SELECT
    d.*,
    MAX(CASE WHEN crm.origen_crm = 'std_player'     THEN 1 ELSE 0 END) AS deberia_ser_test_crm_std,
    MAX(CASE WHEN crm.origen_crm = 'caba_player'    THEN 1 ELSE 0 END) AS deberia_ser_test_crm_caba_player,
    MAX(CASE WHEN crm.origen_crm = 'caba_oldplayer' THEN 1 ELSE 0 END) AS deberia_ser_test_crm_caba_old
  FROM descuadres d
  LEFT JOIN crm_test_nodes_all crm
    ON crm.crm_player_node_id = d.n_NodesId
   AND crm.crm_id_sistema     = d.IdSistema
  GROUP BY
    d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo,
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

  -- Reglas CRM
  deberia_ser_test_crm_std,
  deberia_ser_test_crm_caba_player,
  deberia_ser_test_crm_caba_old,
  GREATEST(deberia_ser_test_crm_std,
           deberia_ser_test_crm_caba_player,
           deberia_ser_test_crm_caba_old)              AS deberia_ser_test_crm_alguno,

  -- Regla Paso 4 (nombre)
  CASE
    WHEN nodoTipo = 'Online'
     AND LENGTH(n_Name) < 22
     AND UPPER(n_Name) LIKE '%TEST%'
    THEN 1 ELSE 0
  END                                                  AS deberia_ser_test_paso4,

  -- Clasificación final del descuadre
  CASE
    WHEN caso = 'D1_origen_test_destino_no' AND
         GREATEST(deberia_ser_test_crm_std, deberia_ser_test_crm_caba_player, deberia_ser_test_crm_caba_old) = 0
         AND NOT (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
      THEN 'D1.a — Origen marca test pero NINGUNA regla actual lo justificaría → bug en origen o regla legacy'
    WHEN caso = 'D1_origen_test_destino_no'
      THEN 'D1.b — Origen test y SÍ cumple alguna regla → silver debería haberlo marcado (bug silver)'
    WHEN caso = 'D2_origen_no_destino_test' AND
         GREATEST(deberia_ser_test_crm_std, deberia_ser_test_crm_caba_player, deberia_ser_test_crm_caba_old) = 1
      THEN 'D2.a — Silver test por CRM, origen no lo detecta (bug origen)'
    WHEN caso = 'D2_origen_no_destino_test' AND
         (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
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
# MAGIC ## D.4 — Gap ORIGEN → DESTINO: nodos con `IsTest=1` en origen
# MAGIC
# MAGIC Los nodos test del origen normalmente NO deberían estar en destino (el ETL los filtra).
# MAGIC Este listado confirma que el ETL los descartó correctamente.
# MAGIC Si `aparece_en_destino = 0` y `IsTest=1` → OK (esperado).
# MAGIC Si hay un volumen sospechoso, revisar muestra.

# COMMAND ----------

query = """
-- D.4: Conteo de nodos del origen con IsTest=1 que NO están en destino (esperado)
-- FIX: filtro fecha en destino dentro del ON
SELECT
  CASE a.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                          AS sistema,
  a.IdSistema,
  COUNT(*)                                     AS cantidad_test_origen_no_en_destino
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
 AND b.bgt_creation_date < '2026-05-27'
WHERE a.AuditInsertUtcDate < '2026-05-27'
  AND a.IsTest = 1
  AND b.bgt_nodes_id IS NULL
GROUP BY a.IdSistema
ORDER BY a.IdSistema
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.5 — Gap DESTINO → ORIGEN: nodos con `is_test=true` en destino
# MAGIC
# MAGIC Nodos que están en destino marcados como test pero que NO existen en origen.
# MAGIC Pueden ser nodos huérfanos históricos (Paso 1 — orphan logic).

# COMMAND ----------

query = """
-- D.5: Nodos en destino con is_test=true que no están en origen
-- FIX: filtro fecha en origen dentro del ON
SELECT
  CASE b.src_system_id
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                          AS sistema,
  b.src_system_id,
  b.is_test,
  COUNT(*)                                     AS cantidad
FROM pr_silver_staging.bgt.active_nodes_bgt b
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
 AND a.AuditInsertUtcDate < '2026-05-27'
WHERE b.bgt_creation_date < '2026-05-27'
  AND b.is_test = true
  AND a.n_NodesId IS NULL
GROUP BY b.src_system_id, b.is_test
ORDER BY b.src_system_id
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.6 — Resumen agregado de descuadres por `tipo_divergencia`
# MAGIC
# MAGIC Tabla compacta con el conteo por tipo de divergencia y sistema.
# MAGIC Te dice rápidamente dónde está el grueso del problema.

# COMMAND ----------

query = """
-- D.6: Resumen agregado de descuadres
WITH descuadres AS (
  SELECT
    a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo,
    a.IsTest AS is_test_origen, b.is_test AS is_test_destino,
    'D1_origen_test_destino_no' AS caso
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)

  UNION ALL

  SELECT
    a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo,
    a.IsTest, b.is_test,
    'D2_origen_no_destino_test'
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND (a.IsTest <> 1 OR a.IsTest IS NULL)
    AND b.is_test = true
),
descuadres_crm AS (
  SELECT
    d.*,
    MAX(CASE WHEN crm.origen_crm = 'std_player'     THEN 1 ELSE 0 END) AS crm_std,
    MAX(CASE WHEN crm.origen_crm = 'caba_player'    THEN 1 ELSE 0 END) AS crm_caba_p,
    MAX(CASE WHEN crm.origen_crm = 'caba_oldplayer' THEN 1 ELSE 0 END) AS crm_caba_o
  FROM descuadres d
  LEFT JOIN crm_test_nodes_all crm
    ON crm.crm_player_node_id = d.n_NodesId
   AND crm.crm_id_sistema     = d.IdSistema
  GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo, d.is_test_origen, d.is_test_destino, d.caso
),
clasificado AS (
  SELECT
    IdSistema,
    CASE
      WHEN caso = 'D1_origen_test_destino_no'
       AND GREATEST(crm_std, crm_caba_p, crm_caba_o) = 0
       AND NOT (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
        THEN 'D1.a — Origen test, ninguna regla lo justifica'
      WHEN caso = 'D1_origen_test_destino_no'
        THEN 'D1.b — Origen test y SÍ cumple regla, silver no lo marcó'
      WHEN caso = 'D2_origen_no_destino_test' AND GREATEST(crm_std, crm_caba_p, crm_caba_o) = 1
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
# MAGIC ---
# MAGIC **Fin Capa D.**

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA E — Diagnóstico de gaps SÍ test (¿por qué falta este nodo test?)
# MAGIC
# MAGIC Mismas reglas que Capa C, pero aplicadas a los nodos con `IsTest=1` que están en origen y
# MAGIC NO en destino (los 547 del gap origen→destino).
# MAGIC
# MAGIC ### Hipótesis
# MAGIC El ETL no descarta nodos por `IsTest`. Los descarta por:
# MAGIC 1. Fuera de jerarquía (`node_root_bgt_id`).
# MAGIC 2. Tipo de nodo no permitido.
# MAGIC 3. Excluido por QA (`qa_node_root_bgt_id`).
# MAGIC 4. **Offline Terminal/Shop con `TEST` en el nombre** (filtro explícito del ETL).
# MAGIC 5. Sistema no reconocido.
# MAGIC
# MAGIC Se espera que la mayoría caigan en el motivo 4 (filtro legítimo). Cualquier otra cosa
# MAGIC merece análisis.
# MAGIC
# MAGIC **Requisito:** las vistas temp `umnodes_all`, `universo_root` y `universo_qa` deben estar creadas (Capa C.1–C.3).

# COMMAND ----------

# MAGIC %md
# MAGIC ## E.1 — Diagnóstico nodo a nodo del gap ORIGEN → DESTINO (test)

# COMMAND ----------

query = """
-- E.1: Mega-diagnóstico del gap origen→destino para nodos con IsTest=1
WITH gap AS (
  SELECT a.*
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
   AND b.bgt_creation_date < '2026-05-27'
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND a.n_NodesId IS NOT NULL
    AND a.IdSistema IS NOT NULL
    AND a.IsTest = 1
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
  CASE g.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                                     AS sistema,
  g.n_Name                                                AS nombre_nodo,
  g.n_NodeTypesNr                                         AS tipo_nodo_codigo,
  g.nodoTipo                                              AS tipo_nodo_etl,
  g.IsTest                                                AS is_test_origen,
  g.n_CreationTimestamp                                   AS fecha_creacion,

  CASE WHEN g.IdSistema IN (1,2,3) THEN 1 ELSE 0 END      AS sistema_valido,

  gu.esta_en_universo_root,
  gu.algun_node_root_que_lo_contiene,
  gu.is_node_online_root,

  CASE
    WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr = 10111 THEN 1
    WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102,10111) THEN 1
    ELSE 0
  END                                                     AS tipo_nodo_valido,

  CASE WHEN UPPER(g.n_Name) LIKE '%TEST%' THEN 1 ELSE 0 END AS nombre_contiene_test,

  gq.excluido_por_qa,

  CASE
    WHEN g.IdSistema NOT IN (1,2,3)
      THEN '1. Sistema no reconocido'
    WHEN gu.esta_en_universo_root = 0
      THEN '2. Fuera de jerarquía'
    WHEN gq.excluido_por_qa = 1
      THEN '3. Excluido por QA'
    WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr <> 10111
      THEN '4. Root Online pero tipo distinto de 10111'
    WHEN gu.is_node_online_root = 0
     AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102)
     AND UPPER(g.n_Name) LIKE '%TEST%'
      THEN '5. Offline Terminal/Shop con TEST en nombre (filtro legítimo del ETL)'
    WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr NOT IN (10112,10115,10114,10118,102,10111)
      THEN '6. Root Offline pero tipo no permitido'
    ELSE '99. Sin clasificar — POSIBLE BUG (test perdido sin razón aparente)'
  END                                                     AS motivo_descarte

FROM gap g
LEFT JOIN gap_universo gu
  ON gu.n_NodesId = g.n_NodesId AND gu.IdSistema = g.IdSistema
LEFT JOIN gap_qa gq
  ON gq.n_NodesId = g.n_NodesId AND gq.IdSistema = g.IdSistema
ORDER BY motivo_descarte, g.IdSistema, g.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## E.2 — Pivote: motivo × sistema (test)
# MAGIC
# MAGIC Total esperado: **547** (= 127 Valencia + 60 Victoria + 360 Madrid).
# MAGIC Si la mayoría sale en motivo 5 → comportamiento esperado.
# MAGIC Cualquier nodo en motivo 99 → bug a investigar.

# COMMAND ----------

query = """
-- E.2: Pivote motivo × sistema (test)
WITH gap AS (
  SELECT a.*
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id
   AND a.IdSistema = b.src_system_id
   AND b.bgt_creation_date < '2026-05-27'
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND a.n_NodesId IS NOT NULL AND a.IdSistema IS NOT NULL
    AND a.IsTest = 1
    AND b.bgt_nodes_id IS NULL
),
gap_universo AS (
  SELECT g.n_NodesId, g.IdSistema,
    MAX(ur.is_node_online) AS is_node_online_root,
    MAX(CASE WHEN ur.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS esta_en_universo_root
  FROM gap g
  LEFT JOIN universo_root ur
    ON ur.src_system_id = g.IdSistema AND ur.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
),
gap_qa AS (
  SELECT g.n_NodesId, g.IdSistema,
    MAX(CASE WHEN uq.n_NodesId IS NOT NULL THEN 1 ELSE 0 END) AS excluido_por_qa
  FROM gap g
  LEFT JOIN universo_qa uq
    ON uq.src_system_id = g.IdSistema AND uq.n_NodesId = g.n_NodesId
  GROUP BY g.n_NodesId, g.IdSistema
),
clasificado AS (
  SELECT
    g.IdSistema,
    CASE
      WHEN g.IdSistema NOT IN (1,2,3) THEN '1. Sistema no reconocido'
      WHEN gu.esta_en_universo_root = 0 THEN '2. Fuera de jerarquía'
      WHEN gq.excluido_por_qa = 1 THEN '3. Excluido por QA'
      WHEN gu.is_node_online_root = 1 AND g.n_NodeTypesNr <> 10111 THEN '4. Root Online, tipo != 10111'
      WHEN gu.is_node_online_root = 0
       AND g.n_NodeTypesNr IN (10112,10115,10114,10118,102)
       AND UPPER(g.n_Name) LIKE '%TEST%' THEN '5. Offline Term/Shop con TEST (legítimo)'
      WHEN gu.is_node_online_root = 0 AND g.n_NodeTypesNr NOT IN (10112,10115,10114,10118,102,10111) THEN '6. Root Offline, tipo no permitido'
      ELSE '99. Sin clasificar — POSIBLE BUG'
    END AS motivo_descarte
  FROM gap g
  LEFT JOIN gap_universo gu ON gu.n_NodesId = g.n_NodesId AND gu.IdSistema = g.IdSistema
  LEFT JOIN gap_qa gq ON gq.n_NodesId = g.n_NodesId AND gq.IdSistema = g.IdSistema
)
SELECT
  motivo_descarte,
  SUM(CASE WHEN IdSistema = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN IdSistema = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN IdSistema = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN IdSistema NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM clasificado
GROUP BY motivo_descarte
ORDER BY motivo_descarte
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC **Fin Capa E. Notebook QA completo (A → B → C → D → E).**

# COMMAND ----------

# MAGIC %md
# MAGIC # 📋 CONCLUSIONES DETALLADAS — Gap origen→destino con `IsTest = 1` (547 nodos)
# MAGIC
# MAGIC Esta sección documenta el análisis y las conclusiones del estudio de los **547 nodos del origen
# MAGIC marcados como `IsTest = 1` que NO aparecen en el destino** (`active_nodes_bgt`).
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 🎯 Resumen ejecutivo
# MAGIC
# MAGIC | Sistema | Total descartados | Fuera de jerarquía (motivo 2) | Excluido por QA (motivo 3) |
# MAGIC |---------|-------------------|-------------------------------|----------------------------|
# MAGIC | Valencia (1) | 127 | 127 | 0 |
# MAGIC | Victoria (2) | 60 | 60 | 0 |
# MAGIC | Madrid (3) | 360 | 359 | **1** |
# MAGIC | **Total** | **547** | **546** | **1** |
# MAGIC
# MAGIC ✅ **Conclusión global: TODOS los descartes están justificados por reglas legítimas del ETL.
# MAGIC No hay bugs ni pérdidas de información operativa.** Los 0 nodos en el motivo *"99. Sin clasificar"*
# MAGIC confirman que el ETL aplica sus reglas correctamente.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 🔍 Caso 1 — Los 546 nodos "Fuera de jerarquía"
# MAGIC
# MAGIC ### ¿Qué significa "Fuera de jerarquía"?
# MAGIC
# MAGIC El silver `active_nodes_bgt` **NO procesa todos los nodos del SQL Server**. Solo procesa los nodos
# MAGIC que cuelgan recursivamente de los `node_root_bgt_id` configurados en la tabla
# MAGIC `pr_silver_staging.bgt.root_active_nodes_bgt`.
# MAGIC
# MAGIC Es decir, el ETL define un **catálogo de ramas operativas** (los `node_root_bgt_id`) y solo
# MAGIC esas ramas se materializan en el silver. Cualquier otro nodo del SQL Server (ramas legacy,
# MAGIC nodos sueltos, pruebas históricas, etc.) queda fuera por diseño.
# MAGIC
# MAGIC ### Tamaño del universo operativo vs tamaño total
# MAGIC
# MAGIC Resultado de Capa C (`umnodes_all` vs `universo_root`):
# MAGIC
# MAGIC | Sistema | Total nodos en `umnodes` | Universo root configurado | % del total considerado |
# MAGIC |---------|---------------------------|----------------------------|--------------------------|
# MAGIC | Valencia | 273.350 | 128 | 0,05 % |
# MAGIC | Victoria | 99.929 | 81 | 0,08 % |
# MAGIC | Madrid | 4.746.783 | 999.791 | 21,1 % |
# MAGIC
# MAGIC En Valencia/Victoria el silver mira **una fracción mínima** del catálogo total. En Madrid mira
# MAGIC alrededor de un quinto. Esto es **decisión arquitectural**: el silver no es un mirror del SQL Server,
# MAGIC es una vista materializada de las ramas operativas relevantes.
# MAGIC
# MAGIC ### ¿Por qué un nodo aparece marcado `IsTest = 1` en origen pero está fuera de jerarquía?
# MAGIC
# MAGIC El origen (`stg.nodosactivos`) viene del SQL Server LHF y **muestra todos los nodos**, incluidos
# MAGIC los que no cuelgan de un root operativo. El flag `IsTest` en el origen se calcula con su propia
# MAGIC lógica (probablemente consultando CRM directamente) y se aplica a cualquier nodo del SQL Server,
# MAGIC esté dentro o fuera del universo operativo.
# MAGIC
# MAGIC Resultado típico: nodos en ramas legacy, salas de prueba antiguas, terminales descatalogadas,
# MAGIC etc., marcadas como `IsTest = 1` en origen, pero **invisibles** para el silver porque no cuelgan
# MAGIC de ningún root operativo.
# MAGIC
# MAGIC ### ¿Es esto un problema?
# MAGIC
# MAGIC **No.** El silver está diseñado para reflejar el catálogo de nodos operativos actuales. Cualquier
# MAGIC nodo fuera de las ramas configuradas en `root_active_nodes_bgt` está **deliberadamente** fuera
# MAGIC del scope del silver. El origen los expone porque su responsabilidad es distinta (mostrar el
# MAGIC catálogo completo del SQL Server), pero el silver no necesita procesarlos.
# MAGIC
# MAGIC ### Hipótesis inicial errónea
# MAGIC
# MAGIC Antes de Capa E asumimos que los 547 nodos se filtraban por la regla del **nombre TEST en
# MAGIC Offline Terminals/Shops** (filtro explícito del ETL para nodos como `n_NodeTypesNr IN (10112,
# MAGIC 10115, 10114, 10118, 102)` con `UPPER(n_Name) LIKE '%TEST%'`).
# MAGIC
# MAGIC **Esta hipótesis se descartó con E.2**: 0 nodos cayeron en ese motivo. La razón es que el filtro
# MAGIC de jerarquía actúa **antes**: si un nodo no está bajo ningún `node_root_bgt_id`, el ETL ni siquiera
# MAGIC lo evalúa contra la regla del nombre. Los 546 nodos quedan fuera **antes** de llegar a ese filtro.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 🔬 Caso 2 — El nodo suelto "Excluido por QA" (Madrid)
# MAGIC
# MAGIC ### Identificación del nodo
# MAGIC
# MAGIC | Campo | Valor |
# MAGIC |-------|-------|
# MAGIC | `n_NodesId` | **3302769** |
# MAGIC | `n_Name` | CALIDAD- TIENDA ALL TERMINALS Castilla La Mancha |
# MAGIC | `n_NodeTypesNr` | 102 (Sala / Shop) |
# MAGIC | `IdSistema` | 3 (Madrid) |
# MAGIC | `IsTest` (origen) | 1 |
# MAGIC
# MAGIC ### Por qué este nodo es distinto de los 546 anteriores
# MAGIC
# MAGIC A diferencia de los 546 "Fuera de jerarquía", este nodo **SÍ está dentro del universo operativo**:
# MAGIC cuelga del `node_root_bgt_id = 8471` (root operativo de Madrid/España). Por tanto, en principio,
# MAGIC el silver lo procesaría.
# MAGIC
# MAGIC **Sin embargo**, el ETL aplica una segunda capa de filtrado: la lista de `qa_node_root_bgt_id`.
# MAGIC Esta lista contiene roots cuyos descendientes recursivos deben **excluirse explícitamente** del
# MAGIC silver, aunque también cuelguen de un root operativo válido.
# MAGIC
# MAGIC ### El QA root concreto que lo excluye
# MAGIC
# MAGIC | Campo | Valor |
# MAGIC |-------|-------|
# MAGIC | `qa_root_que_lo_excluye` | **105098** |
# MAGIC | `nombre_del_qa_root` | **ENTORNO CALIDAD CLM** |
# MAGIC | `distancia_desde_qa_root` | 2 |
# MAGIC
# MAGIC ### Visualización del árbol genealógico
# MAGIC
# MAGIC ```
# MAGIC 105098 — ENTORNO CALIDAD CLM          ← qa_root configurado en root_active_nodes_bgt.qa_node_root_bgt_id
# MAGIC   └── [nodo intermedio]                ← nivel 1
# MAGIC         └── 3302769 — CALIDAD- TIENDA ALL TERMINALS Castilla La Mancha   ← nivel 2 (nuestro nodo)
# MAGIC ```
# MAGIC
# MAGIC ### Mecanismo de exclusión paso a paso
# MAGIC
# MAGIC 1. El ETL recorre todos los `node_root_bgt_id` y construye el universo recursivo de nodos
# MAGIC    operativos. El nodo `3302769` entra porque cuelga del root `8471`.
# MAGIC 2. El ETL recorre todos los `qa_node_root_bgt_id` y construye el universo recursivo de nodos
# MAGIC    QA. El nodo `3302769` entra porque cuelga (a 2 saltos) del qa_root `105098`.
# MAGIC 3. El ETL hace la **diferencia**: universo operativo **menos** universo QA → `3302769` se cae
# MAGIC    del resultado final.
# MAGIC
# MAGIC ### ¿Por qué se configura un QA root así?
# MAGIC
# MAGIC La rama `ENTORNO CALIDAD CLM` (`105098`) es un entorno de pruebas de calidad de Castilla La
# MAGIC Mancha. Contiene terminales, salas y customer cards usados para QA interno, no para producción.
# MAGIC No tiene sentido que aparezcan en el catálogo operativo del silver, así que el equipo del ETL
# MAGIC lo marca explícitamente como rama a excluir.
# MAGIC
# MAGIC ### ¿Es esto un problema?
# MAGIC
# MAGIC **No.** Es comportamiento intencional y correcto. La configuración del `root_active_nodes_bgt`
# MAGIC está bien diseñada y aísla correctamente los entornos de calidad de los datos operativos.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 📐 Bonus — Por qué E.2 dice 1 pero la query QA devuelve 35
# MAGIC
# MAGIC La query de inspección del QA Madrid devolvió **35 nodos** (todos `CALIDAD-...` o
# MAGIC `SST_..._CALIDAD_...`). Sin embargo, E.2 clasifica solo **1** como "Excluido por QA". ¿Por qué?
# MAGIC
# MAGIC Porque E.2 evalúa los motivos en cascada con un `CASE WHEN`:
# MAGIC
# MAGIC 1. Si `IdSistema` no es válido → motivo 1.
# MAGIC 2. Si el nodo **no está en jerarquía** → motivo 2.
# MAGIC 3. Si está en jerarquía Y en QA → motivo 3.
# MAGIC 4. ...
# MAGIC
# MAGIC De los 35 nodos QA Madrid, **34 también están fuera de jerarquía** (no cuelgan de ningún
# MAGIC `node_root_bgt_id`). Por tanto, en el CASE caen primero en el motivo 2 y nunca llegan al motivo 3.
# MAGIC Son nodos **doblemente excluidos** (fuera de jerarquía Y bajo QA), pero el ETL los descarta ya
# MAGIC con la primera regla.
# MAGIC
# MAGIC Solo el nodo `3302769` cumple las dos condiciones simultáneamente (dentro de jerarquía Y en QA),
# MAGIC porque cuelga del root operativo `8471` además de estar bajo el qa_root `105098`. Ese es el
# MAGIC único caso donde el motivo 3 "gana" sobre el motivo 2.
# MAGIC
# MAGIC ### Lectura adicional sobre el diseño del catálogo QA
# MAGIC
# MAGIC El hecho de que 34 de los 35 nodos QA Madrid estén **doble-excluidos** (fuera de jerarquía Y
# MAGIC bajo QA) sugiere que el catálogo está bien segregado: los entornos de calidad viven en ramas
# MAGIC completamente independientes del catálogo operativo, no entrelazados con él. Solo en un caso
# MAGIC (3302769) el árbol QA se cruza con un root operativo, y la configuración del `qa_node_root_bgt_id`
# MAGIC garantiza que aun así quede excluido.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## ✅ Cierre de Capa E
# MAGIC
# MAGIC | Aspecto | Estado |
# MAGIC |---------|--------|
# MAGIC | ¿Los 547 nodos del gap test están justificados? | ✅ Sí, los 547 |
# MAGIC | ¿Hay nodos en motivo 99 (sin clasificar, posible bug)? | ❌ No, ninguno |
# MAGIC | ¿El ETL aplica sus reglas correctamente? | ✅ Sí |
# MAGIC | ¿La configuración del `root_active_nodes_bgt` está bien diseñada? | ✅ Sí |
# MAGIC | ¿Pérdida de información operativa? | ❌ Ninguna |
# MAGIC
# MAGIC **Próximo frente abierto: Capa D, caso D2.c — 218 nodos Valencia/Victoria marcados como
# MAGIC `is_test = true` en silver sin justificación CRM aparente.**

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA F — Diagnóstico del gap DESTINO → ORIGEN (86 nodos huérfanos)
# MAGIC
# MAGIC Los 86 nodos que existen en `active_nodes_bgt` pero no en `nodosactivos` (con corte
# MAGIC `AuditInsertUtcDate < 2026-05-27`). Todos tienen `is_test = false` en destino.
# MAGIC
# MAGIC ### Hipótesis a contrastar
# MAGIC - **Categoría A**: el nodo SÍ existe en `nodosactivos` pero con `AuditInsertUtcDate >= 2026-05-27`
# MAGIC   (re-snapshot del origen → falso problema, descalce temporal).
# MAGIC - **Categoría B**: el nodo NO existe en `nodosactivos` en ninguna fecha
# MAGIC   (huérfano real: baja lógica en origen o carga histórica previa a LHF).
# MAGIC
# MAGIC ### Métricas adicionales
# MAGIC - `bgt_creation_date` — cuándo entró al silver.
# MAGIC - `AuditInsertUtcDate` del origen (si existe) — último refresh visto por LHF.
# MAGIC - `dias_entre_silver_y_origen` — diferencia entre ambas fechas, para detectar patrones.

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.1 — Detalle de los 86 nodos con su categoría y fechas

# COMMAND ----------

query = """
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
    WHEN a_full.AuditInsertUtcDate >= TIMESTAMP'2026-05-27'
      THEN 'A. Descalce temporal (existe en origen pero con audit >= corte)'
    ELSE 'C. Sin clasificar (revisar manualmente)'
  END                                            AS categoria,
  DATEDIFF(DAY, b.bgt_creation_date, a_full.AuditInsertUtcDate) AS dias_silver_a_origen
FROM pr_silver_staging.bgt.active_nodes_bgt b
-- LEFT JOIN con filtro de fecha en ON para obtener el gap original
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  ON a.n_NodesId   = b.bgt_nodes_id
 AND a.IdSistema   = b.src_system_id
 AND a.AuditInsertUtcDate < '2026-05-27'
-- LEFT JOIN sin filtro de fecha para saber si el nodo existe en cualquier momento
LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a_full
  ON a_full.n_NodesId = b.bgt_nodes_id
 AND a_full.IdSistema = b.src_system_id
WHERE b.bgt_creation_date < '2026-05-27'
  AND b.bgt_nodes_id IS NOT NULL
  AND b.src_system_id IS NOT NULL
  AND a.n_NodesId IS NULL                        -- son los 86 del gap
ORDER BY categoria, b.src_system_id, b.bgt_nodes_id
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.2 — Resumen agregado: categoría × sistema
# MAGIC
# MAGIC Total esperado: **86** (= 5 Valencia + 3 Victoria + 78 Madrid).

# COMMAND ----------

query = """
-- F.2: Pivote categoría × sistema
WITH huerfanos AS (
  SELECT
    b.bgt_nodes_id,
    b.src_system_id,
    CASE
      WHEN a_full.n_NodesId IS NULL
        THEN 'B. Huérfano real (no existe en origen)'
      WHEN a_full.AuditInsertUtcDate >= TIMESTAMP'2026-05-27'
        THEN 'A. Descalce temporal (existe pero audit >= corte)'
      ELSE 'C. Sin clasificar'
    END AS categoria
  FROM pr_silver_staging.bgt.active_nodes_bgt b
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
   AND a.AuditInsertUtcDate < '2026-05-27'
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a_full
    ON a_full.n_NodesId = b.bgt_nodes_id
   AND a_full.IdSistema = b.src_system_id
  WHERE b.bgt_creation_date < '2026-05-27'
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

query = """
-- F.3: Distribución por año de creación en silver de los huérfanos reales
WITH huerfanos_reales AS (
  SELECT b.bgt_nodes_id, b.src_system_id, b.bgt_creation_date
  FROM pr_silver_staging.bgt.active_nodes_bgt b
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
   AND a.AuditInsertUtcDate < '2026-05-27'
  LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a_full
    ON a_full.n_NodesId = b.bgt_nodes_id
   AND a_full.IdSistema = b.src_system_id
  WHERE b.bgt_creation_date < '2026-05-27'
    AND a.n_NodesId IS NULL
    AND a_full.n_NodesId IS NULL              -- solo categoría B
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
# MAGIC ---
# MAGIC **Fin Capa F. Notebook QA completo (A → B → C → D → E → F).**

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA G — Diagnóstico D1 refinado: origen test → destino NO test
# MAGIC
# MAGIC ### Contexto tras fixes del ETL
# MAGIC
# MAGIC Los fixes aplicados a `actives_nodes_bgt_test.py` corrigen 2 bugs:
# MAGIC - **CRM join**: ahora usa clave compuesta `(src_system_id, bgt_nodes_id)`, no solo el nodo.
# MAGIC - **Filtros TEST offline**: Terminals (`NOT LIKE 'TEST%'`) y Shops (`NOT LIKE '%TEST%'`) se
# MAGIC   excluyen del silver (fiel al SSIS).
# MAGIC
# MAGIC Esta capa re-evalúa el universo D1 con las reglas corregidas.
# MAGIC
# MAGIC ### Reglas evaluadas
# MAGIC - `cumple_crm_con_sistema` — coincide en CRM test con el sistema correcto.
# MAGIC - `cumple_paso4_online` — Online + nombre < 22 + contiene TEST.
# MAGIC - `cumple_filtro_terminal_test` — Terminal Offline + empieza por TEST (ahora excluido por ETL).
# MAGIC - `cumple_filtro_shop_test` — Shop Offline + contiene TEST (ahora excluido por ETL).
# MAGIC
# MAGIC ### Clasificación final
# MAGIC - **D1.b** — Cumple CRM o Paso 4 → silver debería haberlo marcado (bug silver si no lo hizo).
# MAGIC - **D1.c** — Cumple filtro de exclusión → no debería estar en silver (bug de inclusión si está).
# MAGIC - **D1.a** — No cumple ninguna regla → probable bug en origen o regla legacy no replicada.

# COMMAND ----------

# MAGIC %md
# MAGIC ## G.1 — Conteo rápido del universo D1

# COMMAND ----------

query = """
-- G.1: Cuantos nodos con IsTest=1 en origen estan en destino con is_test=false
SELECT
  CASE a.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                        AS sistema,
  COUNT(*)                   AS total_D1
FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
  ON a.n_NodesId = b.bgt_nodes_id
 AND a.IdSistema = b.src_system_id
WHERE a.AuditInsertUtcDate < '2026-05-27'
  AND b.bgt_creation_date < '2026-05-27'
  AND a.IsTest = 1
  AND (b.is_test = false OR b.is_test IS NULL)
GROUP BY a.IdSistema
ORDER BY a.IdSistema
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## G.2 — Reclasificación nodo a nodo con reglas corregidas

# COMMAND ----------

query = """
-- G.2: Diagnostico nodo a nodo del universo D1 con reglas corregidas
WITH d1_nodos AS (
  SELECT
    a.n_NodesId,
    a.IdSistema,
    a.n_Name,
    a.nodoTipo,
    a.IsTest        AS is_test_origen,
    b.is_test       AS is_test_destino
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
)
SELECT
  n_NodesId,
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                              AS sistema,
  n_Name                           AS nombre_nodo,
  nodoTipo                         AS tipo_nodo,

  -- Reglas corregidas del ETL
  MAX(CASE WHEN crm.origen_crm IN ('std_player', 'caba_player', 'caba_oldplayer')
           THEN 1 ELSE 0 END)     AS cumple_crm_con_sistema,

  CASE
    WHEN nodoTipo = 'Online'
     AND LENGTH(n_Name) < 22
     AND UPPER(n_Name) LIKE '%TEST%'
    THEN 1 ELSE 0
  END                              AS cumple_paso4_online,

  CASE
    WHEN nodoTipo IN ('Terminals', 'Terminales')
     AND UPPER(n_Name) LIKE 'TEST%'
    THEN 1 ELSE 0
  END                              AS cumple_filtro_terminal_test,

  CASE
    WHEN nodoTipo IN ('Shops', 'Sala')
     AND UPPER(n_Name) LIKE '%TEST%'
    THEN 1 ELSE 0
  END                              AS cumple_filtro_shop_test,

  -- Clasificacion final
  CASE
    WHEN MAX(CASE WHEN crm.origen_crm IN ('std_player','caba_player','caba_oldplayer')
             THEN 1 ELSE 0 END) = 1
     OR (nodoTipo = 'Online' AND LENGTH(n_Name) < 22 AND UPPER(n_Name) LIKE '%TEST%')
      THEN 'D1.b — Cumple CRM o Paso 4: silver deberia haberlo marcado'
    WHEN nodoTipo IN ('Terminals', 'Terminales') AND UPPER(n_Name) LIKE 'TEST%'
      THEN 'D1.c — Terminal Offline con TEST: NO deberia estar en silver (excluido por ETL)'
    WHEN nodoTipo IN ('Shops', 'Sala') AND UPPER(n_Name) LIKE '%TEST%'
      THEN 'D1.c — Shop Offline con TEST: NO deberia estar en silver (excluido por ETL)'
    ELSE 'D1.a — Ninguna regla lo justifica: probable bug origen o regla legacy no replicada'
  END                              AS tipo_divergencia

FROM d1_nodos d
LEFT JOIN crm_test_nodes_all crm
  ON crm.crm_player_node_id = d.n_NodesId
 AND crm.crm_id_sistema     = d.IdSistema
GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
ORDER BY tipo_divergencia, IdSistema, n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## G.3 — Pivote categoría × sistema

# COMMAND ----------

query = """
-- G.3: Pivote D1 refinado por categoria y sistema
WITH d1_nodos AS (
  SELECT
    a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo, a.IsTest, b.is_test
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
),
clasificados AS (
  SELECT
    d.n_NodesId, d.IdSistema,
    CASE
      WHEN MAX(CASE WHEN crm.origen_crm IN ('std_player','caba_player','caba_oldplayer')
               THEN 1 ELSE 0 END) = 1
       OR (d.nodoTipo = 'Online' AND LENGTH(d.n_Name) < 22 AND UPPER(d.n_Name) LIKE '%TEST%')
        THEN 'D1.b'
      WHEN d.nodoTipo IN ('Terminals','Terminales') AND UPPER(d.n_Name) LIKE 'TEST%'
        THEN 'D1.c'
      WHEN d.nodoTipo IN ('Shops','Sala') AND UPPER(d.n_Name) LIKE '%TEST%'
        THEN 'D1.c'
      ELSE 'D1.a'
    END AS categoria
  FROM d1_nodos d
  LEFT JOIN crm_test_nodes_all crm
    ON crm.crm_player_node_id = d.n_NodesId
   AND crm.crm_id_sistema     = d.IdSistema
  GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
)
SELECT
  categoria,
  SUM(CASE WHEN IdSistema = 1 THEN 1 ELSE 0 END) AS Valencia,
  SUM(CASE WHEN IdSistema = 2 THEN 1 ELSE 0 END) AS Victoria,
  SUM(CASE WHEN IdSistema = 3 THEN 1 ELSE 0 END) AS Madrid,
  SUM(CASE WHEN IdSistema NOT IN (1,2,3) THEN 1 ELSE 0 END) AS Otros,
  COUNT(*) AS Total
FROM clasificados
GROUP BY categoria
ORDER BY categoria
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC **Fin Capa G. Notebook QA completo (A → B → C → D → E → F → G).**

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA H — Impacto de los fixes aplicados al ETL
# MAGIC
# MAGIC Esta capa proyecta el efecto de las correcciones realizadas en `actives_nodes_bgt_test.py`.
# MAGIC Los fixes aplicados son:
# MAGIC 1. **CRM join por sistema**: el ETL antiguo marcaba test cruzando solo por `bgt_nodes_id`, sin
# MAGIC    verificar `src_system_id`. Esto producía contaminación entre sistemas.
# MAGIC 2. **Filtros TEST offline reintroducidos**: Terminals (`NOT LIKE 'TEST%'`) y Shops
# MAGIC    (`NOT LIKE '%TEST%'`) vuelven a excluirse del silver, fiel al SSIS legacy.
# MAGIC
# MAGIC ### Objetivo
# MAGIC - **H.1**: Re-evaluar los nodos D2.c (218 Valencia/Victoria) para detectar cuántos fueron
# MAGIC   víctimas de la contaminación cross-system.
# MAGIC - **H.2**: Proyección global del delta de datos si se re- ejecuta el ETL con los fixes.

# COMMAND ----------

# MAGIC %md
# MAGIC ## H.1 — Re-evaluación D2.c: ¿contaminación cross-system?
# MAGIC
# MAGIC De los nodos clasificados como D2.c (silver test sin justificación aparente), verificamos
# MAGIC cuántos realmente coinciden con CRM test pero con **sistema incorrecto** (cross-match).
# MAGIC
# MAGIC Es decir: el nodo `12345` de Valencia no está en CRM Valencia, pero SÍ está en CRM Madrid.
# MAGIC El ETL antiguo (join solo por ID) lo marcó como test. El ETL corregido (join por ID+sistema)
# MAGIC no lo marcará.

# COMMAND ----------

query = """
-- H.1: Diagnóstico de cross-contamination en los nodos D2.c actuales
WITH d2c_nodos AS (
  SELECT
    a.n_NodesId,
    a.IdSistema,
    a.n_Name,
    a.nodoTipo
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date < '2026-05-27'
    AND (a.IsTest <> 1 OR a.IsTest IS NULL)
    AND b.is_test = true
),
crm_match AS (
  SELECT
    d.n_NodesId,
    d.IdSistema,
    d.n_Name,
    d.nodoTipo,
    -- CRM en el sistema correcto
    MAX(CASE WHEN crm_correcto.origen_crm IN ('std_player','caba_player','caba_oldplayer')
         THEN 1 ELSE 0 END) AS match_crm_mismo_sistema,
    -- CRM en OTRO sistema (cross-match)
    MAX(CASE WHEN crm_cruzado.origen_crm IN ('std_player','caba_player','caba_oldplayer')
         THEN 1 ELSE 0 END) AS match_crm_otro_sistema,
    -- Paso 4 Online
    CASE WHEN d.nodoTipo = 'Online'
          AND LENGTH(d.n_Name) < 22
          AND UPPER(d.n_Name) LIKE '%TEST%'
         THEN 1 ELSE 0 END AS match_paso4
  FROM d2c_nodos d
  LEFT JOIN crm_test_nodes_all crm_correcto
    ON crm_correcto.crm_player_node_id = d.n_NodesId
   AND crm_correcto.crm_id_sistema     = d.IdSistema
  LEFT JOIN crm_test_nodes_all crm_cruzado
    ON crm_cruzado.crm_player_node_id = d.n_NodesId
   AND crm_cruzado.crm_id_sistema    <> d.IdSistema
  GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
)
SELECT
  CASE IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                              AS sistema,
  COUNT(*)                         AS total_d2c,
  SUM(match_crm_mismo_sistema)     AS match_crm_correcto,
  SUM(match_crm_otro_sistema)      AS match_crm_cross_system,
  SUM(match_paso4)                 AS match_paso4,
  SUM(CASE WHEN match_crm_mismo_sistema = 0
            AND match_crm_otro_sistema  = 0
            AND match_paso4             = 0
           THEN 1 ELSE 0 END)      AS sin_justificacion
FROM crm_match
GROUP BY IdSistema
ORDER BY IdSistema
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## H.2 — Proyección global del delta tras re-ejecutar ETL corregido
# MAGIC
# MAGIC Estimación de qué cambiaría en `active_nodes_bgt` si se ejecutara el ETL con los fixes.
# MAGIC
# MAGIC ### H.2.1 — Fix CRM: nodos que dejarían de estar marcados como test
# MAGIC Nodos actualmente `is_test = true` que coinciden con CRM pero con **sistema incorrecto**.
# MAGIC Con el fix, solo se marcarán los del sistema correcto.

# COMMAND ----------

query = """
-- H.2.1: Nodos que dejarian de ser test por corregir el join CRM
SELECT
  CASE b.src_system_id
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                              AS sistema,
  COUNT(*)                         AS nodos_afectados
FROM pr_silver_staging.bgt.active_nodes_bgt b
WHERE b.is_test = true
  -- No cumple Paso 4 (no es Online TEST corto)
  AND NOT (b.bgt_node_type_name = 'Online'
           AND LENGTH(b.bgt_node_name) < 22
           AND UPPER(b.bgt_node_name) LIKE '%TEST%')
  -- Pero SÍ coincide con CRM en OTRO sistema (cross-match)
  AND EXISTS (
    SELECT 1 FROM crm_test_nodes_all crm
    WHERE crm.crm_player_node_id = b.bgt_nodes_id
      AND crm.crm_id_sistema    <> b.src_system_id
  )
  -- Y NO coincide con CRM en su propio sistema
  AND NOT EXISTS (
    SELECT 1 FROM crm_test_nodes_all crm
    WHERE crm.crm_player_node_id = b.bgt_nodes_id
      AND crm.crm_id_sistema     = b.src_system_id
  )
GROUP BY b.src_system_id
ORDER BY b.src_system_id
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### H.2.2 — Fix filtros TEST offline: nodos que desaparecerían del silver
# MAGIC Nodos actualmente presentes en `active_nodes_bgt` que con los filtros reintroducidos
# MAGIC (`NOT LIKE 'TEST%'` para Terminals, `NOT LIKE '%TEST%'` para Shops) serían excluidos.

# COMMAND ----------

query = """
-- H.2.2: Nodos que desaparecerian del silver por filtros TEST offline reintroducidos
SELECT
  CASE src_system_id
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                              AS sistema,
  bgt_node_type_name               AS tipo_nodo,
  COUNT(*)                         AS nodos_a_excluir
FROM pr_silver_staging.bgt.active_nodes_bgt
WHERE bgt_creation_date < '2026-05-27'
  AND (
       (bgt_node_type_name = 'Terminals' AND UPPER(bgt_node_name) LIKE 'TEST%')
    OR (bgt_node_type_name = 'Shops'     AND UPPER(bgt_node_name) LIKE '%TEST%')
  )
GROUP BY src_system_id, bgt_node_type_name
ORDER BY src_system_id, bgt_node_type_name
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ### H.2.3 — Resumen consolidado del delta
# MAGIC
# MAGIC Unión de H.2.1 y H.2.2 en una única tabla de impacto.

# COMMAND ----------

query = """
-- H.2.3: Resumen consolidado del impacto de los fixes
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
  AND EXISTS (SELECT 1 FROM crm_test_nodes_all crm
              WHERE crm.crm_player_node_id = b.bgt_nodes_id
                AND crm.crm_id_sistema    <> b.src_system_id)
  AND NOT EXISTS (SELECT 1 FROM crm_test_nodes_all crm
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
WHERE bgt_creation_date < '2026-05-27'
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
# MAGIC ---
# MAGIC **Fin Capa H.**

# COMMAND ----------

# MAGIC %md
# MAGIC # CAPA I — Causa raíz de las divergencias D1 (reporte al cliente)
# MAGIC
# MAGIC Esta capa refina el universo D1 (`origen IsTest=1`, `destino is_test=false`) para
# MAGIC clasificar cada nodo según su causa raíz, distinguiendo:
# MAGIC
# MAGIC 1. **Bug del ETL Databricks** — el CRM ya marca correctamente, pero el silver no lo recoge.
# MAGIC 2. **Bug de replicación CABA** — partner con `iav_sistemaid` NULL en Databricks (vs poblado en SQL Server).
# MAGIC 3. **Divergencia CDRID** — contacto en CRM Databricks con `cdr_IsTestAccount = false` (vs true en SQL Server o marcado por SSIS legacy).
# MAGIC
# MAGIC ### Diferencia con `crm_test_nodes_all` (Capa D)
# MAGIC La vista `crm_test_nodes_full` definida aquí:
# MAGIC - Añade el bloque CDRID `cdr_oldplayernodeid` (fix aplicado el 2026-05-29).
# MAGIC - **No descarta** contactos con `iav_sistemaid` NULL (mantiene `crm_id_sistema = 0` con metadata).
# MAGIC - Devuelve `partner_name`, `partner_sistemaid`, `sistema_name` para diagnosticar la rotura por columna.

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.0 — Setup: vista `crm_test_nodes_full` (4 bloques, permisiva)

# COMMAND ----------

query = """
-- I.0: Vista CRM permisiva (no filtra crm_id_sistema=0) con metadata del partner/sistema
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

# Validar conteos por origen y partner_sistema_null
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
# MAGIC ## I.1 — Clasificación nodo a nodo del universo D1 por causa raíz
# MAGIC
# MAGIC Para cada nodo D1 devuelve qué bug lo provoca:
# MAGIC - `BUG ETL` — el contacto está en CRM Databricks con sistema correcto, el ETL no lo recoge.
# MAGIC - `BUG REPLICACIÓN CABA` — el partner CABA tiene `iav_sistemaid` NULL en Databricks.
# MAGIC - `BUG REPLICACIÓN CDRID` — el partner CDRID tiene `iav_sistemaid` NULL en Databricks.
# MAGIC - `NO ESTÁ EN CRM Databricks` — divergencia con SQL Server (categoría 3).

# COMMAND ----------

query = """
-- I.1: Clasificación del universo D1 por causa raíz
WITH d1 AS (
  SELECT a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo, a.IsTest
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId  = b.bgt_nodes_id
   AND a.IdSistema  = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date  < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
)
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
FROM d1 d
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
WITH d1 AS (
  SELECT a.n_NodesId, a.IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date  < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
),
clasificados AS (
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
  FROM d1 d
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
# MAGIC
# MAGIC Cuenta contactos test totales y los que caen en D1 por partner. Útil para confirmar
# MAGIC qué partners CABA tienen `iav_sistemaid` NULL en Databricks y cuántos contactos arrastran.

# COMMAND ----------

query = """
-- I.3: Pivote por partner × origen CRM × partner_sistema_null
WITH d1 AS (
  SELECT DISTINCT a.n_NodesId, a.IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date  < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
)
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
# MAGIC ## I.4 — Lista de contactos "fantasma" (Categoría 3: divergencia CDRID)
# MAGIC
# MAGIC Devuelve los nodos D1 que **no aparecen** en `crm_test_nodes_full` (ningún contacto test en CRM Databricks).
# MAGIC Estos son los candidatos a contrastar contra SQL Server (`stg.CDRID_ContactBase`) para validar la divergencia.

# COMMAND ----------

query = """
-- I.4: Nodos D1 sin presencia en CRM Databricks
WITH d1 AS (
  SELECT a.n_NodesId, a.IdSistema, a.n_Name, a.nodoTipo
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date  < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
)
SELECT d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
FROM d1 d
LEFT JOIN crm_test_nodes_full c ON c.crm_player_node_id = d.n_NodesId
GROUP BY d.n_NodesId, d.IdSistema, d.n_Name, d.nodoTipo
HAVING MAX(CASE WHEN c.origen_crm IS NOT NULL THEN 1 ELSE 0 END) = 0
ORDER BY d.IdSistema, d.n_NodesId
"""
display(spark.sql(query))

# COMMAND ----------

# MAGIC %md
# MAGIC ## I.5 — Detalle CRM Databricks de los nodos "fantasma"
# MAGIC
# MAGIC Para los nodos detectados en I.4, devuelve el estado actual del contacto en CRM Databricks.
# MAGIC Útil para confirmar `cdr_IsTestAccount = false` y compararlo contra SQL Server fuera del notebook.

# COMMAND ----------

query = """
-- I.5: Datos del contacto en CRM Databricks (CDRID) para nodos fantasma
WITH d1 AS (
  SELECT a.n_NodesId, a.IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date  < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
),
fantasma AS (
  SELECT d.n_NodesId, d.IdSistema
  FROM d1 d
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
# MAGIC
# MAGIC Lista completa de partners CABA con `iav_sistemaid` NULL y conteo de contactos test arrastrados.
# MAGIC Para reportar al equipo de replicación con datos concretos.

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
# MAGIC
# MAGIC Mismo análisis para CDRID. Sirve para confirmar si el bug de partners NULL es exclusivo de CABA
# MAGIC o también afecta a CDRID.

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
# MAGIC ## I.8 — Validación final post-fix: nodos esperados a marcarse tras corregir replicación CABA
# MAGIC
# MAGIC Simula: ¿qué pasaría si el partner CABA roto recuperase su `iav_sistemaid`?
# MAGIC Lista los nodos D1 que se marcarían como test al corregir el bug upstream (sin tocar código del ETL).

# COMMAND ----------

query = """
-- I.8: Nodos D1 que dejarían de ser D1 si la replicación CABA se arregla
WITH d1 AS (
  SELECT a.n_NodesId, a.IdSistema
  FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos a
  INNER JOIN pr_silver_staging.bgt.active_nodes_bgt b
    ON a.n_NodesId = b.bgt_nodes_id AND a.IdSistema = b.src_system_id
  WHERE a.AuditInsertUtcDate < '2026-05-27'
    AND b.bgt_creation_date  < '2026-05-27'
    AND a.IsTest = 1
    AND (b.is_test = false OR b.is_test IS NULL)
)
SELECT
  c.partner_name,
  CASE d.IdSistema
    WHEN 1 THEN 'Valencia'
    WHEN 2 THEN 'Victoria'
    WHEN 3 THEN 'Madrid'
    ELSE 'Desconocido'
  END                                            AS sistema,
  COUNT(DISTINCT d.n_NodesId)                    AS nodos_a_recuperar
FROM d1 d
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
# MAGIC ---
# MAGIC **Fin Capa I. Notebook QA completo (A → B → C → D → E → F → G → H → I).**
# MAGIC
# MAGIC Documentación de cada bug en `docs/bugs/`:
# MAGIC - `bug_etl_cdrid_oldplayernodeid.md` — Categoría 1 (bug interno ETL, ya corregido).
# MAGIC - `bug_replicacion_caba_iav_partnerbase.md` — Categoría 2 (escalado a equipo replicación).
# MAGIC - `bug_replicacion_cdrid_istestaccount.md` — Categoría 3 (escalado a equipo replicación + SSIS).
