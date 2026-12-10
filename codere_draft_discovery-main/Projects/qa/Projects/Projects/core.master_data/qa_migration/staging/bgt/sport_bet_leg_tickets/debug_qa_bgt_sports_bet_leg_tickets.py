# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Debug Manual QA — BGT Sports Bet Leg Tickets
# MAGIC
# MAGIC Ajusta la configuración y lanza cada celda por separado para ver los resultados de cada prueba.
# MAGIC
# MAGIC | # | Prueba |
# MAGIC |---|---|
# MAGIC | 1 | Volumetría: conteos orig / dest / match / solo_orig / solo_dest |
# MAGIC | 1b | Volumetría temporal: desglose por año/mes |
# MAGIC | 1c | Muestras temporales: top 5 patas por mes — solo origen / solo destino |
# MAGIC | 2 | Sumatorios numéricos sobre PKs coincidentes |
# MAGIC | 2b | Top 5 patas con descuadre — una celda por campo numérico |
# MAGIC | 3 | PKs duplicadas en origen y destino |
# MAGIC | 4 | Solo en origen: conteo por nodo |
# MAGIC | 4b | Muestra 20 patas solo en origen |
# MAGIC | 5 | Solo en destino: conteo por nodo |
# MAGIC | 5b | Muestra 20 patas solo en destino |
# MAGIC | 6 | Nodos TEST en destino (licencia configurada) |
# MAGIC
# MAGIC **PKs**: `(Sistema, IdResults, CodBetLegTypes, CodProducto, CodSubproducto)`

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Configuración — ajusta estos valores antes de lanzar

# COMMAND ----------

LICENSE = "victoria"    # victoria | valencia | madrid
SISTEMA = "2"           # victoria=2 | valencia=1 | madrid=3
FI      = "2024-01-01"  # Fecha inicio (inclusive)
FF      = "2026-06-15"  # Fecha fin (exclusiva)

T_ORIG       = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecerapata"
T_DEST       = f"qa_silver_staging.bgt.test_3_bgt_sports_bet_leg_tickets_{LICENSE}"
T_NODOS      = "pr_silver_staging.bgt.active_nodes_bgt"
T_NODOS_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos"
# _TMP         = "qa_silver_staging.etl.temp_table_test_bgt_sports_bet_leg_tickets_valencia"
_TMP         = "qa_silver_staging.etl.temp_table_lhf_test_bgt_sports_bet_leg_tickets_victoria"

# CTE nodos válidos — usa _TMP (ya filtrada por SISTEMA/FI/FF)
_vn = (
    f"vn AS (SELECT DISTINCT bgt_nodes_id FROM {T_NODOS} "
    f"WHERE src_system_id={SISTEMA} AND is_test=false "
    f"AND EXISTS(SELECT 1 FROM {_TMP} x WHERE x.CodNodo=bgt_nodes_id))"
)

# Condición de join por PK — CAST necesario: _TMP guarda Sistema como STRING, T_DEST como INT
_join = (
    f"CAST(tc.Sistema AS INT) = v.src_system_id   "
    f"AND tc.IdResults      = v.results_id        "
    f"AND tc.CodBetLegTypes = v.cod_bet_leg_types "
    f"AND tc.CodProducto    = v.cod_product       "
    f"AND tc.CodSubproducto = v.cod_subproduct    "
)

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | FI={FI} | FF={FF} | _TMP={_TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📥 Carga origen — lanza esta celda PRIMERO
# MAGIC Lee de LHF una sola vez y persiste en tabla Delta temporal.
# MAGIC El resto de celdas trabajan contra la tabla temporal + Databricks Delta.

# COMMAND ----------

spark.sql(f"""
SELECT Sistema, IdTicket, IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
       FechaEmision, CodNodo,
       ImporteApostadoTicket, MultiplicadorInicial, MultiplicadorResolucion,
       MultiplicadorOriginal, Lineas, NumeroApuestasUnitarias, Status
FROM {T_ORIG}
WHERE Sistema  = '{SISTEMA}'
  AND FechaEmision >= '{FI}'
  AND FechaEmision <  '{FF}'
""").write.mode("overwrite").saveAsTable(_TMP)
print(f"✅ Origen escrito en {_TMP} | Sistema={SISTEMA} | {FI} → {FF}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣ Volumetría
# MAGIC
# MAGIC Conteos de patas en origen, destino, coincidentes, solo-origen y solo-destino.
# MAGIC Usa `NOT EXISTS` (sin filtro de fecha del lado contrario) para evitar falsos descuadres
# MAGIC causados por desfase de fecha entre sistemas.

# COMMAND ----------

spark.sql(f"""
WITH {_vn},
o  AS (SELECT COUNT(*) c FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id),
d  AS (SELECT COUNT(*) c FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
       WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'),
so AS (SELECT COUNT(*) c FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
       WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})),
sd AS (SELECT COUNT(*) c FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
       WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
         AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join}))
SELECT '{LICENSE}' licencia, '{FI}' fi, '{FF}' ff,
       o.c orig, d.c dest,
       o.c - so.c match,
       so.c solo_orig,
       sd.c solo_dest,
       ROUND((o.c - so.c) * 100.0 / NULLIF(o.c, 0), 2) pct_match,
       ROUND(so.c * 100.0 / NULLIF(o.c, 0), 2) pct_solo_orig,
       ROUND(sd.c * 100.0 / NULLIF(d.c, 0), 2) pct_solo_dest
FROM o, d, so, sd
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1b. Volumetría temporal — desglose año/mes
# MAGIC
# MAGIC `diff = cnt_orig - cnt_dest`. Meses en negativo → más patas en destino que en origen.

# COMMAND ----------

spark.sql(f"""
WITH {_vn},
orig_ym AS (
    SELECT YEAR(tc.FechaEmision) anno, MONTH(tc.FechaEmision) mes, COUNT(*) cnt_orig
    FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
    GROUP BY YEAR(tc.FechaEmision), MONTH(tc.FechaEmision)
),
dest_ym AS (
    SELECT YEAR(v.bet_ticket_local_creation_date) anno,
           MONTH(v.bet_ticket_local_creation_date) mes, COUNT(*) cnt_dest
    FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
    WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
    GROUP BY YEAR(v.bet_ticket_local_creation_date), MONTH(v.bet_ticket_local_creation_date)
)
SELECT COALESCE(o.anno, d.anno) anno,
       COALESCE(o.mes,  d.mes)  mes,
       COALESCE(o.cnt_orig, 0)  cnt_orig,
       COALESCE(d.cnt_dest, 0)  cnt_dest,
       COALESCE(o.cnt_orig, 0) - COALESCE(d.cnt_dest, 0) diff
FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1c. Muestras temporales — top 5 patas por mes solo en **ORIGEN**

# COMMAND ----------

spark.sql(f"""
WITH {_vn},
ranked AS (
    SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
           tc.CodBetLegTypes cod_bet_leg_types,
           tc.CodProducto cod_product, tc.CodSubproducto cod_subproducto,
           tc.CodNodo bgt_nodes_id, tc.FechaEmision fecha_emision,
           YEAR(tc.FechaEmision) anno, MONTH(tc.FechaEmision) mes,
           ROW_NUMBER() OVER (
               PARTITION BY YEAR(tc.FechaEmision), MONTH(tc.FechaEmision)
               ORDER BY tc.IdTicket
           ) rn
    FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
    WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
)
SELECT id_ticket, id_results, cod_bet_leg_types, cod_product, cod_subproducto,
       bgt_nodes_id, fecha_emision, anno, mes
FROM ranked WHERE rn <= 5
ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1c. Muestras temporales — top 5 patas por mes solo en **DESTINO**

# COMMAND ----------

spark.sql(f"""
WITH {_vn},
ranked AS (
    SELECT v.bet_ticket_id, v.results_id, v.cod_bet_leg_types,
           v.cod_product, v.cod_subproduct,
           v.bgt_nodes_id, v.bet_ticket_local_creation_date fecha_emision,
           YEAR(v.bet_ticket_local_creation_date) anno,
           MONTH(v.bet_ticket_local_creation_date) mes,
           ROW_NUMBER() OVER (
               PARTITION BY YEAR(v.bet_ticket_local_creation_date), MONTH(v.bet_ticket_local_creation_date)
               ORDER BY v.bet_ticket_id
           ) rn
    FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
    WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
      AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
)
SELECT bet_ticket_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct,
       bgt_nodes_id, fecha_emision, anno, mes
FROM ranked WHERE rn <= 5
ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 
# MAGIC ### ---
# MAGIC ### ## 1d. Descuadre por flag de nodo TEST — **solo en origen**
# MAGIC ###
# MAGIC ### Desglose **sin filtro de nodos** (`_vn`): muestra cuántas patas del solo-origen pertenecen a nodos
# MAGIC ### marcados como test en LHF (`is_test_origen`) y/o en Databricks (`is_test_destino`).
# MAGIC ###
# MAGIC ### | is_test_origen | is_test_destino | Interpretación |
# MAGIC ### |---|---|---|
# MAGIC ### | NO | NO | ⚠️ Descuadre real — datos productivos perdidos |
# MAGIC ### | SI | SI | ✅ Esperado — nodo test no migrado |
# MAGIC ### | SI | NO | ⚠️ Inconsistencia — test en LHF, producción en Databricks |
# MAGIC ### | NO | SI | ⚠️ Inconsistencia — producción en LHF, test en Databricks |

# COMMAND ----------

spark.sql(f"""
SELECT
    COALESCE(CAST(no.IsTest AS STRING), 'NULL') is_test_origen_raw,
    CASE WHEN no.IsTest=1     THEN 'SI' ELSE 'NO' END is_test_origen,
    CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
    COUNT(1) cnt_solo_orig,
    ROUND(COUNT(1) * 100.0 / SUM(COUNT(1)) OVER(), 2) pct
FROM {_TMP} tc
LEFT JOIN {T_NODOS_ORIG} no ON tc.CodNodo=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
LEFT JOIN {T_NODOS}      nd ON tc.CodNodo=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
GROUP BY no.IsTest, nd.is_test
ORDER BY cnt_solo_orig DESC
""").display()

# COMMAND ----------

spark.sql(f"""
SELECT
    CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
    COALESCE(CAST(no.IsTest AS STRING), 'NULL') is_test_origen_raw,
    CASE WHEN no.IsTest=1     THEN 'SI' ELSE 'NO' END is_test_origen,
    COUNT(1) cnt_solo_dest,
    ROUND(COUNT(1) * 100.0 / SUM(COUNT(1)) OVER(), 2) pct
FROM {T_DEST} v
LEFT JOIN {T_NODOS}      nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
LEFT JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
GROUP BY nd.is_test, no.IsTest
ORDER BY cnt_solo_dest DESC
""").display()

# COMMAND ----------

spark.sql(f"""
SELECT
    CASE WHEN nd.bgt_nodes_id IS NULL THEN 'NO en active_nodes_bgt' ELSE 'SÍ en active_nodes_bgt' END en_active_nodes,
    COUNT(1) cnt_solo_dest
FROM {T_DEST} v
LEFT JOIN {T_NODOS} nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
GROUP BY nd.bgt_nodes_id IS NULL
""").display()

# COMMAND ----------

spark.sql(f"""
SELECT v.bgt_nodes_id, nd.bgt_node_name, COUNT(1) cnt
FROM {T_DEST} v
INNER JOIN {T_NODOS} nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
GROUP BY v.bgt_nodes_id, nd.bgt_node_name
ORDER BY cnt DESC
""").display()

# COMMAND ----------

spark.sql(f"""
SELECT typeof(v.results_id) tipo_results, typeof(v.cod_bet_leg_types) tipo_codleg,
       typeof(v.cod_product) tipo_product, typeof(v.cod_subproduct) tipo_subproduct
FROM {T_DEST} v LIMIT 1
""").display()

# COMMAND ----------

spark.sql(f"""
SELECT typeof(tc.IdResults) tipo_results, typeof(tc.CodBetLegTypes) tipo_codleg,
       typeof(tc.CodProducto) tipo_product, typeof(tc.CodSubproducto) tipo_subproduct
FROM {_TMP} tc LIMIT 1
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1b.2 🔥 Todos los tickets descuadrados — origen vs destino
# MAGIC
# MAGIC Muestra todos los tickets donde el número de patas difiere entre origen y destino,
# MAGIC o que solo existen en uno de los dos lados.

# COMMAND ----------

spark.sql(f"""
WITH {_vn},
orig AS (
    SELECT tc.IdTicket, COUNT(*) n_patas_orig
    FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
    GROUP BY tc.IdTicket
),
dest AS (
    SELECT v.bet_ticket_id, COUNT(*) n_patas_dest
    FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
    WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
    GROUP BY v.bet_ticket_id
)
SELECT COALESCE(o.IdTicket, d.bet_ticket_id) AS id_ticket,
       COALESCE(o.n_patas_orig, 0)  AS n_patas_orig,
       COALESCE(d.n_patas_dest, 0)  AS n_patas_dest,
       COALESCE(o.n_patas_orig, 0) - COALESCE(d.n_patas_dest, 0) AS diff,
       CASE
           WHEN o.IdTicket IS NULL THEN 'SOLO_DESTINO'
           WHEN d.bet_ticket_id IS NULL THEN 'SOLO_ORIGEN'
           WHEN o.n_patas_orig <> d.n_patas_dest THEN 'DESCUADRE_PATAS'
           ELSE 'OK'
       END AS tipo_descuadre
FROM orig o
FULL OUTER JOIN dest d ON o.IdTicket = d.bet_ticket_id
WHERE o.IdTicket IS NULL
   OR d.bet_ticket_id IS NULL
   OR o.n_patas_orig <> d.n_patas_dest
ORDER BY ABS(COALESCE(o.n_patas_orig, 0) - COALESCE(d.n_patas_dest, 0)) DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1b.3 🔥 Patas concretas de tickets descuadrados
# MAGIC
# MAGIC Para cada pata de un ticket descuadrado, indica si está en origen, destino o ambos.

# COMMAND ----------

spark.sql(f"""
WITH {_vn},
orig_patas AS (
    SELECT tc.IdTicket, tc.IdResults, tc.CodBetLegTypes, tc.CodProducto, tc.CodSubproducto,
           'ORIGEN' AS lado
    FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
),
dest_patas AS (
    SELECT v.bet_ticket_id, v.results_id, v.cod_bet_leg_types, v.cod_product, v.cod_subproduct,
           'DESTINO' AS lado
    FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
    WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
)
SELECT COALESCE(o.IdTicket, d.bet_ticket_id) AS id_ticket,
       COALESCE(o.IdResults, d.results_id) AS results_id,
       COALESCE(o.CodBetLegTypes, d.cod_bet_leg_types) AS cod_bet_leg_types,
       COALESCE(o.CodProducto, d.cod_product) AS cod_product,
       COALESCE(o.CodSubproducto, d.cod_subproduct) AS cod_subproduct,
       CASE WHEN o.lado IS NOT NULL AND d.lado IS NOT NULL THEN 'AMBOS'
            WHEN o.lado IS NOT NULL THEN 'SOLO_ORIGEN'
            ELSE 'SOLO_DESTINO' END AS presencia
FROM orig_patas o
FULL OUTER JOIN dest_patas d
    ON o.IdTicket = d.bet_ticket_id
   AND o.IdResults = d.results_id
   AND o.CodBetLegTypes = d.cod_bet_leg_types
   AND o.CodProducto = d.cod_product
   AND o.CodSubproducto = d.cod_subproduct
WHERE o.lado IS NULL OR d.lado IS NULL
ORDER BY id_ticket, results_id, cod_bet_leg_types, cod_product, cod_subproduct
""").display()

# COMMAND ----------

# # COMMAND ----------

# # MAGIC %md
# # MAGIC ### 1e.0 — CONFIGURACIÓN CRÍTICA DEL CLÚSTER (COMPATIBLE CON SHARED MODE)

# # COMMAND ----------

# print("🔧 [1e.0] Iniciando configuración del motor de Spark...")
# print("   • Activando Adaptive Query Execution (AQE)...")
# spark.conf.set("spark.sql.adaptive.enabled", "true")
# spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
# print("   • Ajustando particiones de shuffle de 200 a 400 (evitará OOM en tareas masivas)...")
# spark.conf.set("spark.sql.shuffle.partitions", "400")

# # --- ELIMINADO: setCheckpointDir y dbutils.fs.mkdirs (No soportados en Shared Mode) ---
# print("   • Omitiendo configuración de DBFS (Restricción de Shared Access Mode).")
# print("   • Se usará localCheckpoint() para truncar el DAG en el disco de los Workers.")

# print("   • Optimizando compresión y vectorización para lecturas masivas...")
# spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
# spark.conf.set("spark.sql.inMemoryColumnarStorage.batchSize", "10000")
# print("✅ [1e.0] Configuración del motor completada. Listo para procesar 70M de registros.")

# # COMMAND ----------

# # MAGIC %md
# # MAGIC ### 1e.1 — CARGA, FILTRADO Y LOCAL CHECKPOINT (CONSERVANDO ESQUEMA PARA _join)

# # COMMAND ----------

# print("\n" + "="*80)
# print("📊 [1e.1] FASE 1: CARGA Y PERSISTENCIA DE TABLAS BASE")
# print("="*80)

# print("\n🔄 [1e.1.1] Leyendo tabla DESTINO desde ADLS (filtrando por fechas Y nodos válidos)...")
# print(f"   • Rango de fechas: {FI} hasta {FF}")
# print(f"   • Tabla origen: {T_DEST}")
# # NOTA: Seleccionamos src_system_id (para que {_join} funcione) y sistema_int (para los branches)
# df_dest = spark.sql(f"""
#     WITH {_vn}
#     SELECT v.results_id, v.cod_bet_leg_types, v.cod_product, v.cod_subproduct, 
#            v.src_system_id, 
#            v.src_system_id as sistema_int
#     FROM {T_DEST} v
#     INNER JOIN vn ON v.bgt_nodes_id = vn.bgt_nodes_id
#     WHERE v.bet_ticket_local_creation_date >= '{FI}' AND v.bet_ticket_local_creation_date < '{FF}'
# """)
# print(f"   ✓ Query compilada. Contando registros...")
# dest_count = df_dest.count()
# print(f"   ✓ Registros en DESTINO (fechas + nodos válidos): {dest_count:,}")

# print("\n💾 [1e.1.2] Haciendo LOCAL CHECKPOINT de DESTINO...")
# df_dest = df_dest.localCheckpoint()
# df_dest.createOrReplaceTempView("temp_dest_1e")
# print("   ✓ Local Checkpoint de DESTINO completado.")

# print("\n🔄 [1e.1.3] Leyendo tabla ORIGEN desde ADLS (filtrando por nodos válidos)...")
# print(f"   • Tabla origen: {_TMP}")
# # NOTA: Seleccionamos tc.Sistema (para que {_join} funcione) y sistema_int (para los branches)
# df_orig = spark.sql(f"""
#     WITH {_vn}
#     SELECT tc.IdResults, tc.CodBetLegTypes, tc.CodProducto, tc.CodSubproducto, 
#            tc.Sistema, 
#            CAST(tc.Sistema AS INT) as sistema_int
#     FROM {_TMP} tc
#     INNER JOIN vn ON tc.CodNodo = vn.bgt_nodes_id
# """)
# print(f"   ✓ Query compilada. Contando registros...")
# orig_count = df_orig.count()
# print(f"   ✓ Registros en ORIGEN (nodos válidos): {orig_count:,}")

# print("\n💾 [1e.1.4] Haciendo LOCAL CHECKPOINT de ORIGEN...")
# df_orig = df_orig.localCheckpoint()
# df_orig.createOrReplaceTempView("temp_orig_1e")
# print("   ✓ Local Checkpoint de ORIGEN completado.")

# print("\n✅ [1e.1] FASE 1 COMPLETADA: Tablas base filtradas, en disco local y con esquema compatible.")

# # COMMAND ----------

# # MAGIC %md
# # MAGIC ### 1e.2 — AISLAMIENTO DE CONJUNTOS (SOLO_ORIG Y SOLO_DEST)

# # COMMAND ----------

# print("\n" + "="*80)
# print("🎯 [1e.2] FASE 2: AISLAMIENTO DE CONJUNTOS EXCLUYENTES")
# print("="*80)

# print("\n🔄 [1e.2.1] Calculando SOLO_ORIG (registros en ORIGEN que NO están en DESTINO)...")
# print("   • Aplicando LEFT ANTI JOIN usando la variable {_join}...")
# print("   • (Ahora tc.Sistema y v.src_system_id existen en las vistas temporales)")
# solo_orig_df = spark.sql(f"""
#     SELECT tc.IdResults, tc.CodBetLegTypes, tc.CodProducto, tc.CodSubproducto, tc.sistema_int
#     FROM temp_orig_1e tc 
#     LEFT ANTI JOIN temp_dest_1e v ON {_join}
# """)
# print(f"   ✓ Query compilada. Contando registros exclusivos de ORIGEN...")
# solo_orig_count = solo_orig_df.count()
# print(f"   ✓ Registros en SOLO_ORIG: {solo_orig_count:,}")

# print("\n💾 [1e.2.2] Haciendo LOCAL CHECKPOINT de SOLO_ORIG...")
# solo_orig_df = solo_orig_df.localCheckpoint()
# solo_orig_df.createOrReplaceTempView("solo_orig")
# print("   ✓ Local Checkpoint de SOLO_ORIG completado.")

# print("\n🔄 [1e.2.3] Calculando SOLO_DEST (registros en DESTINO que NO están en ORIGEN)...")
# solo_dest_df = spark.sql(f"""
#     SELECT v.results_id, v.cod_bet_leg_types, v.cod_product, v.cod_subproduct, v.sistema_int
#     FROM temp_dest_1e v 
#     LEFT ANTI JOIN temp_orig_1e tc ON {_join}
# """)
# print(f"   ✓ Query compilada. Contando registros exclusivos de DESTINO...")
# solo_dest_count = solo_dest_df.count()
# print(f"   ✓ Registros en SOLO_DEST: {solo_dest_count:,}")

# print("\n💾 [1e.2.4] Haciendo LOCAL CHECKPOINT de SOLO_DEST...")
# solo_dest_df = solo_dest_df.localCheckpoint()
# solo_dest_df.createOrReplaceTempView("solo_dest")
# print("   ✓ Local Checkpoint de SOLO_DEST completado.")

# print("\n✅ [1e.2] FASE 2 COMPLETADA: Conjuntos aislados y en disco local.")

# # MAGIC %md
# # MAGIC ### 1e.3 — CÁLCULO DE BRANCHES CON TÉCNICA UNPIVOT (1 SHUFFLE)

# # COMMAND ----------

# print("\n" + "="*80)
# print("⚡ [1e.3] FASE 3: CÁLCULO DE 10 BRANCHES (TÉCNICA UNPIVOT)")
# print("="*80)
# print("💡 Esta fase usa la técnica 'Unpivot' para convertir 4 NOT EXISTS secuenciales")
# print("   en 1 solo INNER JOIN masivo + 1 LEFT ANTI JOIN (reduce 4 shuffles a 1).")

# print("\n🔄 [1e.3.1] Procesando branches de SOLO_ORIG (5 ramas)...")
# print("   • Paso 1/5: Aplanando columnas de DESTINO (4 columnas → 1 con UNION ALL)...")
# print("   • Paso 2/5: Aplanando columnas de SOLO_ORIG...")
# print("   • Paso 3/5: Ejecutando INNER JOIN masivo para detectar coincidencias...")
# print("   • Paso 4/5: Calculando 4 near-matches (requieren joins separados)...")
# print("   • Paso 5/5: Ejecutando LEFT ANTI JOIN final para 'sin_near_match'...")

# df_nm_orig = spark.sql("""
#     WITH 
#     -- 1. Aplanamos DESTINO: Convertimos 4 columnas en 1.
#     dest_flat AS (
#         SELECT sistema_int, 'IdResults' as tipo, CAST(results_id AS STRING) as valor FROM temp_dest_1e UNION ALL
#         SELECT sistema_int, 'CodBetLegTypes', CAST(cod_bet_leg_types AS STRING) FROM temp_dest_1e UNION ALL
#         SELECT sistema_int, 'CodProducto', CAST(cod_product AS STRING) FROM temp_dest_1e UNION ALL
#         SELECT sistema_int, 'CodSubproducto', CAST(cod_subproduct AS STRING) FROM temp_dest_1e
#     ),
    
#     -- 2. Aplanamos ORIGEN (solo las filas de solo_orig)
#     orig_flat AS (
#         SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto, sistema_int, 'IdResults' as tipo, CAST(IdResults AS STRING) as valor FROM solo_orig UNION ALL
#         SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto, sistema_int, 'CodBetLegTypes', CAST(CodBetLegTypes AS STRING) FROM solo_orig UNION ALL
#         SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto, sistema_int, 'CodProducto', CAST(CodProducto AS STRING) FROM solo_orig UNION ALL
#         SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto, sistema_int, 'CodSubproducto', CAST(CodSubproducto AS STRING) FROM solo_orig
#     ),
    
#     -- 3. UN SOLO INNER JOIN MASIVO
#     orig_con_match AS (
#         SELECT DISTINCT of.IdResults, of.CodBetLegTypes, of.CodProducto, of.CodSubproducto, of.sistema_int
#         FROM orig_flat of
#         INNER JOIN dest_flat df 
#           ON of.sistema_int = df.sistema_int 
#          AND of.tipo = df.tipo 
#          AND of.valor = df.valor
#     ),
    
#     -- 4. Cálculo de los 4 Near-Matches
#     nm_1 AS (SELECT 'IdResults falla (resto OK)' campo, COUNT(1) near_match FROM solo_orig so INNER JOIN temp_dest_1e v ON v.cod_bet_leg_types=so.CodBetLegTypes AND v.cod_product=so.CodProducto AND v.cod_subproduct=so.CodSubproducto AND v.sistema_int=so.sistema_int WHERE v.results_id != so.IdResults),
#     nm_2 AS (SELECT 'CodBetLegTypes falla (resto OK)', COUNT(1) FROM solo_orig so INNER JOIN temp_dest_1e v ON v.results_id=so.IdResults AND v.cod_product=so.CodProducto AND v.cod_subproduct=so.CodSubproducto AND v.sistema_int=so.sistema_int WHERE v.cod_bet_leg_types != so.CodBetLegTypes),
#     nm_3 AS (SELECT 'CodProducto falla (resto OK)', COUNT(1) FROM solo_orig so INNER JOIN temp_dest_1e v ON v.results_id=so.IdResults AND v.cod_bet_leg_types=so.CodBetLegTypes AND v.cod_subproduct=so.CodSubproducto AND v.sistema_int=so.sistema_int WHERE v.cod_product != so.CodProducto),
#     nm_4 AS (SELECT 'CodSubproducto falla (resto OK)', COUNT(1) FROM solo_orig so INNER JOIN temp_dest_1e v ON v.results_id=so.IdResults AND v.cod_bet_leg_types=so.CodBetLegTypes AND v.cod_product=so.CodProducto AND v.sistema_int=so.sistema_int WHERE v.cod_subproduct != so.CodSubproducto),
    
#     -- 5. EL ÚNICO LEFT ANTI JOIN
#     nm_5 AS (
#         SELECT 'sin_near_match (perdido en dest)' campo, COUNT(1) near_match 
#         FROM solo_orig so
#         LEFT ANTI JOIN orig_con_match ocm 
#           ON so.IdResults = ocm.IdResults 
#          AND so.sistema_int = ocm.sistema_int
#     )

#     SELECT 'SOLO_ORIG' as lado, campo, near_match FROM (
#         SELECT * FROM nm_1 UNION ALL
#         SELECT * FROM nm_2 UNION ALL
#         SELECT * FROM nm_3 UNION ALL
#         SELECT * FROM nm_4 UNION ALL
#         SELECT * FROM nm_5
#     )
# """)
# print(f"   ✓ Query compilada. Contando resultados de branches SOLO_ORIG...")
# nm_orig_count = df_nm_orig.count()
# print(f"   ✓ Branches SOLO_ORIG procesados: {nm_orig_count} categorías.")
# df_nm_orig.createOrReplaceTempView("nm_orig")

# print("\n🔄 [1e.3.2] Procesando branches de SOLO_DEST (5 ramas)...")
# print("   • Aplicando misma técnica UNPIVOT...")
# df_nm_dest = spark.sql("""
#     WITH 
#     orig_flat AS (
#         SELECT sistema_int, 'IdResults' as tipo, CAST(IdResults AS STRING) as valor FROM temp_orig_1e UNION ALL
#         SELECT sistema_int, 'CodBetLegTypes', CAST(CodBetLegTypes AS STRING) FROM temp_orig_1e UNION ALL
#         SELECT sistema_int, 'CodProducto', CAST(CodProducto AS STRING) FROM temp_orig_1e UNION ALL
#         SELECT sistema_int, 'CodSubproducto', CAST(CodSubproducto AS STRING) FROM temp_orig_1e
#     ),
#     dest_flat AS (
#         SELECT results_id, cod_bet_leg_types, cod_product, cod_subproduct, sistema_int, 'IdResults' as tipo, CAST(results_id AS STRING) as valor FROM solo_dest UNION ALL
#         SELECT results_id, cod_bet_leg_types, cod_product, cod_subproduct, sistema_int, 'CodBetLegTypes', CAST(cod_bet_leg_types AS STRING) FROM solo_dest UNION ALL
#         SELECT results_id, cod_bet_leg_types, cod_product, cod_subproduct, sistema_int, 'CodProducto', CAST(cod_product AS STRING) FROM solo_dest UNION ALL
#         SELECT results_id, cod_bet_leg_types, cod_product, cod_subproduct, sistema_int, 'CodSubproducto', CAST(cod_subproduct AS STRING) FROM solo_dest
#     ),
#     dest_con_match AS (
#         SELECT DISTINCT df.results_id, df.cod_bet_leg_types, df.cod_product, df.cod_subproduct, df.sistema_int
#         FROM dest_flat df
#         INNER JOIN orig_flat of 
#           ON df.sistema_int = of.sistema_int 
#          AND df.tipo = of.tipo 
#          AND df.valor = of.valor
#     ),
#     nm_1 AS (SELECT 'IdResults falla (resto OK)' campo, COUNT(1) near_match FROM solo_dest sd INNER JOIN temp_orig_1e tc ON tc.CodBetLegTypes=sd.cod_bet_leg_types AND tc.CodProducto=sd.cod_product AND tc.CodSubproducto=sd.cod_subproduct AND tc.sistema_int=sd.sistema_int WHERE tc.IdResults != sd.results_id),
#     nm_2 AS (SELECT 'CodBetLegTypes falla (resto OK)', COUNT(1) FROM solo_dest sd INNER JOIN temp_orig_1e tc ON tc.IdResults=sd.results_id AND tc.CodProducto=sd.cod_product AND tc.CodSubproducto=sd.cod_subproduct AND tc.sistema_int=sd.sistema_int WHERE tc.CodBetLegTypes != sd.cod_bet_leg_types),
#     nm_3 AS (SELECT 'CodProducto falla (resto OK)', COUNT(1) FROM solo_dest sd INNER JOIN temp_orig_1e tc ON tc.IdResults=sd.results_id AND tc.CodBetLegTypes=sd.cod_bet_leg_types AND tc.CodSubproducto=sd.cod_subproduct AND tc.sistema_int=sd.sistema_int WHERE tc.CodProducto != sd.cod_product),
#     nm_4 AS (SELECT 'CodSubproducto falla (resto OK)', COUNT(1) FROM solo_dest sd INNER JOIN temp_orig_1e tc ON tc.IdResults=sd.results_id AND tc.CodBetLegTypes=sd.cod_bet_leg_types AND tc.CodProducto=sd.cod_product AND tc.sistema_int=sd.sistema_int WHERE tc.CodSubproducto != sd.cod_subproduct),
#     nm_5 AS (
#         SELECT 'sin_near_match (no existe en orig)' campo, COUNT(1) near_match 
#         FROM solo_dest sd
#         LEFT ANTI JOIN dest_con_match dcm 
#           ON sd.results_id = dcm.results_id 
#          AND sd.sistema_int = dcm.sistema_int
#     )

#     SELECT 'SOLO_DEST' as lado, campo, near_match FROM (
#         SELECT * FROM nm_1 UNION ALL
#         SELECT * FROM nm_2 UNION ALL
#         SELECT * FROM nm_3 UNION ALL
#         SELECT * FROM nm_4 UNION ALL
#         SELECT * FROM nm_5
#     )
# """)
# print(f"   ✓ Query compilada. Contando resultados de branches SOLO_DEST...")
# nm_dest_count = df_nm_dest.count()
# print(f"   ✓ Branches SOLO_DEST procesados: {nm_dest_count} categorías.")
# df_nm_dest.createOrReplaceTempView("nm_dest")

# print("\n✅ [1e.3] FASE 3 COMPLETADA: 10 branches procesados con 1 solo shuffle masivo.")

# # COMMAND ----------

# # MAGIC %md
# # MAGIC ### 1e.4 — AGREGACIÓN FINAL Y VISUALIZACIÓN

# # COMMAND ----------

# print("\n" + "="*80)
# print("📈 [1e.4] FASE 4: AGREGACIÓN FINAL Y PRESENTACIÓN")
# print("="*80)

# print("\n🔄 [1e.4.1] Uniendo resultados de SOLO_ORIG y SOLO_DEST...")
# print("   • Calculando porcentajes con ventana analítica...")
# df_final = spark.sql("""
#     SELECT lado, campo, near_match,
#            ROUND(near_match * 100.0 / SUM(near_match) OVER(PARTITION BY lado), 2) pct
#     FROM (
#         SELECT * FROM nm_orig
#         UNION ALL
#         SELECT * FROM nm_dest
#     ) t
#     ORDER BY lado, near_match DESC
# """)
# print(f"   ✓ Agregación completada.")

# print("\n📊 [1e.4.2] Mostrando resultados finales...")
# df_final.display()

# print("\n✅ [1e.4] FASE 4 COMPLETADA: Análisis terminado.")

# # COMMAND ----------

# # MAGIC %md
# # MAGIC ### 1e.5 — LIMPIEZA DE RECURSOS

# # COMMAND ----------

# print("\n" + "="*80)
# print("🧹 [1e.5] FASE 5: LIMPIEZA DE RECURSOS")
# print("="*80)

# print("\n🗑️ [1e.5.1] Eliminando vistas temporales...")
# for vista in ["temp_dest_1e", "temp_orig_1e", "solo_orig", "solo_dest", "nm_orig", "nm_dest"]:
#     spark.catalog.dropTempView(vista)
#     print(f"   ✓ Vista '{vista}' eliminada.")

# print("\n💾 [1e.5.2] NOTA: Los checkpoints permanecen en ADLS hasta que finalice el job.")
# print("   • Spark los liberará automáticamente al terminar.")
# print("   • Si quieres liberarlos manualmente, usa: spark.sparkContext.setCheckpointDir('/tmp/custom')")

# print("\n✅ [1e.5] FASE 5 COMPLETADA: Recursos liberados.")

# print("\n" + "="*80)
# print("🎉 PROCESO COMPLETO FINALIZADO EXITOSAMENTE")
# print("="*80)
# print(f"📊 Resumen:")
# print(f"   • Registros en DESTINO filtrada: {dest_count:,}")
# print(f"   • Registros en ORIGEN: {orig_count:,}")
# print(f"   • Registros exclusivos de ORIGEN: {solo_orig_count:,}")
# print(f"   • Registros exclusivos de DESTINO: {solo_dest_count:,}")
# print(f"   • Total de branches analizados: {nm_orig_count + nm_dest_count}")
# print("\n💡 Optimizaciones aplicadas:")
# print("   ✓ Adaptive Query Execution (AQE) activado")
# print("   ✓ Checkpoints para truncar DAG (evita OOM con 70M filas)")
# print("   ✓ Técnica UNPIVOT (1 shuffle en lugar de 4)")
# print("   ✓ LEFT ANTI JOIN nativo de Spark")
# print("   ✓ Shuffle partitions ajustadas a 400")
# print("="*80)

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ### 📋 Extracción de Tickets Exclusivos (Corregido)

# COMMAND ----------

print("🔍 [1/2] Extrayendo los 68 tickets EXCLUSIVOS DE ORIGEN...")
print("   • Usando SELECT * en el CTE para que {_join} encuentre 'src_system_id'...")
df_solo_orig = spark.sql(f"""
    WITH {_vn},
    dest_filtrada AS (
        SELECT * 
        FROM {T_DEST}
        WHERE bet_ticket_local_creation_date >= '{FI}' AND bet_ticket_local_creation_date < '{FF}'
    )
    SELECT tc.* 
    FROM {_TMP} tc
    INNER JOIN vn ON tc.CodNodo = vn.bgt_nodes_id
    LEFT ANTI JOIN dest_filtrada v ON {_join}
""")

print("🔍 [2/2] Extrayendo los 885 tickets EXCLUSIVOS DE DESTINO...")
print("   • Usando SELECT * en el CTE para que {_join} encuentre 'Sistema'...")
df_solo_dest = spark.sql(f"""
    WITH {_vn},
    orig_filtrada AS (
        SELECT * 
        FROM {_TMP}
    )
    SELECT v.* 
    FROM {T_DEST} v
    INNER JOIN vn ON v.bgt_nodes_id = vn.bgt_nodes_id
    LEFT ANTI JOIN orig_filtrada tc ON {_join}
    WHERE v.bet_ticket_local_creation_date >= '{FI}' AND v.bet_ticket_local_creation_date < '{FF}'
""")

print("\n✅ Extracción completada. Mostrando resultados en pantalla...")
print("\n👇 TICKETS EXCLUSIVOS DE ORIGEN (68)")
df_solo_orig.display()

print("\n👇 TICKETS EXCLUSIVOS DE DESTINO (885)")
df_solo_dest.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 💾 Persistencia en Tablas Delta (Auditoría)

# COMMAND ----------

print("\n💾 Guardando resultados en tablas permanentes para análisis posterior...")
print("   (Se guardarán en tu schema por defecto de Unity Catalog)")

# # Guardamos Origen
# df_solo_orig.write.mode("overwrite").saveAsTable("auditoria_solo_orig_1e")
# print("   ✓ Tabla 'auditoria_solo_orig_1e' guardada exitosamente.")

# # Guardamos Destino
# df_solo_dest.write.mode("overwrite").saveAsTable("auditoria_solo_dest_1e")
# print("   ✓ Tabla 'auditoria_solo_dest_1e' guardada exitosamente.")

# print("\n🎉 Proceso de auditoría finalizado. Las tablas ya están disponibles para consultas SQL directas.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1d. Descuadre por flag de nodo TEST — **solo en origen**
# MAGIC
# MAGIC Desglose **sin filtro de nodos** (`_vn`): muestra cuántas patas del solo-origen pertenecen a nodos
# MAGIC marcados como test en LHF (`is_test_origen`) y/o en Databricks (`is_test_destino`).
# MAGIC
# MAGIC | is_test_origen | is_test_destino | Interpretación |
# MAGIC |---|---|---|
# MAGIC | NO | NO | ⚠️ Descuadre real — datos productivos perdidos |
# MAGIC | SI | SI | ✅ Esperado — nodo test no migrado |
# MAGIC | SI | NO | ⚠️ Inconsistencia — test en LHF, producción en Databricks |
# MAGIC | NO | SI | ⚠️ Inconsistencia — producción en LHF, test en Databricks |

# COMMAND ----------

spark.sql(f"""
SELECT
    COALESCE(CAST(no.IsTest AS STRING), 'NULL') is_test_origen_raw,
    CASE WHEN no.IsTest=1     THEN 'SI' ELSE 'NO' END is_test_origen,
    CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
    COUNT(1) cnt_solo_orig,
    ROUND(COUNT(1) * 100.0 / SUM(COUNT(1)) OVER(), 2) pct
FROM {_TMP} tc
LEFT JOIN {T_NODOS_ORIG} no ON tc.CodNodo=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
LEFT JOIN {T_NODOS}      nd ON tc.CodNodo=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
GROUP BY no.IsTest, nd.is_test
ORDER BY cnt_solo_orig DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1d. Descuadre por flag de nodo TEST — **solo en destino**

# COMMAND ----------

spark.sql(f"""
SELECT
    CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
    COALESCE(CAST(no.IsTest AS STRING), 'NULL') is_test_origen_raw,
    CASE WHEN no.IsTest=1     THEN 'SI' ELSE 'NO' END is_test_origen,
    COUNT(1) cnt_solo_dest,
    ROUND(COUNT(1) * 100.0 / SUM(COUNT(1)) OVER(), 2) pct
FROM {T_DEST} v
LEFT JOIN {T_NODOS}      nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
LEFT JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
GROUP BY nd.is_test, no.IsTest
ORDER BY cnt_solo_dest DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1e. Descuadre por campo del JOIN — solo_orig y solo_dest (OPTIMIZADO)
# MAGIC
# MAGIC Materializa inputs en tablas temporales (disco, no cache) y procesa cada branch
# MAGIC por separado. Reemplaza EXISTS correlados con != por INNER JOIN equi-join
# MAGIC (SortMergeJoin) y sin_near_match con OR por 4 NOT EXISTS (LEFT ANTI JOIN).
# MAGIC
# MAGIC - `near_match > 0` → el registro SÍ llegó al otro lado pero con ese campo transformado distinto
# MAGIC - `sin_near_match` → el registro no existe en el otro lado de ninguna forma

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1e.1 — Materializar inputs (4 tablas temporales)

# COMMAND ----------

# # 1. solo_orig → slim, solo PKs
# spark.sql(f"""
# WITH {_vn}
# SELECT tc.IdResults, tc.CodBetLegTypes, tc.CodProducto, tc.CodSubproducto,
#        CAST(tc.Sistema AS INT) sistema_int
# FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
# WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
# """).write.mode("overwrite").saveAsTable("temp_so_1e")

# # 2. solo_dest → slim, solo PKs
# spark.sql(f"""
# WITH {_vn}
# SELECT v.results_id, v.cod_bet_leg_types, v.cod_product, v.cod_subproduct,
#        v.src_system_id sistema_int
# FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
# WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
#   AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
# """).write.mode("overwrite").saveAsTable("temp_sd_1e")

# # 3. dest filtrada por fecha → slim, solo PKs
# spark.sql(f"""
# SELECT results_id, cod_bet_leg_types, cod_product, cod_subproduct, src_system_id
# FROM {T_DEST}
# WHERE bet_ticket_local_creation_date>='{FI}' AND bet_ticket_local_creation_date<'{FF}'
# """).write.mode("overwrite").saveAsTable("temp_dest_1e")

# # 4. orig slim desde _TMP → solo PKs
# spark.sql(f"""
# SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
#        CAST(Sistema AS INT) sistema_int
# FROM {_TMP}
# """).write.mode("overwrite").saveAsTable("temp_orig_1e")

# print("✅ inputs materializados: temp_so_1e, temp_sd_1e, temp_dest_1e, temp_orig_1e")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1e.2 — Materializar 10 branches de análisis (cada uno a tabla temporal)

# COMMAND ----------

# # ── SOLO ORIGEN: 4 near-match + 1 sin_near_match ──────────────────────

# spark.sql(f"""
# SELECT 'IdResults falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_so_1e so INNER JOIN temp_dest_1e v
#   ON v.cod_bet_leg_types=so.CodBetLegTypes AND v.cod_product=so.CodProducto
#  AND v.cod_subproduct=so.CodSubproducto  AND v.src_system_id=so.sistema_int
# WHERE v.results_id != so.IdResults
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_orig_1")

# spark.sql(f"""
# SELECT 'CodBetLegTypes falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_so_1e so INNER JOIN temp_dest_1e v
#   ON v.results_id=so.IdResults           AND v.cod_product=so.CodProducto
#  AND v.cod_subproduct=so.CodSubproducto  AND v.src_system_id=so.sistema_int
# WHERE v.cod_bet_leg_types != so.CodBetLegTypes
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_orig_2")

# spark.sql(f"""
# SELECT 'CodProducto falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_so_1e so INNER JOIN temp_dest_1e v
#   ON v.results_id=so.IdResults           AND v.cod_bet_leg_types=so.CodBetLegTypes
#  AND v.cod_subproduct=so.CodSubproducto  AND v.src_system_id=so.sistema_int
# WHERE v.cod_product != so.CodProducto
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_orig_3")

# spark.sql(f"""
# SELECT 'CodSubproducto falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_so_1e so INNER JOIN temp_dest_1e v
#   ON v.results_id=so.IdResults           AND v.cod_bet_leg_types=so.CodBetLegTypes
#  AND v.cod_product=so.CodProducto        AND v.src_system_id=so.sistema_int
# WHERE v.cod_subproduct != so.CodSubproducto
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_orig_4")

# spark.sql(f"""
# SELECT 'sin_near_match (perdido en dest)' campo, COUNT(1) near_match
# FROM temp_so_1e so
# WHERE NOT EXISTS(SELECT 1 FROM temp_dest_1e v WHERE v.src_system_id=so.sistema_int AND v.results_id=so.IdResults)
#   AND NOT EXISTS(SELECT 1 FROM temp_dest_1e v WHERE v.src_system_id=so.sistema_int AND v.cod_bet_leg_types=so.CodBetLegTypes)
#   AND NOT EXISTS(SELECT 1 FROM temp_dest_1e v WHERE v.src_system_id=so.sistema_int AND v.cod_product=so.CodProducto)
#   AND NOT EXISTS(SELECT 1 FROM temp_dest_1e v WHERE v.src_system_id=so.sistema_int AND v.cod_subproduct=so.CodSubproducto)
# """).write.mode("overwrite").saveAsTable("temp_1e_snm_orig")

# # ── SOLO DESTINO: 4 near-match + 1 sin_near_match ─────────────────────

# spark.sql(f"""
# SELECT 'IdResults falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_sd_1e sd INNER JOIN temp_orig_1e tc
#   ON tc.CodBetLegTypes=sd.cod_bet_leg_types AND tc.CodProducto=sd.cod_product
#  AND tc.CodSubproducto=sd.cod_subproduct    AND tc.sistema_int=sd.sistema_int
# WHERE tc.IdResults != sd.results_id
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_dest_1")

# spark.sql(f"""
# SELECT 'CodBetLegTypes falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_sd_1e sd INNER JOIN temp_orig_1e tc
#   ON tc.IdResults=sd.results_id             AND tc.CodProducto=sd.cod_product
#  AND tc.CodSubproducto=sd.cod_subproduct    AND tc.sistema_int=sd.sistema_int
# WHERE tc.CodBetLegTypes != sd.cod_bet_leg_types
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_dest_2")

# spark.sql(f"""
# SELECT 'CodProducto falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_sd_1e sd INNER JOIN temp_orig_1e tc
#   ON tc.IdResults=sd.results_id             AND tc.CodBetLegTypes=sd.cod_bet_leg_types
#  AND tc.CodSubproducto=sd.cod_subproduct    AND tc.sistema_int=sd.sistema_int
# WHERE tc.CodProducto != sd.cod_product
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_dest_3")

# spark.sql(f"""
# SELECT 'CodSubproducto falla (resto OK)' campo, COUNT(1) near_match
# FROM temp_sd_1e sd INNER JOIN temp_orig_1e tc
#   ON tc.IdResults=sd.results_id             AND tc.CodBetLegTypes=sd.cod_bet_leg_types
#  AND tc.CodProducto=sd.cod_product          AND tc.sistema_int=sd.sistema_int
# WHERE tc.CodSubproducto != sd.cod_subproduct
# """).write.mode("overwrite").saveAsTable("temp_1e_nm_dest_4")

# spark.sql(f"""
# SELECT 'sin_near_match (no existe en orig)' campo, COUNT(1) near_match
# FROM temp_sd_1e sd
# WHERE NOT EXISTS(SELECT 1 FROM temp_orig_1e tc WHERE tc.sistema_int=sd.sistema_int AND tc.IdResults=sd.results_id)
#   AND NOT EXISTS(SELECT 1 FROM temp_orig_1e tc WHERE tc.sistema_int=sd.sistema_int AND tc.CodBetLegTypes=sd.cod_bet_leg_types)
#   AND NOT EXISTS(SELECT 1 FROM temp_orig_1e tc WHERE tc.sistema_int=sd.sistema_int AND tc.CodProducto=sd.cod_product)
#   AND NOT EXISTS(SELECT 1 FROM temp_orig_1e tc WHERE tc.sistema_int=sd.sistema_int AND tc.CodSubproducto=sd.cod_subproduct)
# """).write.mode("overwrite").saveAsTable("temp_1e_snm_dest")

# print("✅ 10 branches materializados")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1e.3 — Agregación final

# COMMAND ----------

# spark.sql("""
# SELECT lado, campo, near_match,
#        ROUND(near_match * 100.0 / SUM(near_match) OVER(PARTITION BY lado), 2) pct
# FROM (
#     SELECT 'SOLO_ORIG' lado, campo, near_match FROM temp_1e_nm_orig_1
#     UNION ALL
#     SELECT 'SOLO_ORIG', campo, near_match FROM temp_1e_nm_orig_2
#     UNION ALL
#     SELECT 'SOLO_ORIG', campo, near_match FROM temp_1e_nm_orig_3
#     UNION ALL
#     SELECT 'SOLO_ORIG', campo, near_match FROM temp_1e_nm_orig_4
#     UNION ALL
#     SELECT 'SOLO_ORIG', campo, near_match FROM temp_1e_snm_orig
#     UNION ALL
#     SELECT 'SOLO_DEST', campo, near_match FROM temp_1e_nm_dest_1
#     UNION ALL
#     SELECT 'SOLO_DEST', campo, near_match FROM temp_1e_nm_dest_2
#     UNION ALL
#     SELECT 'SOLO_DEST', campo, near_match FROM temp_1e_nm_dest_3
#     UNION ALL
#     SELECT 'SOLO_DEST', campo, near_match FROM temp_1e_nm_dest_4
#     UNION ALL
#     SELECT 'SOLO_DEST', campo, near_match FROM temp_1e_snm_dest
# ) t
# ORDER BY lado, near_match DESC
# """).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1e.4 — Limpieza de tablas temporales

# COMMAND ----------

# for t in [
#     "temp_so_1e", "temp_sd_1e", "temp_dest_1e", "temp_orig_1e",
#     "temp_1e_nm_orig_1", "temp_1e_nm_orig_2", "temp_1e_nm_orig_3",
#     "temp_1e_nm_orig_4", "temp_1e_snm_orig",
#     "temp_1e_nm_dest_1", "temp_1e_nm_dest_2", "temp_1e_nm_dest_3",
#     "temp_1e_nm_dest_4", "temp_1e_snm_dest"
# ]:
#     spark.sql(f"DROP TABLE IF EXISTS {t}")
# print("✅ 14 tablas temporales 1e eliminadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2️⃣ Sumatorios numéricos — sobre PKs coincidentes
# MAGIC
# MAGIC `diff = s_orig - s_dest`. Cualquier valor distinto de 0 indica divergencia de transformación.

# COMMAND ----------

spark.sql(f"""
WITH m AS (
    SELECT
        CAST(tc.ImporteApostadoTicket   AS DECIMAL(38,6)) o1, CAST(v.bet_ticket_amount     AS DECIMAL(38,6)) d1,
        CAST(tc.MultiplicadorInicial    AS DECIMAL(38,6)) o2, CAST(v.initial_multiplier    AS DECIMAL(38,6)) d2,
        CAST(tc.MultiplicadorResolucion AS DECIMAL(38,6)) o3, CAST(v.settlement_multiplier AS DECIMAL(38,6)) d3,
        CAST(tc.MultiplicadorOriginal   AS DECIMAL(38,6)) o4, CAST(v.original_multiplier   AS DECIMAL(38,6)) d4,
        CAST(tc.Lineas                  AS DECIMAL(38,6)) o5, CAST(v.bet_ticket_line        AS DECIMAL(38,6)) d5,
        CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6)) o6, CAST(v.qty_single_bet         AS DECIMAL(38,6)) d6
    FROM {_TMP} tc
    INNER JOIN {T_DEST} v ON {_join}
    WHERE v.bet_ticket_local_creation_date>='{FI}'   AND v.bet_ticket_local_creation_date<'{FF}'
)
SELECT 'ImporteApostadoTicket'   campo, 'bet_ticket_amount'     campo_dest, ROUND(SUM(o1),2) s_orig, ROUND(SUM(d1),2) s_dest, ROUND(SUM(o1)-SUM(d1),2) diff, ROUND((SUM(o1)-SUM(d1))*100.0/NULLIF(SUM(o1),0),2) pct_diff FROM m
UNION ALL SELECT 'MultiplicadorInicial',    'initial_multiplier',    ROUND(SUM(o2),2), ROUND(SUM(d2),2), ROUND(SUM(o2)-SUM(d2),2), ROUND((SUM(o2)-SUM(d2))*100.0/NULLIF(SUM(o2),0),2) FROM m
UNION ALL SELECT 'MultiplicadorResolucion', 'settlement_multiplier', ROUND(SUM(o3),2), ROUND(SUM(d3),2), ROUND(SUM(o3)-SUM(d3),2), ROUND((SUM(o3)-SUM(d3))*100.0/NULLIF(SUM(o3),0),2) FROM m
UNION ALL SELECT 'MultiplicadorOriginal',   'original_multiplier',   ROUND(SUM(o4),2), ROUND(SUM(d4),2), ROUND(SUM(o4)-SUM(d4),2), ROUND((SUM(o4)-SUM(d4))*100.0/NULLIF(SUM(o4),0),2) FROM m
UNION ALL SELECT 'Lineas',                  'bet_ticket_line',        ROUND(SUM(o5),2), ROUND(SUM(d5),2), ROUND(SUM(o5)-SUM(d5),2), ROUND((SUM(o5)-SUM(d5))*100.0/NULLIF(SUM(o5),0),2) FROM m
UNION ALL SELECT 'NumeroApuestasUnitarias', 'qty_single_bet',         ROUND(SUM(o6),2), ROUND(SUM(d6),2), ROUND(SUM(o6)-SUM(d6),2), ROUND((SUM(o6)-SUM(d6))*100.0/NULLIF(SUM(o6),0),2) FROM m
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2b. Muestras descuadre — **ImporteApostadoTicket** / bet_ticket_amount
# MAGIC Top 5 patas donde el valor difiere entre origen y destino.

# COMMAND ----------

spark.sql(f"""
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       CAST(tc.ImporteApostadoTicket AS DECIMAL(38,6)) val_origen,
       CAST(v.bet_ticket_amount      AS DECIMAL(38,6)) val_destino,
       ROUND(CAST(tc.ImporteApostadoTicket AS DECIMAL(38,6))
           - CAST(v.bet_ticket_amount      AS DECIMAL(38,6)), 6) diferencia
FROM {_TMP} tc
INNER JOIN {T_DEST} v ON {_join}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND (
      CAST(tc.ImporteApostadoTicket AS DECIMAL(38,6)) != CAST(v.bet_ticket_amount AS DECIMAL(38,6))
      OR (tc.ImporteApostadoTicket IS NOT NULL AND v.bet_ticket_amount IS NULL)
      OR (tc.ImporteApostadoTicket IS NULL     AND v.bet_ticket_amount IS NOT NULL)
  )
ORDER BY ABS(CAST(tc.ImporteApostadoTicket AS DECIMAL(38,6)) - CAST(v.bet_ticket_amount AS DECIMAL(38,6))) DESC NULLS LAST
LIMIT 5
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b. Muestras descuadre — **MultiplicadorInicial** / initial_multiplier

# COMMAND ----------

spark.sql(f"""
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       CAST(tc.MultiplicadorInicial AS DECIMAL(38,6)) val_origen,
       CAST(v.initial_multiplier    AS DECIMAL(38,6)) val_destino,
       ROUND(CAST(tc.MultiplicadorInicial AS DECIMAL(38,6))
           - CAST(v.initial_multiplier    AS DECIMAL(38,6)), 6) diferencia
FROM {_TMP} tc
INNER JOIN {T_DEST} v ON {_join}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND (
      CAST(tc.MultiplicadorInicial AS DECIMAL(38,6)) != CAST(v.initial_multiplier AS DECIMAL(38,6))
      OR (tc.MultiplicadorInicial IS NOT NULL AND v.initial_multiplier IS NULL)
      OR (tc.MultiplicadorInicial IS NULL     AND v.initial_multiplier IS NOT NULL)
  )
ORDER BY ABS(CAST(tc.MultiplicadorInicial AS DECIMAL(38,6)) - CAST(v.initial_multiplier AS DECIMAL(38,6))) DESC NULLS LAST
LIMIT 50
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b. Muestras descuadre — **MultiplicadorResolucion** / settlement_multiplier

# COMMAND ----------

spark.sql(f"""
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       CAST(tc.MultiplicadorResolucion AS DECIMAL(38,6)) val_origen,
       CAST(v.settlement_multiplier    AS DECIMAL(38,6)) val_destino,
       ROUND(CAST(tc.MultiplicadorResolucion AS DECIMAL(38,6))
           - CAST(v.settlement_multiplier    AS DECIMAL(38,6)), 6) diferencia
FROM {_TMP} tc
INNER JOIN {T_DEST} v ON {_join}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND (
      CAST(tc.MultiplicadorResolucion AS DECIMAL(38,6)) != CAST(v.settlement_multiplier AS DECIMAL(38,6))
      OR (tc.MultiplicadorResolucion IS NOT NULL AND v.settlement_multiplier IS NULL)
      OR (tc.MultiplicadorResolucion IS NULL     AND v.settlement_multiplier IS NOT NULL)
  )
ORDER BY ABS(CAST(tc.MultiplicadorResolucion AS DECIMAL(38,6)) - CAST(v.settlement_multiplier AS DECIMAL(38,6))) DESC NULLS LAST
LIMIT 50
""").display()

# COMMAND ----------

spark.sql(f" select IdTicket, MultiplicadorResolucion from  {T_ORIG} where IdTicket in (72780440, 72776282, 72644864, 72213057, 69296253)").display()

# COMMAND ----------

spark.sql(f" select bet_ticket_id, settlement_multiplier from {T_DEST} WHERE bet_ticket_id in (72780440, 72776282, 72644864, 72213057, 69296253)").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b. Muestras descuadre — **MultiplicadorOriginal** / original_multiplier

# COMMAND ----------

spark.sql(f"""
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       CAST(tc.MultiplicadorOriginal AS DECIMAL(38,6)) val_origen,
       CAST(v.original_multiplier    AS DECIMAL(38,6)) val_destino,
       ROUND(CAST(tc.MultiplicadorOriginal AS DECIMAL(38,6))
           - CAST(v.original_multiplier    AS DECIMAL(38,6)), 6) diferencia
FROM {_TMP} tc
INNER JOIN {T_DEST} v ON {_join}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND (
      CAST(tc.MultiplicadorOriginal AS DECIMAL(38,6)) != CAST(v.original_multiplier AS DECIMAL(38,6))
      OR (tc.MultiplicadorOriginal IS NOT NULL AND v.original_multiplier IS NULL)
      OR (tc.MultiplicadorOriginal IS NULL     AND v.original_multiplier IS NOT NULL)
  )
ORDER BY ABS(CAST(tc.MultiplicadorOriginal AS DECIMAL(38,6)) - CAST(v.original_multiplier AS DECIMAL(38,6))) DESC NULLS LAST
LIMIT 50
""").display()

# COMMAND ----------

spark.sql(f" select IdTicket, MultiplicadorOriginal from {T_ORIG} WHERE IdTicket in (70810097, 70809662, 70809507, 70809471, 70809408, 70809399, 70809333, 70809210, 70809169, 70809157)").display()

# COMMAND ----------

spark.sql(f" select bet_ticket_id, original_multiplier from {T_DEST} WHERE bet_ticket_id in (70810097, 70809662, 70809507, 70809471, 70809408, 70809399, 70809333, 70809210, 70809169, 70809157)").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b. Muestras descuadre — **Lineas** / bet_ticket_line

# COMMAND ----------

spark.sql(f"""
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       CAST(tc.Lineas         AS DECIMAL(38,6)) val_origen,
       CAST(v.bet_ticket_line AS DECIMAL(38,6)) val_destino,
       ROUND(CAST(tc.Lineas         AS DECIMAL(38,6))
           - CAST(v.bet_ticket_line AS DECIMAL(38,6)), 6) diferencia
FROM {_TMP} tc
INNER JOIN {T_DEST} v ON {_join}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND (
      CAST(tc.Lineas         AS DECIMAL(38,6)) != CAST(v.bet_ticket_line AS DECIMAL(38,6))
      OR (tc.Lineas IS NOT NULL AND v.bet_ticket_line IS NULL)
      OR (tc.Lineas IS NULL     AND v.bet_ticket_line IS NOT NULL)
  )
ORDER BY ABS(CAST(tc.Lineas AS DECIMAL(38,6)) - CAST(v.bet_ticket_line AS DECIMAL(38,6))) DESC NULLS LAST
LIMIT 5
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b. Muestras descuadre — **NumeroApuestasUnitarias** / qty_single_bet

# COMMAND ----------

spark.sql(f"""
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6)) val_origen,
       CAST(v.qty_single_bet           AS DECIMAL(38,6)) val_destino,
       ROUND(CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6))
           - CAST(v.qty_single_bet           AS DECIMAL(38,6)), 6) diferencia
FROM {_TMP} tc
INNER JOIN {T_DEST} v ON {_join}
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND (
      CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6)) != CAST(v.qty_single_bet AS DECIMAL(38,6))
      OR (tc.NumeroApuestasUnitarias IS NOT NULL AND v.qty_single_bet IS NULL)
      OR (tc.NumeroApuestasUnitarias IS NULL     AND v.qty_single_bet IS NOT NULL)
  )
ORDER BY ABS(CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6)) - CAST(v.qty_single_bet AS DECIMAL(38,6))) DESC NULLS LAST
LIMIT 5
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3️⃣ PKs duplicadas
# MAGIC
# MAGIC Grupos de patas con PK repetida en origen o destino. Cualquier valor > 0 es un problema de integridad.

# COMMAND ----------

spark.sql(f"""
WITH do AS (
    SELECT COUNT(1) c FROM (
        SELECT Sistema, IdResults, CodBetLegTypes, CodProducto, CodSubproducto
        FROM {_TMP}
        GROUP BY Sistema, IdResults, CodBetLegTypes, CodProducto, CodSubproducto
        HAVING COUNT(1) > 1
    )
),
dd AS (
    SELECT COUNT(1) c FROM (
        SELECT src_system_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct
        FROM {T_DEST}
        WHERE bet_ticket_local_creation_date>='{FI}' AND bet_ticket_local_creation_date<'{FF}'
        GROUP BY src_system_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct
        HAVING COUNT(1) > 1
    )
)
SELECT '{LICENSE}' licencia, '{FI}' fi, '{FF}' ff,
       do.c dup_orig, dd.c dup_dest
FROM do, dd
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4️⃣ Solo en origen — conteo por nodo
# MAGIC
# MAGIC Nodos con más patas en LHF que en Silver Staging para el intervalo.
# MAGIC `is_test_origen/destino = SI` → nodo de test que no debería tener patas en producción.

# COMMAND ----------

spark.sql(f"""
WITH {_vn}
SELECT tc.CodNodo bgt_nodes_id,
       no.n_Name   nombre_nodo_origen,
       CASE WHEN no.IsTest=1    THEN 'SI' ELSE 'NO' END is_test_origen,
       nd.bgt_node_name nombre_nodo_destino,
       CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
       COUNT(1) solo_orig_count,
       ROUND(COUNT(1) * 100.0 / SUM(COUNT(1)) OVER(), 2) pct,
       MIN(tc.FechaEmision) min_fecha,
       MAX(tc.FechaEmision) max_fecha
FROM {_TMP} tc
INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
LEFT  JOIN {T_NODOS_ORIG} no ON tc.CodNodo=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
LEFT  JOIN {T_NODOS}      nd ON tc.CodNodo=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
GROUP BY tc.CodNodo, no.n_Name, no.IsTest, nd.bgt_node_name, nd.is_test
ORDER BY solo_orig_count DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4b. Muestra 20 patas solo en **origen**

# COMMAND ----------

spark.sql(f"""
WITH {_vn}
SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
       tc.CodBetLegTypes cod_bet_leg_types,
       tc.CodProducto cod_product, tc.CodSubproducto cod_subproducto,
       tc.Sistema src_system_id, tc.CodNodo bgt_nodes_id,
       tc.FechaEmision fecha_emision,
       ROUND(tc.ImporteApostadoTicket, 2) importe_apostado,
       tc.Status status
FROM {_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5️⃣ Solo en destino — conteo por nodo
# MAGIC
# MAGIC Nodos con más patas en Silver Staging que en LHF. Puede indicar carga duplicada o nodos fuera de alcance.

# COMMAND ----------

spark.sql(f"""
WITH {_vn}
SELECT v.bgt_nodes_id,
       nd.bgt_node_name nombre_nodo_destino,
       CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
       no.n_Name   nombre_nodo_origen,
       CASE WHEN no.IsTest=1    THEN 'SI' ELSE 'NO' END is_test_origen,
       COUNT(1) solo_dest_count,
       ROUND(COUNT(1) * 100.0 / SUM(COUNT(1)) OVER(), 2) pct,
       MIN(v.bet_ticket_local_creation_date) min_fecha,
       MAX(v.bet_ticket_local_creation_date) max_fecha
FROM {T_DEST} v
INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
LEFT  JOIN {T_NODOS}      nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
LEFT  JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
GROUP BY v.bgt_nodes_id, nd.bgt_node_name, nd.is_test, no.n_Name, no.IsTest
ORDER BY solo_dest_count DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5b. Muestra 20 patas solo en **destino**

# COMMAND ----------

spark.sql(f"""
WITH {_vn}
SELECT v.bet_ticket_id, v.results_id, v.cod_bet_leg_types,
       v.cod_product, v.cod_subproduct,
       v.src_system_id, v.bgt_nodes_id,
       v.bet_ticket_local_creation_date fecha_emision,
       ROUND(v.bet_ticket_amount, 2) importe_apostado,
       v.cod_status status
FROM {T_DEST} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
WHERE v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
  AND NOT EXISTS(SELECT 1 FROM {_TMP} tc WHERE {_join})
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6️⃣ Nodos TEST en destino — licencia configurada
# MAGIC
# MAGIC Patas en Silver Staging cuyo nodo está marcado como TEST. No deberían existir en producción.

# COMMAND ----------

spark.sql(f"""
SELECT '{LICENSE}' sistema, '{FI}' fi, '{FF}' ff,
       COUNT(1) patas_nodos_test
FROM {T_DEST} v
INNER JOIN {T_NODOS} an
    ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id={SISTEMA}
WHERE an.is_test=true
  AND v.bet_ticket_local_creation_date>='{FI}' AND v.bet_ticket_local_creation_date<'{FF}'
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 🗑️ Limpieza — eliminar tabla temporal

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {_TMP}")
print(f"\u2714\ufe0f {_TMP} eliminada")

# COMMAND ----------


