# Databricks notebook source
# MAGIC %md
# MAGIC # 🔎 Debug QA Manual — BGT Sports Bet Leg Transactions
# MAGIC
# MAGIC Versión manual del QA automático. Configura licencia y fechas y lanza celda a celda.
# MAGIC
# MAGIC **Origen LHF:** `transaccionespataps` — tiene **múltiples filas por pata** (una por evento: apertura, cierre, cancelación).
# MAGIC **Destino:** `bgt_sports_bet_leg_transactions_{LICENSE}` — tiene **una fila por pata** con el estado final.
# MAGIC
# MAGIC **Estrategia (corregida):** El destino `bgt_sports_bet_leg_transactions` NO es una copia 1:1
# MAGIC del LHF `transaccionespataps`. El ETL real construye el destino DISTRIBUYENDO los importes
# MAGIC agregados de `bgt_sports_bet_transactions` (nivel ticket) entre las patas de
# MAGIC `bgt_sports_bet_leg_tickets`, usando reparto equitativo o proporcional según `bet_ticket_type_id`
# MAGIC (ver `trace_bgt_sports_bet_leg_transactions.py`). Comparar contra el LHF por pata genera falsos
# MAGIC descuadres porque el LHF tiene importes REALES observados y el destino tiene importes SINTÉTICOS
# MAGIC derivados matemáticamente.
# MAGIC
# MAGIC Por eso la comparación principal (secciones 1-5) se hace contra una tabla `_EXPECTED_TMP`
# MAGIC que replica la lógica de reparto del ETL a partir de las tablas fuente reales
# MAGIC (`bgt_sports_bet_transactions` + `bgt_sports_bet_leg_tickets`). El LHF (secciones 0/0b) se deja
# MAGIC solo como referencia informativa, no como base de comparación.
# MAGIC
# MAGIC **Tablas cubiertas:**
# MAGIC - `bgt_sports_bet_leg_transactions_{LICENSE}` (tabla principal)
# MAGIC - `bgt_discrepancy_tickets_summary_{LICENSE}` (control: métricas agregadas)
# MAGIC - `bgt_discrepancy_tickets_detail_{LICENSE}` (control: tickets sin pata)
# MAGIC
# MAGIC | Celda | Prueba |
# MAGIC |---|---|
# MAGIC | Config | LICENSE / FI / FF / referencias |
# MAGIC | 📐 | Materializar _EXPECTED_TMP (reparto eq/prop desde transactions + leg_tickets) |
# MAGIC | 0 | Análisis de multiplicidad LHF — solo informativo, no se usa en comparaciones |
# MAGIC | 0b | Deduplicación LHF → _TMP — solo informativo |
# MAGIC | 1 | Volumetría (ESPERADO / dest / match / solo_orig / solo_dest + %) |
# MAGIC | 1b | Volumetría temporal por año-mes |
# MAGIC | 2 | Sumatorios numéricos (7 campos) |
# MAGIC | 2b | Muestras por campo con descuadre numérico |
# MAGIC | 3 | PKs duplicadas en origen y destino (+ %) |
# MAGIC | 4 | Solo en origen — muestras + resumen con % |
# MAGIC | 5 | Solo en destino — muestras + resumen con % |
# MAGIC | 6 | Validación distribución condicional (SUM por ticket dest = SUM transactions) |
# MAGIC | 6c | Descuadres por tipo de ticket (bet_ticket_type_id) |
# MAGIC | 7 | Validación tablas de discrepancia (summary + detail + %) |
# MAGIC | 8 | Inspección tablas temporales ETL |
# MAGIC | 9 | Trazabilidad por ticket (LHF → transactions → leg_tickets → ETL → dest) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Config — ajusta aquí antes de lanzar

# COMMAND ----------

LICENSE = "victoria"    # victoria | madrid | valencia
FI      = "2024-01-01"  # fecha inicio (inclusive)
FF      = "2026-06-15"  # fecha fin    (exclusive)

# Catálogo (cambia a pr_silver_staging si estás en pro)
CATALOG = "qa_silver_staging"

# --- No tocar abajo ---
if LICENSE == "victoria":
    SISTEMA = 2
elif LICENSE == "madrid":
    SISTEMA = 3
elif LICENSE == "valencia":
    SISTEMA = 1
else:
    raise ValueError(f"LICENSE desconocida: {LICENSE}")

T_ORIG      = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionespataps"
T_DEST      = f"{CATALOG}.bgt.test_3_bgt_sports_bet_leg_transactions_{LICENSE}"
T_TRANSACTIONS = f"{CATALOG}.bgt.test_bgt_sports_bet_transactions_{LICENSE}"
T_LEG_TICKETS  = f"{CATALOG}.bgt.test_3_bgt_sports_bet_leg_tickets_{LICENSE}"
T_DISC_SUMMARY = f"{CATALOG}.bgt.test_3_bgt_discrepancy_tickets_summary_{LICENSE}"
T_DISC_DETAIL  = f"{CATALOG}.bgt.test_3_bgt_discrepancy_tickets_detail_{LICENSE}"
T_NODOS         = f"{CATALOG}.bgt.active_nodes_bgt"

# Temp table para LHF crudo filtrado (una sola lectura al LHF) — solo informativo (seccion 0/0b)
_LHF_TMP = f"{CATALOG}.etl.temp_lhf_bgt_sports_bet_leg_transactions_{LICENSE}"

# Temp table para LHF deduplicado — solo informativo (seccion 0/0b)
_TMP = f"{CATALOG}.etl.temp_table_test_bgt_sports_bet_leg_transactions_{LICENSE}"

# Temp table ESPERADA: replica la logica de reparto eq/prop del ETL a partir de las
# tablas fuente reales (transactions + leg_tickets). Esta es la base de comparacion
# principal contra T_DEST (secciones 1-5).
_EXPECTED_TMP = f"{CATALOG}.etl.temp_expected_bgt_sports_bet_leg_transactions_{LICENSE}"

# ETL temp tables (auxiliares del ETL real)
T_ETL_PREFIX = f"{CATALOG}.etl.aux_test_1_bgt_sports_bet_leg_transactions_{LICENSE}"

# Join keys LHF ↔ dest (incluye EndDate = transactions_local_creation_date
# porque el destino ahora tiene múltiples filas por pata, una por hora de transacción)
_join = (
    f"l.Sistema = d.src_system_id "
    f"AND l.TicketId = d.bet_ticket_id "
    f"AND l.ResultsId = d.results_id "
    f"AND l.ResultsNr = d.cod_results "
    f"AND l.BetLegtypesId = d.cod_bet_leg_types "
    f"AND l.EndDate = d.transactions_local_creation_date"
)

# Filtros de fecha: origen por TicketCreationdate, destino por bet_ticket_creation_date.
# Ambos filtran el universo de tickets a comparar. El match exacto por evento se hace
# en el _join (EndDate = transactions_local_creation_date), no aquí.
_orig_date = f"l.TicketCreationdate >= CAST('{FI}' AS TIMESTAMP) AND l.TicketCreationdate < CAST('{FF}' AS TIMESTAMP)"
_dest_date = f"d.bet_ticket_creation_date >= CAST('{FI}' AS TIMESTAMP) AND d.bet_ticket_creation_date < CAST('{FF}' AS TIMESTAMP)"

# PK de pata + hora de transacción (EndDate en LHF = transactions_local_creation_date en destino)
_pk_orig = "l.Sistema, l.TicketId, l.ResultsId, l.ResultsNr, l.BetLegtypesId, l.EndDate"
_pk_dest = "d.src_system_id, d.bet_ticket_id, d.results_id, d.cod_results, d.cod_bet_leg_types, d.transactions_local_creation_date"

# Join key y PK para comparar _EXPECTED_TMP (misma nomenclatura que el destino,
# porque se construye a partir de las mismas tablas fuente que usa el ETL real)
_join_exp = (
    f"e.src_system_id = d.src_system_id "
    f"AND e.bet_ticket_id = d.bet_ticket_id "
    f"AND e.results_id = d.results_id "
    f"AND e.cod_results = d.cod_results "
    f"AND e.cod_bet_leg_types = d.cod_bet_leg_types "
    f"AND e.transactions_local_creation_date = d.transactions_local_creation_date"
)
_pk_exp = "e.src_system_id, e.bet_ticket_id, e.results_id, e.cod_results, e.cod_bet_leg_types, e.transactions_local_creation_date"
_exp_date = f"e.transactions_local_creation_date >= CAST('{FI}' AS TIMESTAMP) AND e.transactions_local_creation_date < CAST('{FF}' AS TIMESTAMP)"

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | FI={FI} | FF={FF}")
print(f"T_ORIG={T_ORIG}")
print(f"T_DEST={T_DEST}")
print(f"_LHF_TMP={_LHF_TMP}")
print(f"_TMP={_TMP}")

# COMMAND ----------

_LHF_TMP

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📥 Extracción LHF → tabla temporal filtrada
# MAGIC
# MAGIC Una sola lectura al LHF con filtro de `Sistema` + fechas.
# MAGIC Todas las queries siguientes usan `_LHF_TMP` en lugar de `T_ORIG`.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {_LHF_TMP} AS
    SELECT *
    FROM {T_ORIG}
    WHERE Sistema = '{SISTEMA}'
      AND TicketCreationdate >= CAST('{FI}' AS TIMESTAMP)
      AND TicketCreationdate <  CAST('{FF}' AS TIMESTAMP)
""")

_cnt_lhf = spark.sql(f"SELECT COUNT(*) c FROM {_LHF_TMP}").first().c
print(f"_LHF_TMP creada con {_cnt_lhf} filas (LHF crudo filtrado)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📐 Materializar tabla ESPERADA desde tablas fuente reales
# MAGIC
# MAGIC Replica exactamente la lógica del ETL (Vista 1 → 2 → 3 de `trace_bgt_sports_bet_leg_transactions.py`):
# MAGIC agrega `bgt_sports_bet_transactions` por ticket+hora y distribuye esos importes entre las
# MAGIC patas de `bgt_sports_bet_leg_tickets` (equitativo tipos 1,3 / proporcional tipos 2,4).
# MAGIC
# MAGIC Esta es la tabla que se usa como "origen" en las secciones 1-5, en vez del LHF.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {_EXPECTED_TMP} AS
    WITH agregadas AS (
        SELECT
            bet_ticket_id,
            src_system_id,
            DATE_TRUNC('hour', transactions_local_creation_date) AS transactions_local_creation_date,
            SUM(open_stakes)                          AS open_stakes,
            SUM(won_stakes)                            AS won_stakes,
            SUM(lost_stakes)                           AS lost_stakes,
            SUM(cancelled_stakes)                      AS cancelled_stakes,
            SUM(won_amount)      * -1                  AS won_amount,
            SUM(bonus_amount)    * -1                  AS bonus_amount,
            SUM(cancelled_amount)                      AS cancelled_amount,
            SUM(tax1_amount)                           AS tax1_amount,
            SUM(tax2_amount)                           AS tax2_amount
        FROM {T_TRANSACTIONS}
        WHERE src_system_id = {SISTEMA}
          AND transactions_local_creation_date >= CAST('{FI}' AS TIMESTAMP)
          AND transactions_local_creation_date <  CAST('{FF}' AS TIMESTAMP)
        GROUP BY bet_ticket_id, src_system_id, DATE_TRUNC('hour', transactions_local_creation_date)
    ),
    leg_stats AS (
        SELECT
            tc.src_system_id, tc.bet_ticket_id, tc.results_id, tc.cod_results, tc.cod_bet_leg_types,
            tc.initial_multiplier, tc.settlement_multiplier,
            COUNT(*) OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS number_of_leg_combinations,
            CASE WHEN tc.bet_ticket_x = 1 AND tc.is_bank = 0 THEN 1
                 WHEN COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0)
                   AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN
                     CASE WHEN COALESCE(tc.qty_single_bet, 0) > 1 THEN 2 ELSE 3 END
                 WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0)
                   AND COALESCE(tc.bet_ticket_x, 0) >= 0 THEN 4
                 ELSE 0
            END AS bet_ticket_type_id,
            SUM(tc.initial_multiplier)    OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_initial_multiplier,
            SUM(tc.settlement_multiplier) OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_settlement_multiplier
        FROM {T_LEG_TICKETS} tc
        WHERE tc.src_system_id = {SISTEMA}
    ),
    joined AS (
        SELECT
            tc.src_system_id, tc.bet_ticket_id, tc.results_id, tc.cod_results, tc.cod_bet_leg_types,
            tc.initial_multiplier, tc.settlement_multiplier, tc.number_of_leg_combinations,
            tc.bet_ticket_type_id, tc.total_initial_multiplier, tc.total_settlement_multiplier,
            tps.transactions_local_creation_date,
            tps.open_stakes, tps.won_stakes, tps.lost_stakes, tps.cancelled_stakes,
            tps.won_amount, tps.bonus_amount, tps.cancelled_amount, tps.tax1_amount, tps.tax2_amount
        FROM agregadas tps
        INNER JOIN leg_stats tc
            ON tps.bet_ticket_id = tc.bet_ticket_id AND tps.src_system_id = tc.src_system_id
    )
    SELECT
        src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
        transactions_local_creation_date, bet_ticket_type_id, number_of_leg_combinations,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(open_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(open_stakes * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS open_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(lost_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(lost_stakes * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS lost_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(cancelled_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(cancelled_stakes * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS cancelled_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(won_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_settlement_multiplier > 0 THEN ROUND(won_stakes * (settlement_multiplier / total_settlement_multiplier), 6) ELSE 0.0 END
        END AS won_stakes,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(won_amount / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_settlement_multiplier > 0 THEN ROUND(won_amount * (settlement_multiplier / total_settlement_multiplier), 6) ELSE 0.0 END
        END AS won_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(bonus_amount / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(bonus_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS bonus_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(cancelled_amount / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(cancelled_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS cancelled_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(tax1_amount / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(tax1_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS tax1_amount,
        CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                 CASE WHEN number_of_leg_combinations > 0 THEN ROUND(tax2_amount / number_of_leg_combinations, 6) ELSE 0.0 END
             ELSE
                 CASE WHEN total_initial_multiplier > 0 THEN ROUND(tax2_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
        END AS tax2_amount
    FROM joined
""")

_cnt_exp = spark.sql(f"SELECT COUNT(*) c FROM {_EXPECTED_TMP}").first().c
print(f"_EXPECTED_TMP creada con {_cnt_exp} filas (esperado, calculado desde tablas fuente)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0️⃣ Análisis de multiplicidad LHF — filas por pata (solo informativo)
# MAGIC
# MAGIC ⚠️ Esta sección NO se usa como base de comparación (ver nota de estrategia arriba).
# MAGIC Solo sirve para entender el comportamiento del LHF.
# MAGIC
# MAGIC El LHF `transaccionespataps` tiene una fila por **evento** (apertura, cierre, cancelación).
# MAGIC Aquí vemos cuántas filas hay por pata y qué `SettlementStatus` aparecen.

# COMMAND ----------

# 0a. Distribución de filas por pata en LHF
spark.sql(f"""
    SELECT filas_por_pata, COUNT(*) num_patas
    FROM (
        SELECT {_pk_orig}, COUNT(*) AS filas_por_pata
        FROM {_LHF_TMP} l
        GROUP BY {_pk_orig}
    )
    GROUP BY filas_por_pata
    ORDER BY filas_por_pata
""").display()

# COMMAND ----------

# 0b. Distribución de SettlementStatus por pata (solo patas con >1 fila)
spark.sql(f"""
    WITH cnt AS (
        SELECT {_pk_orig}, COUNT(*) AS filas_por_pata
        FROM {_LHF_TMP} l
        GROUP BY {_pk_orig}
    )
    SELECT cnt.filas_por_pata, l.SettlementStatus, COUNT(*) num_patas
    FROM cnt
    JOIN {_LHF_TMP} l
        ON cnt.Sistema = l.Sistema
       AND cnt.TicketId = l.TicketId
       AND cnt.ResultsId = l.ResultsId
       AND cnt.ResultsNr = l.ResultsNr
       AND cnt.BetLegtypesId = l.BetLegtypesId
    WHERE cnt.filas_por_pata > 1
    GROUP BY cnt.filas_por_pata, l.SettlementStatus
    ORDER BY cnt.filas_por_pata, l.SettlementStatus
""").display()

# COMMAND ----------

# 0c. Ejemplo: ticket con múltiples filas (muestra las distintas versiones)
spark.sql(f"""
    WITH multi AS (
        SELECT {_pk_orig}
        FROM {_LHF_TMP} l
        GROUP BY {_pk_orig}
        HAVING COUNT(*) > 1
        LIMIT 3
    )
    SELECT l.Sistema, l.TicketId, l.ResultsId, l.ResultsNr, l.BetLegtypesId,
           l.SettlementStatus, l.EndDate,
           l.ImporteApostadoAbierto, l.ImporteApostadoGanador,
           l.ImporteApostadoPerdedor, l.ImporteApostadoCancelado,
           l.ImportePremios, l.ImporteImpuestosFederales, l.ImporteImpuestosLocales
    FROM {_LHF_TMP} l
    JOIN multi m
        ON l.Sistema = m.Sistema AND l.TicketId = m.TicketId
       AND l.ResultsId = m.ResultsId AND l.ResultsNr = m.ResultsNr
       AND l.BetLegtypesId = m.BetLegtypesId
    ORDER BY l.TicketId, l.ResultsId, l.SettlementStatus
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0b️⃣ Deduplicación LHF → _TMP
# MAGIC
# MAGIC Nos quedamos con la fila más reciente por pata+hora usando
# MAGIC `ROW_NUMBER() OVER (PARTITION BY pata, EndDate ORDER BY SettlementStatus DESC)`.
# MAGIC
# MAGIC Cada EndDate representa una hora de transacción distinta. El destino ahora
# MAGIC tiene una fila por (pata, hora de transacción), así que deduplicamos por
# MAGIC (pata, EndDate) quedándonos con el SettlementStatus más alto.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {_TMP} AS
    SELECT * FROM (
        SELECT
            l.Sistema, l.TipoApuesta, l.TicketId, l.TicketCreationdate,
            l.EndDate, l.ResultsId, l.ResultsNr, l.BetLegtypesId,
            l.SettlementOdd, l.SettlementStatus, l.NumberOfLegCombinations,
            l.ImporteApostadoAbierto, l.ImporteApostadoGanador,
            l.ImporteApostadoPerdedor, l.ImporteApostadoCancelado,
            l.ImportePremios, l.ImporteImpuestosFederales,
            l.ImporteImpuestosLocales, l.IdProveedor,
            ROW_NUMBER() OVER (
                PARTITION BY {_pk_orig}
                ORDER BY l.SettlementStatus DESC
            ) AS rn
        FROM {_LHF_TMP} l
    )
    WHERE rn = 1
""")

_cnt_tmp = spark.sql(f"SELECT COUNT(*) c FROM {_TMP}").first().c
print(f"_TMP creada con {_cnt_tmp} filas (patas únicas LHF dedup)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Volumetría — ESPERADO (fuentes reales) vs destino

# COMMAND ----------

spark.sql(f"""
    WITH
    o  AS (SELECT COUNT(*) c FROM {_EXPECTED_TMP} e),
    d  AS (SELECT COUNT(*) c FROM {T_DEST} d WHERE d.src_system_id={SISTEMA} AND {_dest_date}),
    so AS (SELECT COUNT(*) c FROM {_EXPECTED_TMP} e
           WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} d WHERE {_join_exp} AND {_dest_date})),
    sd AS (SELECT COUNT(*) c FROM {T_DEST} d
           WHERE d.src_system_id={SISTEMA} AND {_dest_date}
             AND NOT EXISTS(SELECT 1 FROM {_EXPECTED_TMP} e WHERE {_join_exp}))
    SELECT '{LICENSE}' licencia, '{FI}' fi, '{FF}' ff,
           o.c orig_esperado, d.c dest,
           o.c - so.c match,
           so.c solo_orig, sd.c solo_dest,
           ROUND(so.c * 100.0 / NULLIF(o.c, 0), 2) AS pct_solo_orig,
           ROUND(sd.c * 100.0 / NULLIF(d.c, 0), 2) AS pct_solo_dest
    FROM o, d, so, sd
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1b️⃣ Volumetría temporal por año-mes

# COMMAND ----------

spark.sql(f"""
    WITH
    orig_ym AS (
        SELECT YEAR(e.transactions_local_creation_date) anno,
               MONTH(e.transactions_local_creation_date) mes,
               COUNT(*) cnt_orig
        FROM {_EXPECTED_TMP} e
        GROUP BY 1, 2
    ),
    dest_ym AS (
        SELECT YEAR(d.bet_ticket_creation_date) anno,
               MONTH(d.bet_ticket_creation_date) mes,
               COUNT(*) cnt_dest
        FROM {T_DEST} d
        WHERE d.src_system_id={SISTEMA} AND {_dest_date}
        GROUP BY 1, 2
    )
    SELECT COALESCE(o.anno, d.anno) anno,
           COALESCE(o.mes,  d.mes)  mes,
           COALESCE(o.cnt_orig, 0) cnt_orig,
           COALESCE(d.cnt_dest, 0) cnt_dest,
           COALESCE(o.cnt_orig, 0) - COALESCE(d.cnt_dest, 0) diff
    FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
    ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Sumatorios numéricos (7 campos)
# MAGIC
# MAGIC Compara los totales agregados entre ESPERADO (calculado desde fuentes reales) y destino.
# MAGIC Ambos usan la misma nomenclatura de campo porque ESPERADO se construye desde las mismas
# MAGIC tablas fuente que usa el ETL real.

# COMMAND ----------

spark.sql(f"""
    WITH
    orig AS (
        SELECT
            SUM(CAST(e.open_stakes       AS DECIMAL(38,6))) o1,
            SUM(CAST(e.won_stakes        AS DECIMAL(38,6))) o2,
            SUM(CAST(e.lost_stakes       AS DECIMAL(38,6))) o3,
            SUM(CAST(e.cancelled_stakes  AS DECIMAL(38,6))) o4,
            SUM(CAST(e.won_amount        AS DECIMAL(38,6))) o5,
            SUM(CAST(e.tax1_amount       AS DECIMAL(38,6))) o6,
            SUM(CAST(e.tax2_amount       AS DECIMAL(38,6))) o7
        FROM {_EXPECTED_TMP} e
    ),
    dest AS (
        SELECT
            SUM(CAST(d.open_stakes       AS DECIMAL(38,6))) d1,
            SUM(CAST(d.won_stakes        AS DECIMAL(38,6))) d2,
            SUM(CAST(d.lost_stakes       AS DECIMAL(38,6))) d3,
            SUM(CAST(d.cancelled_stakes  AS DECIMAL(38,6))) d4,
            SUM(CAST(d.won_amount        AS DECIMAL(38,6))) d5,
            SUM(CAST(d.tax1_amount       AS DECIMAL(38,6))) d6,
            SUM(CAST(d.tax2_amount       AS DECIMAL(38,6))) d7
        FROM {T_DEST} d
        WHERE d.src_system_id={SISTEMA} AND {_dest_date}
    )
    SELECT '{LICENSE}' lic, '{FI}' fi, '{FF}' ff,
           'open_stakes'      campo, 'open_stakes'      campo_dest, ROUND(o1,2) s_orig, ROUND(d1,2) s_dest, ROUND(o1-d1,2) diff FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','won_stakes',       'won_stakes',       ROUND(o2,2), ROUND(d2,2), ROUND(o2-d2,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','lost_stakes',      'lost_stakes',      ROUND(o3,2), ROUND(d3,2), ROUND(o3-d3,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','cancelled_stakes', 'cancelled_stakes', ROUND(o4,2), ROUND(d4,2), ROUND(o4-d4,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','won_amount',       'won_amount',       ROUND(o5,2), ROUND(d5,2), ROUND(o5-d5,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','tax1_amount',      'tax1_amount',      ROUND(o6,2), ROUND(d6,2), ROUND(o6-d6,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','tax2_amount',      'tax2_amount',      ROUND(o7,2), ROUND(d7,2), ROUND(o7-d7,2) FROM orig,dest
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b️⃣ Muestras por campo con descuadre numérico
# MAGIC
# MAGIC Pon en `CAMPO_ORIG` / `CAMPO_DEST` el par con descuadre y lanza.

# COMMAND ----------

CAMPO_ORIG = "open_stakes"
CAMPO_DEST = "open_stakes"

spark.sql(f"""
    SELECT e.bet_ticket_id, e.results_id,
           e.cod_results, e.cod_bet_leg_types,
           e.bet_ticket_type_id, e.transactions_local_creation_date,
           CAST(e.{CAMPO_ORIG} AS DECIMAL(38,6)) val_origen,
           CAST(d.{CAMPO_DEST} AS DECIMAL(38,6)) val_destino,
           ROUND(CAST(e.{CAMPO_ORIG} AS DECIMAL(38,6))
                 - CAST(d.{CAMPO_DEST} AS DECIMAL(38,6)), 6) diferencia
    FROM {_EXPECTED_TMP} e
    INNER JOIN {T_DEST} d ON {_join_exp}
    WHERE {_dest_date}
      AND (
          CAST(e.{CAMPO_ORIG} AS DECIMAL(38,6)) != CAST(d.{CAMPO_DEST} AS DECIMAL(38,6))
          OR (e.{CAMPO_ORIG} IS NOT NULL AND d.{CAMPO_DEST} IS NULL)
          OR (e.{CAMPO_ORIG} IS NULL     AND d.{CAMPO_DEST} IS NOT NULL)
      )
    ORDER BY diferencia DESC NULLS LAST
    LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ PKs duplicadas en ESPERADO y destino

# COMMAND ----------

spark.sql(f"""
    WITH do AS (
        SELECT COUNT(1) c FROM (
            SELECT {_pk_exp}
            FROM {_EXPECTED_TMP} e
            GROUP BY {_pk_exp}
            HAVING COUNT(1) > 1
        )
    ),
    dd AS (
        SELECT COUNT(1) c FROM (
            SELECT {_pk_dest}
            FROM {T_DEST} d
            WHERE d.src_system_id={SISTEMA} AND {_dest_date}
            GROUP BY {_pk_dest}
            HAVING COUNT(1) > 1
        )
    )
    SELECT '{LICENSE}' lic, '{FI}' fi, '{FF}' ff,
           do.c dup_orig, dd.c dup_dest,
           ROUND(do.c * 100.0 / NULLIF((SELECT COUNT(*) FROM {_EXPECTED_TMP} e), 0), 2) AS pct_dup_orig,
           ROUND(dd.c * 100.0 / NULLIF((SELECT COUNT(*) FROM {T_DEST} d WHERE d.src_system_id={SISTEMA} AND {_dest_date}), 0), 2) AS pct_dup_dest
    FROM do, dd
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Solo en origen — patas en ESPERADO pero no en destino

# COMMAND ----------

# 4a. Muestras (20 filas)
spark.sql(f"""
    SELECT e.bet_ticket_id, e.results_id,
           e.cod_results, e.cod_bet_leg_types,
           e.bet_ticket_type_id,
           e.open_stakes, e.won_amount,
           e.transactions_local_creation_date
    FROM {_EXPECTED_TMP} e
    WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} d WHERE {_join_exp} AND {_dest_date})
    LIMIT 20
""").display()

# COMMAND ----------

# 4b. Solo en origen agrupado por TicketId (top 20 tickets con más patas perdidas)
spark.sql(f"""
    WITH solo_orig AS (
        SELECT e.bet_ticket_id,
               COUNT(*) patas_perdidas,
               MIN(e.transactions_local_creation_date) min_fecha,
               MAX(e.transactions_local_creation_date) max_fecha
        FROM {_EXPECTED_TMP} e
        WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} d WHERE {_join_exp} AND {_dest_date})
        GROUP BY e.bet_ticket_id
    ),
    totals AS (
        SELECT COUNT(DISTINCT e.bet_ticket_id) AS total_tickets
        FROM {_EXPECTED_TMP} e
    )
    SELECT bet_ticket_id, patas_perdidas, min_fecha, max_fecha,
           ROUND(COUNT(*) OVER () * 100.0 / NULLIF((SELECT total_tickets FROM totals), 0), 2) AS pct_tickets_afectados
    FROM solo_orig
    ORDER BY patas_perdidas DESC
    LIMIT 20
""").display()

# COMMAND ----------

# 4c. Resumen solo en origen: total tickets afectados
spark.sql(f"""
    WITH solo_orig AS (
        SELECT DISTINCT e.bet_ticket_id
        FROM {_EXPECTED_TMP} e
        WHERE NOT EXISTS(SELECT 1 FROM {T_DEST} d WHERE {_join_exp} AND {_dest_date})
    ),
    totals AS (
        SELECT COUNT(DISTINCT e.bet_ticket_id) AS total_tickets
        FROM {_EXPECTED_TMP} e
    )
    SELECT COUNT(*) AS tickets_solo_orig,
           (SELECT total_tickets FROM totals) AS total_tickets_orig,
           ROUND(COUNT(*) * 100.0 / NULLIF((SELECT total_tickets FROM totals), 0), 2) AS pct_afectados
    FROM solo_orig
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5️⃣ Solo en destino — patas en destino pero no en ESPERADO

# COMMAND ----------

# 5a. Muestras (20 filas)
spark.sql(f"""
    SELECT d.bet_ticket_id, d.results_id, d.cod_results, d.cod_bet_leg_types,
           d.settlement_status, d.open_stakes, d.won_amount,
           d.bet_ticket_creation_date
    FROM {T_DEST} d
    WHERE d.src_system_id={SISTEMA} AND {_dest_date}
      AND NOT EXISTS(SELECT 1 FROM {_EXPECTED_TMP} e WHERE {_join_exp})
    LIMIT 20
""").display()

# COMMAND ----------

# 5b. Solo en destino agrupado por TicketId (top 20)
spark.sql(f"""
    WITH solo_dest AS (
        SELECT d.bet_ticket_id,
               COUNT(*) patas_solo_dest,
               MIN(d.bet_ticket_creation_date) min_fecha,
               MAX(d.bet_ticket_creation_date) max_fecha
        FROM {T_DEST} d
        WHERE d.src_system_id={SISTEMA} AND {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_EXPECTED_TMP} e WHERE {_join_exp})
        GROUP BY d.bet_ticket_id
    ),
    totals AS (
        SELECT COUNT(DISTINCT d.bet_ticket_id) AS total_tickets
        FROM {T_DEST} d
        WHERE d.src_system_id={SISTEMA} AND {_dest_date}
    )
    SELECT bet_ticket_id, patas_solo_dest, min_fecha, max_fecha,
           ROUND(COUNT(*) OVER () * 100.0 / NULLIF((SELECT total_tickets FROM totals), 0), 2) AS pct_tickets_afectados
    FROM solo_dest
    ORDER BY patas_solo_dest DESC
    LIMIT 20
""").display()

# COMMAND ----------

# 5c. Resumen solo en destino: total tickets afectados
spark.sql(f"""
    WITH solo_dest AS (
        SELECT DISTINCT d.bet_ticket_id
        FROM {T_DEST} d
        WHERE d.src_system_id={SISTEMA} AND {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_EXPECTED_TMP} e WHERE {_join_exp})
    ),
    totals AS (
        SELECT COUNT(DISTINCT d.bet_ticket_id) AS total_tickets
        FROM {T_DEST} d
        WHERE d.src_system_id={SISTEMA} AND {_dest_date}
    )
    SELECT COUNT(*) AS tickets_solo_dest,
           (SELECT total_tickets FROM totals) AS total_tickets_dest,
           ROUND(COUNT(*) * 100.0 / NULLIF((SELECT total_tickets FROM totals), 0), 2) AS pct_afectados
    FROM solo_dest
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6️⃣ Validación distribución condicional (equitativa / proporcional)
# MAGIC
# MAGIC El ETL distribuye importes de `bgt_sports_bet_transactions` entre patas:
# MAGIC - Tipos 1,3 (Sencilla/Acumulada): `importe / COUNT(*)` (equitativo)
# MAGIC - Tipos 2,4 (Multiselección/Multiple): `importe * (multiplicador / SUM(multiplicador))` (proporcional)
# MAGIC
# MAGIC Validamos que `SUM(campo) GROUP BY bet_ticket_id` en `leg_transactions` = `SUM(campo)` en `transactions`.
# MAGIC
# MAGIC **Notas de signo:** El ETL niega `won_amount` y `bonus_amount` al agregar (`* -1`).

# COMMAND ----------

# 6a. Comparación por ticket: SUM en leg_transactions vs SUM en transactions
spark.sql(f"""
    WITH leg_agg AS (
        SELECT
            bet_ticket_id,
            SUM(CAST(open_stakes       AS DECIMAL(38,6)))  AS leg_open_stakes,
            SUM(CAST(won_stakes        AS DECIMAL(38,6)))  AS leg_won_stakes,
            SUM(CAST(lost_stakes       AS DECIMAL(38,6)))  AS leg_lost_stakes,
            SUM(CAST(cancelled_stakes  AS DECIMAL(38,6)))  AS leg_cancelled_stakes,
            SUM(CAST(won_amount        AS DECIMAL(38,6)))  AS leg_won_amount,
            SUM(CAST(bonus_amount      AS DECIMAL(38,6)))  AS leg_bonus_amount,
            SUM(CAST(cancelled_amount  AS DECIMAL(38,6)))  AS leg_cancelled_amount,
            SUM(CAST(tax1_amount       AS DECIMAL(38,6)))  AS leg_tax1_amount,
            SUM(CAST(tax2_amount       AS DECIMAL(38,6)))  AS leg_tax2_amount,
            COUNT(*) AS num_legs
        FROM {T_DEST} d
        WHERE d.src_system_id = {SISTEMA} AND {_dest_date}
        GROUP BY d.bet_ticket_id
    ),
    tx_agg AS (
        SELECT
            bet_ticket_id,
            SUM(CAST(open_stakes       AS DECIMAL(38,6)))  AS tx_open_stakes,
            SUM(CAST(won_stakes        AS DECIMAL(38,6)))  AS tx_won_stakes,
            SUM(CAST(lost_stakes       AS DECIMAL(38,6)))  AS tx_lost_stakes,
            SUM(CAST(cancelled_stakes  AS DECIMAL(38,6)))  AS tx_cancelled_stakes,
            SUM(CAST(won_amount        AS DECIMAL(38,6))) * -1 AS tx_won_amount,
            SUM(CAST(bonus_amount      AS DECIMAL(38,6))) * -1 AS tx_bonus_amount,
            SUM(CAST(cancelled_amount  AS DECIMAL(38,6)))  AS tx_cancelled_amount,
            SUM(CAST(tax1_amount       AS DECIMAL(38,6)))  AS tx_tax1_amount,
            SUM(CAST(tax2_amount       AS DECIMAL(38,6)))  AS tx_tax2_amount
        FROM {T_TRANSACTIONS}
        WHERE src_system_id = {SISTEMA}
          AND transactions_local_creation_date >= CAST('{FI}' AS TIMESTAMP)
          AND transactions_local_creation_date <  CAST('{FF}' AS TIMESTAMP)
        GROUP BY bet_ticket_id
    )
    SELECT
        COALESCE(l.bet_ticket_id, t.bet_ticket_id) AS bet_ticket_id,
        l.num_legs,
        ROUND(l.leg_open_stakes, 2)      AS leg_open_stakes,
        ROUND(t.tx_open_stakes, 2)       AS tx_open_stakes,
        ROUND(l.leg_open_stakes - t.tx_open_stakes, 2)       AS diff_open_stakes,
        ROUND(l.leg_won_stakes, 2)       AS leg_won_stakes,
        ROUND(t.tx_won_stakes, 2)        AS tx_won_stakes,
        ROUND(l.leg_won_stakes - t.tx_won_stakes, 2)        AS diff_won_stakes,
        ROUND(l.leg_lost_stakes, 2)      AS leg_lost_stakes,
        ROUND(t.tx_lost_stakes, 2)       AS tx_lost_stakes,
        ROUND(l.leg_lost_stakes - t.tx_lost_stakes, 2)      AS diff_lost_stakes,
        ROUND(l.leg_won_amount, 2)       AS leg_won_amount,
        ROUND(t.tx_won_amount, 2)        AS tx_won_amount,
        ROUND(l.leg_won_amount - t.tx_won_amount, 2)        AS diff_won_amount,
        ROUND(l.leg_bonus_amount, 2)     AS leg_bonus_amount,
        ROUND(t.tx_bonus_amount, 2)      AS tx_bonus_amount,
        ROUND(l.leg_bonus_amount - t.tx_bonus_amount, 2)    AS diff_bonus_amount,
        ROUND(l.leg_tax1_amount, 2)      AS leg_tax1_amount,
        ROUND(t.tx_tax1_amount, 2)       AS tx_tax1_amount,
        ROUND(l.leg_tax1_amount - t.tx_tax1_amount, 2)      AS diff_tax1_amount,
        ROUND(l.leg_tax2_amount, 2)      AS leg_tax2_amount,
        ROUND(t.tx_tax2_amount, 2)       AS tx_tax2_amount,
        ROUND(l.leg_tax2_amount - t.tx_tax2_amount, 2)      AS diff_tax2_amount
    FROM leg_agg l
    FULL OUTER JOIN tx_agg t ON l.bet_ticket_id = t.bet_ticket_id
    WHERE
        ABS(COALESCE(l.leg_open_stakes, 0) - COALESCE(t.tx_open_stakes, 0)) > 0.01
        OR ABS(COALESCE(l.leg_won_stakes, 0) - COALESCE(t.tx_won_stakes, 0)) > 0.01
        OR ABS(COALESCE(l.leg_lost_stakes, 0) - COALESCE(t.tx_lost_stakes, 0)) > 0.01
        OR ABS(COALESCE(l.leg_won_amount, 0) - COALESCE(t.tx_won_amount, 0)) > 0.01
        OR ABS(COALESCE(l.leg_bonus_amount, 0) - COALESCE(t.tx_bonus_amount, 0)) > 0.01
        OR ABS(COALESCE(l.leg_tax1_amount, 0) - COALESCE(t.tx_tax1_amount, 0)) > 0.01
        OR ABS(COALESCE(l.leg_tax2_amount, 0) - COALESCE(t.tx_tax2_amount, 0)) > 0.01
        OR l.bet_ticket_id IS NULL
        OR t.bet_ticket_id IS NULL
    ORDER BY bet_ticket_id
    LIMIT 50
""").display()

# COMMAND ----------

# 6b. Resumen: cuántos tickets cuadran vs no cuadran
spark.sql(f"""
    WITH leg_agg AS (
        SELECT
            bet_ticket_id,
            SUM(CAST(open_stakes      AS DECIMAL(38,6))) AS leg_open_stakes,
            SUM(CAST(won_stakes       AS DECIMAL(38,6))) AS leg_won_stakes,
            SUM(CAST(lost_stakes      AS DECIMAL(38,6))) AS leg_lost_stakes,
            SUM(CAST(won_amount       AS DECIMAL(38,6))) AS leg_won_amount,
            SUM(CAST(bonus_amount     AS DECIMAL(38,6))) AS leg_bonus_amount,
            SUM(CAST(tax1_amount      AS DECIMAL(38,6))) AS leg_tax1_amount,
            SUM(CAST(tax2_amount      AS DECIMAL(38,6))) AS leg_tax2_amount
        FROM {T_DEST} d
        WHERE d.src_system_id = {SISTEMA} AND {_dest_date}
        GROUP BY d.bet_ticket_id
    ),
    tx_agg AS (
        SELECT
            bet_ticket_id,
            SUM(CAST(open_stakes      AS DECIMAL(38,6))) AS tx_open_stakes,
            SUM(CAST(won_stakes       AS DECIMAL(38,6))) AS tx_won_stakes,
            SUM(CAST(lost_stakes      AS DECIMAL(38,6))) AS tx_lost_stakes,
            SUM(CAST(won_amount       AS DECIMAL(38,6))) * -1 AS tx_won_amount,
            SUM(CAST(bonus_amount     AS DECIMAL(38,6))) * -1 AS tx_bonus_amount,
            SUM(CAST(tax1_amount      AS DECIMAL(38,6))) AS tx_tax1_amount,
            SUM(CAST(tax2_amount      AS DECIMAL(38,6))) AS tx_tax2_amount
        FROM {T_TRANSACTIONS}
        WHERE src_system_id = {SISTEMA}
          AND transactions_local_creation_date >= CAST('{FI}' AS TIMESTAMP)
          AND transactions_local_creation_date <  CAST('{FF}' AS TIMESTAMP)
        GROUP BY bet_ticket_id
    ),
    diffs AS (
        SELECT
            COALESCE(l.bet_ticket_id, t.bet_ticket_id) AS bet_ticket_id,
            CASE
                WHEN l.bet_ticket_id IS NULL THEN 'solo_transactions'
                WHEN t.bet_ticket_id IS NULL THEN 'solo_leg_transactions'
                WHEN ABS(l.leg_open_stakes - t.tx_open_stakes) > 0.01 THEN 'diff_open_stakes'
                WHEN ABS(l.leg_won_stakes  - t.tx_won_stakes)  > 0.01 THEN 'diff_won_stakes'
                WHEN ABS(l.leg_lost_stakes - t.tx_lost_stakes) > 0.01 THEN 'diff_lost_stakes'
                WHEN ABS(l.leg_won_amount  - t.tx_won_amount)  > 0.01 THEN 'diff_won_amount'
                WHEN ABS(l.leg_bonus_amount - t.tx_bonus_amount) > 0.01 THEN 'diff_bonus_amount'
                WHEN ABS(l.leg_tax1_amount - t.tx_tax1_amount) > 0.01 THEN 'diff_tax1_amount'
                WHEN ABS(l.leg_tax2_amount - t.tx_tax2_amount) > 0.01 THEN 'diff_tax2_amount'
                ELSE 'ok'
            END AS estado
        FROM leg_agg l
        FULL OUTER JOIN tx_agg t ON l.bet_ticket_id = t.bet_ticket_id
    )
    SELECT estado, COUNT(*) num_tickets,
           ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct_tickets
    FROM diffs
    GROUP BY estado
    ORDER BY num_tickets DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6c. Descuadres por tipo de ticket (`bet_ticket_type_id`)
# MAGIC
# MAGIC Rompe los descuadres por tipo de ticket para acotar el problema:
# MAGIC - **1** = Sencilla (equitativo)
# MAGIC - **2** = Multiselección (proporcional)
# MAGIC - **3** = Acumulada (equitativo)
# MAGIC - **4** = Multiple (proporcional)
# MAGIC
# MAGIC Usa `bet_ticket_type_id` del destino (lo calcula el ETL en Vista 2).

# COMMAND ----------

spark.sql(f"""
    WITH leg_agg AS (
        SELECT
            d.bet_ticket_id,
            MAX(d.bet_ticket_type_id) AS bet_ticket_type_id,
            SUM(CAST(d.open_stakes      AS DECIMAL(38,6))) AS leg_open_stakes,
            SUM(CAST(d.won_stakes       AS DECIMAL(38,6))) AS leg_won_stakes,
            SUM(CAST(d.lost_stakes      AS DECIMAL(38,6))) AS leg_lost_stakes,
            SUM(CAST(d.won_amount       AS DECIMAL(38,6))) AS leg_won_amount,
            SUM(CAST(d.bonus_amount     AS DECIMAL(38,6))) AS leg_bonus_amount,
            SUM(CAST(d.tax1_amount      AS DECIMAL(38,6))) AS leg_tax1_amount,
            SUM(CAST(d.tax2_amount      AS DECIMAL(38,6))) AS leg_tax2_amount
        FROM {T_DEST} d
        WHERE d.src_system_id = {SISTEMA} AND {_dest_date}
        GROUP BY d.bet_ticket_id
    ),
    tx_agg AS (
        SELECT
            bet_ticket_id,
            SUM(CAST(open_stakes      AS DECIMAL(38,6))) AS tx_open_stakes,
            SUM(CAST(won_stakes       AS DECIMAL(38,6))) AS tx_won_stakes,
            SUM(CAST(lost_stakes      AS DECIMAL(38,6))) AS tx_lost_stakes,
            SUM(CAST(won_amount       AS DECIMAL(38,6))) * -1 AS tx_won_amount,
            SUM(CAST(bonus_amount     AS DECIMAL(38,6))) * -1 AS tx_bonus_amount,
            SUM(CAST(tax1_amount      AS DECIMAL(38,6))) AS tx_tax1_amount,
            SUM(CAST(tax2_amount      AS DECIMAL(38,6))) AS tx_tax2_amount
        FROM {T_TRANSACTIONS}
        WHERE src_system_id = {SISTEMA}
          AND transactions_local_creation_date >= CAST('{FI}' AS TIMESTAMP)
          AND transactions_local_creation_date <  CAST('{FF}' AS TIMESTAMP)
        GROUP BY bet_ticket_id
    ),
    diffs AS (
        SELECT
            COALESCE(l.bet_ticket_id, t.bet_ticket_id) AS bet_ticket_id,
            COALESCE(l.bet_ticket_type_id, 0) AS bet_ticket_type_id,
            CASE
                WHEN l.bet_ticket_id IS NULL THEN 'solo_transactions'
                WHEN t.bet_ticket_id IS NULL THEN 'solo_leg_transactions'
                WHEN ABS(l.leg_open_stakes - t.tx_open_stakes) > 0.01 THEN 'diff_open_stakes'
                WHEN ABS(l.leg_won_stakes  - t.tx_won_stakes)  > 0.01 THEN 'diff_won_stakes'
                WHEN ABS(l.leg_lost_stakes - t.tx_lost_stakes) > 0.01 THEN 'diff_lost_stakes'
                WHEN ABS(l.leg_won_amount  - t.tx_won_amount)  > 0.01 THEN 'diff_won_amount'
                WHEN ABS(l.leg_bonus_amount - t.tx_bonus_amount) > 0.01 THEN 'diff_bonus_amount'
                WHEN ABS(l.leg_tax1_amount - t.tx_tax1_amount) > 0.01 THEN 'diff_tax1_amount'
                WHEN ABS(l.leg_tax2_amount - t.tx_tax2_amount) > 0.01 THEN 'diff_tax2_amount'
                ELSE 'ok'
            END AS estado
        FROM leg_agg l
        FULL OUTER JOIN tx_agg t ON l.bet_ticket_id = t.bet_ticket_id
    )
    SELECT
        CASE bet_ticket_type_id
            WHEN 1 THEN '1-Sencilla'
            WHEN 2 THEN '2-Multiselección'
            WHEN 3 THEN '3-Acumulada'
            WHEN 4 THEN '4-Multiple'
            ELSE '0-Desconocido'
        END AS tipo_ticket,
        estado,
        COUNT(*) AS num_tickets,
        ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (PARTITION BY bet_ticket_type_id), 0), 2) AS pct_por_tipo,
        ROUND(COUNT(*) * 100.0 / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct_total
    FROM diffs
    GROUP BY bet_ticket_type_id, estado
    ORDER BY bet_ticket_type_id, num_tickets DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7️⃣ Validación tablas de discrepancia
# MAGIC
# MAGIC El ETL genera dos tablas de control:
# MAGIC - **summary** (`bgt_discrepancy_tickets_summary_{LICENSE}`): métricas agregadas (append)
# MAGIC - **detail** (`bgt_discrepancy_tickets_detail_{LICENSE}`): tickets con transacciones pero sin patas (merge)

# COMMAND ----------

# 7a. Tabla summary — últimos registros
spark.sql(f"""
    SELECT day_hour,
           header_leg_ticket_number,
           transaction_ticket_number,
           transaction_ticket_without_leg_number,
           insert_date
    FROM {T_DISC_SUMMARY}
    WHERE insert_date IS NOT NULL
    ORDER BY day_hour DESC
    LIMIT 10
""").display()

# COMMAND ----------

# 7b. Tabla detail — registros de tickets sin pata
spark.sql(f"""
    SELECT transactions_local_creation_date,
           bet_ticket_id, src_system_id,
           start_date, end_date,
           insert_date, update_date
    FROM {T_DISC_DETAIL}
    WHERE src_system_id = {SISTEMA}
    ORDER BY transactions_local_creation_date DESC
    LIMIT 20
""").display()

# COMMAND ----------

# 7c. Validación cruzada: tickets en detail deben estar en transacciones pero NO en leg_tickets
spark.sql(f"""
    WITH detail_tickets AS (
        SELECT DISTINCT bet_ticket_id
        FROM {T_DISC_DETAIL}
        WHERE src_system_id = {SISTEMA}
    ),
    in_transactions AS (
        SELECT DISTINCT t.bet_ticket_id
        FROM {T_TRANSACTIONS} t
        WHERE t.src_system_id = {SISTEMA}
          AND t.bet_ticket_id IN (SELECT bet_ticket_id FROM detail_tickets)
    ),
    in_leg_tickets AS (
        SELECT DISTINCT lt.bet_ticket_id
        FROM {T_LEG_TICKETS} lt
        WHERE lt.src_system_id = {SISTEMA}
          AND lt.bet_ticket_id IN (SELECT bet_ticket_id FROM detail_tickets)
    )
    SELECT
        (SELECT COUNT(*) FROM detail_tickets) AS total_detail,
        (SELECT COUNT(*) FROM in_transactions) AS en_transactions,
        (SELECT COUNT(*) FROM in_leg_tickets) AS en_leg_tickets_no_deberia
""").display()

# COMMAND ----------

# 7d. Validación: comparar métricas del ETL con cálculo independiente
spark.sql(f"""
    WITH tx_tickets AS (
        SELECT DISTINCT bet_ticket_id
        FROM {T_TRANSACTIONS}
        WHERE src_system_id = {SISTEMA}
          AND transactions_local_creation_date >= CAST('{FI}' AS TIMESTAMP)
          AND transactions_local_creation_date <  CAST('{FF}' AS TIMESTAMP)
    ),
    leg_tickets AS (
        SELECT DISTINCT bet_ticket_id
        FROM {T_LEG_TICKETS}
        WHERE src_system_id = {SISTEMA}
    ),
    joined AS (
        SELECT
            t.bet_ticket_id AS tx_ticket,
            l.bet_ticket_id AS leg_ticket
        FROM tx_tickets t
        FULL OUTER JOIN leg_tickets l ON t.bet_ticket_id = l.bet_ticket_id
    )
    SELECT
        COUNT(joined.tx_ticket) AS total_transaction_tickets,
        COUNT(joined.leg_ticket) AS total_header_leg_tickets,
        COUNT(CASE WHEN joined.tx_ticket IS NOT NULL AND joined.leg_ticket IS NOT NULL THEN 1 END) AS total_tickets_with_leg,
        COUNT(CASE WHEN joined.tx_ticket IS NOT NULL AND joined.leg_ticket IS NULL     THEN 1 END) AS total_tickets_without_leg,
        ROUND(COUNT(CASE WHEN joined.tx_ticket IS NOT NULL AND joined.leg_ticket IS NULL THEN 1 END) * 100.0
              / NULLIF(COUNT(joined.tx_ticket), 0), 2) AS pct_without_leg
    FROM joined
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8️⃣ Inspección tablas temporales ETL
# MAGIC
# MAGIC Las tablas auxiliares del ETL quedan disponibles tras una ejecución:
# MAGIC - `aux_..._transacciones_agregadas` — agregación de transactions por ticket+hora
# MAGIC - `aux_..._transacciones_pata_result` — join con leg_tickets + distribución condicional
# MAGIC - `aux_..._tickets_descuadres` — tickets sin patas
# MAGIC - `aux_..._metricas_control` — métricas de control

# COMMAND ----------

# 8a. transacciones_agregadas — muestra y conteo
spark.sql(f"""
    SELECT bet_ticket_id, src_system_id,
           transactions_local_creation_date,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, bonus_amount, cancelled_amount,
           tax1_amount, tax2_amount,
           max_transaction_date
    FROM {T_ETL_PREFIX}_transacciones_agregadas
    LIMIT 20
""").display()

# COMMAND ----------

# 8b. transacciones_pata_result — muestra y conteo
spark.sql(f"""
    SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
           number_of_leg_combinations,
           open_stakes, won_stakes, lost_stakes, cancelled_stakes,
           won_amount, tax1_amount, tax2_amount
    FROM {T_ETL_PREFIX}_transacciones_pata_result
    LIMIT 20
""").display()

# COMMAND ----------

# 8c. tickets_descuadres — tickets con transacciones pero sin patas
spark.sql(f"""
    SELECT ticket_without_leg, src_system_id,
           transactions_local_creation_date,
           max_transaction_date
    FROM {T_ETL_PREFIX}_tickets_descuadres
    LIMIT 20
""").display()

# COMMAND ----------

# 8d. metricas_control — métricas de la última ejecución
spark.sql(f"""
    SELECT day_hour,
           total_transaction_tickets,
           total_header_leg_tickets,
           total_tickets_without_leg,
           total_tickets_with_leg
    FROM {T_ETL_PREFIX}_metricas_control
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9️⃣ Trazabilidad por ticket — LHF → transactions → leg_tickets → ETL → dest
# MAGIC
# MAGIC Pon un `TRACE_TICKET_ID` y sigue sus datos por todo el pipeline.

# COMMAND ----------

TRACE_TICKET_ID = 0  # ej: 62085846

if TRACE_TICKET_ID == 0:
    print("Pon un TRACE_TICKET_ID válido para ver la trazabilidad")
else:
    print(f"Trazando ticket {TRACE_TICKET_ID}...")

# COMMAND ----------

# 9a. LHF — todas las filas del ticket (antes de dedup)
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT Sistema, TicketId, ResultsId, ResultsNr, BetLegtypesId,
               SettlementStatus, EndDate, TipoApuesta,
               ImporteApostadoAbierto, ImporteApostadoGanador,
               ImporteApostadoPerdedor, ImporteApostadoCancelado,
               ImportePremios, ImporteImpuestosFederales, ImporteImpuestosLocales
        FROM {_LHF_TMP}
        WHERE TicketId = {TRACE_TICKET_ID}
        ORDER BY ResultsId, SettlementStatus
    """).display()

# COMMAND ----------

# 9b. LHF dedup (_TMP) — estado final por pata
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT Sistema, TicketId, ResultsId, ResultsNr, BetLegtypesId,
               SettlementStatus, EndDate,
               ImporteApostadoAbierto, ImporteApostadoGanador,
               ImporteApostadoPerdedor, ImporteApostadoCancelado,
               ImportePremios, ImporteImpuestosFederales, ImporteImpuestosLocales
        FROM {_TMP}
        WHERE Sistema = '{SISTEMA}' AND TicketId = {TRACE_TICKET_ID}
        ORDER BY ResultsId, BetLegtypesId
    """).display()

# COMMAND ----------

# 9c. bgt_sports_bet_transactions — importes originales por transacción
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT transactions_id, src_system_id, bet_ticket_id,
               transactions_local_creation_date,
               product_cd, subproduct_cd,
               open_stakes, won_stakes, lost_stakes, cancelled_stakes,
               won_amount, bonus_amount, cancelled_amount,
               tax1_amount, tax2_amount
        FROM {T_TRANSACTIONS}
        WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TRACE_TICKET_ID}
        ORDER BY transactions_id
    """).display()

# COMMAND ----------

# 9d. bgt_sports_bet_leg_tickets — patas del ticket
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT src_system_id, bet_ticket_id, results_id, cod_results,
               cod_bet_leg_types, initial_multiplier, settlement_multiplier,
               settlement_status, cod_product, cod_subproduct,
               bet_ticket_creation_date
        FROM {T_LEG_TICKETS}
        WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TRACE_TICKET_ID}
        ORDER BY results_id, cod_bet_leg_types
    """).display()

# COMMAND ----------

# 9e. ETL: transacciones_agregadas — agregación por ticket+hora
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT bet_ticket_id, src_system_id,
               transactions_local_creation_date,
               open_stakes, won_stakes, lost_stakes, cancelled_stakes,
               won_amount, bonus_amount, cancelled_amount,
               tax1_amount, tax2_amount,
               max_transaction_date
        FROM {T_ETL_PREFIX}_transacciones_agregadas
        WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TRACE_TICKET_ID}
        ORDER BY transactions_local_creation_date
    """).display()

# COMMAND ----------

# 9f. ETL: transacciones_pata_result — distribución condicional por pata
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
               bet_ticket_type_id, number_of_leg_combinations,
               transactions_local_creation_date,
               open_stakes, won_stakes, lost_stakes, cancelled_stakes,
               won_amount, bonus_amount, cancelled_amount,
               tax1_amount, tax2_amount
        FROM {T_ETL_PREFIX}_transacciones_pata_result
        WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TRACE_TICKET_ID}
        ORDER BY transactions_local_creation_date, results_id, cod_bet_leg_types
    """).display()

# COMMAND ----------

# 9g. Destino — leg_transactions final
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        SELECT src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
               bet_ticket_type_id, number_of_leg_combinations,
               transactions_local_creation_date,
               open_stakes, won_stakes, lost_stakes, cancelled_stakes,
               won_amount, bonus_amount, cancelled_amount,
               tax1_amount, tax2_amount,
               settlement_status, bet_ticket_creation_date
        FROM {T_DEST}
        WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TRACE_TICKET_ID}
        ORDER BY transactions_local_creation_date, results_id, cod_bet_leg_types
    """).display()

# COMMAND ----------

# 9h. Master trace — side-by-side: LHF dedup vs destino
if TRACE_TICKET_ID != 0:
    spark.sql(f"""
        WITH lhf AS (
            SELECT
                TicketId, ResultsId, ResultsNr, BetLegtypesId,
                EndDate, SettlementStatus,
                CAST(ImporteApostadoAbierto     AS DECIMAL(38,6)) AS lhf_open_stakes,
                CAST(ImporteApostadoGanador     AS DECIMAL(38,6)) AS lhf_won_stakes,
                CAST(ImporteApostadoPerdedor    AS DECIMAL(38,6)) AS lhf_lost_stakes,
                CAST(ImporteApostadoCancelado   AS DECIMAL(38,6)) AS lhf_cancelled_stakes,
                CAST(ImportePremios             AS DECIMAL(38,6)) AS lhf_won_amount,
                CAST(ImporteImpuestosFederales  AS DECIMAL(38,6)) AS lhf_tax1_amount,
                CAST(ImporteImpuestosLocales    AS DECIMAL(38,6)) AS lhf_tax2_amount
            FROM {_TMP}
            WHERE Sistema = '{SISTEMA}' AND TicketId = {TRACE_TICKET_ID}
        ),
        dest AS (
            SELECT
                bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
                transactions_local_creation_date, settlement_status,
                CAST(open_stakes      AS DECIMAL(38,6)) AS dest_open_stakes,
                CAST(won_stakes       AS DECIMAL(38,6)) AS dest_won_stakes,
                CAST(lost_stakes      AS DECIMAL(38,6)) AS dest_lost_stakes,
                CAST(cancelled_stakes AS DECIMAL(38,6)) AS dest_cancelled_stakes,
                CAST(won_amount       AS DECIMAL(38,6)) AS dest_won_amount,
                CAST(tax1_amount      AS DECIMAL(38,6)) AS dest_tax1_amount,
                CAST(tax2_amount      AS DECIMAL(38,6)) AS dest_tax2_amount
            FROM {T_DEST}
            WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TRACE_TICKET_ID}
        )
        SELECT
            COALESCE(l.TicketId, d.bet_ticket_id)     AS bet_ticket_id,
            COALESCE(l.ResultsId, d.results_id)       AS results_id,
            COALESCE(l.ResultsNr, d.cod_results)      AS cod_results,
            COALESCE(l.BetLegtypesId, d.cod_bet_leg_types) AS cod_bet_leg_types,
            COALESCE(l.EndDate, d.transactions_local_creation_date) AS transaction_date,
            l.SettlementStatus AS lhf_status,
            d.settlement_status AS dest_status,
            l.lhf_open_stakes,      d.dest_open_stakes,
            ROUND(l.lhf_open_stakes - d.dest_open_stakes, 6)      AS diff_open_stakes,
            l.lhf_won_stakes,       d.dest_won_stakes,
            ROUND(l.lhf_won_stakes - d.dest_won_stakes, 6)        AS diff_won_stakes,
            l.lhf_lost_stakes,      d.dest_lost_stakes,
            ROUND(l.lhf_lost_stakes - d.dest_lost_stakes, 6)      AS diff_lost_stakes,
            l.lhf_cancelled_stakes, d.dest_cancelled_stakes,
            ROUND(l.lhf_cancelled_stakes - d.dest_cancelled_stakes, 6) AS diff_cancelled_stakes,
            l.lhf_won_amount,       d.dest_won_amount,
            ROUND(l.lhf_won_amount - d.dest_won_amount, 6)        AS diff_won_amount,
            l.lhf_tax1_amount,      d.dest_tax1_amount,
            ROUND(l.lhf_tax1_amount - d.dest_tax1_amount, 6)      AS diff_tax1_amount,
            l.lhf_tax2_amount,      d.dest_tax2_amount,
            ROUND(l.lhf_tax2_amount - d.dest_tax2_amount, 6)      AS diff_tax2_amount
        FROM lhf l
        FULL OUTER JOIN dest d
            ON l.TicketId = d.bet_ticket_id
           AND l.ResultsId = d.results_id
           AND l.ResultsNr = d.cod_results
           AND l.BetLegtypesId = d.cod_bet_leg_types
           AND l.EndDate = d.transactions_local_creation_date
        ORDER BY transaction_date, results_id, cod_bet_leg_types
    """).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔟 Nodos TEST en destino (3 licencias)
# MAGIC
# MAGIC Siempre lanza las 3 licencias independientemente de la config de arriba.

# COMMAND ----------

spark.sql(f"""
    SELECT 'Victoria' sistema, '{FI}' fi, '{FF}' ff, COUNT(1) leg_transactions_nodos_test
    FROM {CATALOG}.bgt.bgt_sports_bet_leg_transactions_victoria v
    INNER JOIN {T_NODOS} an ON v.bet_ticket_id IS NOT NULL
    WHERE an.is_test=true AND an.src_system_id=2
      AND v.src_system_id=2
      AND v.bet_ticket_creation_date>='{FI}'
      AND v.bet_ticket_creation_date<'{FF}'
    UNION ALL
    SELECT 'Valencia', '{FI}', '{FF}', COUNT(1)
    FROM {CATALOG}.bgt.bgt_sports_bet_leg_transactions_valencia v
    INNER JOIN {T_NODOS} an ON v.bet_ticket_id IS NOT NULL
    WHERE an.is_test=true AND an.src_system_id=1
      AND v.src_system_id=1
      AND v.bet_ticket_creation_date>='{FI}'
      AND v.bet_ticket_creation_date<'{FF}'
    UNION ALL
    SELECT 'Madrid', '{FI}', '{FF}', COUNT(1)
    FROM {CATALOG}.bgt.bgt_sports_bet_leg_transactions_madrid v
    INNER JOIN {T_NODOS} an ON v.bet_ticket_id IS NOT NULL
    WHERE an.is_test=true AND an.src_system_id=3
      AND v.src_system_id=3
      AND v.bet_ticket_creation_date>='{FI}'
      AND v.bet_ticket_creation_date<'{FF}'
    ORDER BY sistema
""").display()
