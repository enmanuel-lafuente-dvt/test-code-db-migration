# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Debug Multiplicadores — BGT Sports Bet Leg Tickets
# MAGIC
# MAGIC Notebook específico para trazear los **3 multiplicadores** desde su origen raw hasta el destino final,
# MAGIC pasando por todos los steps intermedios del ETL y comparando con LHF.
# MAGIC
# MAGIC **Multiplicadores trazados:**
# MAGIC
# MAGIC | # | Campo destino | Compleja (acp) | Simple (asp) |
# MAGIC |---|---|---|---|
# MAGIC | 1 | `initial_multiplier` | `bettypelegs.btl_odd` | `betresults.br_odd` |
# MAGIC | 2 | `settlement_multiplier` | `bettypelegs.btl_SettlementOdd` | `betresults.br_SettlementOdd` |
# MAGIC | 3 | `original_multiplier` | `COALESCE(betresultproperties.OriginalOfferedOdds, btl_odd)` o `btl_odd` si TL_Type=12997 | `betresultproperties.OriginalOfferedOdds` (puede ser NULL) |
# MAGIC
# MAGIC **Flujo:** Raw → moac/moas → acp/asp → result (dedup MIN) → auxcab → destino → LHF

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Configuración — ajusta estos valores antes de lanzar

# COMMAND ----------

LICENSE = "victoria"       # victoria | valencia | madrid
SISTEMA = 2                # victoria=2 | valencia=1 | madrid=3

# Modo de ejecución
MODE = "id"                # "id" | "date"

# Modo "id": pon aquí 1 o varios ticket IDs
TICKET_IDS = [0]           # ej: [123456] o [123, 456, 789]

# Modo "date": rango de fechas (formato: YYYY-MM-DD)
START_DATE = "2026-05-28"
END_DATE   = "2026-05-29"

# Límite de tickets en modo fecha (para evitar saturar el notebook)
MAX_TICKETS_DATE = 100

# --- No tocar abajo ---
T_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecerapata"
T_DEST = f"pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_{LICENSE}"
T_ETL  = f"pr_silver_staging.etl.aux_bgt_sports_bet_leg_tickets_{LICENSE}"
T_SRC  = f"pr_silver_bgt_{LICENSE}.{LICENSE}_bettingservice"
T_PAY  = f"pr_silver_bgt_{LICENSE}.{LICENSE}_paymentservice"
T_LAY  = "pr_silver_staging.bgt.layout_careers"

if MODE == "id":
    if not TICKET_IDS or TICKET_IDS == [0]:
        raise ValueError("Pon al menos un TICKET_ID en TICKET_IDS")
    _IDS = ",".join(str(t) for t in TICKET_IDS)
    _IDS_SQL = f"({','.join(str(t) for t in TICKET_IDS)})"
elif MODE == "date":
    _df = spark.sql(f"""
        SELECT bt_BetTicketsId
        FROM {T_SRC}.bettickets
        WHERE bt_CreationDate >= CAST('{START_DATE}' AS TIMESTAMP)
          AND bt_CreationDate <  CAST('{END_DATE}' AS TIMESTAMP)
        ORDER BY bt_BetTicketsId
        LIMIT {MAX_TICKETS_DATE}
    """)
    TICKET_IDS = [r.bt_BetTicketsId for r in _df.collect()]
    if not TICKET_IDS:
        raise ValueError(f"No se encontraron tickets entre {START_DATE} y {END_DATE}")
    _IDS = ",".join(str(t) for t in TICKET_IDS)
    _IDS_SQL = f"({','.join(str(t) for t in TICKET_IDS)})"
    print(f"Encontrados {len(TICKET_IDS)} tickets en rango {START_DATE} -> {END_DATE}")
else:
    raise ValueError(f"MODE='{MODE}' no valido. Usa 'id' o 'date'.")

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | MODE={MODE} | TICKET_IDS={TICKET_IDS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣ Raw: bettickets + bets — Contexto del ticket(s)
# MAGIC
# MAGIC `bt_BetTicketsId`, `bt_NodesNr`, `be_BetsId`, `be_Stake` (base para joins posteriores).

# COMMAND ----------

# Raw: bettickets
spark.sql(f"""
SELECT bt_BetTicketsId, bt_PIN, bt_CreationDate, bt_NodesNr
FROM {T_SRC}.bettickets
WHERE bt_BetTicketsId IN {_IDS_SQL}
ORDER BY bt_BetTicketsId
""").display()

# COMMAND ----------

# Raw: bets
spark.sql(f"""
SELECT be_BetsId, be_BetticketsNr, be_X, be_Y,
       be_NumberOfWays, be_Stake, be_Stake / 100.00 AS be_Stake_calc
FROM {T_SRC}.bets
WHERE be_BetticketsNr IN {_IDS_SQL}
ORDER BY be_BetticketsNr, be_BetsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2️⃣ Raw: betresults — Odds de patas simples + clasificación
# MAGIC
# MAGIC - `br_odd` → `initial_multiplier` en patas SIMPLES (asp)
# MAGIC - `br_SettlementOdd` → `settlement_multiplier` en patas SIMPLES (asp)
# MAGIC - `br_TL_Type` determina si la pata va a `acp` (compleja) o `asp` (simple)

# COMMAND ----------

spark.sql(f"""
SELECT be.be_BetticketsNr, be.be_BetsId,
       br.br_BetResultsId, br.br_ResultsNr, br.br_BetTypeLegsNr,
       br.br_TL_Type,
       CASE WHEN br.br_TL_Type IN (13004, 13008, 13032) THEN 'COMPLEJA (acp)'
            WHEN br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256) THEN 'SIMPLE (asp)'
            ELSE 'SIN CLASIFICAR'
       END tipo_pata,
       br.br_odd              AS raw_br_odd,
       br.br_SettlementOdd    AS raw_br_SettlementOdd,
       br.br_SettlementTimestamp,
       br.br_Status, br.br_L_isBankLeg, br.br_VL_Place,
       br.br_BetProductTypesNr, br.br_BetProductSubTypesNr,
       br.br_Customid, br.br_IsPaybackResult
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br ON be.be_BetsId = br.br_BetsNr
WHERE be.be_BetticketsNr IN {_IDS_SQL}
ORDER BY be.be_BetticketsNr, br.br_TL_Type, br.br_BetResultsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3️⃣ Raw: bettypelegs — Odds de patas complejas
# MAGIC
# MAGIC - `btl_odd` → `initial_multiplier` en patas COMPLEJAS (acp)
# MAGIC - `btl_SettlementOdd` → `settlement_multiplier` en patas COMPLEJAS (acp)
# MAGIC - `btl_odd` también es fallback de `original_multiplier` cuando no hay `OriginalOfferedOdds` o cuando `TL_Type = 12997`

# COMMAND ----------

spark.sql(f"""
SELECT be.be_BetticketsNr, be.be_BetsId,
       br.br_BetResultsId, br.br_ResultsNr, br.br_BetTypeLegsNr, br.br_TL_Type,
       btl.btl_BettypeLegsId, btl.btl_BetsNr,
       btl.btl_odd               AS raw_btl_odd,
       btl.btl_SettlementOdd     AS raw_btl_SettlementOdd,
       btl.btl_SettlementTimestamp,
       btl.btl_Status
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br
    ON br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr
JOIN {T_SRC}.bettypelegs btl
    ON be.be_BetsId = btl.btl_BetsNr AND br.br_BetTypeLegsNr = btl.btl_BettypeLegsId
WHERE be.be_BetticketsNr IN {_IDS_SQL}
ORDER BY be.be_BetticketsNr, btl.btl_BettypeLegsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4️⃣ Raw: betresultproperties — OriginalOfferedOdds (MultiplicadorOriginal)
# MAGIC
# MAGIC - `brp_value` con `brp_key = 'OriginalOfferedOdds'` → origen de `MultiplicadorOriginal`
# MAGIC - `replace(',', '.')` se aplica en el ETL para convertir formato europeo a decimal
# MAGIC - LEFT JOIN en moas → puede ser NULL en patas simples
# MAGIC - En moac se filtra `br_TL_Type <> 12997`

# COMMAND ----------

spark.sql(f"""
SELECT be.be_BetticketsNr, be.be_BetsId,
       br.br_BetResultsId, br.br_ResultsNr, br.br_TL_Type,
       CASE WHEN br.br_TL_Type IN (13004, 13008, 13032) THEN 'COMPLEJA'
            WHEN br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256) THEN 'SIMPLE'
            ELSE 'SIN_CLASIFICAR'
       END tipo_pata,
       brp.brp_betresultsnr,
       brp.brp_key,
       brp.brp_value               AS raw_brp_value,
       REPLACE(brp.brp_value, ',', '.') AS brp_value_clean
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br ON be.be_BetsId = br.br_BetsNr
LEFT JOIN {T_SRC}.betresultproperties brp
    ON brp.brp_betresultsnr = br.br_BetResultsId
   AND brp.brp_key = 'OriginalOfferedOdds'
WHERE be.be_BetticketsNr IN {_IDS_SQL}
ORDER BY be.be_BetticketsNr, br.br_TL_Type, br.br_BetResultsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5️⃣ ETL: moac — MultiplicadorOriginal para patas complejas
# MAGIC
# MAGIC Filtra `br_TL_Type <> 12997` y usa `brp_key = 'OriginalOfferedOdds'`.
# MAGIC Si no hay match → el COALESCE en acp caerá a `btl_odd`.

# COMMAND ----------

spark.sql(f"""
SELECT bt_betticketsid, brp_betresultsnr, MultiplicadorOriginal
FROM {T_ETL}_moac
WHERE bt_betticketsid IN {_IDS_SQL}
ORDER BY bt_betticketsid, brp_betresultsnr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6️⃣ ETL: moas — MultiplicadorOriginal para patas simples
# MAGIC
# MAGIC LEFT JOIN → puede ser NULL. Si es NULL, `original_multiplier` será NULL en destino.

# COMMAND ----------

spark.sql(f"""
SELECT bt_betticketsid, brp_betresultsnr, MultiplicadorOriginal
FROM {T_ETL}_moas
WHERE bt_betticketsid IN {_IDS_SQL}
ORDER BY bt_betticketsid, brp_betresultsnr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7️⃣ ETL: acp — Patas complejas: los 3 multiplicadores
# MAGIC
# MAGIC Muestra la lógica CASE/COALESCE de `MultiplicadorOriginal`:
# MAGIC - Si `br_TL_Type = 12997` → `btl_odd`
# MAGIC - Si no → `COALESCE(moac.MultiplicadorOriginal, btl_odd)`

# COMMAND ----------

spark.sql(f"""
SELECT IdTicket, CodBetLegTypes, IdResults, CodResults,
       CodProducto, CodSubproducto, CodTipoPata,
       CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS acp_MultiplicadorInicial,
       CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS acp_MultiplicadorResolucion,
       CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS acp_MultiplicadorOriginal,
       Status, Lineas, Selecciones, BankLegs,
       IsPayBack, Combinada, TipoComplejidadPata
FROM {T_ETL}_acp
WHERE IdTicket IN {_IDS_SQL}
ORDER BY IdTicket, CodBetLegTypes, IdResults
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7b. acp — Trazabilidad del MultiplicadorOriginal (desglose)
# MAGIC
# MAGIC Muestra por cada pata compleja: `btl_odd`, `moac.MultiplicadorOriginal`, y el resultado final del CASE/COALESCE.

# COMMAND ----------

spark.sql(f"""
SELECT
    bt.bt_BetTicketsId                AS IdTicket,
    br.br_BetResultsId                AS IdResults,
    br.br_BetTypeLegsNr               AS CodBetLegTypes,
    br.br_TL_Type                     AS CodTipoPata,
    btl.btl_odd                       AS raw_btl_odd,
    ac.MultiplicadorOriginal          AS moac_MultiplicadorOriginal,
    CASE WHEN br.br_TL_Type = 12997
         THEN CAST(btl.btl_odd AS DECIMAL(38,6))
         ELSE COALESCE(CAST(ac.MultiplicadorOriginal AS DECIMAL(38,6)), CAST(btl.btl_odd AS DECIMAL(38,6)))
    END                               AS acp_MultiplicadorOriginal_calc,
    CASE WHEN br.br_TL_Type = 12997 THEN 'btl_odd (TL_Type=12997)'
         WHEN ac.MultiplicadorOriginal IS NOT NULL THEN 'moac.OriginalOfferedOdds'
         ELSE 'fallback btl_odd'
    END                               AS origen_MultiplicadorOriginal
FROM {T_ETL}_bt bt
JOIN {T_ETL}_be be ON bt.bt_BetTicketsId = be.be_BetticketsNr
JOIN {T_ETL}_br br ON br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr
JOIN {T_SRC}.bettypelegs btl ON be.be_BetsId = btl.btl_BetsNr AND br.br_BetTypeLegsNr = btl.btl_BettypeLegsId
LEFT JOIN {T_ETL}_moac ac
    ON ac.bt_BetTicketsId = bt.bt_BetTicketsId
   AND ac.brp_BetResultsNr = br.br_betresultsid
WHERE bt.bt_BetTicketsId IN {_IDS_SQL}
ORDER BY bt.bt_BetTicketsId, br.br_BetTypeLegsNr, br.br_BetResultsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8️⃣ ETL: asp — Patas simples: los 3 multiplicadores

# COMMAND ----------

spark.sql(f"""
SELECT IdTicket, BetLegTypesId, IdResults, CodResults,
       CodProducto, CodSubproducto, CodTipoPata,
       CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS asp_MultiplicadorInicial,
       CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS asp_MultiplicadorResolucion,
       CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS asp_MultiplicadorOriginal,
       Status, Lineas, Selecciones, BankLegs,
       IsPayBack, Combinada, TipoComplejidadPata, Pronostico
FROM {T_ETL}_asp
WHERE IdTicket IN {_IDS_SQL}
ORDER BY IdTicket, IdResults
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8b. asp — Trazabilidad del MultiplicadorOriginal (desglose)
# MAGIC
# MAGIC Muestra `br_odd`, `moas.MultiplicadorOriginal` y el resultado final.

# COMMAND ----------

spark.sql(f"""
SELECT
    bt.bt_BetTicketsId                AS IdTicket,
    br.br_BetResultsId                AS IdResults,
    br.br_ResultsNr                   AS CodResults,
    br.br_TL_Type                     AS CodTipoPata,
    br.br_odd                         AS raw_br_odd,
    moas.MultiplicadorOriginal        AS moas_MultiplicadorOriginal,
    CAST(moas.MultiplicadorOriginal AS DECIMAL(38,6)) AS asp_MultiplicadorOriginal_calc,
    CASE WHEN moas.MultiplicadorOriginal IS NOT NULL THEN 'moas.OriginalOfferedOdds'
         ELSE 'NULL (sin OriginalOfferedOdds)'
    END                               AS origen_MultiplicadorOriginal
FROM {T_ETL}_bt bt
JOIN {T_ETL}_be be ON bt.bt_BetTicketsId = be.be_BetticketsNr
JOIN {T_ETL}_br br ON br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
    AND be.be_BetsId = br.br_BetsNr
LEFT JOIN {T_ETL}_moas moas
    ON moas.bt_BetTicketsId = bt.bt_BetTicketsId
   AND moas.brp_BetResultsNr = br.br_betresultsid
WHERE bt.bt_BetTicketsId IN {_IDS_SQL}
ORDER BY bt.bt_BetTicketsId, br.br_BetResultsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9️⃣ Dedup result — Análisis del MIN(MultiplicadorOriginal)
# MAGIC
# MAGIC El step `result` hace un INNER JOIN de `acp` consigo misma tomando `MIN(MultiplicadorOriginal)`
# MAGIC agrupado por `(IdResults, CodBetLegTypes, CodProducto, CodSubproducto)`.
# MAGIC
# MAGIC **Filas que sobreviven** vs **filas que se descartan** en la deduplicación.

# COMMAND ----------

# 9a. Filas que SOBREVIVEN la dedup (las que llegan a result)
spark.sql(f"""
SELECT a.IdTicket, a.CodBetLegTypes, a.IdResults,
       a.CodProducto, a.CodSubproducto,
       CAST(a.MultiplicadorInicial AS DECIMAL(38,6))    AS MultiplicadorInicial,
       CAST(a.MultiplicadorResolucion AS DECIMAL(38,6)) AS MultiplicadorResolucion,
       CAST(a.MultiplicadorOriginal AS DECIMAL(38,6))   AS MultiplicadorOriginal,
       'SOBREVIVE' AS estado_dedup
FROM {T_ETL}_acp a
INNER JOIN (
    SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
           MIN(MultiplicadorOriginal) MultiplicadorOriginal
    FROM {T_ETL}_acp
    GROUP BY IdResults, CodBetLegTypes, CodProducto, CodSubproducto
) b
    ON b.IdResults = a.IdResults
   AND b.CodBetLegTypes = a.CodBetLegTypes
   AND b.CodProducto = a.CodProducto
   AND b.CodSubproducto = a.CodSubproducto
   AND b.MultiplicadorOriginal = a.MultiplicadorOriginal
WHERE a.IdTicket IN {_IDS_SQL}
ORDER BY a.IdTicket, a.CodBetLegTypes, a.IdResults
""").display()

# COMMAND ----------

# 9b. Filas que se DESCARTAN en la dedup (existen en acp pero no sobreviven al MIN)
spark.sql(f"""
SELECT a.IdTicket, a.CodBetLegTypes, a.IdResults,
       a.CodProducto, a.CodSubproducto,
       CAST(a.MultiplicadorInicial AS DECIMAL(38,6))    AS MultiplicadorInicial,
       CAST(a.MultiplicadorResolucion AS DECIMAL(38,6)) AS MultiplicadorResolucion,
       CAST(a.MultiplicadorOriginal AS DECIMAL(38,6))   AS MultiplicadorOriginal_descartado,
       CAST(b.MultiplicadorOriginal AS DECIMAL(38,6))   AS MultiplicadorOriginal_ganador,
       'DESCARTADA' AS estado_dedup
FROM {T_ETL}_acp a
INNER JOIN (
    SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
           MIN(MultiplicadorOriginal) MultiplicadorOriginal
    FROM {T_ETL}_acp
    GROUP BY IdResults, CodBetLegTypes, CodProducto, CodSubproducto
) b
    ON b.IdResults = a.IdResults
   AND b.CodBetLegTypes = a.CodBetLegTypes
   AND b.CodProducto = a.CodProducto
   AND b.CodSubproducto = a.CodSubproducto
WHERE a.IdTicket IN {_IDS_SQL}
  AND b.MultiplicadorOriginal != a.MultiplicadorOriginal
ORDER BY a.IdTicket, a.CodBetLegTypes, a.IdResults
""").display()

# COMMAND ----------

# 9c. Resumen: cuántas filas sobreviven vs descartadas por ticket
spark.sql(f"""
SELECT
    a.IdTicket,
    COUNT(1) AS total_filas_acp,
    SUM(CASE WHEN b.MultiplicadorOriginal = a.MultiplicadorOriginal THEN 1 ELSE 0 END) AS sobreviven,
    SUM(CASE WHEN b.MultiplicadorOriginal != a.MultiplicadorOriginal THEN 1 ELSE 0 END) AS descartadas
FROM {T_ETL}_acp a
INNER JOIN (
    SELECT IdResults, CodBetLegTypes, CodProducto, CodSubproducto,
           MIN(MultiplicadorOriginal) MultiplicadorOriginal
    FROM {T_ETL}_acp
    GROUP BY IdResults, CodBetLegTypes, CodProducto, CodSubproducto
) b
    ON b.IdResults = a.IdResults
   AND b.CodBetLegTypes = a.CodBetLegTypes
   AND b.CodProducto = a.CodProducto
   AND b.CodSubproducto = a.CodSubproducto
WHERE a.IdTicket IN {_IDS_SQL}
GROUP BY a.IdTicket
ORDER BY a.IdTicket
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 🔟 ETL: result + auxcab — Output final del ETL (post-dedup, pre-filtro nodos)

# COMMAND ----------

# result: UNION ALL de acp (dedup) + asp
spark.sql(f"""
SELECT Sistema, IdTicket, CodBetLegTypes, IdResults, CodResults,
       CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS MultiplicadorInicial,
       CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS MultiplicadorResolucion,
       CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS MultiplicadorOriginal,
       CodProducto, CodSubproducto, CodTipoPata, Status,
       Combinada, TipoComplejidadPata
FROM {T_ETL}_result
WHERE Sistema = {SISTEMA} AND IdTicket IN {_IDS_SQL}
ORDER BY IdTicket, CodBetLegTypes, IdResults
""").display()

# COMMAND ----------

# auxcab: renombrado a snake_case (pre-filtro nodos activos)
spark.sql(f"""
SELECT src_system_id, bet_ticket_id, results_id, cod_bet_leg_types,
       cod_product, cod_subproduct,
       CAST(initial_multiplier AS DECIMAL(38,6))    AS initial_multiplier,
       CAST(settlement_multiplier AS DECIMAL(38,6)) AS settlement_multiplier,
       CAST(original_multiplier AS DECIMAL(38,6))   AS original_multiplier,
       cod_combined_leg_type, cod_status, is_combined, complexity_leg_type,
       bgt_nodes_id
FROM {T_ETL}_auxcab
WHERE src_system_id = {SISTEMA} AND bet_ticket_id IN {_IDS_SQL}
ORDER BY bet_ticket_id, cod_bet_leg_types, results_id
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣1️⃣ Destino — Silver Staging (tabla final)

# COMMAND ----------

spark.sql(f"""
SELECT src_system_id, bet_ticket_id, results_id, cod_bet_leg_types,
       cod_product, cod_subproduct,
       CAST(initial_multiplier AS DECIMAL(38,6))    AS initial_multiplier,
       CAST(settlement_multiplier AS DECIMAL(38,6)) AS settlement_multiplier,
       CAST(original_multiplier AS DECIMAL(38,6))   AS original_multiplier,
       cod_combined_leg_type, cod_status, is_combined, complexity_leg_type,
       bgt_nodes_id, bet_ticket_local_creation_date
FROM {T_DEST}
WHERE src_system_id = {SISTEMA} AND bet_ticket_id IN {_IDS_SQL}
ORDER BY bet_ticket_id, cod_bet_leg_types, results_id
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣2️⃣ LHF — ticketscabecerapata (origen legacy)
# MAGIC
# MAGIC Los 3 multiplicadores según el origen legacy para comparar.

# COMMAND ----------

spark.sql(f"""
SELECT Sistema, IdTicket, IdResults, CodBetLegTypes,
       CodProducto, CodSubproducto, CodNodo, FechaEmision,
       CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS lhf_MultiplicadorInicial,
       CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS lhf_MultiplicadorResolucion,
       CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS lhf_MultiplicadorOriginal,
       Status, CodTipoPata
FROM {T_ORIG}
WHERE Sistema = '{SISTEMA}' AND IdTicket IN {_IDS_SQL}
ORDER BY IdTicket, IdResults, CodBetLegTypes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣3️⃣ Master Trace — Side-by-side: Raw → ETL → Destino → LHF
# MAGIC
# MAGIC Una fila por pata con todos los multiplicadores en todas las etapas del pipeline.
# MAGIC
# MAGIC **Columnas:**
# MAGIC - `raw_*`: valor en la fuente raw de BGT
# MAGIC - `etl_*`: valor en la tabla intermedia del ETL (acp/asp)
# MAGIC - `dest_*`: valor en la tabla destino silver staging
# MAGIC - `lhf_*`: valor en LHF ticketscabecerapata
# MAGIC - `match_*`: OK / DIFF / NULL si hay discrepancia entre dest y lhf

# COMMAND ----------

spark.sql(f"""
WITH raw_complex AS (
    SELECT
        be.be_BetticketsNr        AS IdTicket,
        br.br_BetResultsId        AS IdResults,
        br.br_BetTypeLegsNr       AS CodBetLegTypes,
        br.br_TL_Type             AS CodTipoPata,
        'COMPLEJA'                AS tipo_pata,
        CAST(btl.btl_odd AS DECIMAL(38,6))               AS raw_MultiplicadorInicial,
        CAST(btl.btl_SettlementOdd AS DECIMAL(38,6))     AS raw_MultiplicadorResolucion,
        CASE WHEN br.br_TL_Type = 12997
             THEN CAST(btl.btl_odd AS DECIMAL(38,6))
             ELSE COALESCE(
                 CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)),
                 CAST(btl.btl_odd AS DECIMAL(38,6))
             )
        END                                               AS raw_MultiplicadorOriginal,
        CAST(btl.btl_odd AS DECIMAL(38,6))                AS raw_btl_odd,
        CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)) AS raw_OriginalOfferedOdds
    FROM {T_SRC}.bets be
    JOIN {T_SRC}.betresults br
        ON br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr
    JOIN {T_SRC}.bettypelegs btl
        ON be.be_BetsId = btl.btl_BetsNr AND br.br_BetTypeLegsNr = btl.btl_BettypeLegsId
    LEFT JOIN {T_SRC}.betresultproperties brp
        ON brp.brp_betresultsnr = br.br_BetResultsId
       AND brp.brp_key = 'OriginalOfferedOdds'
       AND br.br_TL_Type <> 12997
    WHERE be.be_BetticketsNr IN {_IDS_SQL}
),
raw_simple AS (
    SELECT
        be.be_BetticketsNr        AS IdTicket,
        br.br_BetResultsId        AS IdResults,
        -1                        AS CodBetLegTypes,
        br.br_TL_Type             AS CodTipoPata,
        'SIMPLE'                  AS tipo_pata,
        CAST(br.br_odd AS DECIMAL(38,6))                 AS raw_MultiplicadorInicial,
        CAST(br.br_SettlementOdd AS DECIMAL(38,6))       AS raw_MultiplicadorResolucion,
        CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)) AS raw_MultiplicadorOriginal,
        CAST(NULL AS DECIMAL(38,6))                      AS raw_btl_odd,
        CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)) AS raw_OriginalOfferedOdds
    FROM {T_SRC}.bets be
    JOIN {T_SRC}.betresults br
        ON br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
       AND be.be_BetsId = br.br_BetsNr
    LEFT JOIN {T_SRC}.betresultproperties brp
        ON brp.brp_betresultsnr = br.br_BetResultsId
       AND brp.brp_key = 'OriginalOfferedOdds'
    WHERE be.be_BetticketsNr IN {_IDS_SQL}
),
raw_all AS (
    SELECT * FROM raw_complex
    UNION ALL
    SELECT * FROM raw_simple
),
etl_acp AS (
    SELECT
        IdTicket,
        IdResults,
        CodBetLegTypes,
        CodTipoPata,
        'COMPLEJA' AS tipo_pata,
        CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS etl_MultiplicadorInicial,
        CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS etl_MultiplicadorResolucion,
        CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS etl_MultiplicadorOriginal
    FROM {T_ETL}_acp
    WHERE IdTicket IN {_IDS_SQL}
),
etl_asp AS (
    SELECT
        IdTicket,
        IdResults,
        -1 AS CodBetLegTypes,
        CodTipoPata,
        'SIMPLE' AS tipo_pata,
        CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS etl_MultiplicadorInicial,
        CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS etl_MultiplicadorResolucion,
        CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS etl_MultiplicadorOriginal
    FROM {T_ETL}_asp
    WHERE IdTicket IN {_IDS_SQL}
),
etl_all AS (
    SELECT * FROM etl_acp
    UNION ALL
    SELECT * FROM etl_asp
),
dest AS (
    SELECT
        bet_ticket_id   AS IdTicket,
        results_id      AS IdResults,
        cod_bet_leg_types AS CodBetLegTypes,
        cod_combined_leg_type AS CodTipoPata,
        CASE WHEN complexity_leg_type = 1 THEN 'COMPLEJA' ELSE 'SIMPLE' END AS tipo_pata,
        CAST(initial_multiplier AS DECIMAL(38,6))    AS dest_MultiplicadorInicial,
        CAST(settlement_multiplier AS DECIMAL(38,6)) AS dest_MultiplicadorResolucion,
        CAST(original_multiplier AS DECIMAL(38,6))   AS dest_MultiplicadorOriginal,
        bet_ticket_local_creation_date AS dest_FechaEmision
    FROM {T_DEST}
    WHERE src_system_id = {SISTEMA} AND bet_ticket_id IN {_IDS_SQL}
),
lhf AS (
    SELECT
        IdTicket,
        IdResults,
        CodBetLegTypes,
        CodTipoPata,
        CASE WHEN Combinada = true THEN 'COMPLEJA' ELSE 'SIMPLE' END AS tipo_pata,
        CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS lhf_MultiplicadorInicial,
        CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS lhf_MultiplicadorResolucion,
        CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS lhf_MultiplicadorOriginal,
        FechaEmision AS lhf_FechaEmision
    FROM {T_ORIG}
    WHERE Sistema = '{SISTEMA}' AND IdTicket IN {_IDS_SQL}
)
SELECT
    COALESCE(r.IdTicket, e.IdTicket, d.IdTicket, l.IdTicket) AS IdTicket,
    COALESCE(r.IdResults, e.IdResults, d.IdResults, l.IdResults) AS IdResults,
    COALESCE(r.CodBetLegTypes, e.CodBetLegTypes, d.CodBetLegTypes, l.CodBetLegTypes) AS CodBetLegTypes,
    COALESCE(r.tipo_pata, e.tipo_pata, d.tipo_pata, l.tipo_pata) AS tipo_pata,
    r.raw_MultiplicadorInicial,
    r.raw_MultiplicadorResolucion,
    r.raw_MultiplicadorOriginal,
    r.raw_btl_odd,
    r.raw_OriginalOfferedOdds,
    e.etl_MultiplicadorInicial,
    e.etl_MultiplicadorResolucion,
    e.etl_MultiplicadorOriginal,
    d.dest_MultiplicadorInicial,
    d.dest_MultiplicadorResolucion,
    d.dest_MultiplicadorOriginal,
    l.lhf_MultiplicadorInicial,
    l.lhf_MultiplicadorResolucion,
    l.lhf_MultiplicadorOriginal,
    d.dest_FechaEmision,
    l.lhf_FechaEmision,
    CASE
        WHEN d.dest_MultiplicadorInicial IS NULL AND l.lhf_MultiplicadorInicial IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_MultiplicadorInicial IS NULL OR l.lhf_MultiplicadorInicial IS NULL THEN 'UNO_NULL'
        WHEN ABS(d.dest_MultiplicadorInicial - l.lhf_MultiplicadorInicial) < 0.000001 THEN 'OK'
        ELSE 'DIFF'
    END AS match_inicial,
    CASE
        WHEN d.dest_MultiplicadorResolucion IS NULL AND l.lhf_MultiplicadorResolucion IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_MultiplicadorResolucion IS NULL OR l.lhf_MultiplicadorResolucion IS NULL THEN 'UNO_NULL'
        WHEN ABS(d.dest_MultiplicadorResolucion - l.lhf_MultiplicadorResolucion) < 0.000001 THEN 'OK'
        ELSE 'DIFF'
    END AS match_resolucion,
    CASE
        WHEN d.dest_MultiplicadorOriginal IS NULL AND l.lhf_MultiplicadorOriginal IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_MultiplicadorOriginal IS NULL OR l.lhf_MultiplicadorOriginal IS NULL THEN 'UNO_NULL'
        WHEN ABS(d.dest_MultiplicadorOriginal - l.lhf_MultiplicadorOriginal) < 0.000001 THEN 'OK'
        ELSE 'DIFF'
    END AS match_original,
    CASE
        WHEN d.dest_FechaEmision IS NULL AND l.lhf_FechaEmision IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_FechaEmision IS NULL OR l.lhf_FechaEmision IS NULL THEN 'UNO_NULL'
        WHEN d.dest_FechaEmision = l.lhf_FechaEmision THEN 'OK'
        ELSE 'DIFF'
    END AS match_fecha
FROM raw_all r
FULL OUTER JOIN etl_all e
    ON r.IdTicket = e.IdTicket AND r.IdResults = e.IdResults AND r.CodBetLegTypes = e.CodBetLegTypes
FULL OUTER JOIN dest d
    ON COALESCE(r.IdTicket, e.IdTicket) = d.IdTicket
   AND COALESCE(r.IdResults, e.IdResults) = d.IdResults
   AND COALESCE(r.CodBetLegTypes, e.CodBetLegTypes) = d.CodBetLegTypes
FULL OUTER JOIN lhf l
    ON COALESCE(r.IdTicket, e.IdTicket, d.IdTicket) = l.IdTicket
   AND COALESCE(r.IdResults, e.IdResults, d.IdResults) = l.IdResults
   AND COALESCE(r.CodBetLegTypes, e.CodBetLegTypes, d.CodBetLegTypes) = l.CodBetLegTypes
ORDER BY IdTicket, tipo_pata, IdResults, CodBetLegTypes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣4️⃣ Solo discrepancias — Filas donde dest != LHF en cualquier multiplicador
# MAGIC
# MAGIC Filtra solo las patas con `match_* = DIFF` o `UNO_NULL` para ver rápidamente qué está mal.

# COMMAND ----------

spark.sql(f"""
WITH raw_complex AS (
    SELECT
        be.be_BetticketsNr        AS IdTicket,
        br.br_BetResultsId        AS IdResults,
        br.br_BetTypeLegsNr       AS CodBetLegTypes,
        br.br_TL_Type             AS CodTipoPata,
        'COMPLEJA'                AS tipo_pata,
        CAST(btl.btl_odd AS DECIMAL(38,6))               AS raw_MultiplicadorInicial,
        CAST(btl.btl_SettlementOdd AS DECIMAL(38,6))     AS raw_MultiplicadorResolucion,
        CASE WHEN br.br_TL_Type = 12997
             THEN CAST(btl.btl_odd AS DECIMAL(38,6))
             ELSE COALESCE(
                 CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)),
                 CAST(btl.btl_odd AS DECIMAL(38,6))
             )
        END                                               AS raw_MultiplicadorOriginal
    FROM {T_SRC}.bets be
    JOIN {T_SRC}.betresults br
        ON br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr
    JOIN {T_SRC}.bettypelegs btl
        ON be.be_BetsId = btl.btl_BetsNr AND br.br_BetTypeLegsNr = btl.btl_BettypeLegsId
    LEFT JOIN {T_SRC}.betresultproperties brp
        ON brp.brp_betresultsnr = br.br_BetResultsId
       AND brp.brp_key = 'OriginalOfferedOdds'
       AND br.br_TL_Type <> 12997
    WHERE be.be_BetticketsNr IN {_IDS_SQL}
),
raw_simple AS (
    SELECT
        be.be_BetticketsNr        AS IdTicket,
        br.br_BetResultsId        AS IdResults,
        -1                        AS CodBetLegTypes,
        br.br_TL_Type             AS CodTipoPata,
        'SIMPLE'                  AS tipo_pata,
        CAST(br.br_odd AS DECIMAL(38,6))                 AS raw_MultiplicadorInicial,
        CAST(br.br_SettlementOdd AS DECIMAL(38,6))       AS raw_MultiplicadorResolucion,
        CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)) AS raw_MultiplicadorOriginal
    FROM {T_SRC}.bets be
    JOIN {T_SRC}.betresults br
        ON br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
       AND be.be_BetsId = br.br_BetsNr
    LEFT JOIN {T_SRC}.betresultproperties brp
        ON brp.brp_betresultsnr = br.br_BetResultsId
       AND brp.brp_key = 'OriginalOfferedOdds'
    WHERE be.be_BetticketsNr IN {_IDS_SQL}
),
raw_all AS (
    SELECT * FROM raw_complex
    UNION ALL
    SELECT * FROM raw_simple
),
dest AS (
    SELECT
        bet_ticket_id   AS IdTicket,
        results_id      AS IdResults,
        cod_bet_leg_types AS CodBetLegTypes,
        cod_combined_leg_type AS CodTipoPata,
        CASE WHEN complexity_leg_type = 1 THEN 'COMPLEJA' ELSE 'SIMPLE' END AS tipo_pata,
        CAST(initial_multiplier AS DECIMAL(38,6))    AS dest_MultiplicadorInicial,
        CAST(settlement_multiplier AS DECIMAL(38,6)) AS dest_MultiplicadorResolucion,
        CAST(original_multiplier AS DECIMAL(38,6))   AS dest_MultiplicadorOriginal,
        bet_ticket_local_creation_date AS dest_FechaEmision
    FROM {T_DEST}
    WHERE src_system_id = {SISTEMA} AND bet_ticket_id IN {_IDS_SQL}
),
lhf AS (
    SELECT
        IdTicket,
        IdResults,
        CodBetLegTypes,
        CodTipoPata,
        CASE WHEN Combinada = true THEN 'COMPLEJA' ELSE 'SIMPLE' END AS tipo_pata,
        CAST(MultiplicadorInicial AS DECIMAL(38,6))    AS lhf_MultiplicadorInicial,
        CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS lhf_MultiplicadorResolucion,
        CAST(MultiplicadorOriginal AS DECIMAL(38,6))   AS lhf_MultiplicadorOriginal,
        FechaEmision AS lhf_FechaEmision
    FROM {T_ORIG}
    WHERE Sistema = '{SISTEMA}' AND IdTicket IN {_IDS_SQL}
)
SELECT
    COALESCE(r.IdTicket, d.IdTicket, l.IdTicket) AS IdTicket,
    COALESCE(r.IdResults, d.IdResults, l.IdResults) AS IdResults,
    COALESCE(r.CodBetLegTypes, d.CodBetLegTypes, l.CodBetLegTypes) AS CodBetLegTypes,
    COALESCE(r.tipo_pata, d.tipo_pata, l.tipo_pata) AS tipo_pata,
    r.raw_MultiplicadorInicial,
    r.raw_MultiplicadorResolucion,
    r.raw_MultiplicadorOriginal,
    d.dest_MultiplicadorInicial,
    d.dest_MultiplicadorResolucion,
    d.dest_MultiplicadorOriginal,
    l.lhf_MultiplicadorInicial,
    l.lhf_MultiplicadorResolucion,
    l.lhf_MultiplicadorOriginal,
    d.dest_FechaEmision,
    l.lhf_FechaEmision,
    CASE
        WHEN d.dest_MultiplicadorInicial IS NULL AND l.lhf_MultiplicadorInicial IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_MultiplicadorInicial IS NULL OR l.lhf_MultiplicadorInicial IS NULL THEN 'UNO_NULL'
        WHEN ABS(d.dest_MultiplicadorInicial - l.lhf_MultiplicadorInicial) < 0.000001 THEN 'OK'
        ELSE 'DIFF'
    END AS match_inicial,
    CASE
        WHEN d.dest_MultiplicadorResolucion IS NULL AND l.lhf_MultiplicadorResolucion IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_MultiplicadorResolucion IS NULL OR l.lhf_MultiplicadorResolucion IS NULL THEN 'UNO_NULL'
        WHEN ABS(d.dest_MultiplicadorResolucion - l.lhf_MultiplicadorResolucion) < 0.000001 THEN 'OK'
        ELSE 'DIFF'
    END AS match_resolucion,
    CASE
        WHEN d.dest_MultiplicadorOriginal IS NULL AND l.lhf_MultiplicadorOriginal IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_MultiplicadorOriginal IS NULL OR l.lhf_MultiplicadorOriginal IS NULL THEN 'UNO_NULL'
        WHEN ABS(d.dest_MultiplicadorOriginal - l.lhf_MultiplicadorOriginal) < 0.000001 THEN 'OK'
        ELSE 'DIFF'
    END AS match_original,
    CASE
        WHEN d.dest_FechaEmision IS NULL AND l.lhf_FechaEmision IS NULL THEN 'AMBOS_NULL'
        WHEN d.dest_FechaEmision IS NULL OR l.lhf_FechaEmision IS NULL THEN 'UNO_NULL'
        WHEN d.dest_FechaEmision = l.lhf_FechaEmision THEN 'OK'
        ELSE 'DIFF'
    END AS match_fecha
FROM raw_all r
FULL OUTER JOIN dest d
    ON r.IdTicket = d.IdTicket AND r.IdResults = d.IdResults AND r.CodBetLegTypes = d.CodBetLegTypes
FULL OUTER JOIN lhf l
    ON COALESCE(r.IdTicket, d.IdTicket) = l.IdTicket
   AND COALESCE(r.IdResults, d.IdResults) = l.IdResults
   AND COALESCE(r.CodBetLegTypes, d.CodBetLegTypes) = l.CodBetLegTypes
WHERE (
    d.dest_MultiplicadorInicial IS NULL OR l.lhf_MultiplicadorInicial IS NULL
    OR ABS(d.dest_MultiplicadorInicial - l.lhf_MultiplicadorInicial) >= 0.000001
    OR d.dest_MultiplicadorResolucion IS NULL OR l.lhf_MultiplicadorResolucion IS NULL
    OR ABS(d.dest_MultiplicadorResolucion - l.lhf_MultiplicadorResolucion) >= 0.000001
    OR d.dest_MultiplicadorOriginal IS NULL OR l.lhf_MultiplicadorOriginal IS NULL
    OR ABS(d.dest_MultiplicadorOriginal - l.lhf_MultiplicadorOriginal) >= 0.000001
    OR d.dest_FechaEmision IS NULL OR l.lhf_FechaEmision IS NULL
    OR d.dest_FechaEmision != l.lhf_FechaEmision
)
ORDER BY IdTicket, tipo_pata, IdResults
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 📋 Resumen ejecutivo — Conteo de discrepancias por multiplicador

# COMMAND ----------

spark.sql(f"""
WITH raw_complex AS (
    SELECT
        be.be_BetticketsNr AS IdTicket, br.br_BetResultsId AS IdResults,
        br.br_BetTypeLegsNr AS CodBetLegTypes, 'COMPLEJA' AS tipo_pata,
        CAST(btl.btl_odd AS DECIMAL(38,6)) AS raw_MultiplicadorInicial,
        CAST(btl.btl_SettlementOdd AS DECIMAL(38,6)) AS raw_MultiplicadorResolucion,
        CASE WHEN br.br_TL_Type = 12997 THEN CAST(btl.btl_odd AS DECIMAL(38,6))
             ELSE COALESCE(CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)), CAST(btl.btl_odd AS DECIMAL(38,6)))
        END AS raw_MultiplicadorOriginal
    FROM {T_SRC}.bets be
    JOIN {T_SRC}.betresults br ON br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr
    JOIN {T_SRC}.bettypelegs btl ON be.be_BetsId = btl.btl_BetsNr AND br.br_BetTypeLegsNr = btl.btl_BettypeLegsId
    LEFT JOIN {T_SRC}.betresultproperties brp ON brp.brp_betresultsnr = br.br_BetResultsId AND brp.brp_key = 'OriginalOfferedOdds' AND br.br_TL_Type <> 12997
    WHERE be.be_BetticketsNr IN {_IDS_SQL}
),
raw_simple AS (
    SELECT
        be.be_BetticketsNr AS IdTicket, br.br_BetResultsId AS IdResults, -1 AS CodBetLegTypes, 'SIMPLE' AS tipo_pata,
        CAST(br.br_odd AS DECIMAL(38,6)) AS raw_MultiplicadorInicial,
        CAST(br.br_SettlementOdd AS DECIMAL(38,6)) AS raw_MultiplicadorResolucion,
        CAST(REPLACE(brp.brp_value, ',', '.') AS DECIMAL(38,6)) AS raw_MultiplicadorOriginal
    FROM {T_SRC}.bets be
    JOIN {T_SRC}.betresults br ON br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256) AND be.be_BetsId = br.br_BetsNr
    LEFT JOIN {T_SRC}.betresultproperties brp ON brp.brp_betresultsnr = br.br_BetResultsId AND brp.brp_key = 'OriginalOfferedOdds'
    WHERE be.be_BetticketsNr IN {_IDS_SQL}
),
raw_all AS (SELECT * FROM raw_complex UNION ALL SELECT * FROM raw_simple),
dest AS (
    SELECT bet_ticket_id AS IdTicket, results_id AS IdResults, cod_bet_leg_types AS CodBetLegTypes,
           CAST(initial_multiplier AS DECIMAL(38,6)) AS dest_ini,
           CAST(settlement_multiplier AS DECIMAL(38,6)) AS dest_res,
           CAST(original_multiplier AS DECIMAL(38,6)) AS dest_ori,
           bet_ticket_local_creation_date AS dest_fecha
    FROM {T_DEST} WHERE src_system_id = {SISTEMA} AND bet_ticket_id IN {_IDS_SQL}
),
lhf AS (
    SELECT IdTicket, IdResults, CodBetLegTypes,
           CAST(MultiplicadorInicial AS DECIMAL(38,6)) AS lhf_ini,
           CAST(MultiplicadorResolucion AS DECIMAL(38,6)) AS lhf_res,
           CAST(MultiplicadorOriginal AS DECIMAL(38,6)) AS lhf_ori,
           FechaEmision AS lhf_fecha
    FROM {T_ORIG} WHERE Sistema = '{SISTEMA}' AND IdTicket IN {_IDS_SQL}
)
SELECT
    'MultiplicadorInicial' AS multiplicador,
    SUM(CASE WHEN d.dest_ini IS NULL AND l.lhf_ini IS NULL THEN 0 ELSE 1 END) AS patas_con_discrepancia,
    COUNT(1) AS total_patas
FROM raw_all r
FULL OUTER JOIN dest d ON r.IdTicket = d.IdTicket AND r.IdResults = d.IdResults AND r.CodBetLegTypes = d.CodBetLegTypes
FULL OUTER JOIN lhf l ON COALESCE(r.IdTicket, d.IdTicket) = l.IdTicket AND COALESCE(r.IdResults, d.IdResults) = l.IdResults AND COALESCE(r.CodBetLegTypes, d.CodBetLegTypes) = l.CodBetLegTypes
WHERE d.dest_ini IS NULL OR l.lhf_ini IS NULL OR ABS(d.dest_ini - l.lhf_ini) >= 0.000001
UNION ALL
SELECT
    'MultiplicadorResolucion',
    SUM(CASE WHEN d.dest_res IS NULL AND l.lhf_res IS NULL THEN 0 ELSE 1 END),
    COUNT(1)
FROM raw_all r
FULL OUTER JOIN dest d ON r.IdTicket = d.IdTicket AND r.IdResults = d.IdResults AND r.CodBetLegTypes = d.CodBetLegTypes
FULL OUTER JOIN lhf l ON COALESCE(r.IdTicket, d.IdTicket) = l.IdTicket AND COALESCE(r.IdResults, d.IdResults) = l.IdResults AND COALESCE(r.CodBetLegTypes, d.CodBetLegTypes) = l.CodBetLegTypes
WHERE d.dest_res IS NULL OR l.lhf_res IS NULL OR ABS(d.dest_res - l.lhf_res) >= 0.000001
UNION ALL
SELECT
    'MultiplicadorOriginal',
    SUM(CASE WHEN d.dest_ori IS NULL AND l.lhf_ori IS NULL THEN 0 ELSE 1 END),
    COUNT(1)
FROM raw_all r
FULL OUTER JOIN dest d ON r.IdTicket = d.IdTicket AND r.IdResults = d.IdResults AND r.CodBetLegTypes = d.CodBetLegTypes
FULL OUTER JOIN lhf l ON COALESCE(r.IdTicket, d.IdTicket) = l.IdTicket AND COALESCE(r.IdResults, d.IdResults) = l.IdResults AND COALESCE(r.CodBetLegTypes, d.CodBetLegTypes) = l.CodBetLegTypes
WHERE d.dest_ori IS NULL OR l.lhf_ori IS NULL OR ABS(d.dest_ori - l.lhf_ori) >= 0.000001
UNION ALL
SELECT
    'FechaEmision',
    SUM(CASE WHEN d.dest_fecha IS NULL AND l.lhf_fecha IS NULL THEN 0 ELSE 1 END),
    COUNT(1)
FROM raw_all r
FULL OUTER JOIN dest d ON r.IdTicket = d.IdTicket AND r.IdResults = d.IdResults AND r.CodBetLegTypes = d.CodBetLegTypes
FULL OUTER JOIN lhf l ON COALESCE(r.IdTicket, d.IdTicket) = l.IdTicket AND COALESCE(r.IdResults, d.IdResults) = l.IdResults AND COALESCE(r.CodBetLegTypes, d.CodBetLegTypes) = l.CodBetLegTypes
WHERE d.dest_fecha IS NULL OR l.lhf_fecha IS NULL OR d.dest_fecha != l.lhf_fecha
""").display()
