# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Debug Manual — BGT Sports Bet Leg Tickets
# MAGIC
# MAGIC Pon el TICKET_ID y recorre cada sección para localizar descuadres.
# MAGIC Cada sección indica a qué step del ETL pertenece y qué fuente usa.
# MAGIC
# MAGIC | Campo destino | Step ETL |
# MAGIC |---|---|
# MAGIC | bet_ticket_local_creation_date | `bt` → bettickets.bt_CreationDate (local) |
# MAGIC | bet_ticket_amount | `acp`/`asp` → bets.be_Stake / 100 |
# MAGIC | initial_multiplier | `acp` → bettypelegs.btl_odd · `asp` → betresults.br_odd |
# MAGIC | settlement_multiplier | `acp` → btl_SettlementOdd · `asp` → br_SettlementOdd |
# MAGIC | original_multiplier | `moac`/`moas` → betresultproperties.OriginalOfferedOdds |
# MAGIC | bgt_nodes_id | `bt` → bettickets.bt_NodesNr |
# MAGIC | bgt_reassigned_nodes_id | `tr` → transactions tipo 100/101 |
# MAGIC | game / game_short_name / cod_event / event / sport / league | `aux2`/`btai` → betticketadditionalinfos |
# MAGIC | cod_combined_leg_type | `br` → betresults.br_TL_Type |
# MAGIC | cod_product / cod_subproduct | `br` → br_BetProductTypesNr / br_BetProductSubTypesNr |
# MAGIC | is_combined | `acp`: br_VL_Place<0 → 1 · `asp`: siempre 0 |
# MAGIC | complexity_leg_type | `acp`: 1 (compleja) · `asp`: 0 (simple) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Configuración — ajusta estos valores antes de lanzar

# COMMAND ----------

LICENSE   = "victoria"     # victoria | valencia | madrid
SISTEMA   = 2              # victoria=2 | valencia=1 | madrid=3
TICKET_ID = 0              # <- PON AQUÍ EL ID A INVESTIGAR

T_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecerapata"
T_DEST = f"pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_{LICENSE}"
T_ETL  = f"pr_silver_staging.etl.aux_bgt_sports_bet_leg_tickets_{LICENSE}"
T_SRC  = f"pr_silver_bgt_{LICENSE}.{LICENSE}_bettingservice"
T_PAY  = f"pr_silver_bgt_{LICENSE}.{LICENSE}_paymentservice"
T_LAY  = "pr_silver_staging.bgt.layout_careers"

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | TICKET_ID={TICKET_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣ bt — Ventana base bettickets

# COMMAND ----------

# ETL: tabla intermedia bt
spark.sql(f"""
SELECT bt_BetTicketsId, bt_PIN, bt_CreationDate, bt_NodesNr
FROM {T_ETL}_bt
WHERE bt_BetTicketsId = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: bettickets
spark.sql(f"""
SELECT bt_BetTicketsId, bt_PIN, bt_CreationDate, bt_NodesNr
FROM {T_SRC}.bettickets
WHERE bt_BetTicketsId = {TICKET_ID}
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2️⃣ tr — Nodo reasignado (transactions tipo 100/101)
# MAGIC
# MAGIC Si vacío → `bgt_reassigned_nodes_id` será NULL en destino.
# MAGIC Orden=1 (por t_TransactionsId) es el que gana.

# COMMAND ----------

# ETL: tabla intermedia tr
spark.sql(f"""
SELECT t_betticketsnr, t_NodesNr2, custum_id
FROM {T_ETL}_tr
WHERE t_betticketsnr = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: transactions tipo 100/101 + layout_careers
spark.sql(f"""
SELECT t2.t_betticketsnr, t2.t_NodesNr2, t2.t_TransactionsId,
       t3.custum_id,
       ROW_NUMBER() OVER (PARTITION BY t2.t_betticketsnr ORDER BY t2.t_TransactionsId) Orden
FROM {T_PAY}.transactions t2
LEFT OUTER JOIN {T_LAY} t3
    ON (t2.t_NodesNr2 = t3.bgt_nodes_id AND t3.src_system_id = {SISTEMA})
WHERE t2.t_betticketsnr = {TICKET_ID}
  AND t2.t_transactiontypesnr IN (100, 101)
  AND t2.t_NodesNr2 <> 0
ORDER BY t2.t_TransactionsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3️⃣ be — Bets del ticket

# COMMAND ----------

# ETL: tabla intermedia be
spark.sql(f"""
SELECT be_X, be_Y, be_NumberOfWays, be_Stake, be_Stake / 100.00 be_Stake_calc,
       be_BetsId, be_BetticketsNr
FROM {T_ETL}_be
WHERE be_BetticketsNr = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: bets
spark.sql(f"""
SELECT be_X, be_Y, be_NumberOfWays, be_Stake, be_Stake / 100.00 be_Stake_calc,
       be_BetsId, be_BetticketsNr
FROM {T_SRC}.bets
WHERE be_BetticketsNr = {TICKET_ID}
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4️⃣ br — BetResults y tipo de pata (TL_Type)
# MAGIC
# MAGIC - `TL_Type IN (13004, 13008, 13032)` → pata **COMPLEJA** → va a `acp`
# MAGIC - `TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)` → pata **SIMPLE** → va a `asp`
# MAGIC - Otros TL_Type → NO clasificados → pata NO migrada

# COMMAND ----------

# ETL: tabla intermedia br
spark.sql(f"""
SELECT br_odd, br_SettlementOdd, br_TL_Type, br_Status,
       br_BetProductTypesNr, br_BetProductSubTypesNr,
       br_L_isBankLeg, br_Customid, br_IsPaybackResult,
       br_BetsNr, br_ResultsNr, br_BetResultsId, br_BetTypeLegsNr,
       be_BetticketsNr, br_VL_Place
FROM {T_ETL}_br
WHERE be_BetticketsNr = {TICKET_ID}
ORDER BY br_TL_Type
""").display()

# COMMAND ----------

# Fuente raw: betresults agrupado por tipo de pata
# Tipos fuera de los rangos conocidos → pata SIN CLASIFICAR → descuadre de volumetría
spark.sql(f"""
SELECT br.br_TL_Type,
       COUNT(*)  n_betresults,
       MIN(br.br_VL_Place) min_vl_place,
       MAX(br.br_VL_Place) max_vl_place,
       CASE WHEN br.br_TL_Type IN (13004, 13008, 13032)
                 THEN 'COMPLEJA (acp)'
            WHEN br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
                 THEN 'SIMPLE (asp)'
            ELSE 'SIN CLASIFICAR'
       END tipo_pata
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br ON be.be_BetsId = br.br_BetsNr
WHERE be.be_BetticketsNr = {TICKET_ID}
GROUP BY br.br_TL_Type
ORDER BY br.br_TL_Type
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5️⃣ btai + aux2 — Info mercado / deporte
# MAGIC
# MAGIC Causa habitual de campos `game`, `event`, `sport`, `league`, `cod_event` = 0 / '':
# MAGIC - `aux2`: dedup global por `btai_BetResultsNr` (ORDER BY btai_EventId DESC). Lo usan `acp` y `asp` para IsLive/EventStartDate.
# MAGIC - `btai`: dedup restringido al ticket (ORDER BY btai_EventId DESC, btai_GameName). Lo usa `asp` para datos de mercado.
# MAGIC - Si `btai_BetResultsNr` no encuentra coincidencia en `br_ResultsNr` → COALESCE devuelve 0 / ''.

# COMMAND ----------

# ETL: tabla intermedia btai (via br_ResultsNr de este ticket)
spark.sql(f"""
SELECT btai.*
FROM {T_ETL}_btai btai
WHERE btai.btai_BetResultsNr IN (
    SELECT br_ResultsNr FROM {T_ETL}_br WHERE be_BetticketsNr = {TICKET_ID}
)
""").display()

# COMMAND ----------

# ETL: tabla intermedia aux2 (para este ticket)
spark.sql(f"""
SELECT *
FROM {T_ETL}_aux2
WHERE btai_BetTicketsNr = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: betticketadditionalinfos — todos los registros para este ticket
spark.sql(f"""
SELECT btai_BetResultsNr, btai_BetTicketsNr,
       btai_EventId, btai_EventName, btai_GameId, btai_GameName, btai_GameShortName,
       btai_GameTypesNr, btai_CountryId, btai_CountryName,
       btai_SportsId, btai_SportsName, btai_LeagueId, btai_LeagueName,
       btai_IsLive, btai_EventStartDate, btai_ResultName
FROM {T_SRC}.betticketadditionalinfos
WHERE btai_BetTicketsNr = {TICKET_ID}
ORDER BY btai_BetResultsNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6️⃣ br_be — BetResults filtrados por tipo complejo (TL_Type IN 13004/13008/13032)

# COMMAND ----------

# ETL: tabla intermedia br_be
spark.sql(f"""
SELECT *
FROM {T_ETL}_br_be
WHERE be_BetticketsNr = {TICKET_ID}
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7️⃣ moac / moas — Multiplicador original
# MAGIC
# MAGIC - `moac`: patas COMPLEJAS — clave `OriginalOfferedOdds` en betresultproperties (br_TL_Type <> 12997)
# MAGIC - `moas`: patas SIMPLES — misma clave (LEFT JOIN, puede ser NULL → destino = NULL)
# MAGIC - Si brp_value está en formato europeo (coma decimal) → replace(',','.') corrige

# COMMAND ----------

# ETL: tabla intermedia moac
spark.sql(f"""
SELECT bt_betticketsid, brp_betresultsnr, MultiplicadorOriginal
FROM {T_ETL}_moac
WHERE bt_betticketsid = {TICKET_ID}
""").display()

# COMMAND ----------

# ETL: tabla intermedia moas
spark.sql(f"""
SELECT bt_betticketsid, brp_BetResultsNr, MultiplicadorOriginal
FROM {T_ETL}_moas
WHERE bt_betticketsid = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: betresultproperties — clave OriginalOfferedOdds por pata
# NULL → MultiplicadorOriginal caerá a NULL (moas) o a btl_odd / br_odd (moac según TL_Type)
spark.sql(f"""
SELECT brp.brp_betresultsnr, brp.brp_key, brp.brp_value,
       br.br_TL_Type, br.br_BetResultsId,
       CASE WHEN br.br_TL_Type IN (13004, 13008, 13032) THEN 'COMPLEJA'
            ELSE 'SIMPLE' END tipo_pata
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br ON be.be_BetsId = br.br_BetsNr
LEFT JOIN {T_SRC}.betresultproperties brp
    ON brp.brp_betresultsnr = br.br_BetResultsId
   AND brp.brp_key = 'OriginalOfferedOdds'
WHERE be.be_BetticketsNr = {TICKET_ID}
ORDER BY br.br_TL_Type
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8️⃣ acp — Patas complejas (TL_Type IN 13004 / 13008 / 13032)

# COMMAND ----------

# ETL: tabla intermedia acp
spark.sql(f"""
SELECT IdTicket, CodBetLegTypes, IdResults, CodResults,
       ImporteApostadoTicket, MultiplicadorInicial, MultiplicadorResolucion, MultiplicadorOriginal,
       CodProducto, CodSubproducto, CodTipoPata, Status, BankLegs,
       Lineas, Selecciones, CodEvento, GameName, CodSports, CodLeague,
       EnDirecto, IsPayBack, Combinada, TipoComplejidadPata
FROM {T_ETL}_acp
WHERE IdTicket = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: bettypelegs (odds de patas complejas)
# btl_odd y btl_SettlementOdd son los que usa el ETL para initial/settlement_multiplier en acp
spark.sql(f"""
SELECT btl.btl_BettypeLegsId, btl.btl_BetsNr,
       btl.btl_odd, btl.btl_SettlementOdd, btl.btl_SettlementTimestamp, btl.btl_Status,
       br.br_TL_Type, br.br_BetTypeLegsNr, br.br_BetResultsId
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br
    ON br.br_TL_Type IN (13004, 13008, 13032) AND be.be_BetsId = br.br_BetsNr
JOIN {T_SRC}.bettypelegs btl
    ON be.be_BetsId = btl.btl_BetsNr AND br.br_BetTypeLegsNr = btl.btl_BettypeLegsId
WHERE be.be_BetticketsNr = {TICKET_ID}
ORDER BY btl.btl_BettypeLegsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 9️⃣ asp — Patas simples (TL_Type IN 12997 / 12998 / 13000 / 13001 / 13002 / 13016 / 13064 / 13128 / 13256)

# COMMAND ----------

# ETL: tabla intermedia asp
spark.sql(f"""
SELECT IdTicket, BetLegTypesId, IdResults, CodResults,
       ImporteApostadoTicket, MultiplicadorInicial, MultiplicadorResolucion, MultiplicadorOriginal,
       CodProducto, CodSubproducto, CodTipoPata, Status, BankLegs,
       Lineas, Selecciones, CodEvento, GameName, CodSports, CodLeague,
       EnDirecto, Pronostico, IsPayBack, Combinada, TipoComplejidadPata
FROM {T_ETL}_asp
WHERE IdTicket = {TICKET_ID}
""").display()

# COMMAND ----------

# Fuente raw: betresults (odds de patas simples)
# br_odd y br_SettlementOdd son los que usa el ETL para initial/settlement_multiplier en asp
spark.sql(f"""
SELECT br.br_BetResultsId, br.br_ResultsNr, br.br_TL_Type,
       br.br_odd, br.br_SettlementOdd, br.br_SettlementTimestamp,
       br.br_BetProductTypesNr, br.br_BetProductSubTypesNr,
       br.br_Status, br.br_L_isBankLeg, br.br_IsPaybackResult
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br
    ON br.br_TL_Type IN (12998, 12997, 13000, 13001, 13002, 13016, 13064, 13128, 13256)
   AND be.be_BetsId = br.br_BetsNr
WHERE be.be_BetticketsNr = {TICKET_ID}
ORDER BY br.br_TL_Type
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 🔟 result + auxcab — Unión complejas+simples y renombrado a snake_case

# COMMAND ----------

# ETL: tabla intermedia result (UNION ALL acp + asp, con Sistema añadido)
spark.sql(f"""
SELECT Sistema, IdTicket, CodBetLegTypes, IdResults, CodResults,
       ImporteApostadoTicket, MultiplicadorInicial, MultiplicadorResolucion, MultiplicadorOriginal,
       CodProducto, CodSubproducto, CodTipoPata, Status, BankLegs,
       Lineas, Selecciones, CodEvento, GameName, CodSports, CodLeague,
       EnDirecto, IsPayBack, Combinada, TipoComplejidadPata
FROM {T_ETL}_result
WHERE Sistema = {SISTEMA} AND IdTicket = {TICKET_ID}
ORDER BY CodBetLegTypes, IdResults
""").display()

# COMMAND ----------

# ETL: tabla intermedia auxcab (snake_case, pre-filtro de nodos activos)
spark.sql(f"""
SELECT src_system_id, bet_ticket_id, results_id, cod_results,
       bet_ticket_local_creation_date, bet_ticket_amount,
       initial_multiplier, settlement_multiplier, original_multiplier,
       cod_bet_leg_types, cod_product, cod_subproduct,
       cod_combined_leg_type, cod_status, is_bank, is_payback, is_combined,
       complexity_leg_type, bgt_nodes_id, bgt_reassigned_nodes_id,
       cod_market_type, game, game_short_name, cod_event, event,
       cod_sport, sport, cod_country, country, cod_league, league,
       is_live, forecast, event_start_date, original_multiplier, cod_game
FROM {T_ETL}_auxcab
WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TICKET_ID}
ORDER BY cod_bet_leg_types, results_id
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 🔎 Ticket completo — origen / destino / todas las tablas ETL intermedias

# COMMAND ----------

# Origen: ticketscabecerapata (LHF) — todas las patas del ticket
spark.sql(f"""
SELECT * FROM {T_ORIG}
WHERE IdTicket = {TICKET_ID} AND Sistema = '{SISTEMA}'
ORDER BY IdResults, CodBetLegTypes
""").display()

# COMMAND ----------

# Destino: silver staging — todas las patas del ticket
spark.sql(f"""
SELECT * FROM {T_DEST}
WHERE bet_ticket_id = {TICKET_ID} AND src_system_id = {SISTEMA}
ORDER BY results_id, cod_bet_leg_types
""").display()

# COMMAND ----------

# Comparativa pata a pata (origen vs destino)
spark.sql(f"""
SELECT
    COALESCE(CAST(tc.IdResults AS STRING), '(solo dest)') id_results_orig,
    COALESCE(CAST(v.results_id  AS STRING), '(solo orig)') results_id_dest,
    tc.CodBetLegTypes      cod_leg_orig,
    v.cod_bet_leg_types    cod_leg_dest,
    tc.CodProducto         cod_prod_orig,
    v.cod_product          cod_prod_dest,
    tc.CodSubproducto      cod_subprod_orig,
    v.cod_subproduct       cod_subprod_dest,
    tc.ImporteApostadoTicket  importe_orig,
    v.bet_ticket_amount       importe_dest,
    tc.MultiplicadorInicial   mult_ini_orig,
    v.initial_multiplier      mult_ini_dest,
    tc.MultiplicadorResolucion mult_res_orig,
    v.settlement_multiplier   mult_res_dest,
    tc.MultiplicadorOriginal  mult_ori_orig,
    v.original_multiplier     mult_ori_dest,
    tc.Status                 status_orig,
    v.cod_status              status_dest,
    tc.CodTipoPata            tipo_pata_orig,
    v.cod_combined_leg_type   tipo_pata_dest,
    tc.CodEvento              cod_evento_orig,
    v.cod_event               cod_evento_dest
FROM {T_ORIG} tc
FULL OUTER JOIN {T_DEST} v
    ON  tc.Sistema        = v.src_system_id
    AND tc.IdResults      = v.results_id
    AND tc.CodBetLegTypes = v.cod_bet_leg_types
    AND tc.CodProducto    = v.cod_product
    AND tc.CodSubproducto = v.cod_subproduct
WHERE (tc.IdTicket = {TICKET_ID} AND tc.Sistema = '{SISTEMA}')
   OR (v.bet_ticket_id   = {TICKET_ID} AND v.src_system_id = {SISTEMA})
ORDER BY COALESCE(tc.IdResults, v.results_id)
""").display()

# COMMAND ----------

# Todas las tablas ETL intermedias de un vistazo
spark.sql(f"SELECT * FROM {T_ETL}_bt      WHERE bt_BetTicketsId    = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_tr      WHERE t_betticketsnr     = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_be      WHERE be_BetticketsNr    = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_br      WHERE be_BetticketsNr    = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_br_be   WHERE be_BetticketsNr    = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_moac    WHERE bt_betticketsid    = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_moas    WHERE bt_betticketsid    = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_aux2    WHERE btai_BetTicketsNr  = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_acp     WHERE IdTicket           = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_asp     WHERE IdTicket           = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_result  WHERE Sistema = {SISTEMA} AND IdTicket = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_auxcab  WHERE src_system_id = {SISTEMA} AND bet_ticket_id = {TICKET_ID}").display()
