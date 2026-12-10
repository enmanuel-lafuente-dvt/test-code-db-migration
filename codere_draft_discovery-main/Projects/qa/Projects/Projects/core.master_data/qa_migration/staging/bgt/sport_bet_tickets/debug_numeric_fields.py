# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Debug Manual Descuadres — BGT Sport Bet Tickets
# MAGIC
# MAGIC Pon el TICKET_ID y lanza la celda del campo que quieras investigar.
# MAGIC Cada celda indica a qué query/step del ETL pertenece el campo.
# MAGIC
# MAGIC | Campo destino | Step ETL (bgt_sport_bet_ticket.py) |
# MAGIC |---|---|
# MAGIC | bet_ticket_x | `first_step` → Bets.be_X (+ fallback BetDefinitions si be_X=0) |
# MAGIC | bet_ticket_number_selections | `SeleccionesTicket_query` → betticketadditionalinfos |
# MAGIC | bet_ticket_number_live | `SeleccionesTicket_query` → btai_IsLive=true |
# MAGIC | bet_ticket_number_not_live | `SeleccionesTicket_query` → btai_IsLive=false |
# MAGIC | bet_ticket_number_lines | `NumLineas_query` → BetResults por br_TL_Type |
# MAGIC | bet_ticket_number_sports | `SportsTicket_query` → sports_bgt_mapping por dim_sport_id |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Configuración — ajusta estos valores antes de lanzar

# COMMAND ----------

LICENSE   = "madrid"     # victoria | valencia | madrid
SISTEMA   = "3"          # victoria=2 | valencia=1 | madrid=3
TICKET_ID = 0            # <- PON AQUÍ EL ID A INVESTIGAR

T_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera"
T_DEST = f"pr_silver_staging.bgt.bgt_sport_bet_ticket_{LICENSE}"
T_ETL  = f"pr_silver_staging.etl.aux_bgt_sport_bet_ticket_{LICENSE}"
T_SRC  = f"pr_silver_bgt_{LICENSE}.{LICENSE}_bettingservice"
T_MAP  = "pr_silver_staging.bgt.sports_bgt_mapping"

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | TICKET_ID={TICKET_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣ X — ETL: `first_step` → `Bets.be_X` (con fallback `BetDefinitions.bd_X_Value` si be_X=0)

# COMMAND ----------

# Valor en tabla ETL intermedia first_step
spark.sql(f"""
SELECT bet_ticket_id, bet_ticket_x, bet_ticket_y, bet_ticket_number_of_ways
FROM {T_ETL}_first_step
WHERE bet_ticket_id = {TICKET_ID}
""").display()

# COMMAND ----------

# Valor real en fuente: be_X directo + fallback BetDefinitions (como aplica LHF)
# be_x_directo=0 y bd_x_fallback!=0 → el ETL no aplica ese fallback → descuadre
spark.sql(f"""
SELECT
    be.be_BetsId,
    be.be_X                AS be_x_directo,
    MIN(bd.bd_X_Value)     AS bd_x_fallback,
    CASE
        WHEN be.be_X = 0 AND COALESCE(MIN(bd.bd_X_Value), 0) != 0
        THEN MIN(bd.bd_X_Value)
        ELSE be.be_X
    END                    AS x_que_usa_lhf
FROM {T_SRC}.bets be
LEFT JOIN {T_SRC}.betdefinitions bd ON bd.bd_BetsNr = be.be_BetsId
WHERE be.be_BetticketsNr = {TICKET_ID}
GROUP BY be.be_BetsId, be.be_X
ORDER BY be.be_BetsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2️⃣ Selecciones / NumIsLive / NumIsNotLive — ETL: `SeleccionesTicket_query` → `betticketadditionalinfos` + LEFT JOIN `sports_bgt_mapping` (sport_bgt_code)

# COMMAND ----------

# Valor en tabla ETL intermedia selecciones_ticket
spark.sql(f"""
SELECT bet_ticket_id, NumIsLive, NumIsNotLive, Selecciones, IdClasificacionTicket
FROM {T_ETL}_selecciones_ticket
WHERE bet_ticket_id = {TICKET_ID}
""").display()

# COMMAND ----------

# Filas en betticketadditionalinfos (fuente)
# COUNT con Orden=1 debe coincidir con Selecciones en origen
spark.sql(f"""
SELECT
    btai_betticketsnr, btai_BetResultsNr, btai_SportsId, btai_IsLive,
    ROW_NUMBER() OVER (
        PARTITION BY btai_betticketsnr, btai_BetResultsNr
        ORDER BY btai_EventId DESC, btai_CultureId DESC
    ) AS orden_dedup
FROM {T_SRC}.betticketadditionalinfos
WHERE btai_betticketsnr = {TICKET_ID}
ORDER BY btai_BetResultsNr, orden_dedup
""").display()

# COMMAND ----------

# btai_SportsId vs sports_bgt_mapping (por sport_bgt_code)
# sport_bgt_name=NULL → sport no catalogado, cuenta igualmente
# sport_bgt_name='Mejora tu premio' → excluido del conteo
spark.sql(f"""
SELECT DISTINCT btai.btai_SportsId,
       tsp.sport_bgt_code, tsp.sport_bgt_name, tsp.dim_sport_id, tsp.dim_sport_name
FROM {T_SRC}.betticketadditionalinfos btai
LEFT JOIN {T_MAP} tsp ON tsp.sport_bgt_code = btai.btai_SportsId
WHERE btai.btai_betticketsnr = {TICKET_ID}
ORDER BY btai.btai_SportsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3️⃣ Lineas — ETL: `NumLineas_query` → `BetResults` por `br_TL_Type`

# COMMAND ----------

# Valor en tabla ETL intermedia num_lineas
spark.sql(f"""
SELECT IdTicket AS bet_ticket_id, NumLineas
FROM {T_ETL}_num_lineas
WHERE IdTicket = {TICKET_ID}
""").display()

# COMMAND ----------

# Tipos br_TL_Type en fuente para ese ticket
# Tipos fuera de (12998,13000,13001,13002,13004,13008,13016,13032,13064,13128,13256) → no contemplados → NumLineas incorrecto
spark.sql(f"""
SELECT br.br_TL_Type, COUNT(*) AS n_betresults,
       MIN(br.br_VL_Place) AS min_vl_place, MAX(br.br_VL_Place) AS max_vl_place
FROM {T_SRC}.bets be
JOIN {T_SRC}.betresults br ON be.be_BetsId = br.br_BetsNr
WHERE be.be_BetticketsNr = {TICKET_ID}
GROUP BY br.br_TL_Type
ORDER BY br.br_TL_Type
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4️⃣ NumberSports — ETL: `SportsTicket_query` → `betticketadditionalinfos` + INNER JOIN `sports_bgt_mapping` (dim_sport_id)

# COMMAND ----------

# Valor en tabla ETL intermedia sports_ticket
spark.sql(f"""
SELECT bet_ticket_id, SportCode, SportsId, IdDeporte, NumberSports
FROM {T_ETL}_sports_ticket
WHERE bet_ticket_id = {TICKET_ID}
""").display()

# COMMAND ----------

# btai_SportsId vs sports_bgt_mapping (por dim_sport_id — ojo: clave distinta a Selecciones)
# dim_sport_name=NULL → INNER JOIN lo excluye → NumberSports=0 por COALESCE
spark.sql(f"""
SELECT DISTINCT btai.btai_SportsId,
       tsp.dim_sport_id, tsp.dim_sport_name,
       tsp.sport_bgt_code, tsp.sport_bgt_name
FROM {T_SRC}.betticketadditionalinfos btai
LEFT JOIN {T_MAP} tsp ON tsp.dim_sport_id = btai.btai_SportsId
WHERE btai.btai_betticketsnr = {TICKET_ID}
ORDER BY btai.btai_SportsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 🔎 Ticket completo — origen / destino / todas las tablas ETL intermedias

# COMMAND ----------

# Origen (TicketsCabecera LHF)
spark.sql(f"SELECT * FROM {T_ORIG} WHERE IdTicket = {TICKET_ID} AND Sistema = '{SISTEMA}'").display()

# COMMAND ----------

# Destino (Silver Staging)
spark.sql(f"SELECT * FROM {T_DEST} WHERE bet_ticket_id = {TICKET_ID} AND src_system_id = {SISTEMA}").display()

# COMMAND ----------

# Todas las tablas ETL intermedias de un vistazo
spark.sql(f"SELECT bet_ticket_id, bet_ticket_x, bet_ticket_y, bet_ticket_number_of_ways FROM {T_ETL}_first_step WHERE bet_ticket_id = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_selecciones_ticket WHERE bet_ticket_id = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_num_lineas WHERE IdTicket = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_sports_ticket WHERE bet_ticket_id = {TICKET_ID}").display()
spark.sql(f"SELECT bet_ticket_id, bet_ticket_x, bet_ticket_number_selections, bet_ticket_number_live, bet_ticket_number_not_live, bet_ticket_number_lines, bet_ticket_number_sports FROM {T_ETL}_final WHERE bet_ticket_id = {TICKET_ID}").display()
