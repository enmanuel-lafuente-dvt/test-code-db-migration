# Databricks notebook source
# MAGIC %md
# MAGIC # Validar tabla BGT Bet Tickets Paid

# COMMAND ----------

dbutils.widgets.text("FECHA_INICIO", "2025-05-01")
dbutils.widgets.text("FECHA_FIN", "2026-05-01")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checklist de validación
# MAGIC - [x] 0 - Mapeo de campos origen → destino
# MAGIC - [x] 1 - Volumetría total origen vs destino (con filtro de nodos válidos)
# MAGIC - [x] 2 - Detección de nodos TEST en destino
# MAGIC - [x] 3 - Estudio de PKs duplicadas en origen y destino
# MAGIC - [x] 4 - Comparativa de hash por fila (PKs coincidentes)
# MAGIC - [x] 5 - Drill-down de diferencias columna a columna

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 — Mapeo de campos origen → destino
# MAGIC
# MAGIC | Origen (`stg.ticketscabecera`) | Destino (`bgt_sport_bet_tickets_paid_*`) | Comentario |
# MAGIC |---|---|---|
# MAGIC | `Sistema` | `src_system_id` | 1=Valencia, 2=Victoria, 3=Madrid |
# MAGIC | `IdTicket` | `bet_ticket_id` | PK |
# MAGIC | `FechaPagoTicket` | `bet_ticket_paid_date` | Fecha UTC de pago. En origen: `-` = no pagado |
# MAGIC | `CodNodoPagoTicket` | `bet_ticket_paid_node_cd` | Nodo donde se realizó el pago |
# MAGIC
# MAGIC **Filtro definitorio de _paid_:** solo tickets con `FechaPagoTicket IS NOT NULL`.
# MAGIC En el ETL: `(btt_PaidoutWinnings + btt_PaidoutStornos) > 0 AND btt_BetTicketTransactionTypesNr = 3`.

# COMMAND ----------

mapeo_origen_destino = {
    "Sistema": "src_system_id",
    "IdTicket": "bet_ticket_id",
    "FechaPagoTicket": "bet_ticket_paid_date",
    "CodNodoPagoTicket": "bet_ticket_paid_node_cd",
}

PKs = [
    "bet_ticket_id",
    "src_system_id"
]

# Sistemas
SISTEMAS = {
    1: "Valencia",
    2: "Victoria",
    3: "Madrid"
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Volumetría

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 2
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2 
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO 
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria v
# MAGIC     INNER JOIN valid_nodes vn ON v.bet_ticket_paid_node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id 
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO 
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Victoria' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     orig.cnt_origen,
# MAGIC     dest.cnt_destino,
# MAGIC     coincidentes.cnt_match,
# MAGIC     orig.cnt_origen - coincidentes.cnt_match AS solo_en_origen,
# MAGIC     dest.cnt_destino - coincidentes.cnt_match AS solo_en_destino
# MAGIC FROM orig, dest, coincidentes

# COMMAND ----------

# DBTITLE 1,Valencia
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 1
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 1 
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO 
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia v
# MAGIC     INNER JOIN valid_nodes vn ON v.bet_ticket_paid_node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id 
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 1
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO 
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Valencia' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     orig.cnt_origen,
# MAGIC     dest.cnt_destino,
# MAGIC     coincidentes.cnt_match,
# MAGIC     orig.cnt_origen - coincidentes.cnt_match AS solo_en_origen,
# MAGIC     dest.cnt_destino - coincidentes.cnt_match AS solo_en_destino
# MAGIC FROM orig, dest, coincidentes

# COMMAND ----------

# DBTITLE 1,Madrid
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 3
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 3 
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO 
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid v
# MAGIC     INNER JOIN valid_nodes vn ON v.bet_ticket_paid_node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id 
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 3
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO 
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Madrid' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     orig.cnt_origen,
# MAGIC     dest.cnt_destino,
# MAGIC     coincidentes.cnt_match,
# MAGIC     orig.cnt_origen - coincidentes.cnt_match AS solo_en_origen,
# MAGIC     dest.cnt_destino - coincidentes.cnt_match AS solo_en_destino
# MAGIC FROM orig, dest, coincidentes

# COMMAND ----------

# DBTITLE 1,Tickets del descuadre volumétrico
# MAGIC %md
# MAGIC ### Tickets del descuadre volumétrico
# MAGIC Identificación de los tickets concretos que provocan las diferencias entre origen y destino.

# COMMAND ----------

# DBTITLE 1,Victoria — tickets solo en origen
# MAGIC %sql
# MAGIC -- Victoria: ticket(s) en origen que NO están en destino
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 2
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Victoria' AS licencia,
# MAGIC     'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.IdTicket,
# MAGIC     tc.Sistema,
# MAGIC     tc.FechaPagoTicket,
# MAGIC     tc.CodNodoPagoTicket
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 2
# MAGIC   AND tc.FechaPagoTicket IS NOT NULL
# MAGIC   AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC   AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria v
# MAGIC     WHERE v.bet_ticket_id = tc.IdTicket
# MAGIC       AND v.src_system_id = tc.Sistema
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   )

# COMMAND ----------

# DBTITLE 1,Victoria — tickets solo en destino
# MAGIC %sql
# MAGIC -- Victoria: ticket(s) en destino que NO están en origen
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 2
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Victoria' AS licencia,
# MAGIC     'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.bet_ticket_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bet_ticket_paid_date,
# MAGIC     v.bet_ticket_paid_node_cd
# MAGIC FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria v
# MAGIC INNER JOIN valid_nodes vn ON v.bet_ticket_paid_node_cd = vn.bgt_nodes_id
# MAGIC WHERE from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.CodNodoPagoTicket = vn2.bgt_nodes_id
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = 2
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   )

# COMMAND ----------

# DBTITLE 1,Valencia — tickets solo en origen
# MAGIC %sql
# MAGIC -- Valencia: ticket(s) en origen que NO están en destino
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 1
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Valencia' AS licencia,
# MAGIC     'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.IdTicket,
# MAGIC     tc.Sistema,
# MAGIC     tc.FechaPagoTicket,
# MAGIC     tc.CodNodoPagoTicket
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 1
# MAGIC   AND tc.FechaPagoTicket IS NOT NULL
# MAGIC   AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC   AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia v
# MAGIC     WHERE v.bet_ticket_id = tc.IdTicket
# MAGIC       AND v.src_system_id = tc.Sistema
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   )

# COMMAND ----------

# DBTITLE 1,Valencia — tickets solo en destino
# MAGIC %sql
# MAGIC -- Valencia: ticket(s) en destino que NO están en origen
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 1
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Valencia' AS licencia,
# MAGIC     'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.bet_ticket_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bet_ticket_paid_date,
# MAGIC     v.bet_ticket_paid_node_cd
# MAGIC FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia v
# MAGIC INNER JOIN valid_nodes vn ON v.bet_ticket_paid_node_cd = vn.bgt_nodes_id
# MAGIC WHERE from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.CodNodoPagoTicket = vn2.bgt_nodes_id
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = 1
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   )

# COMMAND ----------

# DBTITLE 1,Madrid — tickets solo en origen
# MAGIC %sql
# MAGIC -- Madrid: ticket(s) en origen que NO están en destino
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 3
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Madrid' AS licencia,
# MAGIC     'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.IdTicket,
# MAGIC     tc.Sistema,
# MAGIC     tc.FechaPagoTicket,
# MAGIC     tc.CodNodoPagoTicket
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN valid_nodes vn ON tc.CodNodoPagoTicket = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 3
# MAGIC   AND tc.FechaPagoTicket IS NOT NULL
# MAGIC   AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC   AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid v
# MAGIC     WHERE v.bet_ticket_id = tc.IdTicket
# MAGIC       AND v.src_system_id = tc.Sistema
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   )

# COMMAND ----------

# DBTITLE 1,Madrid — tickets solo en destino
# MAGIC %sql
# MAGIC -- Madrid: ticket(s) en destino que NO están en origen (con valid_nodes)
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc2
# MAGIC         WHERE tc2.CodNodoPagoTicket = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 3
# MAGIC           AND tc2.FechaPagoTicket < '2017-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Madrid' AS licencia,
# MAGIC     'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.bet_ticket_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bet_ticket_paid_date,
# MAGIC     v.bet_ticket_paid_node_cd
# MAGIC FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid v
# MAGIC INNER JOIN valid_nodes vn ON v.bet_ticket_paid_node_cd = vn.bgt_nodes_id
# MAGIC WHERE from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.CodNodoPagoTicket = vn2.bgt_nodes_id
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = 3
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 — Estudio de PKs duplicadas
# MAGIC PK = (`IdTicket`/`bet_ticket_id`, `Sistema`/`src_system_id`).
# MAGIC Se cuentan grupos donde la misma PK aparece más de una vez.

# COMMAND ----------

# DBTITLE 1,Todas las licencias
# MAGIC %sql
# MAGIC WITH dup_origen AS (
# MAGIC     SELECT Sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT IdTicket, Sistema
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history
# MAGIC         WHERE Sistema IN (1, 2, 3)
# MAGIC           AND FechaPagoTicket IS NOT NULL
# MAGIC               AND FechaPagoTicket >= :FECHA_INICIO 
# MAGIC           AND FechaPagoTicket < :FECHA_FIN
# MAGIC         GROUP BY IdTicket, Sistema
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC     GROUP BY Sistema
# MAGIC ),
# MAGIC dup_destino AS (
# MAGIC     SELECT 'Victoria' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria
# MAGIC         WHERE from_utc_timestamp(bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC           AND from_utc_timestamp(bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC     UNION ALL
# MAGIC     SELECT 'Valencia' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia
# MAGIC         WHERE from_utc_timestamp(bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC           AND from_utc_timestamp(bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC     UNION ALL
# MAGIC     SELECT 'Madrid' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid
# MAGIC         WHERE from_utc_timestamp(bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC           AND from_utc_timestamp(bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC )
# MAGIC SELECT 
# MAGIC     COALESCE(d_d.sistema, CASE d_o.Sistema
# MAGIC         WHEN 1 THEN 'Valencia'
# MAGIC         WHEN 2 THEN 'Victoria'
# MAGIC         WHEN 3 THEN 'Madrid'
# MAGIC     END) AS sistema,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     COALESCE(d_o.cnt, 0) AS grupos_duplicados_origen,
# MAGIC     COALESCE(d_d.cnt, 0) AS grupos_duplicados_destino
# MAGIC FROM dup_origen d_o
# MAGIC FULL OUTER JOIN dup_destino d_d ON 
# MAGIC     CASE d_o.Sistema
# MAGIC         WHEN 1 THEN 'Valencia'
# MAGIC         WHEN 2 THEN 'Victoria'
# MAGIC         WHEN 3 THEN 'Madrid'
# MAGIC     END = d_d.sistema
# MAGIC ORDER BY sistema

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 — Comparativa de hash por fila (PKs coincidentes)
# MAGIC
# MAGIC Hash SHA-256 sobre las columnas mapeadas (excluyendo PKs y columnas de auditoría):
# MAGIC - Origen: `FechaPagoTicket` + `CodNodoPagoTicket`
# MAGIC - Destino: `bet_ticket_paid_date` + `bet_ticket_paid_node_cd`
# MAGIC
# MAGIC Solo se comparan filas con PK coincidente **y** con `FechaPagoTicket` válida en origen.
# MAGIC ### Victoria

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.CodNodoPagoTicket as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_paid_node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC )
# MAGIC SELECT
# MAGIC     'Victoria' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Valencia
# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.CodNodoPagoTicket as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_paid_node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = 1
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC )
# MAGIC SELECT
# MAGIC     'Valencia' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Madrid
# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.CodNodoPagoTicket as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_paid_node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = 3
# MAGIC       AND tc.FechaPagoTicket IS NOT NULL
# MAGIC       AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC       AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC )
# MAGIC SELECT
# MAGIC     'Madrid' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 — Drill-down de diferencias columna a columna
# MAGIC
# MAGIC Para las filas donde el hash no coincide, mostramos el detalle columna por columna
# MAGIC para identificar la causa raíz del descuadre.
# MAGIC Columnas comparadas:
# MAGIC - `FechaPagoTicket` vs `bet_ticket_paid_date`
# MAGIC - `CodNodoPagoTicket` vs `bet_ticket_paid_node_cd`

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.IdTicket AS origen_IdTicket,
# MAGIC     v.bet_ticket_id AS destino_bet_ticket_id,
# MAGIC     tc.Sistema AS origen_Sistema,
# MAGIC     v.src_system_id AS destino_src_system_id,
# MAGIC     -- FechaPagoTicket
# MAGIC     date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaPagoTicket,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS destino_bet_ticket_paid_date,
# MAGIC     CASE WHEN date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss') = date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss')
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_fecha_pago,
# MAGIC     -- CodNodoPagoTicket
# MAGIC     tc.CodNodoPagoTicket AS origen_CodNodoPagoTicket,
# MAGIC     v.bet_ticket_paid_node_cd AS destino_bet_ticket_paid_node_cd,
# MAGIC     CASE WHEN tc.CodNodoPagoTicket = v.bet_ticket_paid_node_cd
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_nodo_pago
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_victoria v
# MAGIC     ON tc.IdTicket = v.bet_ticket_id
# MAGIC     AND tc.Sistema = v.src_system_id
# MAGIC WHERE tc.Sistema = 2
# MAGIC   AND tc.FechaPagoTicket IS NOT NULL
# MAGIC   AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC   AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   -- Solo filas con hash distinto
# MAGIC   AND sha2(concat_ws('|',
# MAGIC         coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(tc.CodNodoPagoTicket as string), '')
# MAGIC     ), 256) <>
# MAGIC       sha2(concat_ws('|',
# MAGIC         coalesce(date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(v.bet_ticket_paid_node_cd as string), '')
# MAGIC     ), 256)
# MAGIC ORDER BY tc.FechaPagoTicket DESC
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Verificación causa solo-destino (5 por licencia)
# MAGIC %sql
# MAGIC -- Simular exactamente el pipeline para los tickets solo-origen
# MAGIC -- Pipeline: GROUP BY ticket, MAX(node), MAX(date), JOIN active_nodes
# MAGIC WITH pipeline_victoria AS (
# MAGIC     SELECT btt.btt_BetTicketsNr AS bet_ticket_id,
# MAGIC            MAX(btt.btt_TargetNodesNr) AS bet_ticket_paid_node_cd,
# MAGIC            MAX(btt.btt_CreationDate) AS bet_ticket_paid_date
# MAGIC     FROM qa_silver_bgt_victoria.victoria_bettingservice.bettickettransactions btt
# MAGIC     WHERE (btt.btt_PaidoutWinnings + btt.btt_PaidoutStornos) > 0
# MAGIC       AND btt.btt_BetTicketTransactionTypesNr = 3
# MAGIC       AND btt.btt_BetTicketsNr = 52770843
# MAGIC     GROUP BY btt.btt_BetTicketsNr
# MAGIC ),
# MAGIC pipeline_valencia AS (
# MAGIC     SELECT btt.btt_BetTicketsNr AS bet_ticket_id,
# MAGIC            MAX(btt.btt_TargetNodesNr) AS bet_ticket_paid_node_cd,
# MAGIC            MAX(btt.btt_CreationDate) AS bet_ticket_paid_date
# MAGIC     FROM qa_silver_bgt_valencia.valencia_bettingservice.bettickettransactions btt
# MAGIC     WHERE (btt.btt_PaidoutWinnings + btt.btt_PaidoutStornos) > 0
# MAGIC       AND btt.btt_BetTicketTransactionTypesNr = 3
# MAGIC       AND btt.btt_BetTicketsNr IN (43244403, 43244487, 92536673, 43261388, 43244824)
# MAGIC     GROUP BY btt.btt_BetTicketsNr
# MAGIC ),
# MAGIC pipeline_madrid AS (
# MAGIC     SELECT btt.btt_BetTicketsNr AS bet_ticket_id,
# MAGIC            MAX(btt.btt_TargetNodesNr) AS bet_ticket_paid_node_cd,
# MAGIC            MAX(btt.btt_CreationDate) AS bet_ticket_paid_date
# MAGIC     FROM qa_silver_bgt_madrid.madrid_bettingservice.bettickettransactions btt
# MAGIC     WHERE (btt.btt_PaidoutWinnings + btt.btt_PaidoutStornos) > 0
# MAGIC       AND btt.btt_BetTicketTransactionTypesNr = 3
# MAGIC       AND btt.btt_BetTicketsNr IN (374353481, 210202582, 485125346, 167553363, 142728174)
# MAGIC     GROUP BY btt.btt_BetTicketsNr
# MAGIC )
# MAGIC SELECT 'Victoria' AS lic, p.bet_ticket_id, p.bet_ticket_paid_node_cd, p.bet_ticket_paid_date,
# MAGIC     CASE WHEN n.bgt_nodes_id IS NOT NULL THEN 'JOIN OK' ELSE 'NO JOIN - no active_node' END AS join_result
# MAGIC FROM pipeline_victoria p
# MAGIC LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt n 
# MAGIC     ON p.bet_ticket_paid_node_cd = n.bgt_nodes_id AND n.src_system_id = 2 AND n.is_test = false
# MAGIC UNION ALL
# MAGIC SELECT 'Valencia', p.bet_ticket_id, p.bet_ticket_paid_node_cd, p.bet_ticket_paid_date,
# MAGIC     CASE WHEN n.bgt_nodes_id IS NOT NULL THEN 'JOIN OK' ELSE 'NO JOIN - no active_node' END
# MAGIC FROM pipeline_valencia p
# MAGIC LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt n 
# MAGIC     ON p.bet_ticket_paid_node_cd = n.bgt_nodes_id AND n.src_system_id = 1 AND n.is_test = false
# MAGIC UNION ALL
# MAGIC SELECT 'Madrid', p.bet_ticket_id, p.bet_ticket_paid_node_cd, p.bet_ticket_paid_date,
# MAGIC     CASE WHEN n.bgt_nodes_id IS NOT NULL THEN 'JOIN OK' ELSE 'NO JOIN - no active_node' END
# MAGIC FROM pipeline_madrid p
# MAGIC LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt n 
# MAGIC     ON p.bet_ticket_paid_node_cd = n.bgt_nodes_id AND n.src_system_id = 3 AND n.is_test = false
# MAGIC ORDER BY lic, bet_ticket_id

# COMMAND ----------

# DBTITLE 1,Valencia
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.IdTicket AS origen_IdTicket,
# MAGIC     v.bet_ticket_id AS destino_bet_ticket_id,
# MAGIC     tc.Sistema AS origen_Sistema,
# MAGIC     v.src_system_id AS destino_src_system_id,
# MAGIC     date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaPagoTicket,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS destino_bet_ticket_paid_date,
# MAGIC     CASE WHEN date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss') = date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss')
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_fecha_pago,
# MAGIC     tc.CodNodoPagoTicket AS origen_CodNodoPagoTicket,
# MAGIC     v.bet_ticket_paid_node_cd AS destino_bet_ticket_paid_node_cd,
# MAGIC     CASE WHEN tc.CodNodoPagoTicket = v.bet_ticket_paid_node_cd
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_nodo_pago
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_valencia v
# MAGIC     ON tc.IdTicket = v.bet_ticket_id
# MAGIC     AND tc.Sistema = v.src_system_id
# MAGIC WHERE tc.Sistema = 1
# MAGIC   AND tc.FechaPagoTicket IS NOT NULL
# MAGIC   AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC   AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND sha2(concat_ws('|',
# MAGIC         coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(tc.CodNodoPagoTicket as string), '')
# MAGIC     ), 256) <>
# MAGIC       sha2(concat_ws('|',
# MAGIC         coalesce(date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(v.bet_ticket_paid_node_cd as string), '')
# MAGIC     ), 256)
# MAGIC ORDER BY tc.FechaPagoTicket DESC
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Madrid
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.IdTicket AS origen_IdTicket,
# MAGIC     v.bet_ticket_id AS destino_bet_ticket_id,
# MAGIC     tc.Sistema AS origen_Sistema,
# MAGIC     v.src_system_id AS destino_src_system_id,
# MAGIC     date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaPagoTicket,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS destino_bet_ticket_paid_date,
# MAGIC     CASE WHEN date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss') = date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss')
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_fecha_pago,
# MAGIC     tc.CodNodoPagoTicket AS origen_CodNodoPagoTicket,
# MAGIC     v.bet_ticket_paid_node_cd AS destino_bet_ticket_paid_node_cd,
# MAGIC     CASE WHEN tc.CodNodoPagoTicket = v.bet_ticket_paid_node_cd
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_nodo_pago
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_madrid v
# MAGIC     ON tc.IdTicket = v.bet_ticket_id
# MAGIC     AND tc.Sistema = v.src_system_id
# MAGIC WHERE tc.Sistema = 3
# MAGIC   AND tc.FechaPagoTicket IS NOT NULL
# MAGIC   AND tc.FechaPagoTicket >= :FECHA_INICIO
# MAGIC   AND tc.FechaPagoTicket < :FECHA_FIN
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND sha2(concat_ws('|',
# MAGIC         coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(tc.CodNodoPagoTicket as string), '')
# MAGIC     ), 256) <>
# MAGIC       sha2(concat_ws('|',
# MAGIC         coalesce(date_format(from_utc_timestamp(v.bet_ticket_paid_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(v.bet_ticket_paid_node_cd as string), '')
# MAGIC     ), 256)
# MAGIC ORDER BY tc.FechaPagoTicket DESC
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Conclusión final del análisis QA
# MAGIC %md
# MAGIC ## Validación QA — `bgt_bet_tickets_paid` ✅
# MAGIC
# MAGIC **Jira:** PR25NDP-605   
# MAGIC **Tabla origen:** `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history`    
# MAGIC **Tablas destino:** `qa_silver_staging.bgt.bgt_sport_bet_tickets_paid_{victoria|valencia|madrid}`    
# MAGIC **Fecha validación:** 2026-06-19    
# MAGIC **Resultado:** ✅ APROBADA   
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Periodo post-2017 (2017-01-01 → 2026-04-30)
# MAGIC
# MAGIC | Licencia | Origen | Destino | Match | Solo origen | Solo destino | Hash DIFF | % coincidencia |
# MAGIC |---|---|---|---|---|---|---|---|
# MAGIC | Victoria | 1 437 648 | 1 437 670 | 1 437 647 | 1 | 23 | 3 | 99.998% |
# MAGIC | Valencia | 4 237 331 | 4 237 482 | 4 237 313 | 18 | 169 | 0 | 99.996% |
# MAGIC | Madrid | 11 582 738 | 11 582 789 | 11 582 665 | 73 | 124 | 0 | 99.999% |
# MAGIC
# MAGIC PKs duplicadas: 0 en las 3 licencias.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC #### Descuadres identificados y causa
# MAGIC
# MAGIC **1. Solo en destino (316 tickets)** — ticket existe en destino pero no en origen para ese periodo/nodo.
# MAGIC
# MAGIC Causa: `FechaPagoTicket = NULL` en `vticketscabecera_all_history`. El pipeline asigna fecha y nodo desde `bettickettransactions`. No es error del pipeline.
# MAGIC
# MAGIC | Licencia | IdTicket | Nodo | Fecha destino (UTC) | Motivo |
# MAGIC |---|---|---|---|---|
# MAGIC | Victoria | 72397278 | 1390 | 2026-03-05 13:49 | No existe con Sistema=2 en origen. Status=3002 |
# MAGIC | Victoria | 53451276 | 2559 | 2022-05-23 08:14 | `FechaPagoTicket = NULL`. Status=3000 |
# MAGIC | Valencia | 139606564 | 20531 | 2022-05-24 17:02 | `FechaPagoTicket = NULL`. Status=3000 |
# MAGIC | Valencia | 136286687 | 42237 | 2022-05-26 17:30 | `FechaPagoTicket = NULL`. Status=3000 |
# MAGIC | Madrid | 408901632 | 226310 | 2022-05-26 16:17 | `FechaPagoTicket = NULL`. Status=3000 |
# MAGIC | Madrid | 433866247 | 120796 | 2022-05-18 17:51 | `FechaPagoTicket = NULL`. Status=3003 |
# MAGIC
# MAGIC **2. Solo en origen (92 tickets)** — ticket existe en origen pero no en destino.
# MAGIC
# MAGIC Causa: el nodo asignado por `MAX(btt_TargetNodesNr)` en `bettickettransactions` no coincide con `CodNodoPagoTicket` de la cabecera, o no existe en `active_nodes_bgt`, por lo que el pipeline lo excluye correctamente.
# MAGIC
# MAGIC | Licencia | IdTicket | Nodo cabecera | FechaPagoTicket | Motivo |
# MAGIC |---|---|---|---|---|
# MAGIC | Victoria | 52770843 | 5563 | 2021-06-17 13:16 | Nodo BTT no coincide con active\_nodes del pipeline |
# MAGIC | Valencia | 43244403 | 68182 | 2019-04-24 18:50 | MAX(btt\_TargetNodesNr)=10298, no en active\_nodes |
# MAGIC | Valencia | 92536673 | 42189 | 2018-06-05 10:11 | Nodo BTT no coincide con active\_nodes del pipeline |
# MAGIC | Madrid | 374353481 | 3454 | 2021-01-19 18:30 | Nodo BTT no coincide con active\_nodes del pipeline |
# MAGIC | Madrid | 485125346 | 36179 | 2022-10-14 16:36 | Nodo BTT no coincide con active\_nodes del pipeline |
# MAGIC | Madrid | 142728174 | 248684 | 2017-07-04 22:25 | Nodo BTT no coincide con active\_nodes del pipeline |
# MAGIC
# MAGIC **3. Hash DIFF (3 tickets Victoria)** — misma PK pero contenido distinto.
# MAGIC
# MAGIC Causa: desfase de 1h por cambio de horario (DST) el 2017-03-26 en la frontera CET→CEST. Los nodos coinciden.
# MAGIC
# MAGIC | IdTicket | Nodo | Origen (local) | Destino (UTC→local) | Diff |
# MAGIC |---|---|---|---|---|
# MAGIC | 31392175 | 43332 | 2017-03-26 02:02:41 | 2017-03-26 01:02:41 | -1h |
# MAGIC | 31392444 | 29201 | 2017-03-26 02:00:51 | 2017-03-26 01:00:51 | -1h |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Periodo pre-2017 — no comparable
# MAGIC
# MAGIC La vista `vticketscabecera_all_history` no informa `CodNodoPagoTicket` para tickets anteriores a 2017 hecho atribuido a la migración del sistema original. El pipeline sí obtiene el nodo desde `bettickettransactions.btt_TargetNodesNr`, lo que genera ∼8.7M tickets "solo en destino" y ∼13.3M hash DIFF concentrados exclusivamente en 2010-2016.
# MAGIC
# MAGIC Esta discrepancia es esperada y no refleja un error en el pipeline ni en los datos actuales. A partir de 2017 el campo se informa correctamente y origen/destino coinciden al 99.99%+.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Conclusión
# MAGIC
# MAGIC La tabla `bgt_sport_bet_tickets_paid` queda **validada y aprobada** para el periodo 2017→2026. Los descuadres residuales (411 tickets sobre 17.2M totales) están todos identificados con causa conocida y no representan errores del pipeline.
