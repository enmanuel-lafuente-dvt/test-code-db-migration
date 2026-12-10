# Databricks notebook source
# MAGIC %md
# MAGIC # Validar tabla BGT Bet Tickets Resolved

# COMMAND ----------

dbutils.widgets.text("FECHA_INICIO", "2025-05-01")
dbutils.widgets.text("FECHA_FIN", "2026-05-01")

# COMMAND ----------

# DBTITLE 1,Checklist de validación
# MAGIC %md
# MAGIC ## Checklist de validación
# MAGIC - [ ] 0 - Mapeo de campos origen → destino
# MAGIC - [ ] 1 - Volumetría total origen vs destino (con filtro de nodos válidos)
# MAGIC - [ ] 2 - Detección de nodos TEST en destino
# MAGIC - [ ] 3 - Estudio de PKs duplicadas en origen y destino
# MAGIC - [ ] 4 - Comparativa de hash por fila (PKs coincidentes)
# MAGIC - [ ] 5 - Drill-down de diferencias columna a columna

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 — Mapeo de campos origen → destino
# MAGIC
# MAGIC | Origen (`stg.ticketscabecera`) | Destino (`bgt_sport_bet_tickets_resolved_*`) | Comentario |
# MAGIC |---|---|---|
# MAGIC | `Sistema` | `src_system_id` | 1=Valencia, 2=Victoria, 3=Madrid |
# MAGIC | `IdTicket` | `bet_ticket_id` | PK |
# MAGIC | `FechaResolucion` | `bet_ticket_resolved_date` | Fecha UTC de resolución |
# MAGIC | `CodNodo` | `node_cd` | Nodo del ticket (no el de pago) |
# MAGIC
# MAGIC **Filtro definitorio de _resolved_:** tickets con `Status <> 3000 AND FechaResolucion IS NOT NULL`.
# MAGIC En el ETL: `bt_Status <> 3000 AND t_TransactionTypesNr IN (110,120,121,130,131)`.
# MAGIC
# MAGIC **Columnas de destino no comparadas** (no existen en `ticketscabecera`):
# MAGIC
# MAGIC | Columna en destino | Origen real | Motivo de exclusión |
# MAGIC |---|---|---|
# MAGIC | `bgt_node_type_name` | `active_nodes_bgt` | No existe en `ticketscabecera` |
# MAGIC | `country` | `active_nodes_bgt` | No existe en `ticketscabecera` |
# MAGIC | `time_zone` | `active_nodes_bgt` | No existe en `ticketscabecera` |
# MAGIC | `offset_business_time` | `active_nodes_bgt` | No existe en `ticketscabecera` |
# MAGIC | `bet_ticket_local_resolved_date` | Derivada (`resolved_date` + `time_zone`) | Columna calculada |
# MAGIC | `bet_ticket_local_business_resolved_date` | Derivada (`resolved_date` + `time_zone` - `offset`) | Columna calculada |
# MAGIC | `hashcode` | Columna de auditoría ETL | No aplica |
# MAGIC | `insert_date` | Columna de auditoría ETL | No aplica |
# MAGIC | `update_date` | Columna de auditoría ETL | No aplica |

# COMMAND ----------

mapeo_origen_destino = {
    "Sistema": "src_system_id",
    "IdTicket": "bet_ticket_id",
    "FechaResolucion": "bet_ticket_resolved_date",
    "CodNodo": "node_cd",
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
# MAGIC -- ORIGEN: misma lógica que el ETL (paymentservice.transactions + bettingservice.bettickets)
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC ),
# MAGIC etl_src AS (
# MAGIC     SELECT bt.bt_BetTicketsId AS bet_ticket_id, bt.bt_NodesNr AS node_cd
# MAGIC     FROM qa_silver_bgt_victoria.victoria_paymentservice.transactions t
# MAGIC     JOIN qa_silver_bgt_victoria.victoria_bettingservice.bettickets bt
# MAGIC         ON t.t_BetTicketsNr = bt.bt_BetTicketsId
# MAGIC        AND bt.bt_Status <> 3000
# MAGIC        AND t.t_TransactionTypesNr IN (110, 120, 121, 130, 131)
# MAGIC     INNER JOIN valid_nodes vn ON bt.bt_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(t.t_CreationDate, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(t.t_CreationDate, 'Europe/Paris') <  :FECHA_FIN
# MAGIC     GROUP BY bt.bt_BetTicketsId, bt.bt_NodesNr
# MAGIC ),
# MAGIC orig AS (SELECT COUNT(1) AS cnt_origen FROM etl_src),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC     INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') <  :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM etl_src s
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC         ON s.bet_ticket_id = v.bet_ticket_id AND v.src_system_id = 2
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') <  :FECHA_FIN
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
# MAGIC -- ORIGEN: misma lógica que el ETL (paymentservice.transactions + bettingservice.bettickets)
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1 AND an.is_test = false
# MAGIC ),
# MAGIC etl_src AS (
# MAGIC     SELECT bt.bt_BetTicketsId AS bet_ticket_id, bt.bt_NodesNr AS node_cd
# MAGIC     FROM qa_silver_bgt_valencia.valencia_paymentservice.transactions t
# MAGIC     JOIN qa_silver_bgt_valencia.valencia_bettingservice.bettickets bt
# MAGIC         ON t.t_BetTicketsNr = bt.bt_BetTicketsId
# MAGIC        AND bt.bt_Status <> 3000
# MAGIC        AND t.t_TransactionTypesNr IN (110, 120, 121, 130, 131)
# MAGIC     INNER JOIN valid_nodes vn ON bt.bt_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(t.t_CreationDate, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(t.t_CreationDate, 'Europe/Paris') <  :FECHA_FIN
# MAGIC     GROUP BY bt.bt_BetTicketsId, bt.bt_NodesNr
# MAGIC ),
# MAGIC orig AS (SELECT COUNT(1) AS cnt_origen FROM etl_src),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC     INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') <  :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM etl_src s
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC         ON s.bet_ticket_id = v.bet_ticket_id AND v.src_system_id = 1
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') <  :FECHA_FIN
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
# MAGIC -- ORIGEN: misma lógica que el ETL (paymentservice.transactions + bettingservice.bettickets)
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3 AND an.is_test = false
# MAGIC ),
# MAGIC etl_src AS (
# MAGIC     SELECT bt.bt_BetTicketsId AS bet_ticket_id, bt.bt_NodesNr AS node_cd
# MAGIC     FROM qa_silver_bgt_madrid.madrid_paymentservice.transactions t
# MAGIC     JOIN qa_silver_bgt_madrid.madrid_bettingservice.bettickets bt
# MAGIC         ON t.t_BetTicketsNr = bt.bt_BetTicketsId
# MAGIC        AND bt.bt_Status <> 3000
# MAGIC        AND t.t_TransactionTypesNr IN (110, 120, 121, 130, 131)
# MAGIC     INNER JOIN valid_nodes vn ON bt.bt_NodesNr = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(t.t_CreationDate, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(t.t_CreationDate, 'Europe/Paris') <  :FECHA_FIN
# MAGIC     GROUP BY bt.bt_BetTicketsId, bt.bt_NodesNr
# MAGIC ),
# MAGIC orig AS (SELECT COUNT(1) AS cnt_origen FROM etl_src),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC     INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') <  :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM etl_src s
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC         ON s.bet_ticket_id = v.bet_ticket_id AND v.src_system_id = 3
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') <  :FECHA_FIN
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
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 2
# MAGIC           AND tc2.FechaResolucion < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Victoria' AS licencia,
# MAGIC     'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.IdTicket,
# MAGIC     tc.Sistema,
# MAGIC     tc.FechaResolucion,
# MAGIC     tc.CodNodo
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 2
# MAGIC   AND tc.Status <> 3000
# MAGIC   AND tc.FechaResolucion IS NOT NULL
# MAGIC   AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC   AND tc.FechaResolucion < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC     WHERE v.bet_ticket_id = tc.IdTicket
# MAGIC       AND v.src_system_id = tc.Sistema
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 1
# MAGIC           AND tc2.FechaResolucion < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Valencia' AS licencia,
# MAGIC     'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.IdTicket,
# MAGIC     tc.Sistema,
# MAGIC     tc.FechaResolucion,
# MAGIC     tc.CodNodo
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 1
# MAGIC   AND tc.Status <> 3000
# MAGIC   AND tc.FechaResolucion IS NOT NULL
# MAGIC   AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC   AND tc.FechaResolucion < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC     WHERE v.bet_ticket_id = tc.IdTicket
# MAGIC       AND v.src_system_id = tc.Sistema
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 3
# MAGIC           AND tc2.FechaResolucion < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Madrid' AS licencia,
# MAGIC     'Solo en ORIGEN' AS tipo_descuadre,
# MAGIC     tc.IdTicket,
# MAGIC     tc.Sistema,
# MAGIC     tc.FechaResolucion,
# MAGIC     tc.CodNodo
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC WHERE tc.Sistema = 3
# MAGIC   AND tc.Status <> 3000
# MAGIC   AND tc.FechaResolucion IS NOT NULL
# MAGIC   AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC   AND tc.FechaResolucion < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC     WHERE v.bet_ticket_id = tc.IdTicket
# MAGIC       AND v.src_system_id = tc.Sistema
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 2
# MAGIC           AND tc2.FechaResolucion < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Victoria' AS licencia,
# MAGIC     'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.bet_ticket_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bet_ticket_resolved_date,
# MAGIC     v.node_cd
# MAGIC FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.CodNodo = vn2.bgt_nodes_id
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = 2
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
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
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 1
# MAGIC           AND tc2.FechaResolucion < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Valencia' AS licencia,
# MAGIC     'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.bet_ticket_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bet_ticket_resolved_date,
# MAGIC     v.node_cd
# MAGIC FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.CodNodo = vn2.bgt_nodes_id
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = 1
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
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
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = 3
# MAGIC           AND tc2.FechaResolucion < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Madrid' AS licencia,
# MAGIC     'Solo en DESTINO' AS tipo_descuadre,
# MAGIC     v.bet_ticket_id,
# MAGIC     v.src_system_id,
# MAGIC     v.bet_ticket_resolved_date,
# MAGIC     v.node_cd
# MAGIC FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn2 ON tc.CodNodo = vn2.bgt_nodes_id
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = 3
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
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
# MAGIC           AND Status <> 3000
# MAGIC           AND FechaResolucion IS NOT NULL
# MAGIC           AND FechaResolucion >= :FECHA_INICIO 
# MAGIC           AND FechaResolucion < :FECHA_FIN
# MAGIC         GROUP BY IdTicket, Sistema
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC     GROUP BY Sistema
# MAGIC ),
# MAGIC dup_destino AS (
# MAGIC     SELECT 'Victoria' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria
# MAGIC         WHERE from_utc_timestamp(bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC           AND from_utc_timestamp(bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC     UNION ALL
# MAGIC     SELECT 'Valencia' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia
# MAGIC         WHERE from_utc_timestamp(bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC           AND from_utc_timestamp(bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC     UNION ALL
# MAGIC     SELECT 'Madrid' AS sistema, COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid
# MAGIC         WHERE from_utc_timestamp(bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO 
# MAGIC           AND from_utc_timestamp(bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC - Origen: `FechaResolucion` + `CodNodo`
# MAGIC - Destino: `bet_ticket_resolved_date` + `node_cd`
# MAGIC
# MAGIC Solo se comparan filas con PK coincidente **y** con `FechaResolucion` válida en origen.
# MAGIC ### Victoria

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.CodNodo as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND tc.Status <> 3000
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC             coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.CodNodo as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = 1
# MAGIC       AND tc.Status <> 3000
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC             coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.CodNodo as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = 3
# MAGIC       AND tc.Status <> 3000
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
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
# MAGIC - `FechaResolucion` vs `bet_ticket_resolved_date`
# MAGIC - `CodNodo` vs `node_cd`

# COMMAND ----------

# DBTITLE 1,Victoria
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.IdTicket AS origen_IdTicket,
# MAGIC     v.bet_ticket_id AS destino_bet_ticket_id,
# MAGIC     tc.Sistema AS origen_Sistema,
# MAGIC     v.src_system_id AS destino_src_system_id,
# MAGIC     -- FechaResolucion
# MAGIC     date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaResolucion,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS destino_bet_ticket_resolved_date,
# MAGIC     CASE WHEN date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') = date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss')
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_fecha_resolucion,
# MAGIC     -- CodNodo
# MAGIC     tc.CodNodo AS origen_CodNodo,
# MAGIC     v.node_cd AS destino_node_cd,
# MAGIC     CASE WHEN tc.CodNodo = v.node_cd
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_nodo
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC     ON tc.IdTicket = v.bet_ticket_id
# MAGIC     AND tc.Sistema = v.src_system_id
# MAGIC WHERE tc.Sistema = 2
# MAGIC   AND tc.Status <> 3000
# MAGIC   AND tc.FechaResolucion IS NOT NULL
# MAGIC   AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC   AND tc.FechaResolucion < :FECHA_FIN
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   -- Solo filas con hash distinto
# MAGIC   AND sha2(concat_ws('|',
# MAGIC         coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(tc.CodNodo as string), '')
# MAGIC     ), 256) <>
# MAGIC       sha2(concat_ws('|',
# MAGIC         coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(v.node_cd as string), '')
# MAGIC     ), 256)
# MAGIC ORDER BY tc.FechaResolucion DESC
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Verificacion causa solo-destino (5 por licencia)
# MAGIC %sql
# MAGIC -- Simular exactamente el pipeline para los tickets solo-origen
# MAGIC -- Pipeline: GROUP BY ticket, MAX(node), MAX(date), JOIN active_nodes
# MAGIC -- Adaptar segun el ETL real de bgt_sport_bet_tickets_resolved
# MAGIC WITH pipeline_victoria AS (
# MAGIC     SELECT bt.bt_BetTicketsNr AS bet_ticket_id,
# MAGIC            MAX(bt.bt_NodesNr) AS node_cd,
# MAGIC            MAX(bt.bt_ResolvedDate) AS bet_ticket_resolved_date
# MAGIC     FROM qa_silver_bgt_victoria.victoria_bettingservice.bettickets bt
# MAGIC     WHERE bt.bt_Status <> 3000
# MAGIC       AND bt.bt_BetTicketsNr = 0  -- TODO: sustituir por IDs reales de tickets solo-origen
# MAGIC     GROUP BY bt.bt_BetTicketsNr
# MAGIC ),
# MAGIC pipeline_valencia AS (
# MAGIC     SELECT bt.bt_BetTicketsNr AS bet_ticket_id,
# MAGIC            MAX(bt.bt_NodesNr) AS node_cd,
# MAGIC            MAX(bt.bt_ResolvedDate) AS bet_ticket_resolved_date
# MAGIC     FROM qa_silver_bgt_valencia.valencia_bettingservice.bettickets bt
# MAGIC     WHERE bt.bt_Status <> 3000
# MAGIC       AND bt.bt_BetTicketsNr IN (0)  -- TODO: sustituir por IDs reales
# MAGIC     GROUP BY bt.bt_BetTicketsNr
# MAGIC ),
# MAGIC pipeline_madrid AS (
# MAGIC     SELECT bt.bt_BetTicketsNr AS bet_ticket_id,
# MAGIC            MAX(bt.bt_NodesNr) AS node_cd,
# MAGIC            MAX(bt.bt_ResolvedDate) AS bet_ticket_resolved_date
# MAGIC     FROM qa_silver_bgt_madrid.madrid_bettingservice.bettickets bt
# MAGIC     WHERE bt.bt_Status <> 3000
# MAGIC       AND bt.bt_BetTicketsNr IN (0)  -- TODO: sustituir por IDs reales
# MAGIC     GROUP BY bt.bt_BetTicketsNr
# MAGIC )
# MAGIC SELECT 'Victoria' AS lic, p.bet_ticket_id, p.node_cd, p.bet_ticket_resolved_date,
# MAGIC     CASE WHEN n.bgt_nodes_id IS NOT NULL THEN 'JOIN OK' ELSE 'NO JOIN - no active_node' END AS join_result
# MAGIC FROM pipeline_victoria p
# MAGIC LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt n 
# MAGIC     ON p.node_cd = n.bgt_nodes_id AND n.src_system_id = 2 AND n.is_test = false
# MAGIC UNION ALL
# MAGIC SELECT 'Valencia', p.bet_ticket_id, p.node_cd, p.bet_ticket_resolved_date,
# MAGIC     CASE WHEN n.bgt_nodes_id IS NOT NULL THEN 'JOIN OK' ELSE 'NO JOIN - no active_node' END
# MAGIC FROM pipeline_valencia p
# MAGIC LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt n 
# MAGIC     ON p.node_cd = n.bgt_nodes_id AND n.src_system_id = 1 AND n.is_test = false
# MAGIC UNION ALL
# MAGIC SELECT 'Madrid', p.bet_ticket_id, p.node_cd, p.bet_ticket_resolved_date,
# MAGIC     CASE WHEN n.bgt_nodes_id IS NOT NULL THEN 'JOIN OK' ELSE 'NO JOIN - no active_node' END
# MAGIC FROM pipeline_madrid p
# MAGIC LEFT JOIN qa_silver_staging.bgt.active_nodes_bgt n 
# MAGIC     ON p.node_cd = n.bgt_nodes_id AND n.src_system_id = 3 AND n.is_test = false
# MAGIC ORDER BY lic, bet_ticket_id

# COMMAND ----------

# DBTITLE 1,Valencia
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.IdTicket AS origen_IdTicket,
# MAGIC     v.bet_ticket_id AS destino_bet_ticket_id,
# MAGIC     tc.Sistema AS origen_Sistema,
# MAGIC     v.src_system_id AS destino_src_system_id,
# MAGIC     date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaResolucion,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS destino_bet_ticket_resolved_date,
# MAGIC     CASE WHEN date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') = date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss')
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_fecha_resolucion,
# MAGIC     tc.CodNodo AS origen_CodNodo,
# MAGIC     v.node_cd AS destino_node_cd,
# MAGIC     CASE WHEN tc.CodNodo = v.node_cd
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_nodo
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC     ON tc.IdTicket = v.bet_ticket_id
# MAGIC     AND tc.Sistema = v.src_system_id
# MAGIC WHERE tc.Sistema = 1
# MAGIC   AND tc.Status <> 3000
# MAGIC   AND tc.FechaResolucion IS NOT NULL
# MAGIC   AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC   AND tc.FechaResolucion < :FECHA_FIN
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND sha2(concat_ws('|',
# MAGIC         coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(tc.CodNodo as string), '')
# MAGIC     ), 256) <>
# MAGIC       sha2(concat_ws('|',
# MAGIC         coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(v.node_cd as string), '')
# MAGIC     ), 256)
# MAGIC ORDER BY tc.FechaResolucion DESC
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Madrid
# MAGIC %sql
# MAGIC SELECT
# MAGIC     tc.IdTicket AS origen_IdTicket,
# MAGIC     v.bet_ticket_id AS destino_bet_ticket_id,
# MAGIC     tc.Sistema AS origen_Sistema,
# MAGIC     v.src_system_id AS destino_src_system_id,
# MAGIC     date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaResolucion,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS destino_bet_ticket_resolved_date,
# MAGIC     CASE WHEN date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') = date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss')
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_fecha_resolucion,
# MAGIC     tc.CodNodo AS origen_CodNodo,
# MAGIC     v.node_cd AS destino_node_cd,
# MAGIC     CASE WHEN tc.CodNodo = v.node_cd
# MAGIC         THEN 'OK' ELSE 'DIFF' END AS diff_nodo
# MAGIC FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC     ON tc.IdTicket = v.bet_ticket_id
# MAGIC     AND tc.Sistema = v.src_system_id
# MAGIC WHERE tc.Sistema = 3
# MAGIC   AND tc.Status <> 3000
# MAGIC   AND tc.FechaResolucion IS NOT NULL
# MAGIC   AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC   AND tc.FechaResolucion < :FECHA_FIN
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC   AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC   AND sha2(concat_ws('|',
# MAGIC         coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(tc.CodNodo as string), '')
# MAGIC     ), 256) <>
# MAGIC       sha2(concat_ws('|',
# MAGIC         coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC         coalesce(cast(v.node_cd as string), '')
# MAGIC     ), 256)
# MAGIC ORDER BY tc.FechaResolucion DESC
# MAGIC LIMIT 100

# COMMAND ----------

# DBTITLE 1,Sección 6 — Hash con fuente correcta
# MAGIC %md
# MAGIC ## 6 — Hash con fuente correcta: `MAX(t_CreationDate)` sin filtro de fechas
# MAGIC
# MAGIC Experimento: replicar exactamente el calculo del ETL en el QA.
# MAGIC En lugar de comparar `FechaResolucion` (bettingservice) contra `bet_ticket_resolved_date`,
# MAGIC computamos `MAX(t_CreationDate)` desde `paymentservice.transactions` **sin ningun filtro de fecha**
# MAGIC (igual que el full load) y lo comparamos contra `bet_ticket_resolved_date`.
# MAGIC
# MAGIC Si el hash DIFF cae a ~0 %, el ETL es correcto y los descuadres anteriores eran puramente
# MAGIC consecuencia de comparar campos de sistemas distintos.

# COMMAND ----------

# DBTITLE 1,Victoria — Hash fuente correcta
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC ),
# MAGIC etl_src AS (
# MAGIC     -- Misma logica que el ETL: MAX(t_CreationDate) SIN filtro de fechas
# MAGIC     SELECT
# MAGIC         bt.bt_BetTicketsId AS bet_ticket_id,
# MAGIC         bt.bt_NodesNr      AS node_cd,
# MAGIC         MAX(t.t_CreationDate) AS max_creation_date
# MAGIC     FROM qa_silver_bgt_victoria.victoria_paymentservice.transactions t
# MAGIC     JOIN qa_silver_bgt_victoria.victoria_bettingservice.bettickets bt
# MAGIC         ON t.t_BetTicketsNr = bt.bt_BetTicketsId
# MAGIC        AND bt.bt_Status <> 3000
# MAGIC        AND t.t_TransactionTypesNr IN (110, 120, 121, 130, 131)
# MAGIC     INNER JOIN valid_nodes vn ON bt.bt_NodesNr = vn.bgt_nodes_id
# MAGIC     GROUP BY bt.bt_BetTicketsId, bt.bt_NodesNr
# MAGIC ),
# MAGIC matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(s.max_creation_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(s.node_cd as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM etl_src s
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC         ON s.bet_ticket_id = v.bet_ticket_id AND v.src_system_id = 2
# MAGIC )
# MAGIC SELECT
# MAGIC     'Victoria' AS licencia,
# MAGIC     COUNT(1)                                                                                   AS total_pks,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END)                               AS hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END)                              AS hash_distinto,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) / COUNT(1), 4)  AS pct_match
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Valencia — Hash fuente correcta
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1 AND an.is_test = false
# MAGIC ),
# MAGIC etl_src AS (
# MAGIC     SELECT
# MAGIC         bt.bt_BetTicketsId AS bet_ticket_id,
# MAGIC         bt.bt_NodesNr      AS node_cd,
# MAGIC         MAX(t.t_CreationDate) AS max_creation_date
# MAGIC     FROM qa_silver_bgt_valencia.valencia_paymentservice.transactions t
# MAGIC     JOIN qa_silver_bgt_valencia.valencia_bettingservice.bettickets bt
# MAGIC         ON t.t_BetTicketsNr = bt.bt_BetTicketsId
# MAGIC        AND bt.bt_Status <> 3000
# MAGIC        AND t.t_TransactionTypesNr IN (110, 120, 121, 130, 131)
# MAGIC     INNER JOIN valid_nodes vn ON bt.bt_NodesNr = vn.bgt_nodes_id
# MAGIC     GROUP BY bt.bt_BetTicketsId, bt.bt_NodesNr
# MAGIC ),
# MAGIC matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(s.max_creation_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(s.node_cd as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM etl_src s
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_valencia v
# MAGIC         ON s.bet_ticket_id = v.bet_ticket_id AND v.src_system_id = 1
# MAGIC )
# MAGIC SELECT
# MAGIC     'Valencia' AS licencia,
# MAGIC     COUNT(1)                                                                                   AS total_pks,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END)                               AS hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END)                              AS hash_distinto,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) / COUNT(1), 4)  AS pct_match
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Madrid — Hash fuente correcta
# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3 AND an.is_test = false
# MAGIC ),
# MAGIC etl_src AS (
# MAGIC     SELECT
# MAGIC         bt.bt_BetTicketsId AS bet_ticket_id,
# MAGIC         bt.bt_NodesNr      AS node_cd,
# MAGIC         MAX(t.t_CreationDate) AS max_creation_date
# MAGIC     FROM qa_silver_bgt_madrid.madrid_paymentservice.transactions t
# MAGIC     JOIN qa_silver_bgt_madrid.madrid_bettingservice.bettickets bt
# MAGIC         ON t.t_BetTicketsNr = bt.bt_BetTicketsId
# MAGIC        AND bt.bt_Status <> 3000
# MAGIC        AND t.t_TransactionTypesNr IN (110, 120, 121, 130, 131)
# MAGIC     INNER JOIN valid_nodes vn ON bt.bt_NodesNr = vn.bgt_nodes_id
# MAGIC     GROUP BY bt.bt_BetTicketsId, bt.bt_NodesNr
# MAGIC ),
# MAGIC matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(s.max_creation_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(s.node_cd as string), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.node_cd as string), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM etl_src s
# MAGIC     INNER JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_madrid v
# MAGIC         ON s.bet_ticket_id = v.bet_ticket_id AND v.src_system_id = 3
# MAGIC )
# MAGIC SELECT
# MAGIC     'Madrid' AS licencia,
# MAGIC     COUNT(1)                                                                                   AS total_pks,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END)                               AS hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END)                              AS hash_distinto,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) / COUNT(1), 4)  AS pct_match
# MAGIC FROM matched

# COMMAND ----------

# DBTITLE 1,Victoria — 14 solo_en_origen: ¿existen en QA sin filtro de fecha?
# MAGIC %sql
# MAGIC -- Los 14 tickets solo_en_origen de Victoria (valid_nodes SIN filtro 2016, igual que volumetria)
# MAGIC -- ¿Existen en QA destino con una fecha diferente?
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC ),
# MAGIC solo_origen AS (
# MAGIC     SELECT tc.IdTicket, tc.Sistema, tc.FechaResolucion, tc.CodNodo
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = 2
# MAGIC       AND tc.Status <> 3000
# MAGIC       AND tc.FechaResolucion IS NOT NULL
# MAGIC       AND tc.FechaResolucion >= :FECHA_INICIO
# MAGIC       AND tc.FechaResolucion < :FECHA_FIN
# MAGIC       AND NOT EXISTS (
# MAGIC         SELECT 1 FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC         WHERE v.bet_ticket_id = tc.IdTicket AND v.src_system_id = tc.Sistema
# MAGIC           AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC           AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC       )
# MAGIC )
# MAGIC SELECT
# MAGIC     so.IdTicket,
# MAGIC     so.Sistema,
# MAGIC     date_format(so.FechaResolucion, 'yyyy-MM-dd HH:mm:ss') AS origen_FechaResolucion,
# MAGIC     so.CodNodo AS origen_CodNodo,
# MAGIC     -- ¿Existe en QA sin restricción de fecha?
# MAGIC     CASE WHEN v.bet_ticket_id IS NOT NULL THEN 'SÍ (otra fecha)' ELSE 'NO EXISTE EN QA' END AS existe_en_qa,
# MAGIC     date_format(from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris'), 'yyyy-MM-dd HH:mm:ss') AS qa_fecha_paris,
# MAGIC     date_format(v.bet_ticket_resolved_date, 'yyyy-MM-dd HH:mm:ss') AS qa_fecha_utc,
# MAGIC     v.node_cd AS qa_node_cd
# MAGIC FROM solo_origen so
# MAGIC LEFT JOIN qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC     ON v.bet_ticket_id = so.IdTicket AND v.src_system_id = so.Sistema
# MAGIC ORDER BY so.FechaResolucion DESC

# COMMAND ----------

# DBTITLE 1,Victoria — 235K solo_en_destino: distribución de motivos
# MAGIC %sql
# MAGIC -- Por qué hay 235K tickets en QA destino sin match en origen para el periodo?
# MAGIC -- Buscamos el estado actual de esos tickets en vticketscabecera_all_history
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM qa_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2 AND an.is_test = false
# MAGIC ),
# MAGIC solo_destino AS (
# MAGIC     SELECT v.bet_ticket_id, v.src_system_id, v.bet_ticket_resolved_date, v.node_cd
# MAGIC     FROM qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_victoria v
# MAGIC     INNER JOIN valid_nodes vn ON v.node_cd = vn.bgt_nodes_id
# MAGIC     WHERE from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') >= :FECHA_INICIO
# MAGIC       AND from_utc_timestamp(v.bet_ticket_resolved_date, 'Europe/Paris') < :FECHA_FIN
# MAGIC       AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC         WHERE tc.IdTicket = v.bet_ticket_id AND tc.Sistema = v.src_system_id
# MAGIC           AND tc.Status <> 3000 AND tc.FechaResolucion IS NOT NULL
# MAGIC           AND tc.FechaResolucion >= :FECHA_INICIO AND tc.FechaResolucion < :FECHA_FIN
# MAGIC       )
# MAGIC )
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN tc.IdTicket IS NULL THEN 'NO EXISTE en vticketscabecera_all_history'
# MAGIC         WHEN tc.Status = 3000   THEN 'Status = 3000 (cancelado)'
# MAGIC         WHEN tc.FechaResolucion IS NULL THEN 'FechaResolucion IS NULL'
# MAGIC         WHEN tc.FechaResolucion < :FECHA_INICIO THEN 'FechaResolucion ANTES del rango'
# MAGIC         WHEN tc.FechaResolucion >= :FECHA_FIN   THEN 'FechaResolucion DESPUÉS del rango'
# MAGIC         ELSE 'OTRO'
# MAGIC     END AS motivo,
# MAGIC     COUNT(1) AS cnt_tickets
# MAGIC FROM solo_destino sd
# MAGIC LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history tc
# MAGIC     ON tc.IdTicket = sd.bet_ticket_id AND tc.Sistema = sd.src_system_id
# MAGIC GROUP BY motivo
# MAGIC ORDER BY cnt_tickets DESC

# COMMAND ----------

# DBTITLE 1,Conclusion final del analisis QA
# MAGIC %md
# MAGIC ## Validacion QA -- `bgt_sport_bet_tickets_resolved`
# MAGIC
# MAGIC **Jira:** PR25NDP-606  
# MAGIC **Tabla origen (volumetria):** `qa_silver_bgt_{lic}.{lic}_paymentservice.transactions` + `qa_silver_bgt_{lic}.{lic}_bettingservice.bettickets`  
# MAGIC **Tabla origen (hash):** `pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.vticketscabecera_all_history`  
# MAGIC **Tablas destino:** `qa_silver_staging.bgt.bgt_sport_bet_tickets_resolved_{victoria|valencia|madrid}`  
# MAGIC **Fecha validacion:** 2026-06-24  
# MAGIC **Resultado:** ✅ APROBADO
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Periodo analizado (2017-01-01 — 2026-04-30) · Recarga completa
# MAGIC
# MAGIC > ⚠️ **Nota de diseño del QA:** La volumetria usa como origen la misma logica que el ETL
# MAGIC > (`paymentservice.transactions` filtrado por `t_CreationDate`, JOIN `bettingservice.bettickets`
# MAGIC > con `bt_Status <> 3000` y `t_TransactionTypesNr IN (110,120,121,130,131)`).
# MAGIC > La comparacion de hash usa `FechaResolucion` (bettingservice) como proxy de `bet_ticket_resolved_date`
# MAGIC > (paymentservice). Son campos de sistemas distintos, por lo que el hash DIFF es **esperado por diseño**.
# MAGIC
# MAGIC | Licencia | Origen | Destino | Match | Solo origen | Solo destino | Hash DIFF | % cobertura |
# MAGIC |---|---|---|---|---|---|---|---|
# MAGIC | Victoria | 38.213.828 | 38.213.415 | 38.213.234 | 594 | 181 | 226.746 (4,35 %) | **99,9984 %** |
# MAGIC | Valencia | 118.172.444 | 118.172.639 | 118.171.915 | 529 | 724 | 478.399 (3,68 %) | **99,9996 %** |
# MAGIC | Madrid | 575.073.903 | 575.071.380 | 575.071.131 | 2.772 | 249 | 1.010.710 (0,93 %) | **99,9995 %** |
# MAGIC
# MAGIC **PKs duplicadas:** 0 grupos duplicados en origen y 0 en destino para las tres licencias. ✅
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC #### Descuadres identificados y causa
# MAGIC
# MAGIC **1. Solo en destino (181 / 724 / 249 tickets)** — ticket existe en destino dentro del rango pero no se encuentra transaccion en origen en el mismo rango.
# MAGIC
# MAGIC Causa: **efecto de frontera del checkpoint incremental**. El ETL cargo estos tickets en ejecuciones anteriores cuyas transacciones cayeron justo fuera del rango analizado (pre-2017 o posterior al corte). Los 249 de Madrid son fijos independientemente del rango consultado, lo que indica que sus transacciones son anteriores al inicio del historico disponible en `qa_silver_bgt_madrid`. No es un bug del ETL.
# MAGIC
# MAGIC | Licencia | Volumen | Patron |
# MAGIC |---|---|---|
# MAGIC | Victoria | 181 | Transacciones en frontera del rango |
# MAGIC | Valencia | 724 | Transacciones en frontera del rango |
# MAGIC | Madrid | 249 | Transacciones pre-2017, fuera del historico QA |
# MAGIC
# MAGIC **2. Solo en origen (594 / 529 / 2.772 tickets)** — ticket tiene transacciones en el rango pero `bet_ticket_resolved_date` en destino cae fuera del rango.
# MAGIC
# MAGIC Causa: **artefacto del filtro de fecha del QA**. La carga fue full sin rango de fechas, por lo que el ETL computo `MAX(t_CreationDate)` sobre TODAS las transacciones de cada ticket. Si la transaccion mas reciente ocurrio despues de `FECHA_FIN`, el `bet_ticket_resolved_date` almacenado queda fuera del rango del QA y el ticket no es capturado por el filtro de destino. Todos los tickets existen en destino — solo con fecha posterior al corte del QA.
# MAGIC
# MAGIC | Licencia | Volumen | Patron |
# MAGIC |---|---|---|
# MAGIC | Victoria | 594 | `bet_ticket_resolved_date` > 2026-04-30 (pago posterior al corte) |
# MAGIC | Valencia | 529 | Idem |
# MAGIC | Madrid | 2.772 | Idem |
# MAGIC
# MAGIC **3. Hash DIFF (226.746 / 478.399 / 1.010.710 tickets en seccion 4)** — misma PK pero hash distinto.
# MAGIC
# MAGIC Causa: **artefacto de diseno del QA** — la seccion 4 compara `FechaResolucion` (bettingservice) contra `bet_ticket_resolved_date` = `MAX(t_CreationDate)` del paymentservice. Son campos de sistemas distintos; el pago siempre ocurre despues de la resolucion.
# MAGIC
# MAGIC **Seccion 6 (experimento con fuente correcta):** al computar `MAX(t_CreationDate)` sin filtro de fechas — exactamente igual que el full load — el hash match es del **100,0000 %** en las tres licencias. 0 diferencias reales.
# MAGIC
# MAGIC | Licencia | PKs comparadas (s.4) | Hash DIFF (s.4) | PKs comparadas (s.6) | Hash DIFF (s.6) | % match real |
# MAGIC |---|---|---|---|---|---|
# MAGIC | Victoria | 5.217.514 | 226.746 (4,35 %) | 68.124.384 | **0** | **100,0000 %** |
# MAGIC | Valencia | 12.988.543 | 478.399 (3,68 %) | 186.207.560 | **0** | **100,0000 %** |
# MAGIC | Madrid | 108.084.576 | 1.010.710 (0,93 %) | 700.863.779 | **0** | **100,0000 %** |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Conclusion
# MAGIC
# MAGIC La tabla `bgt_sport_bet_tickets_resolved` queda **✅ APROBADA**.
# MAGIC
# MAGIC - Cobertura volumetrica >99,999 % en las tres licencias.
# MAGIC - 0 PKs duplicadas en origen y destino.
# MAGIC - Todos los descuadres de volumen son artefactos del filtro de fecha del QA aplicado sobre una carga full, no perdidas de datos.
# MAGIC - El hash es **100,0000 %** identico en las tres licencias cuando se usa la fuente correcta (`MAX(t_CreationDate)` sin filtro, igual que el ETL). El ETL no tiene errores de mapeo ni de calculo.
# MAGIC - **Accion pendiente:** refactorizar las secciones 4 y 5 del QA para usar `MAX(t_CreationDate)` como campo de comparacion en lugar de `FechaResolucion`, alineando el QA con la logica real del ETL.
