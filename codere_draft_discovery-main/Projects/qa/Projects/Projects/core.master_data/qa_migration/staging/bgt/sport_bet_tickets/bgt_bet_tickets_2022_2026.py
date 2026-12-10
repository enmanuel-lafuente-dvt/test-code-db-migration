# Databricks notebook source
# MAGIC %md
# MAGIC # Validar tabla BGT Bet Tickets

# COMMAND ----------

dbutils.widgets.text("FECHA_INICIO", "2025-05-01")
dbutils.widgets.text("FECHA_FIN", "2026-05-01")

# COMMAND ----------

# MAGIC %md
# MAGIC # Genérico

# COMMAND ----------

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
# MAGIC ### 1 - Victoria
# MAGIC ### 2 - Valencia
# MAGIC ### 3 - Madrid

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mapeo de campos

# COMMAND ----------

mapeo_origen_destino = {
    "IdTicket": "bet_ticket_id",
    "Sistema": "src_system_id",
    "Ticket_PIN": "bet_ticket_pin",
    "FechaEmision": "bet_ticket_local_creation_date",
    "X": "bet_ticket_x",
    "Y": "bet_ticket_y",
    "NumeroApuestasUnitarias": "bet_ticket_number_of_ways",
    "ImporteApostadoTicket": "bet_ticket_stake",
    "ImportePremio": "bet_ticket_won_amount",
    "ImporteCancelado": "bet_ticket_storno_amount",
    "MultiplicadorInicial": "initial_odd",
    "MultiplicadorResolucion": "settlement_odd",
    "BankLegs": "bet_ticket_bank_leg",
    "Status": "bet_ticket_status",
    "TipoComplejidadPata": "bet_type_leg",
    "IdTicketPIN": "bet_ticket_pin_id",
    "CodNodo": "bgt_nodes_id",
    "CodNodoPagoTicket": "bet_ticket_paidout_node_id",
    "IsPayback": "is_payback",
    "IsFreeBet": "is_freebet",
    "NumberSports": "bet_ticket_number_sports",
    "IdDeporte": "id_sport",
    "SportsId": "bgt_sport_code",
    "NumIsLive": "bet_ticket_number_live",
    "NumIsNotLive": "bet_ticket_number_not_live",
    "Selecciones": "bet_ticket_number_selections",
    "Lineas": "bet_ticket_number_lines",
    "FechaPagoTicket": "bet_ticket_paidout_creation_date",
    "$sq_row_hash": "hashcode",
    "BettingServiceVersion": "bet_ticket_service_version",
    "ClientIP": "bet_ticket_client_ip",
    "ClientVersion": "bet_ticket_client_version",
    "IsMejoraTuPremio": "has_improve_bet_prize",
    "IdClasificacionTicket": "id_bet_clasification",
    "AuditInsertUtcDate": "insert_date",
    "AuditUpdateUtcDate": "update_date",
    "FechaResolucion": "bet_ticket_settled_local_business_creation_date",
    "PeriodoExpiracionDias": "bet_ticket_client_validity_period_in_days",
    "BonusId": "bonus_id",
    "VoucherCode": "voucher_code",
    "DispositivoOnline": "bet_ticket_online_device",
    "GeneratedVoucherByTicketId": "generated_voucher_by_ticket_id",
    "GeneratedBonusId": "generated_bonus_id",
    "GeneratedVoucherCode": "generated_voucher_code"
}

PKs = [
    "bet_ticket_id",
    "src_system_id"
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Volumetría

# COMMAND ----------

# MAGIC %md
# MAGIC ### Victoria

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '2'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(*) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = '2' 
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(*) AS cnt_destino
# MAGIC     FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(*) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id 
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = '2'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC       AND v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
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

# MAGIC %md
# MAGIC ### ALL PERIOD

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table pr_silver_staging.bgt.active_nodes_bgt

# COMMAND ----------

# MAGIC %sql
# MAGIC select max(FechaPagoTicket), min(FechaPagoTicket)  from pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecerapagados limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketspagadosvictoria 

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '2'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC )
# MAGIC SELECT 
# MAGIC     v.bgt_nodes_id,
# MAGIC     COUNT(1) AS solo_en_destino_count,
# MAGIC     MIN(v.bet_ticket_local_creation_date) AS min_fecha,
# MAGIC     MAX(v.bet_ticket_local_creation_date) AS max_fecha
# MAGIC FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
# MAGIC INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC   AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC   AND NOT EXISTS (
# MAGIC     SELECT 1
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC       AND tc.Sistema = v.src_system_id
# MAGIC       AND tc.Sistema = '2'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC   )
# MAGIC GROUP BY v.bgt_nodes_id
# MAGIC ORDER BY v.bgt_nodes_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 2
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '2'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC solo_destino_nodes AS (
# MAGIC     SELECT 
# MAGIC         v.bgt_nodes_id,
# MAGIC         COUNT(1) AS solo_en_destino_count,
# MAGIC         MIN(v.bet_ticket_local_creation_date) AS min_fecha_ticket,
# MAGIC         MAX(v.bet_ticket_local_creation_date) AS max_fecha_ticket
# MAGIC     FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC       AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC         WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC           AND tc.Sistema = v.src_system_id
# MAGIC           AND tc.Sistema = '2'
# MAGIC           AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC           AND tc.FechaEmision < :FECHA_FIN
# MAGIC       )
# MAGIC     GROUP BY v.bgt_nodes_id
# MAGIC     HAVING COUNT(1) > 0
# MAGIC )
# MAGIC SELECT 
# MAGIC     sdn.bgt_nodes_id,
# MAGIC     sdn.solo_en_destino_count,
# MAGIC     sdn.min_fecha_ticket,
# MAGIC     sdn.max_fecha_ticket,
# MAGIC
# MAGIC     -- Comparativa de campos: Databricks (dbx) vs LHF
# MAGIC     an.bgt_node_name        AS nombre_dbx,
# MAGIC     na.n_Name               AS nombre_lhf,
# MAGIC
# MAGIC     an.is_test              AS is_test_dbx,
# MAGIC     CAST(na.IsTest AS BOOLEAN) AS is_test_lhf,  -- LHF lo tiene como int (0/1)
# MAGIC
# MAGIC     an.bgt_node_type_name   AS tipo_nodo_dbx,
# MAGIC     na.nodoTipo             AS tipo_nodo_lhf,
# MAGIC
# MAGIC     an.country              AS pais_dbx,
# MAGIC     -- na no tiene campo country directo, se omite o se puede dejar NULL
# MAGIC
# MAGIC     an.bgt_creation_date    AS fecha_creacion_dbx,
# MAGIC     na.n_CreationTimestamp  AS fecha_creacion_lhf,
# MAGIC
# MAGIC     an.offset_business_time,
# MAGIC     an.time_zone,
# MAGIC     na.IdSistema,
# MAGIC     an.src_system_id,
# MAGIC     na.IdProveedor,
# MAGIC     na.AuditInsertUtcDate
# MAGIC
# MAGIC FROM solo_destino_nodes sdn
# MAGIC LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt an 
# MAGIC     ON sdn.bgt_nodes_id = an.bgt_nodes_id 
# MAGIC     AND an.src_system_id = 2   -- Solo nodos del sistema Victoria
# MAGIC LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos na 
# MAGIC     ON sdn.bgt_nodes_id = na.n_NodesId
# MAGIC     AND an.src_system_id = na.IdSistema -- Solo nodos del sistema Victoria
# MAGIC ORDER BY sdn.solo_en_destino_count DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Valencia

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '1'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(1) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = '1' 
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(1) AS cnt_destino
# MAGIC     FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(1) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id 
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = '1'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC       AND v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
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

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 1
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '1'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC solo_destino_nodes AS (
# MAGIC     SELECT 
# MAGIC         v.bgt_nodes_id,
# MAGIC         COUNT(1) AS solo_en_destino_count,
# MAGIC         MIN(v.bet_ticket_local_creation_date) AS min_fecha_ticket,
# MAGIC         MAX(v.bet_ticket_local_creation_date) AS max_fecha_ticket
# MAGIC     FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC       AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC         WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC           AND tc.Sistema = v.src_system_id
# MAGIC           AND tc.Sistema = '1'
# MAGIC           AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC           AND tc.FechaEmision < :FECHA_FIN
# MAGIC       )
# MAGIC     GROUP BY v.bgt_nodes_id
# MAGIC     HAVING COUNT(1) > 0
# MAGIC )
# MAGIC SELECT 
# MAGIC     sdn.bgt_nodes_id,
# MAGIC     sdn.solo_en_destino_count,
# MAGIC     sdn.min_fecha_ticket,
# MAGIC     sdn.max_fecha_ticket,
# MAGIC
# MAGIC     -- Comparativa de campos: Databricks (dbx) vs LHF
# MAGIC     an.bgt_node_name        AS nombre_dbx,
# MAGIC     na.n_Name               AS nombre_lhf,
# MAGIC
# MAGIC     an.is_test              AS is_test_dbx,
# MAGIC     CAST(na.IsTest AS BOOLEAN) AS is_test_lhf,  -- LHF lo tiene como int (0/1)
# MAGIC
# MAGIC     an.bgt_node_type_name   AS tipo_nodo_dbx,
# MAGIC     na.nodoTipo             AS tipo_nodo_lhf,
# MAGIC
# MAGIC     an.country              AS pais_dbx,
# MAGIC     -- na no tiene campo country directo, se omite o se puede dejar NULL
# MAGIC
# MAGIC     an.bgt_creation_date    AS fecha_creacion_dbx,
# MAGIC     na.n_CreationTimestamp  AS fecha_creacion_lhf,
# MAGIC
# MAGIC     an.offset_business_time,
# MAGIC     an.time_zone,
# MAGIC     na.IdSistema,
# MAGIC     an.src_system_id,
# MAGIC     na.IdProveedor,
# MAGIC     na.AuditInsertUtcDate
# MAGIC
# MAGIC FROM solo_destino_nodes sdn
# MAGIC LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt an 
# MAGIC     ON sdn.bgt_nodes_id = an.bgt_nodes_id 
# MAGIC     AND an.src_system_id = 1   -- Solo nodos del sistema Valencia
# MAGIC LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos na 
# MAGIC     ON sdn.bgt_nodes_id = na.n_NodesId
# MAGIC     AND an.src_system_id = na.IdSistema -- Solo nodos del sistema Valencia
# MAGIC ORDER BY sdn.solo_en_destino_count DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Madrid

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '3'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC orig AS (
# MAGIC     SELECT COUNT(*) AS cnt_origen
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = '3' 
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC ),
# MAGIC dest AS (
# MAGIC     SELECT COUNT(*) AS cnt_destino
# MAGIC     FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC ),
# MAGIC coincidentes AS (
# MAGIC     SELECT COUNT(*) AS cnt_match
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id 
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     INNER JOIN valid_nodes vn ON tc.CodNodo = vn.bgt_nodes_id
# MAGIC     WHERE tc.Sistema = '3'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC       AND v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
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

# MAGIC %sql
# MAGIC WITH valid_nodes AS (
# MAGIC     SELECT DISTINCT an.bgt_nodes_id
# MAGIC     FROM pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     WHERE an.src_system_id = 3
# MAGIC       AND an.is_test = false
# MAGIC       AND EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc2
# MAGIC         WHERE tc2.CodNodo = an.bgt_nodes_id
# MAGIC           AND tc2.Sistema = '3'
# MAGIC           AND tc2.FechaEmision < '2016-01-01'
# MAGIC       )
# MAGIC ),
# MAGIC solo_destino_nodes AS (
# MAGIC     SELECT 
# MAGIC         v.bgt_nodes_id,
# MAGIC         COUNT(1) AS solo_en_destino_count,
# MAGIC         MIN(v.bet_ticket_local_creation_date) AS min_fecha_ticket,
# MAGIC         MAX(v.bet_ticket_local_creation_date) AS max_fecha_ticket
# MAGIC     FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid v
# MAGIC     INNER JOIN valid_nodes vn ON v.bgt_nodes_id = vn.bgt_nodes_id
# MAGIC     WHERE v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC       AND NOT EXISTS (
# MAGIC         SELECT 1
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC         WHERE tc.IdTicket = v.bet_ticket_id
# MAGIC           AND tc.Sistema = v.src_system_id
# MAGIC           AND tc.Sistema = '3'
# MAGIC           AND tc.FechaEmision >= :FECHA_INICIO 
# MAGIC           AND tc.FechaEmision < :FECHA_FIN
# MAGIC       )
# MAGIC     GROUP BY v.bgt_nodes_id
# MAGIC     HAVING COUNT(1) > 0
# MAGIC )
# MAGIC SELECT 
# MAGIC     sdn.bgt_nodes_id,
# MAGIC     sdn.solo_en_destino_count,
# MAGIC     sdn.min_fecha_ticket,
# MAGIC     sdn.max_fecha_ticket,
# MAGIC
# MAGIC     -- Comparativa de campos: Databricks (dbx) vs LHF
# MAGIC     an.bgt_node_name        AS nombre_dbx,
# MAGIC     na.n_Name               AS nombre_lhf,
# MAGIC
# MAGIC     an.is_test              AS is_test_dbx,
# MAGIC     CAST(na.IsTest AS BOOLEAN) AS is_test_lhf,  -- LHF lo tiene como int (0/1)
# MAGIC
# MAGIC     an.bgt_node_type_name   AS tipo_nodo_dbx,
# MAGIC     na.nodoTipo             AS tipo_nodo_lhf,
# MAGIC
# MAGIC     an.country              AS pais_dbx,
# MAGIC     -- na no tiene campo country directo, se omite o se puede dejar NULL
# MAGIC
# MAGIC     an.bgt_creation_date    AS fecha_creacion_dbx,
# MAGIC     na.n_CreationTimestamp  AS fecha_creacion_lhf,
# MAGIC
# MAGIC     an.offset_business_time,
# MAGIC     an.time_zone,
# MAGIC     na.IdSistema,
# MAGIC     an.src_system_id,
# MAGIC     na.IdProveedor,
# MAGIC     na.AuditInsertUtcDate
# MAGIC
# MAGIC FROM solo_destino_nodes sdn
# MAGIC LEFT JOIN pr_silver_staging.bgt.active_nodes_bgt an 
# MAGIC     ON sdn.bgt_nodes_id = an.bgt_nodes_id 
# MAGIC     AND an.src_system_id = 3   -- Solo nodos del sistema Madrid
# MAGIC LEFT JOIN pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos na 
# MAGIC     ON sdn.bgt_nodes_id = na.n_NodesId
# MAGIC     AND an.src_system_id = na.IdSistema -- Solo nodos del sistema Madrid
# MAGIC ORDER BY sdn.solo_en_destino_count DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Detección de nodos TEST en destino
# MAGIC Tickets en destino que pertenecen a nodos marcados como TEST (`is_test = true`). Estos nodos **no** deberían estar en silver-staging ni gold.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Tickets en destino de nodos TEST (Victoria)
# MAGIC SELECT 'Victoria' AS sistema, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin, COUNT(1) AS tickets_en_nodos_test
# MAGIC FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
# MAGIC INNER JOIN pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     ON v.bgt_nodes_id = an.bgt_nodes_id 
# MAGIC     AND an.src_system_id = 2
# MAGIC WHERE an.is_test = true
# MAGIC   AND v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC   AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Valencia
# MAGIC SELECT 'Valencia' AS sistema, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin, COUNT(1) AS tickets_en_nodos_test
# MAGIC FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia v
# MAGIC INNER JOIN pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     ON v.bgt_nodes_id = an.bgt_nodes_id 
# MAGIC     AND an.src_system_id = 1
# MAGIC WHERE an.is_test = true
# MAGIC   AND v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC   AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Madrid
# MAGIC SELECT 'Madrid' AS sistema, :FECHA_INICIO AS fecha_inicio, :FECHA_FIN AS fecha_fin, COUNT(1) AS tickets_en_nodos_test
# MAGIC FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid v
# MAGIC INNER JOIN pr_silver_staging.bgt.active_nodes_bgt an
# MAGIC     ON v.bgt_nodes_id = an.bgt_nodes_id 
# MAGIC     AND an.src_system_id = 3
# MAGIC WHERE an.is_test = true
# MAGIC   AND v.bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC   AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC
# MAGIC ORDER BY sistema

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estudio de PKs duplicadas

# COMMAND ----------

# MAGIC %md
# MAGIC ### Victoria

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH dup_origen AS (
# MAGIC     SELECT COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT IdTicket, Sistema
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera
# MAGIC         WHERE Sistema = '2' 
# MAGIC           AND FechaEmision >= :FECHA_INICIO 
# MAGIC           AND FechaEmision < :FECHA_FIN
# MAGIC         GROUP BY IdTicket, Sistema
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC ),
# MAGIC dup_destino AS (
# MAGIC     SELECT COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria
# MAGIC         WHERE bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC           AND bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Victoria' AS sistema,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     dup_origen.cnt AS grupos_duplicados_origen,
# MAGIC     dup_destino.cnt AS grupos_duplicados_destino
# MAGIC FROM dup_origen, dup_destino

# COMMAND ----------

# MAGIC %md
# MAGIC ### Valencia

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH dup_origen AS (
# MAGIC     SELECT COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT IdTicket, Sistema
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera
# MAGIC         WHERE Sistema = '1' 
# MAGIC           AND FechaEmision >= :FECHA_INICIO 
# MAGIC           AND FechaEmision < :FECHA_FIN
# MAGIC         GROUP BY IdTicket, Sistema
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC ),
# MAGIC dup_destino AS (
# MAGIC     SELECT COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia
# MAGIC         WHERE bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC           AND bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Valencia' AS sistema,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     dup_origen.cnt AS grupos_duplicados_origen,
# MAGIC     dup_destino.cnt AS grupos_duplicados_destino
# MAGIC FROM dup_origen, dup_destino

# COMMAND ----------

# MAGIC %md
# MAGIC ### Madrid

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH dup_origen AS (
# MAGIC     SELECT COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT IdTicket, Sistema
# MAGIC         FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera
# MAGIC         WHERE Sistema = '3' 
# MAGIC           AND FechaEmision >= :FECHA_INICIO 
# MAGIC           AND FechaEmision < :FECHA_FIN
# MAGIC         GROUP BY IdTicket, Sistema
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC ),
# MAGIC dup_destino AS (
# MAGIC     SELECT COUNT(1) AS cnt
# MAGIC     FROM (
# MAGIC         SELECT bet_ticket_id, src_system_id
# MAGIC         FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid
# MAGIC         WHERE bet_ticket_local_creation_date >= :FECHA_INICIO 
# MAGIC           AND bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC         GROUP BY bet_ticket_id, src_system_id
# MAGIC         HAVING COUNT(1) > 1
# MAGIC     )
# MAGIC )
# MAGIC SELECT 
# MAGIC     'Madrid' AS sistema,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     dup_origen.cnt AS grupos_duplicados_origen,
# MAGIC     dup_destino.cnt AS grupos_duplicados_destino
# MAGIC FROM dup_origen, dup_destino

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comparativa de hash por fila (PKs coincidentes)
# MAGIC Hash SHA-256 calculado sobre todos los campos mapeados (excluyendo PKs, columnas de auditoría y hashcode). Solo se comparan filas con PK coincidente en origen y destino.
# MAGIC ### Victoria

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(trim(cast(tc.Ticket_PIN as string)), ''),
# MAGIC             coalesce(date_format(tc.FechaEmision, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.X as string), ''),
# MAGIC             coalesce(cast(tc.Y as string), ''),
# MAGIC             coalesce(cast(tc.NumeroApuestasUnitarias as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImporteApostadoTicket as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImportePremio as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImporteCancelado as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.MultiplicadorInicial as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.MultiplicadorResolucion as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(tc.BankLegs as string), ''),
# MAGIC             coalesce(cast(tc.Status as string), ''),
# MAGIC             coalesce(cast(tc.TipoComplejidadPata as string), ''),
# MAGIC             coalesce(trim(cast(tc.IdTicketPIN as string)), ''),
# MAGIC             coalesce(cast(tc.CodNodo as string), ''),
# MAGIC             coalesce(cast(tc.CodNodoPagoTicket as string), ''),
# MAGIC             coalesce(cast(cast(tc.IsPayback as int) as string), ''),
# MAGIC             coalesce(cast(cast(tc.IsFreeBet as int) as string), ''),
# MAGIC             coalesce(cast(tc.NumberSports as string), ''),
# MAGIC             coalesce(cast(tc.IdDeporte as string), ''),
# MAGIC             coalesce(cast(tc.SportsId as string), ''),
# MAGIC             coalesce(cast(tc.NumIsLive as string), ''),
# MAGIC             coalesce(cast(tc.NumIsNotLive as string), ''),
# MAGIC             coalesce(cast(tc.Selecciones as string), ''),
# MAGIC             coalesce(cast(tc.Lineas as string), ''),
# MAGIC             coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(trim(cast(tc.BettingServiceVersion as string)), ''),
# MAGIC             coalesce(trim(cast(tc.ClientIP as string)), ''),
# MAGIC             coalesce(trim(cast(tc.ClientVersion as string)), ''),
# MAGIC             coalesce(cast(cast(tc.IsMejoraTuPremio as int) as string), ''),
# MAGIC             coalesce(cast(tc.IdClasificacionTicket as string), ''),
# MAGIC             coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.PeriodoExpiracionDias as string), ''),
# MAGIC             coalesce(cast(tc.BonusId as string), ''),
# MAGIC             coalesce(trim(cast(tc.VoucherCode as string)), ''),
# MAGIC             coalesce(trim(cast(tc.DispositivoOnline as string)), ''),
# MAGIC             coalesce(cast(tc.GeneratedVoucherByTicketId as string), ''),
# MAGIC             coalesce(cast(tc.GeneratedBonusId as string), ''),
# MAGIC             coalesce(trim(cast(tc.GeneratedVoucherCode as string)), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(trim(cast(v.bet_ticket_pin as string)), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_local_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_x as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_y as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_of_ways as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_stake as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_won_amount as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_storno_amount as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.initial_odd as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.settlement_odd as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_bank_leg as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_status as string), ''),
# MAGIC             coalesce(cast(v.bet_type_leg as string), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_pin_id as string)), ''),
# MAGIC             coalesce(cast(v.bgt_nodes_id as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_paidout_node_id as string), ''),
# MAGIC             coalesce(cast(cast(v.is_payback as int) as string), ''),
# MAGIC             coalesce(cast(cast(v.is_freebet as int) as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_sports as string), ''),
# MAGIC             coalesce(cast(v.id_sport as string), ''),
# MAGIC             coalesce(cast(v.bgt_sport_code as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_live as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_not_live as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_selections as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_lines as string), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_paidout_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_service_version as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_client_ip as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_client_version as string)), ''),
# MAGIC             coalesce(cast(cast(v.has_improve_bet_prize as int) as string), ''),
# MAGIC             coalesce(cast(v.id_bet_clasification as string), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_settled_local_business_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_client_validity_period_in_days as string), ''),
# MAGIC             coalesce(cast(v.bonus_id as string), ''),
# MAGIC             coalesce(trim(cast(v.voucher_code as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_online_device as string)), ''),
# MAGIC             coalesce(cast(v.generated_voucher_by_ticket_id as string), ''),
# MAGIC             coalesce(cast(v.generated_bonus_id as string), ''),
# MAGIC             coalesce(trim(cast(v.generated_voucher_code as string)), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = '2'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC       AND v.bet_ticket_local_creation_date >= :FECHA_INICIO
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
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

# MAGIC %md
# MAGIC ### Valencia

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(trim(cast(tc.Ticket_PIN as string)), ''),
# MAGIC             coalesce(date_format(tc.FechaEmision, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.X as string), ''),
# MAGIC             coalesce(cast(tc.Y as string), ''),
# MAGIC             coalesce(cast(tc.NumeroApuestasUnitarias as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImporteApostadoTicket as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImportePremio as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImporteCancelado as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.MultiplicadorInicial as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.MultiplicadorResolucion as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(tc.BankLegs as string), ''),
# MAGIC             coalesce(cast(tc.Status as string), ''),
# MAGIC             coalesce(cast(tc.TipoComplejidadPata as string), ''),
# MAGIC             coalesce(trim(cast(tc.IdTicketPIN as string)), ''),
# MAGIC             coalesce(cast(tc.CodNodo as string), ''),
# MAGIC             coalesce(cast(tc.CodNodoPagoTicket as string), ''),
# MAGIC             coalesce(cast(cast(tc.IsPayback as int) as string), ''),
# MAGIC             coalesce(cast(cast(tc.IsFreeBet as int) as string), ''),
# MAGIC             coalesce(cast(tc.NumberSports as string), ''),
# MAGIC             coalesce(cast(tc.IdDeporte as string), ''),
# MAGIC             coalesce(cast(tc.SportsId as string), ''),
# MAGIC             coalesce(cast(tc.NumIsLive as string), ''),
# MAGIC             coalesce(cast(tc.NumIsNotLive as string), ''),
# MAGIC             coalesce(cast(tc.Selecciones as string), ''),
# MAGIC             coalesce(cast(tc.Lineas as string), ''),
# MAGIC             coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(trim(cast(tc.BettingServiceVersion as string)), ''),
# MAGIC             coalesce(trim(cast(tc.ClientIP as string)), ''),
# MAGIC             coalesce(trim(cast(tc.ClientVersion as string)), ''),
# MAGIC             coalesce(cast(cast(tc.IsMejoraTuPremio as int) as string), ''),
# MAGIC             coalesce(cast(tc.IdClasificacionTicket as string), ''),
# MAGIC             coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.PeriodoExpiracionDias as string), ''),
# MAGIC             coalesce(cast(tc.BonusId as string), ''),
# MAGIC             coalesce(trim(cast(tc.VoucherCode as string)), ''),
# MAGIC             coalesce(trim(cast(tc.DispositivoOnline as string)), ''),
# MAGIC             coalesce(cast(tc.GeneratedVoucherByTicketId as string), ''),
# MAGIC             coalesce(cast(tc.GeneratedBonusId as string), ''),
# MAGIC             coalesce(trim(cast(tc.GeneratedVoucherCode as string)), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(trim(cast(v.bet_ticket_pin as string)), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_local_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_x as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_y as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_of_ways as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_stake as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_won_amount as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_storno_amount as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.initial_odd as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.settlement_odd as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_bank_leg as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_status as string), ''),
# MAGIC             coalesce(cast(v.bet_type_leg as string), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_pin_id as string)), ''),
# MAGIC             coalesce(cast(v.bgt_nodes_id as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_paidout_node_id as string), ''),
# MAGIC             coalesce(cast(cast(v.is_payback as int) as string), ''),
# MAGIC             coalesce(cast(cast(v.is_freebet as int) as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_sports as string), ''),
# MAGIC             coalesce(cast(v.id_sport as string), ''),
# MAGIC             coalesce(cast(v.bgt_sport_code as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_live as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_not_live as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_selections as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_lines as string), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_paidout_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_service_version as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_client_ip as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_client_version as string)), ''),
# MAGIC             coalesce(cast(cast(v.has_improve_bet_prize as int) as string), ''),
# MAGIC             coalesce(cast(v.id_bet_clasification as string), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_settled_local_business_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_client_validity_period_in_days as string), ''),
# MAGIC             coalesce(cast(v.bonus_id as string), ''),
# MAGIC             coalesce(trim(cast(v.voucher_code as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_online_device as string)), ''),
# MAGIC             coalesce(cast(v.generated_voucher_by_ticket_id as string), ''),
# MAGIC             coalesce(cast(v.generated_bonus_id as string), ''),
# MAGIC             coalesce(trim(cast(v.generated_voucher_code as string)), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = '1'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC       AND v.bet_ticket_local_creation_date >= :FECHA_INICIO
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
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

# MAGIC %md
# MAGIC ### Madrid

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH matched AS (
# MAGIC     SELECT
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(trim(cast(tc.Ticket_PIN as string)), ''),
# MAGIC             coalesce(date_format(tc.FechaEmision, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.X as string), ''),
# MAGIC             coalesce(cast(tc.Y as string), ''),
# MAGIC             coalesce(cast(tc.NumeroApuestasUnitarias as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImporteApostadoTicket as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImportePremio as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.ImporteCancelado as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.MultiplicadorInicial as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(tc.MultiplicadorResolucion as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(tc.BankLegs as string), ''),
# MAGIC             coalesce(cast(tc.Status as string), ''),
# MAGIC             coalesce(cast(tc.TipoComplejidadPata as string), ''),
# MAGIC             coalesce(trim(cast(tc.IdTicketPIN as string)), ''),
# MAGIC             coalesce(cast(tc.CodNodo as string), ''),
# MAGIC             coalesce(cast(tc.CodNodoPagoTicket as string), ''),
# MAGIC             coalesce(cast(cast(tc.IsPayback as int) as string), ''),
# MAGIC             coalesce(cast(cast(tc.IsFreeBet as int) as string), ''),
# MAGIC             coalesce(cast(tc.NumberSports as string), ''),
# MAGIC             coalesce(cast(tc.IdDeporte as string), ''),
# MAGIC             coalesce(cast(tc.SportsId as string), ''),
# MAGIC             coalesce(cast(tc.NumIsLive as string), ''),
# MAGIC             coalesce(cast(tc.NumIsNotLive as string), ''),
# MAGIC             coalesce(cast(tc.Selecciones as string), ''),
# MAGIC             coalesce(cast(tc.Lineas as string), ''),
# MAGIC             coalesce(date_format(tc.FechaPagoTicket, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(trim(cast(tc.BettingServiceVersion as string)), ''),
# MAGIC             coalesce(trim(cast(tc.ClientIP as string)), ''),
# MAGIC             coalesce(trim(cast(tc.ClientVersion as string)), ''),
# MAGIC             coalesce(cast(cast(tc.IsMejoraTuPremio as int) as string), ''),
# MAGIC             coalesce(cast(tc.IdClasificacionTicket as string), ''),
# MAGIC             coalesce(date_format(tc.FechaResolucion, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(tc.PeriodoExpiracionDias as string), ''),
# MAGIC             coalesce(cast(tc.BonusId as string), ''),
# MAGIC             coalesce(trim(cast(tc.VoucherCode as string)), ''),
# MAGIC             coalesce(trim(cast(tc.DispositivoOnline as string)), ''),
# MAGIC             coalesce(cast(tc.GeneratedVoucherByTicketId as string), ''),
# MAGIC             coalesce(cast(tc.GeneratedBonusId as string), ''),
# MAGIC             coalesce(trim(cast(tc.GeneratedVoucherCode as string)), '')
# MAGIC         ), 256) AS hash_origen,
# MAGIC         sha2(concat_ws('|',
# MAGIC             coalesce(trim(cast(v.bet_ticket_pin as string)), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_local_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_x as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_y as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_of_ways as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_stake as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_won_amount as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.bet_ticket_storno_amount as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.initial_odd as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(cast(v.settlement_odd as decimal(38,6)) as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_bank_leg as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_status as string), ''),
# MAGIC             coalesce(cast(v.bet_type_leg as string), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_pin_id as string)), ''),
# MAGIC             coalesce(cast(v.bgt_nodes_id as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_paidout_node_id as string), ''),
# MAGIC             coalesce(cast(cast(v.is_payback as int) as string), ''),
# MAGIC             coalesce(cast(cast(v.is_freebet as int) as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_sports as string), ''),
# MAGIC             coalesce(cast(v.id_sport as string), ''),
# MAGIC             coalesce(cast(v.bgt_sport_code as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_live as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_not_live as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_selections as string), ''),
# MAGIC             coalesce(cast(v.bet_ticket_number_lines as string), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_paidout_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_service_version as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_client_ip as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_client_version as string)), ''),
# MAGIC             coalesce(cast(cast(v.has_improve_bet_prize as int) as string), ''),
# MAGIC             coalesce(cast(v.id_bet_clasification as string), ''),
# MAGIC             coalesce(date_format(v.bet_ticket_settled_local_business_creation_date, 'yyyy-MM-dd HH:mm:ss'), ''),
# MAGIC             coalesce(cast(v.bet_ticket_client_validity_period_in_days as string), ''),
# MAGIC             coalesce(cast(v.bonus_id as string), ''),
# MAGIC             coalesce(trim(cast(v.voucher_code as string)), ''),
# MAGIC             coalesce(trim(cast(v.bet_ticket_online_device as string)), ''),
# MAGIC             coalesce(cast(v.generated_voucher_by_ticket_id as string), ''),
# MAGIC             coalesce(cast(v.generated_bonus_id as string), ''),
# MAGIC             coalesce(trim(cast(v.generated_voucher_code as string)), '')
# MAGIC         ), 256) AS hash_destino
# MAGIC     FROM pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera tc
# MAGIC     INNER JOIN pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid v
# MAGIC         ON tc.IdTicket = v.bet_ticket_id
# MAGIC         AND tc.Sistema = v.src_system_id
# MAGIC     WHERE tc.Sistema = '3'
# MAGIC       AND tc.FechaEmision >= :FECHA_INICIO
# MAGIC       AND tc.FechaEmision < :FECHA_FIN
# MAGIC       AND v.bet_ticket_local_creation_date >= :FECHA_INICIO
# MAGIC       AND v.bet_ticket_local_creation_date < :FECHA_FIN
# MAGIC )
# MAGIC SELECT
# MAGIC     'Madrid' AS licencia,
# MAGIC     :FECHA_INICIO AS fecha_inicio,
# MAGIC     :FECHA_FIN AS fecha_fin,
# MAGIC     COUNT(1) AS total_pks_coincidentes,
# MAGIC     SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) AS filas_hash_igual,
# MAGIC     SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) AS filas_hash_distinto
# MAGIC FROM matched