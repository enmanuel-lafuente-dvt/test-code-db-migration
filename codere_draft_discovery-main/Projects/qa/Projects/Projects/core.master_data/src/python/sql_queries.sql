-- Databricks notebook source
describe dv_enrch_codata.aadd.dim_clients


-- COMMAND ----------

describe dv_pre_enrch_codata.aadd.bgt_sport_bet_ticket_madrid

-- COMMAND ----------

describe dv_pre_enrch_codata.aadd.playtech_actives_nodes_mx

-- COMMAND ----------

select IdCliente,  count(*) from dv_enrch_codata.aadd.dim_clients
group by IdCliente
having count(*) > 1

-- COMMAND ----------

select * from dv_enrch_codata.aadd.dim_clients  
where NumeroTarjeta = 5200224041430441

-- COMMAND ----------

select distinct bet_ticket_status from dv_pre_enrch_codata.aadd.bgt_sport_bet_ticket_madrid

-- COMMAND ----------

describe dv_pre_enrch_codata.aadd.bgt_sports_bet_transactions_madrid

-- COMMAND ----------

SELECT * FROM dv_pre_enrch_codata.aadd.bgt_sport_bet_ticket_valencia limit 10

-- COMMAND ----------

SELECT * FROM dv_pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_valencia WHERE bet_ticket_id = '170061229'

-- COMMAND ----------

SELECT 
    -- Campos de TABLA 1 (bgt_sport_bet_ticket_valencia)
    t1.src_system_id AS IdSistema,
    t1.bet_ticket_id AS CodTicket,
    t1.bgt_nodes_id AS CodNodo,
    t1.bet_ticket_modification_date AS EndDate,
    t1.bet_ticket_creation_date AS StartDate,
    DATE_FORMAT(t1.bet_ticket_modification_date, 'yyyyMMddHH') AS DiaHoraEndSubKey,
    DATE_FORMAT(t1.bet_ticket_creation_date, 'yyyyMMddHH') AS DiaHoraStartSubKey,
    t1.bet_ticket_pin AS Ticket_PIN,
    t1.bet_ticket_pin_id AS IdTicketPIN,
    t1.bet_ticket_x AS X,
    t1.bet_ticket_y AS Y,
    t1.bet_ticket_status AS Status,
    t1.bet_ticket_number_of_ways AS NumeroApuestasUnitarias,
    t1.bet_ticket_stake AS ImporteApostadoTicket,
    t1.initial_odd AS MultiplicadorInicial,
    t1.settlement_odd AS MultiplicadorResolucion,
    t1.bet_ticket_bank_leg AS BankLegs,
    
    -- TipoComplejidadPata desde TABLA 2 (tomamos el valor de la primera línea)
    FIRST(t2.complexity_leg_type) AS TipoComplejidadPata,
    
    DATE_FORMAT(t1.bet_ticket_creation_date, 'yyyyMMddHH') AS FechaHoraEmisionTicketSubkey,
    
    CASE 
        WHEN t1.bet_ticket_status IN (3001, 3002, 3003) THEN DATE_FORMAT(t1.bet_ticket_modification_date, 'yyyyMMdd')
        ELSE NULL 
    END AS FechaResolucionSubkey,
    
    -- IdTipoTicket - aquí pondrías tu lógica de cálculo
    NULL AS IdTipoTicket,
    
    t1.bgt_nodes_id AS IdNodo,
    t1.bet_ticket_status AS IdEstadoTicket,
    
    0 AS IdProveedor, -- No disponible en las tablas
    
    -- Cálculo de WonTickets, LostTickets, CancelTickets
    CASE WHEN t1.bet_ticket_status = 3001 THEN 1 ELSE 0 END AS WonTickets,
    CASE WHEN t1.bet_ticket_status = 3002 THEN 1 ELSE 0 END AS LostTickets,
    CASE WHEN t1.bet_ticket_status = 3003 THEN 1 ELSE 0 END AS CancelTickets,
    
    t1.bet_ticket_number_sports AS NumberSports,
    t1.id_sport AS IdDeporte,
    t1.bgt_sport_code AS SportsId,
    t1.is_payback AS IsPayback,
    t1.is_freebet AS IsFreeBet,
    
    FIRST(t2.bgt_reassigned_nodes_id) AS CodNodoReasignado,
    FIRST(t2.bgt_reassigned_nodes_id) AS IdNodoReasignado,
    
    t1.bet_ticket_number_lines AS Lineas,
    t1.has_improve_bet_prize AS IsMejoraTuPremio,
    t1.id_bet_clasification AS IdClasificacionTicket,
    COALESCE(t1.bonus_id, 0) AS IdPromocion,
    
    -- Campos de auditoría
    CURRENT_TIMESTAMP() AS AuditInsertUtcDate,
    CURRENT_TIMESTAMP() AS AuditUpdatetUtcDate

FROM dv_pre_enrch_codata.aadd.bgt_sport_bet_ticket_valencia AS t1

LEFT JOIN dv_pre_enrch_codata.aadd.bgt_sports_bet_leg_tickets_valencia AS t2
    ON t1.src_system_id = t2.src_system_id
    AND t1.bet_ticket_id = t2.bet_ticket_id
    AND t1.bet_ticket_pin = t2.bet_ticket_pin

-- WHERE t1.bet_ticket_id = 170061229  -- Filtro de ejemplo

GROUP BY 
    t1.src_system_id,
    t1.bet_ticket_id,
    t1.bgt_nodes_id,
    t1.bet_ticket_modification_date,
    t1.bet_ticket_creation_date,
    t1.bet_ticket_pin,
    t1.bet_ticket_pin_id,
    t1.bet_ticket_x,
    t1.bet_ticket_y,
    t1.bet_ticket_status,
    t1.bet_ticket_number_of_ways,
    t1.bet_ticket_stake,
    t1.initial_odd,
    t1.settlement_odd,
    t1.bet_ticket_bank_leg,
    t1.bet_ticket_number_sports,
    t1.id_sport,
    t1.bgt_sport_code,
    t1.is_payback,
    t1.is_freebet,
    t1.bet_ticket_number_lines,
    t1.has_improve_bet_prize,
    t1.id_bet_clasification,
    t1.bonus_id;

-- COMMAND ----------


