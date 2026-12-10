# Databricks notebook source
# MAGIC %md
# MAGIC v_allin_slot_collections_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC recaudacion_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_collections_esp
(
  slot_id                          COMMENT 'Identificador de la máquina (maqid)',
  partner_id                       COMMENT 'Identificador del local (locid)',
  cash_start_date,
  cash_end_date                    COMMENT 'Fecha caja (liqfeccaj)',
  collection_start_date,
  collection_end_date              COMMENT 'Fecha de la recaudación (recfecrec)',
  days_between_collections         COMMENT 'Días transcurridos (recdiatran)',
  net_operator                     COMMENT 'Neto EO liquidación (liqtoteo)',
  net_location                     COMMENT 'Neto local liquidación (liqtotloc)',
  gross_revenue,
  theoretical_revenue              COMMENT 'Recaudación teórica (recrecteo)',
  counter_revenue                  COMMENT 'Recaudación por contadores (recreccon)',
  counter_diff                     COMMENT 'Diferencias contador (recaltent)',
  justified_diff_sat               COMMENT 'Diferencias justificadas SAT (recfmonst)',
  steps_diff_sat                   COMMENT 'Pasos SAT (recmantec)',
  unjustified_diff                 COMMENT 'Diferencias no justificadas (recfmonda)',
  counterfeit_coins_diff           COMMENT 'Diferencias monedas falsas (recmfalda)',
  theft_diff                       COMMENT 'Diferencias robo (recmforda)',
  accumulated_rounding_diff        COMMENT 'Diferencias redondeo acumuladas (recranda)',
  rounding_diff_before_split       COMMENT 'Dif redondeo antes reparto (liqdifrar)',
  rounding_diff_after_split        COMMENT 'Dif redondeo después reparto (liqdifrdr)',
  tax_deduction                    COMMENT 'Detracción tasa (tilid=3)',
  fixed_amount                     COMMENT 'Cantidad fija (reccanfija)',
  input_increment                  COMMENT 'Incremento entrada',
  output_increment                 COMMENT 'Incremento salida',
  collection_load                  COMMENT 'Carga recaudación (carmodrec)',
  local_pot_adjustment             COMMENT 'Ajuste bote local (tilid=18)',
  vat_module                       COMMENT 'Módulo IVA (tilid=28)',
  amount_adjustment                COMMENT 'Ajuste cantidad (tilid=19)',
  position_adjustments             COMMENT 'Total ajustes hueco agregado',
  adjustments_before_split         COMMENT 'Ajustes antes reparto',
  location_adjustments             COMMENT 'Ajustes local (ajqpunapl=DL)',
  operator_adjustments             COMMENT 'Ajustes EO (ajqpunapl=DE tilid IN 3,100)',
  adjustments_after_split_location COMMENT 'Ajustes después reparto local',
  adjustments_after_split_operator COMMENT 'Ajustes después reparto EO',
  expense_type                     COMMENT 'Tipo gasto: Cantidad Fija/Tasa',
  revenue_share                    COMMENT 'Porcentaje reparto local (liqporloc)',
  game_price
)
AS
SELECT
  slot_id                                          AS slot_id,
  hall_id                                          AS partner_id,
  cash_start_date                                  AS cash_start_date,
  cash_end_date                                    AS cash_end_date,
  collection_start_date                            AS collection_start_date,
  collection_end_date                              AS collection_end_date,
  days_between_collections                         AS days_between_collections,
  net_operator                                     AS net_operator,
  net_partner                                      AS net_location,
  gross_revenue                                    AS gross_revenue,
  theoretical_revenue                              AS theoretical_revenue,
  counter_revenue                                  AS counter_revenue,
  counter_revenue_diff                             AS counter_diff,
  sat_justified_diff                               AS justified_diff_sat,
  sat_steps_diff                                   AS steps_diff_sat,
  unjustified_diff                                 AS unjustified_diff,
  counterfeit_coins_diff                           AS counterfeit_coins_diff,
  theft_diff                                       AS theft_diff,
  accumulated_rounding_diff                        AS accumulated_rounding_diff,
  rounding_diff_before_split                       AS rounding_diff_before_split,
  rounding_diff_after_split                        AS rounding_diff_after_split,
  tax_deduction                                    AS tax_deduction,
  fixed_amount                                     AS fixed_amount,
  input_increment                                  AS input_increment,
  output_increment                                 AS output_increment,
  collection_adjustment                            AS collection_load,
  partner_pot_adjustment                           AS local_pot_adjustment,
  vat_flat_rate                                    AS vat_module,
  amount_adjustment                                AS amount_adjustment,
  licensee_adjustment                              AS position_adjustments,
  adjustments_before_split                         AS adjustments_before_split,
  partner_adjustment                               AS location_adjustments,
  operator_adjustments                             AS operator_adjustments,
  partner_adjustment_after_split                   AS adjustments_after_split_location,
  operator_adjustments_after_split                 AS adjustments_after_split_operator,
  expense_type                                     AS expense_type,
  revenue_share_pcte                               AS revenue_share,
  slot_game_price                                  AS game_price
FROM 
  qa_gold_products.slots.fact_collection_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_contracts_revenue_share_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC contratos_revenue_share_slot_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_contracts_revenue_share_esp
(
  country,
  partner_id,
  slot_id,
  latitude,
  longitude,
  agreement_type         COMMENT 'Tipo de negociación - varchar(15)',
  revenue_share_pct      COMMENT 'Porcentaje de reparto',
  cost_to_serve,
  codere_investment,
  contract_signing_date  COMMENT 'Fecha inicio desde negociacion_version.fecha_aprobada',
  contract_end_date
)
AS
SELECT
  country                AS country,
  partner_id             AS partner_id,
  slot_id                AS slot_id,
  latitude               AS latitude,
  longitude              AS longitude,
  agreement_type         AS agreement_type,
  revenue_share_pcte     AS revenue_share_pct,
  service_cost           AS cost_to_serve,
  investment_amount      AS codere_investment,
  agreement_start_date   AS contract_signing_date,
  agreement_end_date     AS contract_end_date
FROM
  qa_gold_products.slots.dim_slot_agreement_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_expirations_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC vencimientos

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_expirations_esp
(
  delegation,
  partner_id,
  partner_name,
  active_holder,
  installed_type_b_machines,
  last_unofficial_right_expiration,
  max_authorization_date
)
AS
SELECT
  slot_owner                   AS delegation,
  partner_id                   AS partner_id,
  partner_name                 AS partner_name,
  is_active_holder             AS active_holder,
  type_b_slot_count            AS installed_type_b_machines,
  unofficial_right_expiry_date AS last_unofficial_right_expiration,
  max_authorization_date       AS max_authorization_date
FROM 
  qa_gold_products.slots.fact_expiration_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_interconnection_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC interconexion_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_interconnection_esp
(
  country,
  slot_id,
  partner_id,
  partner_name,
  partner_type,
  start_timestamp,
  end_timestamp,
  control_date,
  coin_in,
  coin_out,
  counter_revenue,
  games_020,
  games_060,
  games_1,
  total_games,
  game_price,
  coins_in_010,
  coins_in_020,
  coins_in_050,
  coins_in_1,
  coins_in_2,
  bills_in_5,
  bills_in_10,
  bills_in_20,
  bills_in_50,
  coins_out_010,
  coins_out_020,
  coins_out_050,
  coins_out_1,
  coins_out_2,
  bills_out_5,
  bills_out_10,
  bills_out_20,
  bills_out_50
)
AS
SELECT
  country               AS country,
  slot_id               AS slot_id,
  hall_id               AS partner_id,
  hall_name             AS partner_name,
  hall_type             AS partner_type,
  start_date            AS start_timestamp,
  end_date              AS end_timestamp,
  control_date          AS control_date,
  coins_in              AS coin_in,
  coins_out             AS coin_out,
  counter_revenue       AS counter_revenue,
  slot_games_020        AS games_020,
  slot_games_060        AS games_060,
  slot_games_1          AS games_1,
  slot_games_played     AS total_games,
  slot_game_price       AS game_price,
  coins_in_010          AS coins_in_010,
  coins_in_020          AS coins_in_020,
  coins_in_050          AS coins_in_050,
  coins_in_1            AS coins_in_1,
  coins_in_2            AS coins_in_2,
  bills_in_5            AS bills_in_5,
  bills_in_10           AS bills_in_10,
  bills_in_20           AS bills_in_20,
  bills_in_50           AS bills_in_50,
  coins_out_010         AS coins_out_010,
  coins_out_020         AS coins_out_020,
  coins_out_050         AS coins_out_050,
  coins_out_1           AS coins_out_1,
  coins_out_2           AS coins_out_2,
  bills_out_5           AS bills_out_5,
  bills_out_10          AS bills_out_10,
  bills_out_20          AS bills_out_20,
  bills_out_50          AS bills_out_50
FROM 
  qa_gold_products.slots.fact_interconnection_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_kit_component_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC kit_componente

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_kit_component_esp
(
  slot_id,
  component_id,
  start_date,
  end_date,
  interconnection_kit_id
)
AS
SELECT
  slot_id               AS slot_id,
  component_id          AS component_id,
  start_date            AS start_date,
  end_date              AS end_date,
  interconnection_kit_id AS interconnection_kit_id
FROM 
  qa_gold_products.slots.fact_slot_component_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_location_costs_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC Costes_por_local_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_location_costs_esp
(
  partner_id,
  tax_rate,
  tax_start_date,
  tax_end_date
)
AS
SELECT
  partner_id     AS partner_id,
  tax            AS tax_rate,
  tax_start_date AS tax_start_date,
  tax_end_date   AS tax_end_date
FROM 
  qa_gold_products.slots.fact_taxes_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_location_inactivity_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC inactividad_locales_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_location_inactivity_esp
(
  partner_id,
  inactivity_start_date,
  inactivity_end_date,
  inactivity_reason,
  slot_position_id
)
AS
SELECT
  partner_id            AS partner_id,
  inactivity_start_date AS inactivity_start_date,
  inactivity_end_date   AS inactivity_end_date,
  inactivity_reason     AS inactivity_reason,
  licensee              AS slot_position_id
FROM 
  qa_gold_products.slots.fact_inactivity_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_locations_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC locales_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_locations_esp
(
  partner_id,
  partner_name,
  partner_type,
  partner_holder,
  country,
  region,
  province,
  delegation,
  city,
  latitude,
  longitude,
  segment,
  gross_average,
  slot_positions,
  collector,
  sales_rep,
  operations_manager,
  start_date,
  billing_holder_end_date
)
AS
SELECT
  --identification,
  partner_id              AS partner_id,
  partner_name            AS partner_name,
  partner_type            AS partner_type,
  billing_holder_name     AS partner_holder,
  -- Geographic location,
  country                 AS country,
  autonomous_community    AS region,
  province                AS province,
  slot_owner              AS delegation,
  city                    AS city,
  latitude                AS latitude,
  longitude               AS longitude,
  -- Commercial classification,
  segment                 AS segment,
  gross_average           AS gross_average,
  licensee_count          AS slot_positions,
  -- Assigned team,
  collector               AS collector,
  sales_rep               AS sales_rep,
  operations_manager      AS operations_manager,
  -- Contract dates,
  start_date              AS start_date,
  billing_holder_end_date AS billing_holder_end_date
FROM 
  qa_gold_products.slots.dim_partners_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_machine_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC detalle_slots_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_machine_esp
(
  slot_id,
  slot_name,
  manufacturer,
  slot_type,
  denomination,
  theoretical_hold,
  start_date,
  end_date,
  status,
  society,
  physical_location,
  slot_position_id,
  serial_number,
  seat_count,
  machine_code,
  slot_model
)
AS
SELECT
  --country        AS country,
  slot_id          AS slot_id,
  slot_name        AS slot_name,
  manufacturer     AS manufacturer,
  is_full          AS slot_type,
  denomination     AS denomination,
  theoretical_hold AS theoretical_hold,
  start_date       AS start_date,
  end_date         AS end_date,
  status           AS status,
  society          AS society,
  substate         AS physical_location,
  licensee         AS slot_position_id,
  serial_number    AS serial_number,
  seat_count       AS seat_count,
  sap_machine_code AS machine_code,
  slot_model       AS slot_model
FROM qa_gold_products.slots.dim_slot_machine_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_machine_swap_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC canje_maquina

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_machine_swap_esp
(
  swap_slot_id,
  replacement_slot_id,
  swap_date
)
AS
SELECT
  swap_slot_id        AS swap_slot_id,
  replacement_slot_id AS replacement_slot_id,
  swap_date           AS swap_date
FROM 
  qa_gold_products.slots.fact_swaps_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_positions_detail_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC huecos_local

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_positions_detail_esp
(
  slot_position_id COMMENT 'PK - Identificador hueco (hueid)',
  partner_id       COMMENT 'Referencia a Local (locid)',
  position_number  COMMENT 'Emplazamiento (hueemp)'
)
AS
SELECT
  slot_position_id     AS slot_position_id,
  partner_id           AS partner_id,
  slot_position_number AS position_number
FROM 
  qa_gold_products.slots.dim_slot_position_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_session_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC sesions_interconexion_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_session_esp
(
  country          COMMENT 'País al que pertenece el registro',
  slot_id          COMMENT 'Id de la máquina en SICCOD',
  hall_id          COMMENT 'Id del local en SICCOD',
  start_timestamp  COMMENT 'Hora de inicio de la sesion de juego',
  end_timestamp    COMMENT 'Hora de fin de la sesion de juego (puede ser calculada si la sesion no se cerro correctamente)',
  coinin           COMMENT 'Entradas en euros durante la sesion: suma de todas las denominaciones de entrada',
  coinout          COMMENT 'Salidas en euros durante la sesion: suma de todas las denominaciones de salida',
  win              COMMENT 'Diferencia entre entradas y salidas en euros durante la sesion (CoinIn - CoinOut)',
  games_020        COMMENT 'Numero de partidas de 0,20 euros en la sesion (tipo 1A)',
  games_060        COMMENT 'Numero de partidas de 0,60 euros en la sesion (tipo 2A)',
  games_1          COMMENT 'Numero de partidas de 1 euro en la sesion (tipo 3A)',
  games_played     COMMENT 'Numero total de partidas jugadas en la sesion: suma de partidas 1A, 2A y 3A',
  games_price      COMMENT 'Precio por partida de la maquina en SICCOD',
  entrycoins010    COMMENT 'Diferencia de contador de entradas de monedas de 10 centimos entre fin e inicio de sesion',
  entrycoins020    COMMENT 'Diferencia de contador de entradas de monedas de 20 centimos entre fin e inicio de sesion',
  entrycoins050    COMMENT 'Diferencia de contador de entradas de monedas de 50 centimos entre fin e inicio de sesion',
  entrycoins1      COMMENT 'Diferencia de contador de entradas de monedas de 1 euro entre fin e inicio de sesion',
  entrycoins2      COMMENT 'Diferencia de contador de entradas de monedas de 2 euros entre fin e inicio de sesion',
  entrybill5       COMMENT 'Diferencia de contador de entradas de billetes de 5 euros entre fin e inicio de sesion',
  entrybill10      COMMENT 'Diferencia de contador de entradas de billetes de 10 euros entre fin e inicio de sesion',
  entrybill20      COMMENT 'Diferencia de contador de entradas de billetes de 20 euros entre fin e inicio de sesion',
  entrybill50      COMMENT 'Diferencia de contador de entradas de billetes de 50 euros entre fin e inicio de sesion',
  exitcoins010     COMMENT 'Diferencia de contador de salidas de monedas de 10 centimos entre fin e inicio de sesion',
  exitcoins020     COMMENT 'Diferencia de contador de salidas de monedas de 20 centimos entre fin e inicio de sesion',
  exitcoins050     COMMENT 'Diferencia de contador de salidas de monedas de 50 centimos entre fin e inicio de sesion',
  exitcoins1       COMMENT 'Diferencia de contador de salidas de monedas de 1 euro entre fin e inicio de sesion',
  exitcoins2       COMMENT 'Diferencia de contador de salidas de monedas de 2 euros entre fin e inicio de sesion',
  exitbill5        COMMENT 'Diferencia de contador de salidas de billetes de 5 euros entre fin e inicio de sesion',
  exitbill10       COMMENT 'Diferencia de contador de salidas de billetes de 10 euros entre fin e inicio de sesion',
  exitbill20       COMMENT 'Diferencia de contador de salidas de billetes de 20 euros entre fin e inicio de sesion',
  exitbill50       COMMENT 'Diferencia de contador de salidas de billetes de 50 euros entre fin e inicio de sesion'
)
AS
SELECT
  country               AS country,
  slot_id               AS slot_id,
  hall_id               AS hall_id,
  start_date            AS start_timestamp,
  end_date              AS end_timestamp,
  coins_in              AS coinin,
  coins_out             AS coinout,
  win                   AS win,
  slot_games_020        AS games_020,
  slot_games_060        AS games_060,
  slot_games_1          AS games_1,
  slot_games_played     AS games_played,
  slot_game_price       AS games_price,
  coins_in_010          AS entrycoins010,
  coins_in_020          AS entrycoins020,
  coins_in_050          AS entrycoins050,
  coins_in_1            AS entrycoins1,
  coins_in_2            AS entrycoins2,
  bills_in_5            AS entrybill5,
  bills_in_10           AS entrybill10,
  bills_in_20           AS entrybill20,
  bills_in_50           AS entrybill50,
  coins_out_010         AS exitcoins010,
  coins_out_020         AS exitcoins020,
  coins_out_050         AS exitcoins050,
  coins_out_1           AS exitcoins1,
  coins_out_2           AS exitcoins2,
  bills_out_5           AS exitbill5,
  bills_out_10          AS exitbill10,
  bills_out_20          AS exitbill20,
  bills_out_50          AS exitbill50
FROM
    qa_gold_products.slots.fact_session_esp

# COMMAND ----------

# MAGIC %md
# MAGIC v_allin_slot_revenue_esp
# MAGIC
# MAGIC from
# MAGIC
# MAGIC fact_slot_revenue_esp

# COMMAND ----------

# MAGIC %sql
CREATE OR REPLACE VIEW qa_gold_products.slots.v_allin_slot_revenue_esp
(
  country,
  partner_id,
  slot_id,
  latitude,
  longitude,
  revenue_share_pct      COMMENT 'Porcentaje de reparto',
  cost_to_serve,
  start_date,
  end_date,
  codere_investment,
  licensee
)
AS
SELECT
  country                AS country,
  partner_id             AS partner_id,
  slot_id                AS slot_id,
  latitude               AS latitude,
  longitude              AS longitude,
  revenue_share_pcte     AS revenue_share_pct,
  service_cost           AS cost_to_serve,
  start_date             AS start_date,
  end_date               AS end_date,
  investment_amount      AS codere_investment,
  licensee               AS licensee
FROM
  qa_gold_products.slots.fact_slot_revenue_esp