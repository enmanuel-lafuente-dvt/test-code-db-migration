# Databricks notebook source

# MAGIC %md
# MAGIC # Slot Machine Master — Italia (Informe 8 v2)
# MAGIC
# MAGIC SCD2 reconstruido sobre lecturas/mensajes diarios para los 3 bloques:
# MAGIC AWP CN, AWP AC (Altro Concessionario) y VLT.
# MAGIC
# MAGIC | Tabla | PK | Contenido |
# MAGIC |-------|----|-----------|
# MAGIC | `dim_slot_machine_hist_ita` | `id_slot, start_date, num_seq` | Solo tramos cerrados (`end_date IS NOT NULL`) |
# MAGIC | `dim_slot_machine_ita`      | `id_slot`                     | Snapshot del tramo vigente (`segment_seq=1`) |
# MAGIC
# MAGIC ## Fuentes (`silver_pazbibdita`)
# MAGIC | Bloque | Schema | Tablas |
# MAGIC |--------|--------|--------|
# MAGIC | AWP CN | `biitadwh` | `awp_reading`, `location`, `manager`, `model` |
# MAGIC | AWP CN | `biitaawpdm` | `dim_machine`, `dim_machine_commercial_status` |
# MAGIC | AWP CN | `mds` | `awp_model` |
# MAGIC | AWP AC | `biitadwh` | `awp_reading_other_concessionaire`, `location`, `manager`, `model` |
# MAGIC | AWP AC | `biitaawpdm` | `dim_machine`, `dim_machine_physical_status` |
# MAGIC | AWP AC | `mds` | `awp_model` |
# MAGIC | VLT | `biitadwh` | `vlt_message` (filtrado `id_communication_type=3`), `location`, `manager`, `vlt` (ficha vigente `end_datetime IS NULL`) |
# MAGIC | VLT | `biitavltdm` | `dim_game_system` |
# MAGIC | VLT | `mds` | `game_configuration` |
# MAGIC
# MAGIC ## Lógica SCD2 (por bloque)
# MAGIC 1. **storico_*** — `LAG` de las dimensiones vigiladas; `flag_cambio = 1` si alguna cambia.
# MAGIC 2. **gruppi_storici_*** — `SUM(flag_cambio) ROWS UNBOUNDED PRECEDING` → identificador de tramo.
# MAGIC 3. **segmenti_no_inv_*** — `GROUP BY (cod, gruppo)`, `MIN/MAX(reading)`.
# MAGIC 4. **segmenti_*** — `gruppo_storico_inverso = ROW_NUMBER() ORDER BY gruppo_storico DESC` (1 = vigente).
# MAGIC 5. **segmenti_con_fine_*** — `end_date = max_data_gruppo` (NULL si tramo vigente).
# MAGIC
# MAGIC **Dimensiones vigiladas:**
# MAGIC - AWP CN / AC: `manager.tax_code`, `COALESCE(location.au_code, location.aams_code)`, `model.code`
# MAGIC - VLT: `manager.tax_code`, `COALESCE(location.au_code, location.aams_code)` (vía `biitadwh`, no datamart VLT)
# MAGIC
# MAGIC **Rango temporal:** `2023-01-01` → `current_date - 3`.
# MAGIC
# MAGIC ## Status (3 valores)
# MAGIC - `ACTIVO`        — ubicación válida (≠ MAGAZZINO, ≠ NOT DEFINED) y máquina activa
# MAGIC - `DEF INACTIVO`  — máquina no presente en `macchine_attive*`
# MAGIC - `INACTIVO`      — resto
# MAGIC
# MAGIC ## TODO (silver, fuera de este notebook)
# MAGIC `biitadwh.awp_reading_other_concessionaire.id_code` debería renombrarse a `code_id`
# MAGIC para alinearse con `biitadwh.awp_reading.code_id` (ambas son LA_CODEID).
# MAGIC
# MAGIC ## Modos de carga
# MAGIC - `full`: overwrite hist + overwrite current.
# MAGIC - `incremental`: upsert hist por `(id_slot, start_date, num_seq)` + upsert current por `id_slot`.
# MAGIC   El SQL recalcula todo el rango (2023 → D-3); el incremental se aplica al MERGE,
# MAGIC   no a la lectura (estrategia "merge sin checkpoint", alineada con el script SQL Server).
# MAGIC - `reprocess`: delete por condición + append hist + overwrite current.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

import pyspark.sql.functions as F

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, overwrite_where_table, upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

SOURCE_CATALOG = get_catalog_name("silver_pazbibdita", context.job.env)

TARGET_CATALOG = context.target_catalog_name
TARGET_SCHEMA = context.task.target_schema_name

HIST_TABLE = "dim_slot_machine_hist_ita"
CURRENT_TABLE = "dim_slot_machine_ita"

LOWER_BOUND_DATE = "2023-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Construcción del timeline completo (AWP CN + AC + VLT)
# MAGIC
# MAGIC Replica las CTEs del informe 8 nuevo. Resultado: un registro por **(id_slot, tramo)**
# MAGIC con `start_date`, `end_date` (NULL = vigente) y `segment_seq` (1 = vigente).

# COMMAND ----------

df_all = spark.sql(f"""
WITH
-- =========================================================
-- AWP CN — SCD2 desde lecturas (letture_awp)
-- =========================================================
letture_awp AS (
    SELECT id_reading, reading_datetime, code_id,
           id_machine, id_location, id_manager, id_model
    FROM {SOURCE_CATALOG}.biitadwh.awp_reading
    WHERE CAST(reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
),
storico_awp AS (
    SELECT
        l.id_reading,
        l.reading_datetime,
        CAST(l.reading_datetime AS DATE) AS reading_date,
        l.code_id,
        m.tax_code     AS manager_tax_code,
        COALESCE(loc.au_code, loc.aams_code) AS location_aams_code,
        mdl.code       AS model_code,
        loc.type       AS location_type,
        CASE
            WHEN LAG(m.tax_code)    OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = m.tax_code
             AND LAG(COALESCE(loc.au_code, loc.aams_code)) OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = COALESCE(loc.au_code, loc.aams_code)
             AND LAG(mdl.code)      OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = mdl.code
            THEN 0
            ELSE 1
        END AS flag_cambio
    FROM letture_awp l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.manager  m   ON l.id_manager  = m.id_manager
    INNER JOIN {SOURCE_CATALOG}.biitadwh.model    mdl ON l.id_model    = mdl.id_model
),
gruppi_storici_awp AS (
    SELECT s.*,
           SUM(flag_cambio) OVER (
               PARTITION BY code_id
               ORDER BY reading_datetime, id_reading
               ROWS UNBOUNDED PRECEDING
           ) AS gruppo_storico
    FROM storico_awp s
),
segmenti_no_inv_awp AS (
    SELECT
        code_id,
        MAX(manager_tax_code)   AS manager_tax_code,
        MAX(location_aams_code) AS location_aams_code,
        MAX(location_type)      AS location_type,
        MAX(model_code)         AS model_code,
        MIN(reading_date)       AS start_date,
        MAX(reading_date)       AS max_data_gruppo,
        MIN(id_reading)         AS min_id,
        gruppo_storico
    FROM gruppi_storici_awp
    GROUP BY code_id, gruppo_storico
),
segmenti_awp AS (
    SELECT s.*,
           ROW_NUMBER() OVER (PARTITION BY code_id ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_awp s
),
segmenti_con_fine_awp AS (
    SELECT
        code_id, manager_tax_code, location_aams_code, location_type, model_code,
        start_date,
        CASE
            WHEN LEAD(max_data_gruppo) OVER (PARTITION BY code_id ORDER BY max_data_gruppo, min_id) IS NULL
            THEN NULL
            ELSE max_data_gruppo
        END AS end_date,
        gruppo_storico_inverso
    FROM segmenti_awp
),
macchine_attive_awp AS (
    SELECT DISTINCT machine_code
    FROM {SOURCE_CATALOG}.biitaawpdm.dim_machine_commercial_status
    WHERE start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
      AND COALESCE(end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
      AND commercial_status IN (
          'Attivato AAMS',
          'Attivato AAMS/Bloccato',
          'In manutenzione straordinaria',
          'Cessato per Sequestro'
      )
),

-- =========================================================
-- AWP AC — SCD2 desde lecturas Altro Concessionario
-- =========================================================
letture_ac AS (
    SELECT id_reading, reading_datetime, id_code,
           id_machine, id_location, id_manager, id_model
    FROM {SOURCE_CATALOG}.biitadwh.awp_reading_other_concessionaire
    WHERE CAST(reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
),
storico_ac AS (
    SELECT
        l.id_reading,
        l.reading_datetime,
        CAST(l.reading_datetime AS DATE) AS reading_date,
        l.id_code,
        m.tax_code     AS manager_tax_code,
        COALESCE(loc.au_code, loc.aams_code) AS location_aams_code,
        mdl.code       AS model_code,
        loc.type       AS location_type,
        CASE
            WHEN LAG(m.tax_code)    OVER (PARTITION BY l.id_code ORDER BY l.reading_datetime, l.id_reading) = m.tax_code
             AND LAG(COALESCE(loc.au_code, loc.aams_code)) OVER (PARTITION BY l.id_code ORDER BY l.reading_datetime, l.id_reading) = COALESCE(loc.au_code, loc.aams_code)
             AND LAG(mdl.code)      OVER (PARTITION BY l.id_code ORDER BY l.reading_datetime, l.id_reading) = mdl.code
            THEN 0
            ELSE 1
        END AS flag_cambio
    FROM letture_ac l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.manager  m   ON l.id_manager  = m.id_manager
    INNER JOIN {SOURCE_CATALOG}.biitadwh.model    mdl ON l.id_model    = mdl.id_model
),
gruppi_storici_ac AS (
    SELECT s.*,
           SUM(flag_cambio) OVER (
               PARTITION BY id_code
               ORDER BY reading_datetime, id_reading
               ROWS UNBOUNDED PRECEDING
           ) AS gruppo_storico
    FROM storico_ac s
),
segmenti_no_inv_ac AS (
    SELECT
        id_code,
        MAX(manager_tax_code)   AS manager_tax_code,
        MAX(location_aams_code) AS location_aams_code,
        MAX(location_type)      AS location_type,
        MAX(model_code)         AS model_code,
        MIN(reading_date)       AS start_date,
        MAX(reading_date)       AS max_data_gruppo,
        MIN(id_reading)         AS min_id,
        gruppo_storico
    FROM gruppi_storici_ac
    GROUP BY id_code, gruppo_storico
),
segmenti_ac AS (
    SELECT s.*,
           ROW_NUMBER() OVER (PARTITION BY id_code ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_ac s
),
segmenti_con_fine_ac AS (
    SELECT
        id_code, manager_tax_code, location_aams_code, location_type, model_code,
        start_date,
        CASE
            WHEN LEAD(max_data_gruppo) OVER (PARTITION BY id_code ORDER BY start_date, min_id) IS NULL
            THEN NULL
            ELSE max_data_gruppo
        END AS end_date,
        gruppo_storico_inverso
    FROM segmenti_ac
),
macchine_attive_ac AS (
    SELECT DISTINCT machine_code
    FROM {SOURCE_CATALOG}.biitaawpdm.dim_machine_physical_status
    WHERE start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
      AND COALESCE(end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
      AND physical_status IN (
          'IN MAGAZZINO',
          'FORNITORE',
          'IN LOCALE',
          'CUSTODIA GIUDIZIALE'
      )
),

-- =========================================================
-- VLT — SCD2 desde mensajes (filtro id_communication_type = 3)
-- =========================================================
storico_vlt AS (
    SELECT
        m.id_message,
        m.aams_code AS vlt_code,
        CAST(m.period_datetime AS DATE) AS period_date,
        m.period_datetime,
        mgr.tax_code                         AS manager_tax_code,
        COALESCE(loc.au_code, loc.aams_code) AS location_aams_code,
        loc.type                             AS location_type,
        m.id_game_system,
        CASE
            WHEN LAG(mgr.tax_code)                         OVER (PARTITION BY m.aams_code ORDER BY m.period_datetime, m.id_message) = mgr.tax_code
             AND LAG(COALESCE(loc.au_code, loc.aams_code)) OVER (PARTITION BY m.aams_code ORDER BY m.period_datetime, m.id_message) = COALESCE(loc.au_code, loc.aams_code)
            THEN 0
            ELSE 1
        END AS flag_cambio
    FROM {SOURCE_CATALOG}.biitadwh.vlt_message m
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc  ON m.id_location = loc.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.manager  mgr  ON m.id_manager  = mgr.id_manager
    WHERE m.id_communication_type = 3
      AND CAST(m.period_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(m.period_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
),
gruppi_storici_vlt AS (
    SELECT s.*,
           SUM(flag_cambio) OVER (
               PARTITION BY vlt_code
               ORDER BY period_datetime, id_message
               ROWS UNBOUNDED PRECEDING
           ) AS gruppo_storico
    FROM storico_vlt s
),
segmenti_no_inv_vlt AS (
    SELECT
        vlt_code,
        MAX(manager_tax_code)   AS manager_tax_code,
        MAX(location_aams_code) AS location_aams_code,
        MAX(location_type)      AS location_type,
        MAX(id_game_system)     AS id_game_system,
        MIN(period_date)    AS start_date,
        MAX(period_date)    AS max_data_gruppo,
        MIN(id_message)     AS min_id,
        gruppo_storico
    FROM gruppi_storici_vlt
    GROUP BY vlt_code, gruppo_storico
),
segmenti_vlt AS (
    SELECT s.*,
           ROW_NUMBER() OVER (PARTITION BY vlt_code ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_vlt s
),
segmenti_con_fine_vlt AS (
    SELECT
        vlt_code, manager_tax_code, location_aams_code, location_type, id_game_system,
        start_date,
        CASE
            WHEN LEAD(start_date) OVER (PARTITION BY vlt_code ORDER BY max_data_gruppo) IS NULL
            THEN NULL
            ELSE max_data_gruppo
        END AS end_date,
        gruppo_storico_inverso
    FROM segmenti_vlt
),
macchine_attive_vlt AS (
    SELECT DISTINCT bvlt.code AS vlt_code
    FROM {SOURCE_CATALOG}.biitadwh.vlt_message m
    INNER JOIN {SOURCE_CATALOG}.biitadwh.vlt bvlt ON m.id_vlt = bvlt.id_vlt
    WHERE m.id_communication_type = 3
      AND CAST(m.period_datetime AS DATE) = DATE_SUB(CURRENT_DATE(), 3)
),
vlt_games AS (
    SELECT
        bvlt.code       AS vlt_code,
        bvlt.model_name AS vlt_model_name,
        CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(gc.name))) AS games
    FROM {SOURCE_CATALOG}.biitadwh.vlt bvlt
    LEFT JOIN {SOURCE_CATALOG}.mds.game_configuration gc
        ON bvlt.game_configuration = gc.configuration
    WHERE bvlt.end_datetime IS NULL
    GROUP BY bvlt.code, bvlt.model_name
)

-- =========================================================
-- AWP CN — SELECT final
-- =========================================================
SELECT
    'ITA'                                        AS cod_country,
    w.code                                       AS id_slot,
    'AWP'                                        AS slot_type,
    ma.name                                      AS slot_name,
    COALESCE(ma.game, ma.name)                   AS theme,
    CAST(z.is_multigame AS STRING)               AS is_multigame,
    CAST(z.num_cycle_games AS BIGINT)            AS num_cycle_games,
    z.aams_manufacturer                          AS manufacturer,
    CAST(NULL AS STRING)                         AS game_type,
    CAST(NULL AS STRING)                         AS light_or_full,
    CAST(10000 AS INT)                           AS max_prize,
    ma.bet_type                                  AS bet_type,
    CASE
        WHEN ma.bet_type RLIKE '[A-Za-z]' OR ma.bet_type IS NULL THEN 0
        ELSE TRY_CAST(LEFT(ma.bet_type, LOCATE('/', CONCAT(ma.bet_type, '/')) - 1) AS INT)
    END                                          AS denomination,
    CAST(100 - z.win_percentage AS DECIMAL(10,4)) AS theoretical_hold,
    CAST(NULL AS STRING)                         AS progressive,
    scf.start_date                               AS start_date,
    scf.end_date                                 AS end_date,
    scf.gruppo_storico_inverso                   AS segment_seq,
    CASE
        WHEN scf.location_type IS NOT NULL
         AND scf.location_type <> 'NOT DEFINED'
         AND scf.location_type <> 'MAGAZZINO'
        THEN 'ACTIVO'
        WHEN mat.machine_code IS NULL
        THEN 'DEF INACTIVO'
        ELSE 'INACTIVO'
    END                                          AS status,
    scf.location_aams_code                       AS hall_id,
    y.cluster_name                               AS delegation,
    w.network_concessionaire                     AS concessionaire
FROM       segmenti_con_fine_awp scf
INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine w
       ON  scf.code_id = w.code
       AND w.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
       AND COALESCE(w.end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
LEFT  JOIN {SOURCE_CATALOG}.biitadwh.model z
       ON  scf.model_code = z.code
INNER JOIN {SOURCE_CATALOG}.mds.awp_model ma
       ON  ma.code = z.code
LEFT  JOIN {SOURCE_CATALOG}.biitadwh.manager y
       ON  scf.manager_tax_code = y.tax_code
       AND y.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
       AND COALESCE(y.end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
LEFT  JOIN macchine_attive_awp mat
       ON  w.code = mat.machine_code

UNION ALL

-- =========================================================
-- AWP AC — SELECT final
-- =========================================================
SELECT
    'ITA'                                        AS cod_country,
    w.code                                       AS id_slot,
    'AWP'                                        AS slot_type,
    ma.name                                      AS slot_name,
    COALESCE(ma.game, ma.name)                   AS theme,
    CAST(z.is_multigame AS STRING)               AS is_multigame,
    CAST(z.num_cycle_games AS BIGINT)            AS num_cycle_games,
    z.aams_manufacturer                          AS manufacturer,
    CAST(NULL AS STRING)                         AS game_type,
    CAST(NULL AS STRING)                         AS light_or_full,
    CAST(10000 AS INT)                           AS max_prize,
    ma.bet_type                                  AS bet_type,
    CASE
        WHEN ma.bet_type RLIKE '[A-Za-z]' OR ma.bet_type IS NULL THEN 0
        ELSE TRY_CAST(LEFT(ma.bet_type, LOCATE('/', CONCAT(ma.bet_type, '/')) - 1) AS INT)
    END                                          AS denomination,
    CAST(100 - z.win_percentage AS DECIMAL(10,4)) AS theoretical_hold,
    CAST(NULL AS STRING)                         AS progressive,
    scf.start_date                               AS start_date,
    scf.end_date                                 AS end_date,
    scf.gruppo_storico_inverso                   AS segment_seq,
    CASE
        WHEN scf.location_type IS NOT NULL
         AND scf.location_type <> 'NOT DEFINED'
         AND scf.location_type <> 'MAGAZZINO'
        THEN 'ACTIVO'
        WHEN mat.machine_code IS NULL
        THEN 'DEF INACTIVO'
        ELSE 'INACTIVO'
    END                                          AS status,
    scf.location_aams_code                       AS hall_id,
    y.cluster_name                               AS delegation,
    w.network_concessionaire                     AS concessionaire
FROM       segmenti_con_fine_ac scf
INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine w
       ON  scf.id_code = w.code
       AND w.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
       AND COALESCE(w.end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
LEFT  JOIN {SOURCE_CATALOG}.biitadwh.model z
       ON  scf.model_code = z.code
INNER JOIN {SOURCE_CATALOG}.mds.awp_model ma
       ON  ma.code = z.code
LEFT  JOIN {SOURCE_CATALOG}.biitadwh.manager y
       ON  scf.manager_tax_code = y.tax_code
       AND y.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
       AND COALESCE(y.end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
LEFT  JOIN macchine_attive_ac mat
       ON  w.code = mat.machine_code

UNION ALL

-- =========================================================
-- VLT — SELECT final
-- =========================================================
SELECT
    'ITA'                                        AS cod_country,
    scf.vlt_code                                 AS id_slot,
    'VLT'                                        AS slot_type,
    ww.vlt_model_name                            AS slot_name,
    ww.games                                     AS theme,
    'SI'                                         AS is_multigame,
    CAST(5000000 AS BIGINT)                      AS num_cycle_games,
    sg.game_system                               AS manufacturer,
    CAST(NULL AS STRING)                         AS game_type,
    CAST(NULL AS STRING)                         AS light_or_full,
    CAST(500000 AS INT)                          AS max_prize,
    CAST(NULL AS STRING)                         AS bet_type,
    CAST(10 AS INT)                              AS denomination,
    CAST(NULL AS DECIMAL(10,4))                  AS theoretical_hold,
    CAST(NULL AS STRING)                         AS progressive,
    scf.start_date                               AS start_date,
    scf.end_date                                 AS end_date,
    scf.gruppo_storico_inverso                   AS segment_seq,
    CASE
        WHEN scf.location_type IS NOT NULL
         AND scf.location_type <> 'NOT DEFINED'
         AND scf.location_type <> 'MAGAZZINO'
         AND mav.vlt_code IS NOT NULL
        THEN 'ACTIVO'
        WHEN mav.vlt_code IS NULL
        THEN 'DEF INACTIVO'
        ELSE 'INACTIVO'
    END                                          AS status,
    scf.location_aams_code                       AS hall_id,
    y.cluster_name                               AS delegation,
    'CODERE NETWORK'                             AS concessionaire
FROM       segmenti_con_fine_vlt scf
INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_game_system        sg  ON scf.id_game_system = sg.id_game_system
LEFT  JOIN {SOURCE_CATALOG}.biitadwh.manager                  y   ON scf.manager_tax_code = y.tax_code
                                                                  AND y.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
                                                                  AND COALESCE(y.end_datetime, DATE('2099-01-01')) >= DATE_SUB(CURRENT_DATE(), 3)
LEFT  JOIN vlt_games                                          ww  ON UPPER(scf.vlt_code) = UPPER(ww.vlt_code)
LEFT  JOIN macchine_attive_vlt                                mav ON UPPER(scf.vlt_code) = UPPER(mav.vlt_code)
""")

df_all.cache()
df_all.createOrReplaceTempView("v_dim_slot_machine_all")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tabla histórica — `dim_slot_machine_hist_ita`
# MAGIC
# MAGIC Solo periodos cerrados (`end_date IS NOT NULL`). El tramo vigente vive en
# MAGIC la tabla snapshot `dim_slot_machine_ita`.
# MAGIC
# MAGIC **PK = (id_slot, start_date, num_seq)**

# COMMAND ----------

df_hist = spark.sql("""
SELECT
    id_slot,
    start_date,
    ROW_NUMBER() OVER (
        PARTITION BY id_slot, start_date
        ORDER BY end_date NULLS LAST, slot_type
    )                                            AS num_seq,
    cod_country,
    slot_type,
    end_date,
    segment_seq,
    slot_name, theme, is_multigame, num_cycle_games,
    manufacturer, game_type, light_or_full,
    max_prize, bet_type, denomination,
    theoretical_hold, progressive,
    status, hall_id, delegation, concessionaire,
    SHA2(CONCAT_WS('||',
        id_slot,
        COALESCE(CAST(start_date AS STRING), 'NULL'),
        COALESCE(CAST(end_date   AS STRING), 'NULL')
    ), 256)                                      AS hash_slot,
    SHA2(CONCAT_WS('||',
        COALESCE(CAST(id_slot          AS STRING), 'NULL'),
        COALESCE(CAST(slot_type        AS STRING), 'NULL'),
        COALESCE(CAST(hall_id          AS STRING), 'NULL'),
        COALESCE(CAST(manufacturer     AS STRING), 'NULL'),
        COALESCE(CAST(theme            AS STRING), 'NULL'),
        COALESCE(CAST(slot_name        AS STRING), 'NULL'),
        COALESCE(CAST(is_multigame     AS STRING), 'NULL'),
        COALESCE(CAST(num_cycle_games  AS STRING), 'NULL'),
        COALESCE(CAST(bet_type         AS STRING), 'NULL'),
        COALESCE(CAST(denomination     AS STRING), 'NULL'),
        COALESCE(CAST(theoretical_hold AS STRING), 'NULL'),
        COALESCE(CAST(status           AS STRING), 'NULL'),
        COALESCE(CAST(delegation       AS STRING), 'NULL'),
        COALESCE(CAST(concessionaire   AS STRING), 'NULL'),
        COALESCE(CAST(start_date       AS STRING), 'NULL'),
        COALESCE(CAST(end_date         AS STRING), 'NULL')
    ), 256)                                      AS hash_code,
    CURRENT_TIMESTAMP()                          AS insert_datetime,
    CURRENT_TIMESTAMP()                          AS _ingestion_timestamp,
    CURRENT_DATE()                               AS _ingestion_date
FROM v_dim_slot_machine_all
WHERE end_date IS NOT NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 Escritura de `dim_slot_machine_hist_ita`

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=HIST_TABLE,
    schema=df_hist.schema,
    schema_evolution=True,
)

match context.task.write_mode:
    case "incremental":
        upsert_to_table(
            spark=spark,
            df=df_hist,
            catalog_name=TARGET_CATALOG,
            schema_name=TARGET_SCHEMA,
            table_name=HIST_TABLE,
            primary_keys=["id_slot", "start_date", "num_seq"],
            exclude_update_columns=["insert_datetime"],
        )
    case "full":
        overwrite_table(
            df=df_hist,
            catalog_name=TARGET_CATALOG,
            schema_name=TARGET_SCHEMA,
            table_name=HIST_TABLE,
        )
    case "reprocess":
        if not context.task.reprocess_condition:
            raise ValueError(
                "reprocess_condition es obligatorio cuando write_mode='reprocess'"
            )
        overwrite_where_table(
            spark=spark,
            df=df_hist,
            catalog_name=TARGET_CATALOG,
            schema_name=TARGET_SCHEMA,
            table_name=HIST_TABLE,
            delete_condition=context.task.reprocess_condition,
        )
    case _:
        raise ValueError(f"write_mode desconocido: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Tabla snapshot — `dim_slot_machine_ita`
# MAGIC
# MAGIC Tramo vigente (`segment_seq = 1`). **PK = id_slot** — siempre `overwrite`.

# COMMAND ----------

df_current = spark.sql("""
SELECT
    a.id_slot,
    a.cod_country,
    a.slot_type,
    a.segment_seq,
    a.slot_name, a.theme, a.is_multigame, a.num_cycle_games,
    a.manufacturer, a.game_type, a.light_or_full,
    a.max_prize, a.bet_type, a.denomination,
    a.theoretical_hold, a.progressive,
    a.start_date,
    a.status, a.hall_id, a.delegation, a.concessionaire,
    SHA2(CONCAT_WS('||',
        COALESCE(CAST(a.id_slot          AS STRING), 'NULL'),
        COALESCE(CAST(a.slot_type        AS STRING), 'NULL'),
        COALESCE(CAST(a.hall_id          AS STRING), 'NULL'),
        COALESCE(CAST(a.manufacturer     AS STRING), 'NULL'),
        COALESCE(CAST(a.theme            AS STRING), 'NULL'),
        COALESCE(CAST(a.slot_name        AS STRING), 'NULL'),
        COALESCE(CAST(a.is_multigame     AS STRING), 'NULL'),
        COALESCE(CAST(a.num_cycle_games  AS STRING), 'NULL'),
        COALESCE(CAST(a.bet_type         AS STRING), 'NULL'),
        COALESCE(CAST(a.denomination     AS STRING), 'NULL'),
        COALESCE(CAST(a.theoretical_hold AS STRING), 'NULL'),
        COALESCE(CAST(a.status           AS STRING), 'NULL'),
        COALESCE(CAST(a.delegation       AS STRING), 'NULL'),
        COALESCE(CAST(a.concessionaire   AS STRING), 'NULL'),
        COALESCE(CAST(a.start_date       AS STRING), 'NULL')
    ), 256)                                      AS hash_code,
    CURRENT_TIMESTAMP()                          AS insert_datetime,
    CURRENT_TIMESTAMP()                          AS _ingestion_timestamp,
    CURRENT_DATE()                               AS _ingestion_date
FROM v_dim_slot_machine_all a
WHERE a.segment_seq = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Escritura de `dim_slot_machine_ita`
# MAGIC - `full` / `reprocess`: overwrite (snapshot fresco).
# MAGIC - `incremental`: upsert por `id_slot` (las máquinas que dejen de aparecer mantienen su último estado).

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=CURRENT_TABLE,
    schema=df_current.schema,
    schema_evolution=True,
)

if context.task.write_mode == "incremental":
    upsert_to_table(
        spark=spark,
        df=df_current,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=CURRENT_TABLE,
        primary_keys=["id_slot"],
        exclude_update_columns=["insert_datetime"],
    )
else:
    overwrite_table(
        df=df_current,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=CURRENT_TABLE,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Resumen

# COMMAND ----------

hist_count = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{HIST_TABLE}").count()
curr_count = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{CURRENT_TABLE}").count()
active_count = (
    spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{CURRENT_TABLE}")
    .filter(F.col("status") == "ACTIVO")
    .count()
)

print(f"{HIST_TABLE}: {hist_count:,} filas")
print(f"{CURRENT_TABLE}: {curr_count:,} filas ({active_count:,} ACTIVO)")

df_all.unpersist()
