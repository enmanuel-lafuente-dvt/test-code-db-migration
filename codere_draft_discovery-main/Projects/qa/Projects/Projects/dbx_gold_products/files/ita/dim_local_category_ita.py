# Databricks notebook source

# MAGIC %md
# MAGIC # Local Category Master — Italia
# MAGIC
# MAGIC Construye el inventario de locales de Italia (AWP CN + AWP AC + VLT)
# MAGIC replicando la lógica del **informe 6** original: SCD2 reconstruido sobre
# MAGIC lecturas AWP y mensajes VLT mediante detección de cambios en las dimensiones
# MAGIC (comune, provincia, regione, CAP, nombre, tipo, ranking).
# MAGIC
# MAGIC | Tabla | PK | Contenido |
# MAGIC |-------|----|-----------|
# MAGIC | `dim_local_category_hist_ita` | `hall_id, num_seq, start_date` | Timeline SCD2 — todos los segmentos |
# MAGIC | `dim_local_category_ita`      | `hall_id`          | Snapshot vigente (`num_seq=1`) |
# MAGIC
# MAGIC ## Fuentes (`silver_pazbibdita`)
# MAGIC | Bloque | Schema | Tablas |
# MAGIC |--------|--------|--------|
# MAGIC | AWP CN | `biitadwh` | `awp_reading`, `location`, `location_ranking` |
# MAGIC | AWP AC | `biitadwh` | `awp_reading_other_concessionaire` (anti-join a CN al final) |
# MAGIC | VLT | `biitadwh` | `vlt_message` (TCOM_ID=3, anti-join a CN in-line + final) |
# MAGIC | Status | `biitaawpselstg` | `active_location` (con JOIN a `location` para `au_code`) |
# MAGIC | Status | `biitaawpsismistg` | `machine`, `model`, `machine_location`, `location` |
# MAGIC | Status | `biitadwh` | `vlt_message` (`aams_code`, TCOM_ID=2 en D-3) |
# MAGIC
# MAGIC ## Construcción del histórico (SCD2 en SQL)
# MAGIC Cadena de 5 CTEs por bloque, particionado por `hall_id`:
# MAGIC 1. **storico_*** — `LAG` de las dimensiones vigiladas; `flag_cambio = 1` si alguna cambia.
# MAGIC 2. **gruppi_storici_*** — `SUM(flag_cambio) ROWS UNBOUNDED PRECEDING` → identificador de tramo.
# MAGIC 3. **segmenti_no_inv_*** — `GROUP BY (hall_id, gruppo)`, `MIN(reading)` → start_date.
# MAGIC 4. **segmenti_*** — `ROW_NUMBER() OVER (... DESC)` → `gruppo_storico_inverso` (1 = vigente).
# MAGIC 5. **segmenti_con_fine_*** — `LEAD` → end_date (NULL = tramo vigente).
# MAGIC
# MAGIC **`hall_id`** (CN, AC y VLT): `COALESCE(location.au_code, location.aams_code)`
# MAGIC (código preferente AU) — alineado con el T-SQL original en los 3 bloques.
# MAGIC
# MAGIC **Anti-join entre bloques** (al SELECT final):
# MAGIC - CN: base, sin anti-join.
# MAGIC - AC: `NOT IN locali_awp1`.
# MAGIC - VLT: `NOT IN locali_awp1` (también filtra in-line por `id_location`) **AND** `NOT IN locali_awp2`.
# MAGIC
# MAGIC **Status**: `'ACTIVO'` si el `hall_id` aparece en `locali_attivi`, else `'DEF INACTIVO'`.
# MAGIC - CN → `tipo='AWP1'`; AC → `tipo='AWP2'`; VLT → `tipo='VLT'` (cada bloque contra su propio tipo).
# MAGIC
# MAGIC **Rango temporal:** `2023-01-01` a `current_date - 3`.
# MAGIC
# MAGIC ## Modos de carga
# MAGIC - `full`: overwrite de ambas tablas.
# MAGIC - `incremental`: upsert hist + overwrite current. *(pendiente — TODO)*
# MAGIC - `reprocess`: delete por condición + append hist + overwrite current. *(pendiente — TODO)*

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

HIST_TABLE = "dim_local_category_hist_ita"
CURRENT_TABLE = "dim_local_category_ita"

LOWER_BOUND_DATE = "2023-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Construcción del timeline completo (AWP CN + AC + VLT) vía Spark SQL

# COMMAND ----------

df_all = spark.sql(f"""
WITH
-- =========================================================
-- Base CN: lecturas AWP de Codere Network
-- =========================================================
letture AS (
    SELECT id_reading, reading_datetime, id_location
    FROM {SOURCE_CATALOG}.biitadwh.awp_reading
    WHERE CAST(reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
      AND id_location <> 1
),

-- =========================================================
-- Ranking: validez temporal filtrada contra location
-- =========================================================
ranking AS (
    SELECT DISTINCT
        COALESCE(loc.au_code, loc.aams_code) AS aams_code,
        r.ranking,
        r.start_datetime AS rub_start_datetime,
        r.end_datetime   AS rub_end_datetime
    FROM       {SOURCE_CATALOG}.biitadwh.location_ranking r
    LEFT  JOIN {SOURCE_CATALOG}.biitadwh.location         loc ON r.aams_code = loc.aams_code
    WHERE COALESCE(r.end_datetime, TIMESTAMP '2099-01-01') <= COALESCE(loc.end_datetime, TIMESTAMP '2099-01-01')
      AND COALESCE(r.end_datetime, TIMESTAMP '2099-01-01') >  loc.start_datetime
),

-- =========================================================
-- locali_awp1: locales presentes en CN (clave preferente AU)
-- =========================================================
locali_awp1 AS (
    SELECT DISTINCT COALESCE(loc.au_code, loc.aams_code) AS hall_id
    FROM       letture l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
),

-- =========================================================
-- AWP CN — SCD2 (sin gestor)
-- =========================================================
storico_locali AS (
    SELECT
        l.id_reading,
        l.reading_datetime,
        COALESCE(loc.au_code, loc.aams_code) AS hall_id,
        loc.municipality, loc.province, loc.region, loc.postal_code,
        loc.name AS hall_name, loc.type AS location_type,
        r.ranking,
        CASE
            WHEN LAG(loc.municipality) OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.municipality
             AND LAG(loc.province)     OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.province
             AND LAG(loc.region)       OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.region
             AND LAG(loc.postal_code)  OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.postal_code
             AND LAG(loc.name)         OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.name
             AND LAG(loc.type)         OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.type
             AND LAG(r.ranking)        OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>r.ranking
            THEN 0 ELSE 1
        END AS flag_cambio
    FROM       letture l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
    LEFT  JOIN ranking r
            ON COALESCE(loc.au_code, loc.aams_code) = r.aams_code
           AND l.reading_datetime >= r.rub_start_datetime
           AND l.reading_datetime <  COALESCE(r.rub_end_datetime, TIMESTAMP '2099-01-01')
),
gruppi_storici AS (
    SELECT storico_locali.*,
           SUM(flag_cambio) OVER (PARTITION BY hall_id
                                  ORDER BY reading_datetime, id_reading
                                  ROWS UNBOUNDED PRECEDING) AS gruppo_storico
    FROM storico_locali
),
segmenti_no_inv AS (
    SELECT
        hall_id,
        MAX(municipality)  AS municipality,
        MAX(province)      AS province,
        MAX(region)        AS region,
        MAX(postal_code)   AS postal_code,
        MAX(ranking)       AS ranking,
        MAX(hall_name)     AS hall_name,
        MAX(location_type) AS location_type,
        MIN(reading_datetime) AS start_date_corrente,
        MAX(reading_datetime) AS max_data_gruppo,
        MIN(id_reading)       AS min_la_id_gruppo,
        gruppo_storico
    FROM gruppi_storici
    GROUP BY hall_id, gruppo_storico
),
segmenti AS (
    SELECT segmenti_no_inv.*,
           ROW_NUMBER() OVER (PARTITION BY hall_id
                              ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv
),
segmenti_con_fine AS (
    SELECT *,
        CASE WHEN LEAD(max_data_gruppo) OVER (PARTITION BY hall_id
                                              ORDER BY max_data_gruppo, min_la_id_gruppo) IS NULL
             THEN NULL
             ELSE max_data_gruppo
        END AS end_date_corrente
    FROM segmenti
),

-- =========================================================
-- AWP AC — SCD2 (sin gestor, sin anti-join in-line)
-- =========================================================
letture_ac AS (
    SELECT id_reading, reading_datetime, id_location
    FROM {SOURCE_CATALOG}.biitadwh.awp_reading_other_concessionaire
    WHERE CAST(reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
      AND id_location <> 1
),
locali_awp2 AS (
    SELECT DISTINCT COALESCE(loc.au_code, loc.aams_code) AS hall_id
    FROM       letture_ac l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
),
storico_locali_ac AS (
    SELECT
        l.id_reading,
        l.reading_datetime,
        COALESCE(loc.au_code, loc.aams_code) AS hall_id,
        loc.municipality, loc.province, loc.region, loc.postal_code,
        loc.name AS hall_name, loc.type AS location_type,
        r.ranking,
        CASE
            WHEN LAG(loc.municipality) OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.municipality
             AND LAG(loc.province)     OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.province
             AND LAG(loc.region)       OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.region
             AND LAG(loc.postal_code)  OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.postal_code
             AND LAG(loc.name)         OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.name
             AND LAG(loc.type)         OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>loc.type
             AND LAG(r.ranking)        OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY l.reading_datetime, l.id_reading) <=>r.ranking
            THEN 0 ELSE 1
        END AS flag_cambio
    FROM       letture_ac l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
    LEFT  JOIN ranking r
            ON COALESCE(loc.au_code, loc.aams_code) = r.aams_code
           AND l.reading_datetime >= r.rub_start_datetime
           AND l.reading_datetime <  COALESCE(r.rub_end_datetime, TIMESTAMP '2099-01-01')
),
gruppi_storici_ac AS (
    SELECT storico_locali_ac.*,
           SUM(flag_cambio) OVER (PARTITION BY hall_id
                                  ORDER BY reading_datetime, id_reading
                                  ROWS UNBOUNDED PRECEDING) AS gruppo_storico
    FROM storico_locali_ac
),
segmenti_no_inv_ac AS (
    SELECT
        hall_id,
        MAX(municipality) AS municipality, MAX(province) AS province, MAX(region) AS region,
        MAX(postal_code)  AS postal_code,  MAX(ranking)  AS ranking,
        MAX(hall_name)    AS hall_name,    MAX(location_type) AS location_type,
        MIN(reading_datetime) AS start_date_corrente,
        MAX(reading_datetime) AS max_data_gruppo,
        MIN(id_reading)       AS min_la_id_gruppo,
        gruppo_storico
    FROM gruppi_storici_ac
    GROUP BY hall_id, gruppo_storico
),
segmenti_ac AS (
    SELECT segmenti_no_inv_ac.*,
           ROW_NUMBER() OVER (PARTITION BY hall_id
                              ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_ac
),
segmenti_con_fine_ac AS (
    SELECT *,
        CASE WHEN LEAD(max_data_gruppo) OVER (PARTITION BY hall_id
                                              ORDER BY max_data_gruppo, min_la_id_gruppo) IS NULL
             THEN NULL
             ELSE max_data_gruppo
        END AS end_date_corrente
    FROM segmenti_ac
),

-- =========================================================
-- VLT — SCD2 (anti-join in-line a CN por id_location, hall_id = aams_code directo)
-- =========================================================
fact_vlt AS (
    SELECT DISTINCT period_datetime, id_location
    FROM {SOURCE_CATALOG}.biitadwh.vlt_message
    WHERE CAST(period_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(period_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
      AND id_communication_type = 3
),
storico_vlt AS (
    SELECT
        v.period_datetime,
        COALESCE(loc.au_code, loc.aams_code) AS hall_id,
        loc.municipality, loc.province, loc.region, loc.postal_code,
        loc.name AS hall_name, loc.type AS location_type,
        CAST(NULL AS STRING) AS ranking,
        CASE
            WHEN LAG(loc.municipality)              OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY v.period_datetime) <=>loc.municipality
             AND LAG(loc.province)                  OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY v.period_datetime) <=>loc.province
             AND LAG(loc.region)                    OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY v.period_datetime) <=>loc.region
             AND LAG(COALESCE(loc.postal_code,'1')) OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY v.period_datetime) <=>COALESCE(loc.postal_code,'1')
             AND LAG(loc.name)                      OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY v.period_datetime) <=>loc.name
             AND LAG(loc.type)                      OVER (PARTITION BY COALESCE(loc.au_code, loc.aams_code) ORDER BY v.period_datetime) <=>loc.type
            THEN 0 ELSE 1
        END AS flag_cambio
    FROM       fact_vlt v
    LEFT  JOIN (SELECT DISTINCT id_location FROM letture) cn ON v.id_location = cn.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location              loc ON v.id_location = loc.id_location
    WHERE cn.id_location IS NULL
),
gruppi_storici_vlt AS (
    SELECT storico_vlt.*,
           SUM(flag_cambio) OVER (PARTITION BY hall_id
                                  ORDER BY period_datetime
                                  ROWS UNBOUNDED PRECEDING) AS gruppo_storico
    FROM storico_vlt
),
segmenti_no_inv_vlt AS (
    SELECT
        hall_id,
        MAX(municipality) AS municipality, MAX(province) AS province, MAX(region) AS region,
        MAX(postal_code)  AS postal_code,
        CAST(NULL AS STRING) AS ranking,
        MAX(hall_name)    AS hall_name, MAX(location_type) AS location_type,
        MIN(period_datetime) AS start_date_corrente,
        MAX(period_datetime) AS max_data_gruppo,
        gruppo_storico
    FROM gruppi_storici_vlt
    GROUP BY hall_id, gruppo_storico
),
segmenti_vlt AS (
    SELECT segmenti_no_inv_vlt.*,
           ROW_NUMBER() OVER (PARTITION BY hall_id
                              ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_vlt
),
segmenti_con_fine_vlt AS (
    SELECT *,
        CASE WHEN LEAD(max_data_gruppo) OVER (PARTITION BY hall_id
                                              ORDER BY max_data_gruppo) IS NULL
             THEN NULL
             ELSE max_data_gruppo
        END AS end_date_corrente
    FROM segmenti_vlt
),

-- =========================================================
-- locali_attivi — UNION etiquetada por `tipo`
-- =========================================================
locali_attivi AS (
    SELECT 'AWP1' AS tipo, COALESCE(loc.au_code, loc.aams_code) AS hall_id
    FROM       {SOURCE_CATALOG}.biitaawpselstg.active_location act
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location              loc ON act.aams_location_code = loc.aams_code
    WHERE loc.end_datetime IS NULL

    UNION

    SELECT 'AWP2' AS tipo, COALESCE(loc_dwh.au_code, loc_dwh.aams_code) AS hall_id
    FROM       {SOURCE_CATALOG}.biitaawpsismistg.machine          ma
    INNER JOIN {SOURCE_CATALOG}.biitaawpsismistg.model            mo  ON ma.id_model    = mo.id_model
    INNER JOIN {SOURCE_CATALOG}.biitaawpsismistg.machine_location ml  ON ma.id_machine  = ml.id_machine
    INNER JOIN {SOURCE_CATALOG}.biitaawpsismistg.location         lo  ON ml.id_location = lo.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location              loc_dwh ON lo.au_code    = loc_dwh.au_code
    WHERE mo.id_concessionaire = 11
      AND ml.dismission_datetime IS NULL
      AND loc_dwh.end_datetime IS NULL

    UNION

    SELECT 'VLT' AS tipo, COALESCE(loc.au_code, loc.aams_code) AS hall_id
    FROM       {SOURCE_CATALOG}.biitadwh.vlt_message v
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location  loc ON v.aams_code = loc.aams_code
    WHERE CAST(v.period_datetime AS DATE) = DATE_SUB(CURRENT_DATE(), 3)
      AND v.id_communication_type = 2
      AND loc.end_datetime IS NULL
)

-- =========================================================
-- Final SELECT — UNION ALL de los 3 bloques con anti-joins por hall_id
-- =========================================================
SELECT
    'ITA'                                    AS cod_country,
    scf.hall_id                              AS hall_id,
    CASE WHEN scf.hall_id LIKE '3%' THEN 'AU' ELSE 'AAMS' END AS key_type,
    scf.hall_name                            AS hall_name,
    scf.location_type                        AS location_type,
    scf.municipality                         AS municipality,
    scf.postal_code                          AS postal_code,
    scf.province                             AS province,
    scf.region                               AS region,
    CAST(scf.start_date_corrente AS DATE)    AS start_date,
    CAST(scf.end_date_corrente AS DATE)      AS end_date,
    CASE WHEN la.hall_id IS NOT NULL THEN 'ACTIVO' ELSE 'DEF INACTIVO' END AS status,
    COALESCE(scf.ranking, 'NON CALCOLABILE') AS ranking_category,
    CAST(NULL AS STRING)                     AS society,
    scf.gruppo_storico_inverso               AS num_seq
FROM       segmenti_con_fine scf
LEFT  JOIN locali_attivi la ON scf.hall_id = la.hall_id AND la.tipo = 'AWP1'

UNION ALL

SELECT
    'ITA', scf.hall_id,
    CASE WHEN scf.hall_id LIKE '3%' THEN 'AU' ELSE 'AAMS' END,
    scf.hall_name, scf.location_type, scf.municipality,
    scf.postal_code, scf.province, scf.region,
    CAST(scf.start_date_corrente AS DATE), CAST(scf.end_date_corrente AS DATE),
    CASE WHEN la.hall_id IS NOT NULL THEN 'ACTIVO' ELSE 'DEF INACTIVO' END,
    COALESCE(scf.ranking, 'NON CALCOLABILE'),
    CAST(NULL AS STRING), scf.gruppo_storico_inverso
FROM       segmenti_con_fine_ac scf
LEFT  JOIN locali_attivi la ON scf.hall_id = la.hall_id AND la.tipo = 'AWP2'
WHERE scf.hall_id NOT IN (SELECT hall_id FROM locali_awp1)

UNION ALL

SELECT
    'ITA', scf.hall_id,
    CASE WHEN scf.hall_id LIKE '3%' THEN 'AU' ELSE 'AAMS' END,
    scf.hall_name, scf.location_type, scf.municipality,
    scf.postal_code, scf.province, scf.region,
    CAST(scf.start_date_corrente AS DATE), CAST(scf.end_date_corrente AS DATE),
    CASE WHEN la.hall_id IS NOT NULL THEN 'ACTIVO' ELSE 'DEF INACTIVO' END,
    COALESCE(scf.ranking, 'NON CALCOLABILE'),
    CAST(NULL AS STRING), scf.gruppo_storico_inverso
FROM       segmenti_con_fine_vlt scf
LEFT  JOIN locali_attivi la ON scf.hall_id = la.hall_id AND la.tipo = 'VLT'
WHERE scf.hall_id NOT IN (SELECT hall_id FROM locali_awp1)
  AND scf.hall_id NOT IN (SELECT hall_id FROM locali_awp2)
""")

df_all.cache()
df_all.createOrReplaceTempView("v_dim_local_category_all")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tabla histórica — `dim_local_category_hist_ita`
# MAGIC
# MAGIC Todos los segmentos del timeline (incluyendo el vigente).
# MAGIC **PK = (hall_id, num_seq, start_date)**

# COMMAND ----------

df_hist = spark.sql("""
SELECT
    hall_id, num_seq,
    cod_country, key_type, hall_name, location_type, municipality,
    postal_code, province, region,
    start_date, end_date, status, ranking_category, society,
    SHA2(CONCAT_WS('||',
        COALESCE(CAST(hall_id          AS STRING), 'NULL'),
        COALESCE(CAST(num_seq          AS STRING), 'NULL'),
        COALESCE(CAST(key_type         AS STRING), 'NULL'),
        COALESCE(CAST(hall_name        AS STRING), 'NULL'),
        COALESCE(CAST(location_type    AS STRING), 'NULL'),
        COALESCE(CAST(municipality     AS STRING), 'NULL'),
        COALESCE(CAST(postal_code      AS STRING), 'NULL'),
        COALESCE(CAST(province         AS STRING), 'NULL'),
        COALESCE(CAST(region           AS STRING), 'NULL'),
        COALESCE(CAST(start_date       AS STRING), 'NULL'),
        COALESCE(CAST(end_date         AS STRING), 'NULL'),
        COALESCE(CAST(status           AS STRING), 'NULL'),
        COALESCE(CAST(ranking_category AS STRING), 'NULL')
    ), 256)                                AS hash_code,
    CURRENT_TIMESTAMP()                    AS insert_datetime,
    CURRENT_TIMESTAMP()                    AS _ingestion_timestamp,
    CURRENT_DATE()                         AS _ingestion_date
FROM v_dim_local_category_all
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 Escritura de `dim_local_category_hist_ita`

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
            primary_keys=["hall_id", "num_seq", "start_date"],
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
# MAGIC ## 5. Tabla snapshot — `dim_local_category_ita`
# MAGIC
# MAGIC Solo el tramo vigente (`num_seq = 1`).
# MAGIC **PK = (hall_id)** — siempre `overwrite`.

# COMMAND ----------

df_current = spark.sql("""
SELECT
    hall_id,
    cod_country, key_type, hall_name, location_type, municipality,
    postal_code, province, region,
    start_date, status, ranking_category, society,
    SHA2(CONCAT_WS('||',
        COALESCE(CAST(hall_id          AS STRING), 'NULL'),
        COALESCE(CAST(key_type         AS STRING), 'NULL'),
        COALESCE(CAST(hall_name        AS STRING), 'NULL'),
        COALESCE(CAST(location_type    AS STRING), 'NULL'),
        COALESCE(CAST(municipality     AS STRING), 'NULL'),
        COALESCE(CAST(postal_code      AS STRING), 'NULL'),
        COALESCE(CAST(province         AS STRING), 'NULL'),
        COALESCE(CAST(region           AS STRING), 'NULL'),
        COALESCE(CAST(start_date       AS STRING), 'NULL'),
        COALESCE(CAST(status           AS STRING), 'NULL'),
        COALESCE(CAST(ranking_category AS STRING), 'NULL')
    ), 256)                                AS hash_code,
    CURRENT_TIMESTAMP()                    AS insert_datetime,
    CURRENT_TIMESTAMP()                    AS _ingestion_timestamp,
    CURRENT_DATE()                         AS _ingestion_date
FROM v_dim_local_category_all
WHERE num_seq = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Escritura de `dim_local_category_ita` (siempre overwrite)

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=CURRENT_TABLE,
    schema=df_current.schema,
    schema_evolution=True,
)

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
