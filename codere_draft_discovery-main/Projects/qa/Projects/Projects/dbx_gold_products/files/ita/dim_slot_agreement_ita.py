# Databricks notebook source

# MAGIC %md
# MAGIC # Slot Agreement Master — Italia
# MAGIC
# MAGIC Construye el inventario de acuerdos comerciales (revenue share) entre máquinas slot,
# MAGIC su local y su gestor en Italia (AWP CN + AWP AC + VLT) replicando la lógica del
# MAGIC **informe 7** original: SCD2 reconstruido sobre lecturas/mensajes diarios mediante
# MAGIC detección de cambios en `gestor` y `ubicación`.
# MAGIC
# MAGIC | Tabla | PK | Contenido |
# MAGIC |-------|----|-----------|
# MAGIC | `dim_slot_agreement_hist_ita` | `id_slot, start_date, num_seq` | Timeline SCD2 — todos los segmentos |
# MAGIC | `dim_slot_agreement_ita`      | `id_slot, concessionaire`     | Snapshot vigente (`num_seq=1`) |
# MAGIC
# MAGIC ## Fuentes (`silver_pazbibdita`)
# MAGIC | Bloque | Schema | Tablas |
# MAGIC |--------|--------|--------|
# MAGIC | AWP CN | `biitadwh` | `awp_reading`, `location`, `manager` |
# MAGIC | AWP CN | `biitaawpdm` | `dim_machine` |
# MAGIC | AWP AC | `biitadwh` | `awp_reading_other_concessionaire`, `location`, `manager` |
# MAGIC | AWP AC | `biitaawpdm` | `dim_machine` |
# MAGIC | VLT | `biitadwh` | `vlt_message` (TCOM_ID=3) |
# MAGIC | VLT | `biitavltdm` | `dim_location`, `dim_manager` |
# MAGIC
# MAGIC ## Construcción del histórico (SCD2 en SQL)
# MAGIC Cadena de 5 CTEs por bloque:
# MAGIC 1. **storico_*** — `LAG` sobre `(gestor, ubicación)`; `flag_cambio = 1` si alguna cambia.
# MAGIC 2. **gruppi_storici_*** — `SUM(flag_cambio) ROWS UNBOUNDED PRECEDING` → identificador de tramo.
# MAGIC 3. **segmenti_no_inv_*** — `GROUP BY (key, gruppo)`, `MIN(reading)` → start_date.
# MAGIC 4. **segmenti_*** — `ROW_NUMBER() OVER (... DESC)` → `gruppo_storico_inverso` (1 = vigente).
# MAGIC 5. **segmenti_con_fine_*** — `LEAD` → end_date (NULL = tramo vigente).
# MAGIC
# MAGIC **Particionado**: por `code` (máquina) — un slot cambia de segmento al cambiar gestor o ubicación.
# MAGIC
# MAGIC **Sin anti-join entre bloques**: una misma máquina puede aparecer en CN y AC si cambió de red
# MAGIC durante su vida — los dos segmentos se conservan como acuerdos distintos.
# MAGIC
# MAGIC **JOIN final con lecturas** para extraer `min_reading_date` / `max_reading_date` por segmento.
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

HIST_TABLE = "dim_slot_agreement_hist_ita"
CURRENT_TABLE = "dim_slot_agreement_ita"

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
    SELECT
        id_reading,
        reading_datetime,
        id_location,
        id_manager,
        id_machine,
        code_id
    FROM {SOURCE_CATALOG}.biitadwh.awp_reading
    WHERE CAST(reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
),

-- =========================================================
-- AWP CN — SCD2
-- =========================================================
storico_awp AS (
    SELECT
        l.id_reading,
        l.reading_datetime,
        l.code_id           AS la_app_id,
        m.tax_code          AS la_gst_id,
        loc.aams_code       AS la_ubi_id,
        CASE
            WHEN LAG(m.tax_code)    OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = m.tax_code
             AND LAG(loc.aams_code) OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = loc.aams_code
            THEN 0 ELSE 1
        END AS flag_cambio
    FROM       letture l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.manager  m   ON l.id_manager  = m.id_manager
),
gruppi_storici AS (
    SELECT storico_awp.*,
        SUM(flag_cambio) OVER (PARTITION BY la_app_id
                               ORDER BY reading_datetime, id_reading
                               ROWS UNBOUNDED PRECEDING) AS gruppo_storico
    FROM storico_awp
),
segmenti_no_inv AS (
    SELECT
        la_app_id,
        MAX(la_gst_id) AS la_gst_id,
        MAX(la_ubi_id) AS la_ubi_id,
        MIN(reading_datetime) AS start_date_corrente,
        MAX(reading_datetime) AS max_data_gruppo,
        MIN(id_reading)       AS min_la_id_gruppo,
        gruppo_storico
    FROM gruppi_storici
    GROUP BY la_app_id, gruppo_storico
),
segmenti AS (
    SELECT segmenti_no_inv.*,
        ROW_NUMBER() OVER (PARTITION BY la_app_id ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv
),
segmenti_con_fine AS (
    SELECT
        la_app_id, la_gst_id, la_ubi_id, start_date_corrente,
        CASE WHEN LEAD(max_data_gruppo) OVER (PARTITION BY la_app_id
                                              ORDER BY max_data_gruppo, min_la_id_gruppo) IS NULL
             THEN NULL ELSE max_data_gruppo
        END AS end_date_corrente,
        gruppo_storico,
        gruppo_storico_inverso
    FROM segmenti
),

-- =========================================================
-- Base AC: lecturas AWP de otros concesionarios
-- =========================================================
letture_ac AS (
    SELECT
        id_reading,
        reading_datetime,
        id_location,
        id_manager,
        id_machine,
        id_code AS code_id
    FROM {SOURCE_CATALOG}.biitadwh.awp_reading_other_concessionaire
    WHERE CAST(reading_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(reading_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
),

-- =========================================================
-- AWP AC — SCD2
-- =========================================================
storico_awp_ac AS (
    SELECT
        l.id_reading,
        l.reading_datetime,
        l.code_id           AS la_app_id,
        m.tax_code          AS la_gst_id,
        loc.aams_code       AS la_ubi_id,
        CASE
            WHEN LAG(m.tax_code)    OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = m.tax_code
             AND LAG(loc.aams_code) OVER (PARTITION BY l.code_id ORDER BY l.reading_datetime, l.id_reading) = loc.aams_code
            THEN 0 ELSE 1
        END AS flag_cambio
    FROM       letture_ac l
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc ON l.id_location = loc.id_location
    INNER JOIN {SOURCE_CATALOG}.biitadwh.manager  m   ON l.id_manager  = m.id_manager
),
gruppi_storici_ac AS (
    SELECT storico_awp_ac.*,
        SUM(flag_cambio) OVER (PARTITION BY la_app_id
                               ORDER BY reading_datetime, id_reading
                               ROWS UNBOUNDED PRECEDING) AS gruppo_storico
    FROM storico_awp_ac
),
segmenti_no_inv_ac AS (
    SELECT
        la_app_id,
        MAX(la_gst_id) AS la_gst_id,
        MAX(la_ubi_id) AS la_ubi_id,
        MIN(reading_datetime) AS start_date_corrente,
        MAX(reading_datetime) AS max_data_gruppo,
        MIN(id_reading)       AS min_la_id_gruppo,
        gruppo_storico
    FROM gruppi_storici_ac
    GROUP BY la_app_id, gruppo_storico
),
segmenti_ac AS (
    SELECT segmenti_no_inv_ac.*,
        ROW_NUMBER() OVER (PARTITION BY la_app_id ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_ac
),
segmenti_con_fine_ac AS (
    SELECT
        la_app_id, la_gst_id, la_ubi_id, start_date_corrente,
        CASE WHEN LEAD(max_data_gruppo) OVER (PARTITION BY la_app_id
                                              ORDER BY start_date_corrente, min_la_id_gruppo) IS NULL
             THEN NULL ELSE max_data_gruppo
        END AS end_date_corrente,
        gruppo_storico,
        gruppo_storico_inverso
    FROM segmenti_ac
),

-- =========================================================
-- VLT — SCD2 (sin anti-join con CN, sigue patrón propio)
-- =========================================================
storico_vlt AS (
    SELECT
        v.period_datetime,
        v.id_vlt,
        v.aams_code        AS m600_codice_comp,
        v.id_location      AS m600_ubi_id,
        v.id_manager       AS m600_gst_id,
        v.id_game_system   AS m600_sdg_id,
        CASE
            WHEN LAG(v.id_manager)  OVER (PARTITION BY v.aams_code ORDER BY v.period_datetime) = v.id_manager
             AND LAG(v.id_location) OVER (PARTITION BY v.aams_code ORDER BY v.period_datetime) = v.id_location
            THEN 0 ELSE 1
        END AS flag_cambio
    FROM {SOURCE_CATALOG}.biitadwh.vlt_message v
    WHERE CAST(v.period_datetime AS DATE) <= DATE_SUB(CURRENT_DATE(), 3)
      AND CAST(v.period_datetime AS DATE) >= DATE('{LOWER_BOUND_DATE}')
      AND v.id_communication_type = 3
),
gruppi_storici_vlt AS (
    SELECT storico_vlt.*,
        SUM(flag_cambio) OVER (PARTITION BY m600_codice_comp
                               ORDER BY period_datetime
                               ROWS UNBOUNDED PRECEDING) AS gruppo_storico
    FROM storico_vlt
),
segmenti_no_inv_vlt AS (
    SELECT
        m600_codice_comp,
        MAX(m600_gst_id) AS m600_gst_id,
        MAX(m600_ubi_id) AS m600_ubi_id,
        MAX(m600_sdg_id) AS m600_sdg_id,
        MIN(period_datetime) AS start_date_corrente,
        MAX(period_datetime) AS max_data_gruppo,
        gruppo_storico
    FROM gruppi_storici_vlt
    GROUP BY m600_codice_comp, gruppo_storico
),
segmenti_vlt AS (
    SELECT segmenti_no_inv_vlt.*,
        ROW_NUMBER() OVER (PARTITION BY m600_codice_comp ORDER BY gruppo_storico DESC) AS gruppo_storico_inverso
    FROM segmenti_no_inv_vlt
),
segmenti_con_fine_vlt AS (
    SELECT
        m600_codice_comp, m600_gst_id, m600_ubi_id, m600_sdg_id, start_date_corrente,
        CASE WHEN LEAD(start_date_corrente) OVER (PARTITION BY m600_codice_comp
                                                  ORDER BY max_data_gruppo) IS NULL
             THEN NULL ELSE max_data_gruppo
        END AS end_date_corrente,
        gruppo_storico,
        gruppo_storico_inverso
    FROM segmenti_vlt
)

-- =========================================================
-- Final SELECT — UNION ALL de los 3 bloques
-- AWP CN/AC: JOIN con lecturas para extraer min/max_reading_date por segmento
-- =========================================================
SELECT DISTINCT
    AWP_CN.*,
    MIN(reading_date) OVER (PARTITION BY id_slot, start_date, end_date) AS min_reading_date,
    MAX(reading_date) OVER (PARTITION BY id_slot, start_date, end_date) AS max_reading_date
FROM (
    SELECT
        'ITA'                                    AS cod_country,
        loc.aams_code                            AS hall_id,
        w.code                                   AS id_slot,
        'AWP'                                    AS slot_type,
        'revenue share'                          AS agreement_type,
        CAST(NULL AS DECIMAL(5,2))               AS revenue_share_pct,
        CAST(NULL AS DECIMAL(18,2))              AS cost_to_serve,
        scf.start_date_corrente                  AS start_date,
        scf.end_date_corrente                    AS end_date,
        scf.gruppo_storico_inverso               AS num_seq,
        CAST(NULL AS DECIMAL(18,2))              AS investment_client,
        CAST(NULL AS DECIMAL(38,0))              AS location_id,
        24.8                                     AS tax_rate,
        m.cluster_name                           AS delegation,
        w.network_concessionaire                 AS concessionaire
    FROM       segmenti_con_fine scf
    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine w
            ON scf.la_app_id = w.code
           AND w.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
           AND COALESCE(w.end_datetime, TIMESTAMP '2099-01-01') >= DATE_SUB(CURRENT_DATE(), 3)
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc
            ON scf.la_ubi_id = loc.aams_code
           AND loc.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
           AND COALESCE(loc.end_datetime, TIMESTAMP '2099-01-01') >= DATE_SUB(CURRENT_DATE(), 3)
    LEFT  JOIN {SOURCE_CATALOG}.biitadwh.manager m
            ON scf.la_gst_id = m.tax_code
           AND m.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
           AND COALESCE(m.end_datetime, TIMESTAMP '2099-01-01') >= DATE_SUB(CURRENT_DATE(), 3)
) AWP_CN
INNER JOIN (SELECT code_id, CAST(reading_datetime AS DATE) AS reading_date FROM letture) let
        ON AWP_CN.id_slot = let.code_id
       AND let.reading_date >= CAST(AWP_CN.start_date AS DATE)
       AND let.reading_date <= COALESCE(CAST(AWP_CN.end_date AS DATE), DATE '2099-01-01')

UNION ALL

SELECT DISTINCT
    AWP_AC.*,
    MIN(reading_date) OVER (PARTITION BY id_slot, start_date, end_date) AS min_reading_date,
    MAX(reading_date) OVER (PARTITION BY id_slot, start_date, end_date) AS max_reading_date
FROM (
    SELECT
        'ITA'                                    AS cod_country,
        loc.aams_code                            AS hall_id,
        w.code                                   AS id_slot,
        'AWP'                                    AS slot_type,
        'revenue share'                          AS agreement_type,
        CAST(NULL AS DECIMAL(5,2))               AS revenue_share_pct,
        CAST(NULL AS DECIMAL(18,2))              AS cost_to_serve,
        scf.start_date_corrente                  AS start_date,
        scf.end_date_corrente                    AS end_date,
        scf.gruppo_storico_inverso               AS num_seq,
        CAST(NULL AS DECIMAL(18,2))              AS investment_client,
        CAST(NULL AS DECIMAL(38,0))              AS location_id,
        24.8                                     AS tax_rate,
        m.cluster_name                           AS delegation,
        w.network_concessionaire                 AS concessionaire
    FROM       segmenti_con_fine_ac scf
    INNER JOIN {SOURCE_CATALOG}.biitaawpdm.dim_machine w
            ON scf.la_app_id = w.code
           AND w.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
           AND COALESCE(w.end_datetime, TIMESTAMP '2099-01-01') >= DATE_SUB(CURRENT_DATE(), 3)
    INNER JOIN {SOURCE_CATALOG}.biitadwh.location loc
            ON scf.la_ubi_id = loc.aams_code
           AND loc.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
           AND COALESCE(loc.end_datetime, TIMESTAMP '2099-01-01') >= DATE_SUB(CURRENT_DATE(), 3)
    LEFT  JOIN {SOURCE_CATALOG}.biitadwh.manager m
            ON scf.la_gst_id = m.tax_code
           AND m.start_datetime <= DATE_SUB(CURRENT_DATE(), 3)
           AND COALESCE(m.end_datetime, TIMESTAMP '2099-01-01') >= DATE_SUB(CURRENT_DATE(), 3)
) AWP_AC
INNER JOIN (SELECT code_id, CAST(reading_datetime AS DATE) AS reading_date FROM letture_ac) let
        ON AWP_AC.id_slot = let.code_id
       AND let.reading_date >= CAST(AWP_AC.start_date AS DATE)
       AND let.reading_date <= COALESCE(CAST(AWP_AC.end_date AS DATE), DATE '2099-01-01')

UNION ALL

-- VLT: usa directamente start_date_corrente / end_date_corrente
SELECT
    'ITA'                                    AS cod_country,
    ub.aams_code                             AS hall_id,
    scfv.m600_codice_comp                    AS id_slot,
    'VLT'                                    AS slot_type,
    'revenue share'                          AS agreement_type,
    CAST(NULL AS DECIMAL(5,2))               AS revenue_share_pct,
    CAST(NULL AS DECIMAL(18,2))              AS cost_to_serve,
    scfv.start_date_corrente                 AS start_date,
    scfv.end_date_corrente                   AS end_date,
    scfv.gruppo_storico_inverso              AS num_seq,
    CAST(NULL AS DECIMAL(18,2))              AS investment_client,
    CAST(NULL AS DECIMAL(38,0))              AS location_id,
    9.4                                      AS tax_rate,
    g.cluster_name                           AS delegation,
    'CODERE NETWORK'                         AS concessionaire,
    CAST(scfv.start_date_corrente AS DATE)                                AS min_reading_date,
    COALESCE(CAST(scfv.end_date_corrente AS DATE), DATE_SUB(CURRENT_DATE(), 3)) AS max_reading_date
FROM       segmenti_con_fine_vlt scfv
INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_location ub ON scfv.m600_ubi_id = ub.id_location
INNER JOIN {SOURCE_CATALOG}.biitavltdm.dim_manager  g  ON scfv.m600_gst_id = g.id_manager
""")

df_all.cache()
df_all.createOrReplaceTempView("v_dim_slot_agreement_all")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tabla histórica — `dim_slot_agreement_hist_ita`
# MAGIC
# MAGIC Todos los segmentos del timeline (incluyendo el vigente).
# MAGIC **PK = (id_slot, start_date, num_seq)**

# COMMAND ----------

df_hist = spark.sql("""
SELECT
    id_slot, start_date, num_seq,
    cod_country, hall_id, slot_type, agreement_type,
    revenue_share_pct, cost_to_serve,
    end_date,
    investment_client, location_id, tax_rate,
    delegation, concessionaire,
    min_reading_date, max_reading_date,
    SHA2(CONCAT_WS('||',
        COALESCE(CAST(id_slot           AS STRING), 'NULL'),
        COALESCE(CAST(start_date        AS STRING), 'NULL'),
        COALESCE(CAST(num_seq           AS STRING), 'NULL'),
        COALESCE(CAST(hall_id           AS STRING), 'NULL'),
        COALESCE(CAST(slot_type         AS STRING), 'NULL'),
        COALESCE(CAST(agreement_type    AS STRING), 'NULL'),
        COALESCE(CAST(end_date          AS STRING), 'NULL'),
        COALESCE(CAST(tax_rate          AS STRING), 'NULL'),
        COALESCE(CAST(delegation        AS STRING), 'NULL'),
        COALESCE(CAST(concessionaire    AS STRING), 'NULL'),
        COALESCE(CAST(min_reading_date  AS STRING), 'NULL'),
        COALESCE(CAST(max_reading_date  AS STRING), 'NULL')
    ), 256)                                AS hash_code,
    CURRENT_TIMESTAMP()                    AS insert_datetime,
    CURRENT_TIMESTAMP()                    AS _ingestion_timestamp,
    CURRENT_DATE()                         AS _ingestion_date
FROM v_dim_slot_agreement_all
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 Escritura de `dim_slot_agreement_hist_ita`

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
# MAGIC ## 5. Tabla snapshot — `dim_slot_agreement_ita`
# MAGIC
# MAGIC Solo el tramo vigente (`num_seq = 1`).
# MAGIC **PK = (id_slot, concessionaire)** — siempre `overwrite`.
# MAGIC Sin anti-join entre bloques, un mismo `id_slot` puede tener varios `concessionaire` activos.

# COMMAND ----------

df_current = spark.sql("""
SELECT
    id_slot, concessionaire,
    cod_country, hall_id, slot_type, agreement_type,
    revenue_share_pct, cost_to_serve,
    start_date,
    investment_client, location_id, tax_rate,
    delegation,
    min_reading_date, max_reading_date,
    SHA2(CONCAT_WS('||',
        COALESCE(CAST(id_slot           AS STRING), 'NULL'),
        COALESCE(CAST(concessionaire    AS STRING), 'NULL'),
        COALESCE(CAST(hall_id           AS STRING), 'NULL'),
        COALESCE(CAST(slot_type         AS STRING), 'NULL'),
        COALESCE(CAST(agreement_type    AS STRING), 'NULL'),
        COALESCE(CAST(start_date        AS STRING), 'NULL'),
        COALESCE(CAST(tax_rate          AS STRING), 'NULL'),
        COALESCE(CAST(delegation        AS STRING), 'NULL'),
        COALESCE(CAST(min_reading_date  AS STRING), 'NULL'),
        COALESCE(CAST(max_reading_date  AS STRING), 'NULL')
    ), 256)                                AS hash_code,
    CURRENT_TIMESTAMP()                    AS insert_datetime,
    CURRENT_TIMESTAMP()                    AS _ingestion_timestamp,
    CURRENT_DATE()                         AS _ingestion_date
FROM v_dim_slot_agreement_all
WHERE num_seq = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Escritura de `dim_slot_agreement_ita` (siempre overwrite)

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

print(f"{HIST_TABLE}: {hist_count:,} filas")
print(f"{CURRENT_TABLE}: {curr_count:,} filas")

df_all.unpersist()
