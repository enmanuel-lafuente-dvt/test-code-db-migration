# Databricks notebook source

# MAGIC %md
# MAGIC # dim_slot_machine_siebel_ury
# MAGIC
# MAGIC Maestro de máquinas tragaperras Uruguay — Siebel (HRU + Carrasco) → Gold Delta.
# MAGIC Combina el histórico auditado (`CX_ASSET_AUDIT`) con el estado actual (`S_ASSET`)
# MAGIC desde dos esquemas Siebel: `psieaphru` (HRU) y `psieapuru` (Carrasco).
# MAGIC
# MAGIC | Tabla | Descripción |
# MAGIC |-------|-------------|
# MAGIC | `dim_slot_machine_hist_ury` | Histórico de auditorías — tabla intermedia |
# MAGIC | `dim_slot_machine_siebel_ury` | Maestro final — histórico + estado actual |
# MAGIC
# MAGIC **Estrategia de carga:** Incremental por `Audit.X_FECHA_CAMBIO > checkpoint`

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.checkpoints import (
    Checkpoint,
    ensure_checkpoint_table,
    read_checkpoint,
    upsert_checkpoint,
)
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, upsert_to_table

import pyspark.sql.functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

SOURCE_CATALOG = get_catalog_name("silver_siebel", context.job.env)
SRC_HRU = f"{SOURCE_CATALOG}.psieaphru"
SRC_CAR = f"{SOURCE_CATALOG}.psieapuru"

HIST_CATALOG = context.target_catalog_name
HIST_SCHEMA  = context.task.target_schema_name
HIST_TABLE   = "dim_slot_machine_hist_ury"

TARGET = (
    f"{context.target_catalog_name}"
    f".{context.task.target_schema_name}"
    f".{context.task.target_table_name}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint
# MAGIC
# MAGIC Lee el último `MAX(status_date)` procesado desde la tabla de checkpoints del framework.
# MAGIC Si no existe checkpoint previo → carga completa del histórico.
# MAGIC El filtro incremental se aplica sobre `Audit.X_FECHA_CAMBIO`.

# COMMAND ----------

checkpoint = None
if context.task.write_mode == "incremental" and context.task.checkpoint_key:
    ensure_checkpoint_table(
        spark=spark,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
    )
    checkpoint = read_checkpoint(
        spark=spark,
        target_catalog_name=context.target_catalog_name,
        target_schema_name=context.task.target_schema_name,
        target_table_name=context.task.target_table_name,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
    )

incremental_filter = (
    f"AND CAST(Audit.X_FECHA_CAMBIO AS DATE) > CAST('{checkpoint.checkpoint_value}' AS DATE)"
    if checkpoint
    else ""
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Vista `MaestroMaquinasHistorico`
# MAGIC
# MAGIC Registros de auditoría con `STATUS_CD='Anterior'` desde HRU (`psieaphru`)
# MAGIC y Carrasco (`psieapuru`). En modo incremental se filtra por
# MAGIC `X_FECHA_CAMBIO > checkpoint_value`.

# COMMAND ----------

def _historico_query(src, incremental_filter):
    return f"""
    SELECT
        Audit.ROW_ID                                AS audit_row_id,
        'URY'                                       AS cod_country,
        Audit.X_FECHA_CAMBIO                        AS status_date,
        LTRIM(RTRIM(Audit.X_ATTRIB_38))             AS slot_id,
        Audit.SERIAL_NUM                            AS num_operativo,
        SalaAudit.PAR_DUNS_NUM                      AS hall_id,
        Audit.OWNER_ACCNT_NAME                      AS hall_name,
        ProveedorAudit.NAME                         AS manufacturer,
        JuegoAudit.ALIAS_NAME                       AS theme,
        JuegoAudit.BODY_STYLE_CD                    AS game_type,
        Audit.X_ATTRIB_134                          AS bank_id,
        Audit.X_ATTRIB_116                          AS position,
        CAST(NULL AS STRING)                        AS zone,
        Audit.X_CDR_VALOR_CREDITO                   AS denomination,
        100 - Audit.X_ATTRIB_136                    AS theoretical_hold,
        Audit.LOAD_ADDED                            AS progressive,
        Audit.X_ATTRIB_102                          AS linea_comercial,
        Audit.X_ATTRIB_85                           AS gabinete,
        Audit.MFGD_DT                               AS manufacture_year,
        Maq.STATUS_CD                               AS state
    FROM       {src}.S_ASSET            Maq
    LEFT  JOIN {src}.S_ASSET_X          MaqX         ON  Maq.ROW_ID              = MaqX.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT          Sala         ON  Maq.OWNER_ACCNT_ID      = Sala.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT_X        SalaExt      ON  SalaExt.PAR_ROW_ID      = Sala.ROW_ID
    INNER JOIN {src}.S_PROD_INT         Juego        ON  Maq.PROD_ID             = Juego.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT          Proveedor    ON  Juego.VENDR_OU_ID       = Proveedor.ROW_ID
    LEFT  JOIN {src}.S_ASSET            Isla         ON  Maq.PAR_ASSET_ID        = Isla.ROW_ID
    LEFT  JOIN {src}.CX_ASSET_AUDIT     Audit        ON  Maq.ROW_ID              = Audit.PAR_ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT          SalaAudit    ON  Audit.OWNER_ACCNT_NAME  = SalaAudit.NAME
    LEFT  JOIN {src}.S_ORG_EXT_X        SalaAuditExt ON  SalaAudit.PAR_ROW_ID   = SalaAuditExt.ROW_ID
    INNER JOIN {src}.S_PROD_INT         JuegoAudit   ON  Audit.PROD_ID           = JuegoAudit.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT          ProveedorAudit ON JuegoAudit.VENDR_OU_ID = ProveedorAudit.ROW_ID
    WHERE  upper(Audit.STATUS_CD) = 'ANTERIOR'
      {incremental_filter}
    """


spark.sql(f"""
CREATE OR REPLACE TEMP VIEW MaestroMaquinasHistorico AS
{_historico_query(SRC_HRU, incremental_filter)}
UNION ALL
{_historico_query(SRC_CAR, incremental_filter)}
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escritura tabla histórica interna — `dim_slot_machine_hist_ury`
# MAGIC
# MAGIC MERGE por `audit_row_id`. Solo actualiza si `hash_code` cambió.
# MAGIC Preserva `insert_date` original en actualizaciones.

# COMMAND ----------

df_hist = spark.table("MaestroMaquinasHistorico")

# Capturar MAX(status_date) para el checkpoint posterior
max_status_date = df_hist.agg(F.max("status_date")).first()[0]

df_hist = (
    df_hist
    .dropDuplicates(["audit_row_id"])
    .withColumn("hash_slot", F.sha2(
        F.concat_ws("||", F.col("slot_id"), F.col("status_date")), 256
    ))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||", *df_hist.columns), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("date_control", F.current_date())
)

ensure_table(
    spark=spark,
    catalog_name=HIST_CATALOG,
    schema_name=HIST_SCHEMA,
    table_name=HIST_TABLE,
    schema=df_hist.schema,
    schema_evolution=True,
)

if context.task.write_mode == "incremental":
    upsert_to_table(
        spark=spark,
        df=df_hist,
        catalog_name=HIST_CATALOG,
        schema_name=HIST_SCHEMA,
        table_name=HIST_TABLE,
        primary_keys=["audit_row_id"],
        exclude_update_columns=["insert_date"],
    )
elif context.task.write_mode == "full":
    overwrite_table(
        df=df_hist,
        catalog_name=HIST_CATALOG,
        schema_name=HIST_SCHEMA,
        table_name=HIST_TABLE,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Vistas estado actual y máximo histórico

# COMMAND ----------

def _estado_actual_query(src):
    return f"""
    SELECT DISTINCT
        Maq.ROW_ID                              AS machine_row_id,
        LTRIM(RTRIM(MaqX.ATTRIB_38))            AS slot_id,
        Maq.SERIAL_NUM                          AS num_operativo,
        Sala.PAR_DUNS_NUM                       AS hall_id,
        Sala.NAME                               AS hall_name,
        Proveedor.NAME                          AS manufacturer,
        Juego.ALIAS_NAME                        AS theme,
        Juego.BODY_STYLE_CD                     AS game_type,
        Isla.SERIAL_NUM                         AS bank_id,
        MaqX.X_ATTRIB_116                       AS position,
        MaqX.ATTRIB_43                          AS zone,
        MaqX.X_CDR_VALOR_CREDITO                AS denomination,
        100 - MaqX.X_ATTRIB_129                 AS theoretical_hold,
        Maq.LOAD_ADDED                          AS progressive,
        MaqX.X_ATTRIB_102                       AS linea_comercial,
        MaqX.X_ATTRIB_85                        AS gabinete,
        Maq.MFGD_DT                             AS manufacture_year,
        Maq.STATUS_CD                           AS state
    FROM       {src}.S_ASSET        Maq
    LEFT  JOIN {src}.S_ASSET_X      MaqX      ON  Maq.ROW_ID          = MaqX.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT      Sala      ON  Maq.OWNER_ACCNT_ID  = Sala.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT_X    SalaExt   ON  SalaExt.PAR_ROW_ID  = Sala.ROW_ID
    INNER JOIN {src}.S_PROD_INT     Juego     ON  Maq.PROD_ID         = Juego.ROW_ID
    LEFT  JOIN {src}.S_ORG_EXT      Proveedor ON  Juego.VENDR_OU_ID   = Proveedor.ROW_ID
    LEFT  JOIN {src}.S_ASSET        Isla      ON  Maq.PAR_ASSET_ID    = Isla.ROW_ID
    """


spark.sql(f"""
CREATE OR REPLACE TEMP VIEW MaestroMaquinasEstadoActual AS
{_estado_actual_query(SRC_HRU)}
UNION ALL
{_estado_actual_query(SRC_CAR)}
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW MaestroMaquinasMaxHistorico AS
SELECT   slot_id,
         CAST(MAX(status_date) AS DATE) AS ultima_fecha_auditoria
FROM     {HIST_CATALOG}.{HIST_SCHEMA}.{HIST_TABLE}
GROUP BY slot_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Parte Histórica — MERGE por `audit_row_id`
# MAGIC
# MAGIC Lee desde `MaestroMaquinasHistorico`, calcula `end_date` con `LEAD(status_date)`
# MAGIC por `slot_id`. Solo se procesan estados cerrados (`end_date IS NOT NULL`).
# MAGIC Status siempre `INACTIVO`. Se preserva `insert_date` original en actualizaciones.

# COMMAND ----------

df_historico = spark.sql("""
    SELECT
        audit_row_id,
        CAST(NULL AS STRING)        AS machine_row_id,
        cod_country,
        CAST(status_date AS DATE)   AS status_date,
        slot_id,
        CASE LTRIM(RTRIM(UPPER(hall_name)))
            WHEN 'SALA 18 DE JULIO'         THEN '30'
            WHEN 'SALA CARRASCO'            THEN '11'
            WHEN 'SALA GEANT'               THEN '32'
            WHEN 'SALA LAS PIEDRAS'         THEN '170'
            WHEN 'SALA MONTEVIDEO SHOPPING'  THEN '31'
            WHEN 'SALA NUEVOCENTRO'         THEN '47'
            ELSE hall_id
        END                         AS hall_id,
        UPPER(hall_name)            AS hall_name,
        num_operativo               AS operation_id,
        manufacturer,
        theme,
        game_type                   AS typ_game,
        bank_id,
        position,
        zone,
        denomination,
        theoretical_hold,
        progressive,
        CAST(status_date AS DATE)   AS start_date,
        end_date,
        'INACTIVO'                  AS status,
        linea_comercial             AS commercial_line,
        gabinete,
        YEAR(manufacture_year)      AS manufacture_year
    FROM (
        SELECT
            *,
            LEAD(CAST(status_date AS DATE)) OVER (
                PARTITION BY slot_id
                ORDER BY     status_date
            ) AS end_date,
            ROW_NUMBER() OVER (
                PARTITION BY audit_row_id
                ORDER BY     status_date
            ) AS rn
        FROM MaestroMaquinasHistorico
    ) deduped
    WHERE rn = 1
      AND end_date IS NOT NULL
""")

df_historico = (
    df_historico
    .withColumn("source_row_id", F.col("audit_row_id"))
    .withColumn("hash_slot", F.sha2(
        F.concat_ws("||", F.col("slot_id"), F.col("start_date"), F.col("end_date")), 256
    ))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||", *df_historico.columns), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("date_control", F.current_date())
)

if context.task.write_mode == "incremental":
    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
        schema=df_historico.schema,
        schema_evolution=True,
    )

    delta_target = DeltaTable.forName(spark, TARGET)

    (
        delta_target.alias("t")
        .merge(df_historico.alias("s"), "t.audit_row_id = s.audit_row_id")
        .whenMatchedUpdate(
            condition="t.hash_code <> s.hash_code",
            set={
                "source_row_id":    "s.source_row_id",
                "audit_row_id":     "s.audit_row_id",
                "machine_row_id":   "s.machine_row_id",
                "cod_country":      "s.cod_country",
                "status_date":      "s.status_date",
                "slot_id":          "s.slot_id",
                "hall_id":          "s.hall_id",
                "hall_name":        "s.hall_name",
                "operation_id":     "s.operation_id",
                "manufacturer":     "s.manufacturer",
                "theme":            "s.theme",
                "typ_game":         "s.typ_game",
                "bank_id":          "s.bank_id",
                "position":         "s.position",
                "zone":             "s.zone",
                "denomination":     "s.denomination",
                "theoretical_hold": "s.theoretical_hold",
                "progressive":      "s.progressive",
                "start_date":       "s.start_date",
                "end_date":         "s.end_date",
                "status":           "'INACTIVO'",
                "commercial_line":  "s.commercial_line",
                "gabinete":         "s.gabinete",
                "hash_slot":        "s.hash_slot",
                "hash_code":        "s.hash_code",
                "insert_date":      "t.insert_date",
                "update_date":      "current_timestamp()",
                "date_control":     "s.date_control",
                "manufacture_year": "s.manufacture_year",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Parte Actual — Casuísticas
# MAGIC
# MAGIC `df_actual` combina el estado vigente (`S_ASSET`) con la última fecha auditada
# MAGIC (`MaestroMaquinasMaxHistorico`). Se divide en dos casuísticas según `start_date`:
# MAGIC
# MAGIC - **1.1** `start_date IS NOT NULL` — máquina con historial de auditoría.
# MAGIC   Paso 1: inactiva el registro `ACTIVO` existente si la nueva `start_date` es posterior.
# MAGIC   Paso 2: MERGE por `source_row_id`, actualiza solo atributos descriptivos.
# MAGIC - **1.2** `start_date IS NULL` — máquina sin historial de auditoría.
# MAGIC   MERGE por `slot_id + hall_id`, actualiza solo atributos descriptivos.

# COMMAND ----------

df_actual = spark.sql("""
    SELECT DISTINCT
        CAST(NULL AS STRING)                        AS audit_row_id,
        B.machine_row_id,
        'URY'                                       AS cod_country,
        CAST(C.ultima_fecha_auditoria AS DATE)      AS status_date,
        B.slot_id,
        CASE UPPER(B.hall_name)
            WHEN 'SALA 18 DE JULIO'         THEN '30'
            WHEN 'SALA CARRASCO'            THEN '11'
            WHEN 'SALA GEANT'               THEN '32'
            WHEN 'SALA LAS PIEDRAS'         THEN '170'
            WHEN 'SALA MONTEVIDEO SHOPPING'  THEN '31'
            WHEN 'SALA NUEVOCENTRO'         THEN '47'
            ELSE B.hall_id
        END                                         AS hall_id,
        UPPER(B.hall_name)                          AS hall_name,
        B.num_operativo                             AS operation_id,
        B.manufacturer,
        B.theme,
        B.game_type                                 AS typ_game,
        B.bank_id,
        B.position,
        B.zone,
        B.denomination,
        B.theoretical_hold,
        B.progressive,
        CAST(C.ultima_fecha_auditoria AS DATE)      AS start_date,
        CAST(NULL AS DATE)                          AS end_date,
        UPPER(
            CASE
                WHEN UPPER(B.state) = 'ACTIVO' THEN 'ACTIVO'
                ELSE                                'INACTIVO'
            END
        )                                           AS status,
        B.linea_comercial                           AS commercial_line,
        B.gabinete,
        YEAR(B.manufacture_year)                    AS manufacture_year
    FROM MaestroMaquinasEstadoActual  B
    LEFT JOIN MaestroMaquinasMaxHistorico C ON B.slot_id = C.slot_id
""")

df_actual = (
    df_actual
    .filter(F.col("slot_id").isNotNull() & (F.col("slot_id") != "S/N"))
    .withColumn("source_row_id", F.col("machine_row_id"))
    .withColumn("hash_slot", F.sha2(
        F.concat_ws("||", F.col("slot_id"), F.col("start_date"), F.col("end_date")), 256
    ))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||", *df_actual.columns), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("date_control", F.current_date())
)

if context.task.write_mode == "incremental":
    df_con_fecha = df_actual.filter(F.col("start_date").isNotNull())
    df_sin_fecha = df_actual.filter(F.col("start_date").isNull())

    # ── Casuística 1.1 — start_date IS NOT NULL ──────────────────────────────────

    # Paso 1: inactivar ACTIVO existente si la nueva start_date es posterior
    (
        delta_target.alias("t")
        .merge(
            df_con_fecha.alias("s"),
            """t.slot_id     =  s.slot_id
               AND t.end_date   IS NULL
               AND t.status     =  'ACTIVO'
               AND s.start_date >  t.start_date""",
        )
        .whenMatchedUpdate(set={
            "status":      "'INACTIVO'",
            "end_date":    "s.start_date",
            "update_date": "current_timestamp()",
        })
        .execute()
    )

    # Paso 2: upsert por source_row_id — solo atributos descriptivos
    (
        delta_target.alias("t")
        .merge(df_con_fecha.alias("s"), "t.source_row_id = s.source_row_id")
        .whenMatchedUpdate(
            condition="t.hash_code <> s.hash_code",
            set={
                "manufacturer":     "s.manufacturer",
                "theme":            "s.theme",
                "typ_game":         "s.typ_game",
                "bank_id":          "s.bank_id",
                "position":         "s.position",
                "zone":             "s.zone",
                "denomination":     "s.denomination",
                "theoretical_hold": "s.theoretical_hold",
                "progressive":      "s.progressive",
                "commercial_line":  "s.commercial_line",
                "gabinete":         "s.gabinete",
                "manufacture_year": "s.manufacture_year",
                "hash_slot":        "s.hash_slot",
                "hash_code":        "s.hash_code",
                "update_date":      "current_timestamp()",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # ── Casuística 1.2 — start_date IS NULL ──────────────────────────────────────

    (
        delta_target.alias("t")
        .merge(
            df_sin_fecha.alias("s"),
            "t.slot_id = s.slot_id AND t.hall_id = s.hall_id",
        )
        .whenMatchedUpdate(
            condition="t.hash_code <> s.hash_code",
            set={
                "manufacturer":     "s.manufacturer",
                "theme":            "s.theme",
                "typ_game":         "s.typ_game",
                "bank_id":          "s.bank_id",
                "position":         "s.position",
                "zone":             "s.zone",
                "denomination":     "s.denomination",
                "theoretical_hold": "s.theoretical_hold",
                "progressive":      "s.progressive",
                "commercial_line":  "s.commercial_line",
                "gabinete":         "s.gabinete",
                "manufacture_year": "s.manufacture_year",
                "hash_slot":        "s.hash_slot",
                "hash_code":        "s.hash_code",
                "update_date":      "current_timestamp()",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

elif context.task.write_mode == "full":
    df_final = df_historico.unionByName(df_actual)
    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
        schema=df_final.schema,
        schema_evolution=True,
    )
    overwrite_table(
        df=df_final,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Actualización de checkpoint
# MAGIC
# MAGIC Persiste `MAX(status_date)` de los registros procesados en esta ejecución.

# COMMAND ----------

if (
    context.task.write_mode == "incremental"
    and context.task.checkpoint_key
    and context.task.checkpoint_type
    and max_status_date is not None
):
    upsert_checkpoint(
        spark=spark,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
        checkpoint=Checkpoint(
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name,
            checkpoint_key=context.task.checkpoint_key,
            checkpoint_value=str(max_status_date),
            checkpoint_type=context.task.checkpoint_type,
        ),
    )
