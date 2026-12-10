# Databricks notebook source

# MAGIC %md
# MAGIC # Slot Machine Master — Argentina
# MAGIC
# MAGIC Builds the slot machine master dimension from Siebel data.
# MAGIC
# MAGIC | Table | PK | Description |
# MAGIC |-------|----|-------------|
# MAGIC | `dim_slot_machine_hist_arg` | `id_slot, start_date, num_seq` | Historical timeline: each config/hall/status change |
# MAGIC | `dim_slot_machine_arg` | `id_slot` | Current snapshot: 1 row per machine |
# MAGIC
# MAGIC **Source:** `S_ASSET` (current state) + `CX_ASSET_AUDIT` (historical changes)
# MAGIC
# MAGIC **Load mode:**
# MAGIC - `full`: overwrite both tables
# MAGIC - `incremental`: upsert hist (checkpoint on `EXP_CLOSE_DT`) + overwrite current
# MAGIC - `reprocess`: delete + append hist by `reprocess_condition` + overwrite current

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
from dbx_library.writers import overwrite_table, overwrite_where_table, upsert_to_table

import pyspark.sql.functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Framework initialization

# COMMAND ----------

init_framework()
context = ctx_context.get()

SOURCE_CATALOG = get_catalog_name("silver_siebel", context.job.env)
SRC = f"{SOURCE_CATALOG}.psieaparg"

TARGET_CATALOG = context.target_catalog_name
TARGET_SCHEMA = context.task.target_schema_name

HIST_TABLE = "dim_slot_machine_hist_arg"
CURRENT_TABLE = "dim_slot_machine_arg"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checkpoint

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
        target_catalog_name=TARGET_CATALOG,
        target_schema_name=TARGET_SCHEMA,
        target_table_name=HIST_TABLE,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
    )

incremental_filter = (
    f"""AND UPPER(LTRIM(RTRIM(Audit.X_ATTRIB_38))) IN (
        SELECT DISTINCT UPPER(LTRIM(RTRIM(A2.X_ATTRIB_38)))
        FROM       {SRC}.CX_ASSET_AUDIT A2
        LEFT  JOIN {SRC}.S_SRV_REQ      T2  ON A2.X_ATTRIB_139 = T2.ROW_ID
        WHERE A2.STATUS_CD = 'Anterior'
          AND T2.SR_STAT_ID = 'Cerrado'
          AND CAST(T2.EXP_CLOSE_DT AS DATE) > CAST('{checkpoint.checkpoint_value}' AS DATE)
    )"""
    if checkpoint
    else ""
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Read: Historical audits
# MAGIC
# MAGIC Each row from `CX_ASSET_AUDIT` with `STATUS_CD = 'Anterior'` and closed service request
# MAGIC represents a configuration change on the machine.
# MAGIC
# MAGIC Multiple audits on the same day for the same slot are possible (741 known pairs, up to 25/day).
# MAGIC Duplicates with identical business data are collapsed in step 6.
# MAGIC
# MAGIC `denomination` is a multi-value STRING (e.g. "0,10-0,25-0,50"), stored as-is.

# COMMAND ----------

df_hist_raw = spark.sql(f"""
SELECT
    Audit.ROW_ID                            AS src_change_id,
    'ARG'                                   AS cod_country,
    UPPER(LTRIM(RTRIM(Audit.X_ATTRIB_38)))  AS id_slot,
    UPPER(Maq.SERIAL_NUM)                   AS operation_id,
    UPPER(SalaAuditExt.ATTRIB_66)           AS hall_id,
    UPPER(TRIM(Audit.OWNER_ACCNT_NAME))     AS hall_name,
    UPPER(TRIM(ProveedorAudit.NAME))        AS manufacturer,
    UPPER(TRIM(JuegoAudit.ALIAS_NAME))      AS theme,
    UPPER(JuegoAudit.BODY_STYLE_CD)         AS game_type,
    UPPER(Audit.X_ATTRIB_134)               AS bank_id,
    COALESCE(Audit.X_CDR_VALOR_CREDITO, MaqX.X_CDR_VALOR_CREDITO) AS denomination,
    CASE
        WHEN Audit.X_ATTRIB_136 IS NULL THEN NULL
        WHEN (Audit.X_ATTRIB_136 + COALESCE(Audit.LOAD_ADDED, 0)) > 100
            THEN CAST(100 - Audit.X_ATTRIB_136 AS DECIMAL(10,4))
        ELSE CAST(100 - (Audit.X_ATTRIB_136 + COALESCE(Audit.LOAD_ADDED, 0)) AS DECIMAL(10,4))
    END                                     AS theoretical_hold,
    CAST(COALESCE(Audit.LOAD_ADDED, 0) AS DECIMAL(18,4)) AS progressive,
    UPPER(CASE
        WHEN Audit.X_ATTRIB_151 IS NOT NULL THEN Audit.X_ATTRIB_102
    END)                                    AS commercial_line,
    UPPER(Audit.X_ATTRIB_151)               AS progressive_id,
    UPPER(Audit.X_ATTRIB_85)                AS machine_cabinet,
    YEAR(Audit.MFGD_DT)                    AS manufacture_year,
    CAST(Tra.EXP_CLOSE_DT AS DATE)         AS start_date,
    UPPER(Audit.X_ATTRIB_07)                AS movement_type,
    CASE
        WHEN UPPER(Audit.X_ATTRIB_07) = 'CONEXION'             THEN 'EN_DEPOSITO'
        WHEN UPPER(Audit.X_ATTRIB_07) = 'DESCONEXION'          THEN 'ACTIVO'
        WHEN UPPER(Audit.X_ATTRIB_07) = 'MOD'                  THEN 'ACTIVO'
        WHEN UPPER(Audit.X_ATTRIB_07) = 'BAJA'                 THEN 'BAJA'
        WHEN UPPER(Audit.X_ATTRIB_07) = 'PROGRESIVO'           THEN 'ACTIVO'
        WHEN UPPER(Audit.X_ATTRIB_07) = 'CONEXION/DESCONEXION' THEN 'ACTIVO'
        ELSE                                                         'ACTIVO'
    END                                     AS state_detail
FROM       {SRC}.S_ASSET            Maq
LEFT  JOIN {SRC}.S_ASSET_X          MaqX             ON Maq.ROW_ID             = MaqX.ROW_ID
INNER JOIN {SRC}.CX_ASSET_AUDIT     Audit            ON Maq.ROW_ID             = Audit.PAR_ROW_ID
LEFT  JOIN {SRC}.S_SRV_REQ          Tra              ON Audit.X_ATTRIB_139     = Tra.ROW_ID
INNER JOIN {SRC}.S_PROD_INT         JuegoAudit       ON Audit.PROD_ID          = JuegoAudit.ROW_ID
LEFT  JOIN {SRC}.S_ORG_EXT          SalaAudit        ON Audit.OWNER_ACCNT_NAME = SalaAudit.NAME
LEFT  JOIN {SRC}.S_ORG_EXT_X        SalaAuditExt     ON SalaAuditExt.PAR_ROW_ID = SalaAudit.ROW_ID
LEFT  JOIN {SRC}.S_ORG_EXT          ProveedorAudit   ON JuegoAudit.VENDR_OU_ID = ProveedorAudit.ROW_ID
WHERE Audit.STATUS_CD = 'Anterior'
  AND Tra.SR_STAT_ID  = 'Cerrado'
  AND UPPER(JuegoAudit.BODY_STYLE_CD) IN (
      'SLOT', 'MULTIPUESTO', 'GAMING LINK', 'COMMUNITY GAMING', 'BONUS BANK'
  )
  AND LTRIM(RTRIM(Audit.X_ATTRIB_38)) IS NOT NULL
  AND TRIM(Audit.X_ATTRIB_38) <> ''
  AND UPPER(TRIM(Audit.X_ATTRIB_38)) <> 'S/N'
  {incremental_filter}
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Read: Current state
# MAGIC
# MAGIC `S_ASSET` + `S_ASSET_X`: what is in each hall TODAY.
# MAGIC Only 1 slot_id is duplicated in S_ASSET (1928556, BAJA + ACTIVO). Resolved by prioritizing ACTIVO.

# COMMAND ----------

df_current_raw = spark.sql(f"""
SELECT
    'ARG'                                   AS cod_country,
    UPPER(LTRIM(RTRIM(MaqX.ATTRIB_38)))     AS id_slot,
    UPPER(Maq.SERIAL_NUM)                   AS operation_id,
    UPPER(SalaExt.ATTRIB_66)                AS hall_id,
    UPPER(TRIM(Sala.NAME))                  AS hall_name,
    UPPER(TRIM(Proveedor.NAME))             AS manufacturer,
    UPPER(TRIM(Juego.ALIAS_NAME))           AS theme,
    UPPER(Juego.BODY_STYLE_CD)              AS game_type,
    UPPER(Isla.SERIAL_NUM)                  AS bank_id,
    MaqX.X_CDR_VALOR_CREDITO                AS denomination,
    CASE
        WHEN MaqX.X_ATTRIB_129 IS NULL THEN NULL
        WHEN (MaqX.X_ATTRIB_129 + COALESCE(Maq.LOAD_ADDED, 0)) > 100
            THEN CAST(100 - MaqX.X_ATTRIB_129 AS DECIMAL(10,4))
        ELSE CAST(100 - (MaqX.X_ATTRIB_129 + COALESCE(Maq.LOAD_ADDED, 0)) AS DECIMAL(10,4))
    END                                     AS theoretical_hold,
    CAST(COALESCE(Maq.LOAD_ADDED, 0) AS DECIMAL(18,4)) AS progressive,
    UPPER(CASE
        WHEN MaqX.X_ATTRIB_151 IS NOT NULL THEN MaqX.X_ATTRIB_102
    END)                                    AS commercial_line,
    UPPER(MaqX.X_ATTRIB_151)                AS progressive_id,
    UPPER(MaqX.X_ATTRIB_85)                 AS machine_cabinet,
    YEAR(Maq.MFGD_DT)                      AS manufacture_year,
    UPPER(Maq.STATUS_CD)                    AS status_original,
    CASE
        WHEN UPPER(Maq.STATUS_CD) = 'ACTIVO' THEN 'ACTIVO'
        ELSE                                      'INACTIVO'
    END                                     AS status
FROM       {SRC}.S_ASSET        Maq
LEFT  JOIN {SRC}.S_ASSET_X      MaqX      ON Maq.ROW_ID         = MaqX.ROW_ID
LEFT  JOIN {SRC}.S_ORG_EXT      Sala      ON Maq.OWNER_ACCNT_ID = Sala.ROW_ID
LEFT  JOIN {SRC}.S_ORG_EXT_X    SalaExt   ON SalaExt.PAR_ROW_ID = Sala.ROW_ID
INNER JOIN {SRC}.S_PROD_INT     Juego     ON Maq.PROD_ID        = Juego.ROW_ID
LEFT  JOIN {SRC}.S_ORG_EXT      Proveedor ON Juego.VENDR_OU_ID  = Proveedor.ROW_ID
LEFT  JOIN {SRC}.S_ASSET        Isla      ON Maq.PAR_ASSET_ID   = Isla.ROW_ID
WHERE UPPER(Juego.BODY_STYLE_CD) IN (
    'SLOT', 'MULTIPUESTO', 'GAMING LINK', 'COMMUNITY GAMING', 'BONUS BANK'
)
  AND LTRIM(RTRIM(MaqX.ATTRIB_38)) IS NOT NULL
  AND TRIM(MaqX.ATTRIB_38) <> ''
  AND UPPER(TRIM(MaqX.ATTRIB_38)) <> 'S/N'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Cleanup and dedup

# COMMAND ----------

# Dedup 1: by src_change_id (Siebel PK, always unique)
df_hist_raw = df_hist_raw.dropDuplicates(["src_change_id"])

# Dedup 2: collapse identical business data on same day (Siebel bug)
dedup_cols = [
    "id_slot", "start_date", "hall_id", "manufacturer", "theme", "game_type",
    "bank_id", "denomination", "theoretical_hold", "progressive", "machine_cabinet",
    "commercial_line", "movement_type",
]
w_dedup = Window.partitionBy(*dedup_cols).orderBy("src_change_id")
df_hist_raw = (
    df_hist_raw
    .withColumn("_rn", F.row_number().over(w_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# Dedup current: if slot_id duplicated, keep ACTIVO (1 known case: 1928556)
w_dedup_current = Window.partitionBy("id_slot").orderBy(
    F.when(F.col("status") == "ACTIVO", 0).otherwise(1),
)
df_current_raw = (
    df_current_raw
    .withColumn("_rn", F.row_number().over(w_dedup_current))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Capture MAX(start_date) for checkpoint

# COMMAND ----------

max_start_date = df_hist_raw.agg(F.max("start_date")).first()[0]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. TABLE 1 — dim_slot_machine_hist_arg
# MAGIC
# MAGIC Full timeline per machine. Each row = one configuration period.
# MAGIC
# MAGIC **PK = (id_slot, start_date, num_seq)**
# MAGIC
# MAGIC **Incremental:** merges new records with existing `is_current=TRUE` records
# MAGIC so that `LEAD()` calculates `end_date` correctly across the full timeline.

# COMMAND ----------

# In incremental mode: read existing current records to recalculate end_date
HIST_FULL = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{HIST_TABLE}"

if context.task.write_mode == "incremental" and spark.catalog.tableExists(HIST_FULL):
    slots_nuevos = df_hist_raw.select("id_slot").distinct()
    df_vigentes = (
        spark.table(HIST_FULL)
        .filter(F.col("is_current") == True)
        .join(slots_nuevos, on="id_slot", how="inner")
        # Select only columns that exist in df_hist_raw
        .select(
            F.col("src_change_id"),
            F.col("cod_country"),
            F.col("id_slot"),
            F.col("operation_id"),
            F.col("hall_id"),
            F.col("hall_name"),
            F.col("manufacturer"),
            F.col("theme"),
            F.col("game_type"),
            F.col("bank_id"),
            F.col("denomination"),
            F.col("theoretical_hold"),
            F.col("progressive"),
            F.col("commercial_line"),
            F.col("progressive_id"),
            F.col("machine_cabinet"),
            F.col("manufacture_year"),
            F.col("start_date"),
            F.col("movement_type"),
            F.col("state_detail"),
        )
    )
    df_for_timeline = df_hist_raw.unionByName(df_vigentes)
    df_for_timeline = df_for_timeline.dropDuplicates(["src_change_id"])
else:
    df_for_timeline = df_hist_raw

# Calculate num_seq and end_date
w_seq = Window.partitionBy("id_slot", "start_date").orderBy("src_change_id")
w_timeline = Window.partitionBy("id_slot").orderBy(
    F.col("start_date").asc_nulls_last(),
    F.col("src_change_id").asc_nulls_last(),
)

df_hist = (
    df_for_timeline
    .withColumn("num_seq", F.row_number().over(w_seq))
    .withColumn("_next_start", F.lead("start_date").over(w_timeline))
    .withColumn("end_date", F.when(
        F.col("_next_start").isNull(), F.lit(None)
    ).otherwise(F.greatest(F.col("start_date"), F.date_sub(F.col("_next_start"), 1))))
    .drop("_next_start")
    .withColumn("is_current", F.col("end_date").isNull())
    .withColumn("status", F.when(
        F.col("end_date").isNull(), F.col("state_detail")
    ).otherwise(F.lit("INACTIVO")))
    .withColumn("hash_slot", F.sha2(F.concat_ws("||",
        F.col("id_slot"),
        F.coalesce(F.col("start_date").cast("string"), F.lit("NULL")),
        F.coalesce(F.col("end_date").cast("string"), F.lit("NULL")),
    ), 256))
    .withColumn("hash_code", F.sha2(F.concat_ws("||",
        *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in [
            "id_slot", "hall_id", "operation_id", "manufacturer", "theme",
            "game_type", "bank_id", "denomination", "theoretical_hold",
            "progressive", "machine_cabinet", "status", "start_date", "end_date",
        ]]
    ), 256))
    .withColumn("insert_datetime", F.current_timestamp())
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
)

hist_columns = [
    "id_slot", "start_date", "num_seq",
    "cod_country", "src_change_id", "operation_id",
    "hall_id", "hall_name",
    "end_date", "is_current",
    "status", "state_detail", "movement_type",
    "manufacturer", "theme", "game_type", "bank_id",
    "denomination", "theoretical_hold", "progressive",
    "commercial_line", "progressive_id", "machine_cabinet", "manufacture_year",
    "hash_slot", "hash_code", "insert_datetime",
    "_ingestion_timestamp", "_ingestion_date",
]

df_hist = df_hist.select(hist_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.1 Compute date sources (used by reconciliation and current snapshot)

# COMMAND ----------

df_last_anterior = (
    df_hist_raw
    .groupBy("id_slot")
    .agg(F.max("start_date").alias("start_date_anterior"))
)

df_last_actual = spark.sql(f"""
    SELECT
        UPPER(LTRIM(RTRIM(Audit.X_ATTRIB_38))) AS id_slot,
        MAX(CAST(Tra.EXP_CLOSE_DT AS DATE))    AS start_date_actual
    FROM       {SRC}.CX_ASSET_AUDIT Audit
    LEFT  JOIN {SRC}.S_SRV_REQ      Tra   ON Audit.X_ATTRIB_139 = Tra.ROW_ID
    INNER JOIN {SRC}.S_PROD_INT     J     ON Audit.PROD_ID      = J.ROW_ID
    WHERE Audit.STATUS_CD = 'Actual'
      AND Tra.SR_STAT_ID  = 'Cerrado'
      AND UPPER(J.BODY_STYLE_CD) IN ('SLOT','MULTIPUESTO','GAMING LINK','COMMUNITY GAMING','BONUS BANK')
      AND LTRIM(RTRIM(Audit.X_ATTRIB_38)) IS NOT NULL
    GROUP BY UPPER(LTRIM(RTRIM(Audit.X_ATTRIB_38)))
""")

df_dates_asset = spark.sql(f"""
    SELECT
        UPPER(LTRIM(RTRIM(MaqX.ATTRIB_38))) AS id_slot,
        MAX(CAST(Maq.INSTALL_DT AS DATE))    AS install_date,
        MAX(CAST(Maq.CREATED AS DATE))        AS created_date
    FROM       {SRC}.S_ASSET   Maq
    LEFT  JOIN {SRC}.S_ASSET_X MaqX ON Maq.ROW_ID = MaqX.ROW_ID
    WHERE LTRIM(RTRIM(MaqX.ATTRIB_38)) IS NOT NULL
    GROUP BY UPPER(LTRIM(RTRIM(MaqX.ATTRIB_38)))
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 Reconciliation: drop open periods, detect config changes
# MAGIC
# MAGIC Hist stores only closed periods (`end_date IS NOT NULL`).
# MAGIC The last record per slot (no next audit) is dropped — current state
# MAGIC lives in `dim_slot_machine_arg`. Slots where the dropped config differs
# MAGIC from `S_ASSET` are flagged so `start_date_anterior` is skipped in the snapshot.

# COMMAND ----------

df_hist_open = df_hist.filter(F.col("end_date").isNull())
df_hist = df_hist.filter(F.col("end_date").isNotNull())

# Detect reconciled slots: config in last hist record differs from S_ASSET
_current_compare = df_current_raw.select(
    F.col("id_slot").alias("_c_id_slot"),
    F.col("theme").alias("_c_theme"),
    F.col("manufacturer").alias("_c_manufacturer"),
    F.col("hall_id").alias("_c_hall_id"),
)

df_reconciled_slots = (
    df_hist_open
    .join(_current_compare, F.col("id_slot") == F.col("_c_id_slot"), "inner")
    .filter(
        (F.coalesce(F.col("theme"), F.lit("")) != F.coalesce(F.col("_c_theme"), F.lit(""))) |
        (F.coalesce(F.col("manufacturer"), F.lit("")) != F.coalesce(F.col("_c_manufacturer"), F.lit(""))) |
        (F.coalesce(F.col("hall_id"), F.lit("")) != F.coalesce(F.col("_c_hall_id"), F.lit("")))
    )
    .select("id_slot")
    .distinct()
)

print(f"  Open records dropped: {df_hist_open.count():,}")
print(f"  Reconciled (config changed vs S_ASSET): {df_reconciled_slots.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 Write dim_slot_machine_hist_arg

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=HIST_TABLE,
    schema=df_hist.schema,
    schema_evolution=True,
)

if context.task.write_mode == "incremental":
    upsert_to_table(
        spark=spark,
        df=df_hist,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=HIST_TABLE,
        primary_keys=["id_slot", "start_date", "num_seq"],
        exclude_update_columns=["insert_datetime"],
    )
elif context.task.write_mode == "reprocess":
    overwrite_where_table(
        spark=spark,
        df=df_hist,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=HIST_TABLE,
        delete_condition=context.task.reprocess_condition,
    )
elif context.task.write_mode == "full":
    overwrite_table(
        df=df_hist,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=HIST_TABLE,
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. TABLE 2 — dim_slot_machine_arg
# MAGIC
# MAGIC Current snapshot: 1 row per machine. **Always overwrite.**
# MAGIC
# MAGIC **PK = id_slot**
# MAGIC
# MAGIC `start_date` = COALESCE of:
# MAGIC 1. MAX(EXP_CLOSE_DT) from audits `STATUS_CD='Anterior'`
# MAGIC 2. MAX(EXP_CLOSE_DT) from audits `STATUS_CD='Actual'` (includes Alta)
# MAGIC 3. INSTALL_DT from S_ASSET
# MAGIC 4. CREATED from S_ASSET (only if status <> ACTIVO)

# COMMAND ----------

df_current = (
    df_current_raw
    .join(df_last_anterior, on="id_slot", how="left")
    .join(df_last_actual, on="id_slot", how="left")
    .join(df_dates_asset, on="id_slot", how="left")
    .join(
        df_reconciled_slots.withColumnRenamed("id_slot", "_recon_slot"),
        F.col("id_slot") == F.col("_recon_slot"),
        "left",
    )
    .withColumn("start_date", F.coalesce(
        # For reconciled slots (config changed vs S_ASSET), skip start_date_anterior
        # as it reflects the previous config, not the current one
        F.when(F.col("_recon_slot").isNull(), F.col("start_date_anterior")),
        F.col("start_date_actual"),
        F.col("install_date"),
        F.when(F.col("status") != "ACTIVO", F.col("created_date")),
    ))
    .drop("_recon_slot")
    .withColumn("hash_code", F.sha2(F.concat_ws("||",
        *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in [
            "id_slot", "hall_id", "operation_id", "manufacturer", "theme",
            "game_type", "bank_id", "denomination", "theoretical_hold",
            "progressive", "machine_cabinet", "status",
        ]]
    ), 256))
    .withColumn("insert_datetime", F.current_timestamp())
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
)

current_columns = [
    "id_slot",
    "cod_country", "operation_id",
    "hall_id", "hall_name",
    "start_date",
    "status", "status_original",
    "manufacturer", "theme", "game_type", "bank_id",
    "denomination", "theoretical_hold", "progressive",
    "commercial_line", "progressive_id", "machine_cabinet", "manufacture_year",
    "hash_code", "insert_datetime",
    "_ingestion_timestamp", "_ingestion_date",
]

df_current = df_current.select(current_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 9.1 Write dim_slot_machine_arg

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
# MAGIC ## 10. Checkpoint

# COMMAND ----------

if (
    context.task.write_mode == "incremental"
    and context.task.checkpoint_key
    and context.task.checkpoint_type
    and max_start_date is not None
):
    upsert_checkpoint(
        spark=spark,
        checkpoint_catalog_name=context.checkpoint_catalog_name,
        checkpoint_schema_name=context.checkpoint_schema_name,
        checkpoint_table_name=context.checkpoint_table_name,
        checkpoint=Checkpoint(
            target_catalog_name=TARGET_CATALOG,
            target_schema_name=TARGET_SCHEMA,
            target_table_name=HIST_TABLE,
            checkpoint_key=context.task.checkpoint_key,
            checkpoint_value=str(max_start_date),
            checkpoint_type=context.task.checkpoint_type,
        ),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Summary

# COMMAND ----------

hist_count = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{HIST_TABLE}").count()
curr_count = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{CURRENT_TABLE}").count()

activos = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{CURRENT_TABLE}").filter(
    F.col("status") == "ACTIVO"
).count()

print(f"dim_slot_machine_hist_arg: {hist_count:,} rows")
print(f"dim_slot_machine_arg: {curr_count:,} rows ({activos:,} ACTIVO)")
print(f"Checkpoint: {max_start_date}")
