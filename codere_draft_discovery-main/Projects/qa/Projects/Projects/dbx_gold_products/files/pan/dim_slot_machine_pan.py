# Databricks notebook source
# MAGIC %md
# MAGIC # Proceso Incremental — Maestro de Máquinas Auditadas - PANAMÁ
# MAGIC
# MAGIC Carga incremental e idempotente del maestro de máquinas auditadas desde
# MAGIC **Siebel (CX_ASSET_AUDIT)** hacia la capa **Enrich Products** en Databricks Delta.
# MAGIC
# MAGIC - Lee solo los registros nuevos o actualizados (`LAST_UPD`) desde el último checkpoint.
# MAGIC - Reconstruye el histórico y estado actual de las máquinas.
# MAGIC - Realiza un MERGE idempotente por `audit_row_id` (hist) y `source_row_id` (actual).
# MAGIC - Actualiza el checkpoint al finalizar.
# MAGIC
# MAGIC **Tabla destino:** `{target_catalog}.{target_schema}.dim_slot_machine_pan`
# MAGIC **Histórico:**     `{target_catalog}.{target_schema}.dim_slot_machine_hist_pan`
# MAGIC **Clave incremental:** `CX_ASSET_AUDIT.LAST_UPD`
# MAGIC **Modo:** Incremental (framework checkpoint)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import ensure_table
from dbx_library.checkpoints import ensure_checkpoint_table, read_checkpoint, upsert_checkpoint, Checkpoint
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

spark   = get_spark()
dbutils = get_dbutils(spark=spark)

init_framework()
context = ctx_context.get()

# Source: Silver Siebel PAN (CX_ASSET_AUDIT + tablas relacionadas en el mismo schema)
# El YAML pasa: catalog_name=dv_silver_siebel, schema_name=psieappan, table_name=CX_ASSET_AUDIT
source_schema = f"{context.task.source.catalog_name}.{context.task.source.schema_name}."

# Target: enrch_products.slots.dim_slot_machine_pan
target_catalog   = context.target_catalog_name
target_schema    = context.task.target_schema_name
target_table     = context.task.target_table_name
target           = f"{target_catalog}.{target_schema}.{target_table}"

# Tabla histórica (sibling del target, mismo catalog y schema)
target_hst_table = "dim_slot_machine_hist_pan"
target_hst       = f"{target_catalog}.{target_schema}.{target_hst_table}"

print("=" * 65)
print("  dim_slot_machine_pan")
print("=" * 65)
print(f"  ENV          : {context.job.env}")
print(f"  Source       : {source_schema}")
print(f"  Target       : {target}")
print(f"  Target hist  : {target_hst}")
print(f"  Checkpoint   : {context.checkpoint_catalog_name}.{context.checkpoint_schema_name}.{context.checkpoint_table_name}")
print("=" * 65)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checkpoint — leer último valor procesado

# COMMAND ----------

ensure_checkpoint_table(
    spark,
    context.checkpoint_catalog_name,
    context.checkpoint_schema_name,
    context.checkpoint_table_name,
)

checkpoint = read_checkpoint(
    spark,
    target_catalog_name=target_catalog,
    target_schema_name=target_schema,
    target_table_name=target_table,
    checkpoint_catalog_name=context.checkpoint_catalog_name,
    checkpoint_schema_name=context.checkpoint_schema_name,
    checkpoint_table_name=context.checkpoint_table_name,
)

match context.task.write_mode:
    case "incremental":
        last_ts = checkpoint.checkpoint_value if checkpoint else None
        incremental_filter = (
            f"AND cast(Audit.LAST_UPD as date) >= cast('{last_ts}' as date)"
            if last_ts else ""
        )
        print(f"Modo incremental — último checkpoint: {last_ts or 'Sin checkpoint previo — carga completa'}")
    case "full":
        incremental_filter = ""
        print("Modo full — carga completa sin filtro de fecha")
    case "reprocess":
        if not context.task.reprocess_condition:
            raise ValueError("write_mode='reprocess' requiere reprocess_condition")
        incremental_filter = f"AND {context.task.reprocess_condition}"
        print(f"Modo reprocess — filtro: {context.task.reprocess_condition}")
    case _:
        raise ValueError(f"write_mode no soportado: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Vista temporal del histórico auditado

# COMMAND ----------

try:
    print("INICIO: Inicio proceso dim_slot_machine_pan")

    query_hist = f"""
    CREATE OR REPLACE TEMP VIEW MaestroMaquinasHistorico AS
    SELECT
        Audit.ROW_ID                                        AS audit_row_id,
        'PAN'                                               AS cod_country,
        Audit.X_FECHA_CAMBIO                                AS status_date,
        Audit.X_ATTRIB_38                                   AS src_slot_id,
        SalaAuditExt.ATTRIB_66                              AS src_hall_id,
        Audit.OWNER_ACCNT_NAME                              AS name,
        ProveedorAudit.NAME                                 AS manufacturer,
        JuegoAudit.ALIAS_NAME                               AS theme,
        JuegoAudit.BODY_STYLE_CD                            AS typ_game,
        Audit.X_ATTRIB_134                                  AS bank_id,
        Audit.X_ATTRIB_116                                  AS position_island,
        Audit.X_ZONA                                        AS zone,
        Audit.X_CDR_VALOR_CREDITO                           AS denomination,
        CASE WHEN Audit.X_ATTRIB_136 + COALESCE(Audit.LOAD_ADDED, 0.00) > 100 THEN 100 - Audit.X_ATTRIB_136
        ELSE 100 - (Audit.X_ATTRIB_136 + COALESCE(Audit.LOAD_ADDED, 0.00)) END AS theoretical_hold,
        round(Audit.LOAD_ADDED, 4)                          AS progressive,
        Maq.STATUS_CD                                       AS status,
        Audit.SERIAL_NUM                                    AS operational_number,
        Audit.X_ATTRIB_102                                  AS commercial_line,
        Audit.X_ATTRIB_85                                   AS cabinet,
        Audit.MFGD_DT                                       AS manufacture_year,
        cast(Audit.LAST_UPD as date)                        AS date_control
    FROM {source_schema}S_ASSET Maq
    INNER JOIN {source_schema}CX_ASSET_AUDIT Audit
        ON Maq.ROW_ID = Audit.PAR_ROW_ID
    LEFT JOIN {source_schema}S_ASSET_X MaqX
        ON Maq.ROW_ID = MaqX.ROW_ID
    LEFT JOIN {source_schema}S_ORG_EXT Sala
        ON Maq.OWNER_ACCNT_ID = Sala.ROW_ID
    LEFT JOIN {source_schema}S_ORG_EXT_X SalaExt
        ON SalaExt.PAR_ROW_ID = Sala.ROW_ID
    INNER JOIN {source_schema}S_PROD_INT Juego
        ON Maq.PROD_ID = Juego.ROW_ID
    LEFT JOIN {source_schema}S_ORG_EXT Proveedor
        ON Juego.VENDR_OU_ID = Proveedor.ROW_ID
    LEFT JOIN {source_schema}S_ASSET Isla
        ON Maq.PAR_ASSET_ID = Isla.ROW_ID
    LEFT JOIN {source_schema}S_ORG_EXT SalaAudit
        ON Audit.OWNER_ACCNT_NAME = SalaAudit.NAME
    LEFT OUTER JOIN {source_schema}S_ORG_EXT_X SalaAuditExt
        ON SalaAudit.PAR_ROW_ID = SalaAuditExt.ROW_ID
    INNER JOIN {source_schema}S_PROD_INT JuegoAudit
        ON Audit.PROD_ID = JuegoAudit.ROW_ID
    LEFT OUTER JOIN {source_schema}S_ORG_EXT ProveedorAudit
        ON JuegoAudit.VENDR_OU_ID = ProveedorAudit.ROW_ID
    WHERE Audit.STATUS_CD = 'Anterior'
      AND Audit.X_ATTRIB_38 IS NOT NULL
      {incremental_filter}
    """

    spark.sql(query_hist)
    print("Vista temporal 'MaestroMaquinasHistorico' creada correctamente.")

except Exception as e:
    print(f"Error durante la carga del histórico: {e}")
    raise e

# COMMAND ----------

df_hist = spark.table("MaestroMaquinasHistorico")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones históricas (hashes, metadatos)

# COMMAND ----------

df_hist = (
    df_hist
    .withColumn("hash_slot", F.sha2(F.concat_ws("||", "src_slot_id", "status", "date_control"), 256))
    .withColumn("hash_code", F.sha2(F.concat_ws("||", *df_hist.columns), 256))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
)

df_hist = df_hist.dropDuplicates(["src_slot_id", "src_hall_id", "status_date"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE histórico por audit_row_id

# COMMAND ----------

print("Ejecutando MERGE histórico por audit_row_id (idempotente)...")

try:
    ensure_table(
        spark,
        catalog_name=target_catalog,
        schema_name=target_schema,
        table_name=target_hst_table,
        schema=df_hist.schema,
        schema_evolution=True,
    )

    delta_hst = DeltaTable.forName(spark, target_hst)

    (
        delta_hst.alias("t")
        .merge(df_hist.alias("s"), "t.audit_row_id = s.audit_row_id")
        .whenMatchedUpdate(condition="t.hash_code <> s.hash_code", set={
            "audit_row_id":       "s.audit_row_id",
            "cod_country":        "s.cod_country",
            "status_date":        "s.status_date",
            "src_slot_id":        "s.src_slot_id",
            "src_hall_id":        "s.src_hall_id",
            "name":               "s.name",
            "manufacturer":       "s.manufacturer",
            "theme":              "s.theme",
            "typ_game":           "s.typ_game",
            "bank_id":            "s.bank_id",
            "position_island":    "s.position_island",
            "zone":               "s.zone",
            "denomination":       "s.denomination",
            "theoretical_hold":   "s.theoretical_hold",
            "progressive":        "s.progressive",
            "status":             "s.status",
            "operational_number": "s.operational_number",
            "commercial_line":    "s.commercial_line",
            "cabinet":            "s.cabinet",
            "manufacture_year":   "s.manufacture_year",
            "date_control":       "s.date_control",
            "hash_slot":          "s.hash_slot",
            "hash_code":          "s.hash_code",
            "insert_date":        "current_timestamp()",
            "update_date":        "current_timestamp()",
        })
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("MERGE histórico completado correctamente.")

except Exception as e:
    print(f"Error durante el MERGE histórico: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Vista estado actual

# COMMAND ----------

query_estado = f"""
CREATE OR REPLACE TEMP VIEW MaestroMaquinasEstadoActual AS
SELECT
    Maq.ROW_ID                                                              AS machine_row_id,
    'PAN'                                                                   AS cod_country,
    MaqX.ATTRIB_38                                                          AS src_slot_id,
    SalaExt.ATTRIB_66                                                       AS src_hall_id,
    Sala.NAME                                                               AS name,
    Proveedor.NAME                                                          AS manufacturer,
    Juego.ALIAS_NAME                                                        AS theme,
    Juego.BODY_STYLE_CD                                                     AS typ_game,
    Isla.SERIAL_NUM                                                         AS bank_id,
    MaqX.X_ATTRIB_116                                                       AS position_island,
    MaqX.ATTRIB_43                                                          AS zone,
    MaqX.X_CDR_VALOR_CREDITO                                                AS denomination,
    CASE WHEN MaqX.X_ATTRIB_129 + COALESCE(Maq.LOAD_ADDED, 0.00) > 100 THEN CAST(ROUND(100 - MaqX.X_ATTRIB_129, 5) AS DOUBLE)
    ELSE CAST(ROUND(100 - (MaqX.X_ATTRIB_129 + COALESCE(Maq.LOAD_ADDED, 0.00)), 5) AS DOUBLE) END AS theoretical_hold,
    round(Maq.LOAD_ADDED, 4)                                                AS progressive,
    Maq.STATUS_CD                                                           AS status,
    Maq.SERIAL_NUM                                                          AS operational_number,
    MaqX.X_ATTRIB_102                                                       AS commercial_line,
    MaqX.X_ATTRIB_85                                                        AS cabinet,
    Maq.MFGD_DT                                                             AS manufacture_year
FROM {source_schema}S_ASSET Maq
LEFT OUTER JOIN {source_schema}S_ASSET_X MaqX
    ON Maq.ROW_ID = MaqX.ROW_ID
LEFT OUTER JOIN {source_schema}S_ORG_EXT Sala
    ON Maq.OWNER_ACCNT_ID = Sala.ROW_ID
LEFT OUTER JOIN {source_schema}S_ORG_EXT_X SalaExt
    ON SalaExt.PAR_ROW_ID = Sala.ROW_ID
INNER JOIN {source_schema}S_PROD_INT Juego
    ON Maq.PROD_ID = Juego.ROW_ID
LEFT OUTER JOIN {source_schema}S_ORG_EXT Proveedor
    ON Juego.VENDR_OU_ID = Proveedor.ROW_ID
LEFT OUTER JOIN {source_schema}S_ASSET Isla
    ON Maq.PAR_ASSET_ID = Isla.ROW_ID
WHERE MaqX.ATTRIB_38 IS NOT NULL
"""
spark.sql(query_estado)
print("Vista 'MaestroMaquinasEstadoActual' creada correctamente.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Vista combinada (histórico completo + actual)
# MAGIC
# MAGIC LEAD se calcula desde la tabla hist COMPLETA (no solo el batch)
# MAGIC para evitar perder periodos cuando el incremental no re-lee audits viejos.
# MAGIC
# MAGIC - Parte 1 (hist): LEAD sobre toda la hist → end_date - 1 → periodos cerrados
# MAGIC - Parte 2 (S_ASSET): solo para slots SIN audits en hist

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW MaestroMaquinasFinal AS

-- Parte 1: Timeline completa desde hist (LEAD sobre TODA la tabla, no solo el batch)
-- Paso 1: dedup, Paso 2: LEAD sobre el resultado deduplicado
SELECT * FROM (
    SELECT
        audit_row_id,
        CAST(NULL AS STRING)                                                                    AS machine_row_id,
        'PAN'                                                                                   AS cod_country,
        status_date,
        src_slot_id,
        src_hall_id,
        name,
        manufacturer,
        theme,
        typ_game,
        bank_id,
        denomination,
        theoretical_hold,
        progressive,
        status_date                                                                             AS start_date,
        CASE
            WHEN _next_start IS NULL THEN NULL
            WHEN _next_start = status_date THEN status_date
            ELSE DATE_SUB(_next_start, 1)
        END                                                                                     AS end_date,
        'INACTIVO'                                                                              AS status,
        'INACTIVO'                                                                              AS status_orig,
        position_island,
        zone,
        operational_number,
        commercial_line,
        cabinet,
        manufacture_year
    FROM (
        -- LEAD sobre datos ya deduplicados
        SELECT *,
            LEAD(status_date) OVER (
                PARTITION BY src_slot_id ORDER BY status_date
            ) AS _next_start
        FROM (
            -- Dedup primero
            SELECT
                audit_row_id, src_slot_id, src_hall_id, name, manufacturer, theme,
                typ_game, bank_id, denomination, theoretical_hold, progressive,
                position_island, zone, operational_number, commercial_line, cabinet,
                YEAR(manufacture_year) AS manufacture_year,
                CAST(status_date AS DATE) AS status_date,
                ROW_NUMBER() OVER (
                    PARTITION BY src_slot_id, src_hall_id, CAST(status_date AS DATE)
                    ORDER BY
                        CASE WHEN name IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN manufacturer IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN theme IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN bank_id IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN denomination IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN position_island IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN zone IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN operational_number IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN commercial_line IS NULL THEN 1 ELSE 0 END,
                        CASE WHEN cabinet IS NULL THEN 1 ELSE 0 END,
                        status_date, name, theme, denomination
                ) AS rn
            FROM {target_hst}
        ) deduped
        WHERE rn = 1
    ) with_lead
) A
WHERE end_date IS NOT NULL

UNION ALL

-- Parte 2: S_ASSET para el estado actual de TODOS los slots con audits
SELECT
    CAST(NULL AS STRING)                                                                        AS audit_row_id,
    B.machine_row_id,
    'PAN'                                                                                       AS cod_country,
    CAST(C.ultima_fecha_auditoria AS DATE)                                                      AS status_date,
    B.src_slot_id,
    B.src_hall_id,
    B.name,
    B.manufacturer,
    B.theme,
    B.typ_game,
    B.bank_id,
    B.denomination,
    B.theoretical_hold,
    B.progressive,
    CAST(C.ultima_fecha_auditoria AS DATE)                                                      AS start_date,
    NULL                                                                                        AS end_date,
    CASE WHEN UPPER(B.status) LIKE 'ACTIV%' THEN 'ACTIVO' ELSE 'INACTIVO' END                  AS status,
    UPPER(B.status)                                                                             AS status_orig,
    B.position_island,
    B.zone,
    B.operational_number,
    B.commercial_line,
    B.cabinet,
    YEAR(B.manufacture_year)                                                                    AS manufacture_year
FROM MaestroMaquinasEstadoActual B
LEFT JOIN (
    SELECT src_slot_id, CAST(MAX(status_date) AS DATE) AS ultima_fecha_auditoria
    FROM {target_hst}
    GROUP BY src_slot_id
) C ON B.src_slot_id = C.src_slot_id
""")
print("Vista 'MaestroMaquinasFinal' creada correctamente.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Transformaciones finales (hashes, metadatos)

# COMMAND ----------

df_final = spark.table("MaestroMaquinasFinal")

df_final = df_final.withColumn(
    "source_row_id",
    F.coalesce(F.col("audit_row_id"), F.col("machine_row_id"))
)

df_final = (
    df_final
    .withColumn("hash_code",   F.sha2(F.concat_ws("||", *df_final.columns), 256))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
)

final_cols = [
    "source_row_id", "audit_row_id", "machine_row_id", "cod_country",
    "src_slot_id", "src_hall_id", "name", "manufacturer", "theme", "typ_game",
    "bank_id", "denomination", "theoretical_hold", "progressive",
    "start_date", "end_date", "status", "status_orig", "status_date",
    "position_island", "zone", "operational_number", "commercial_line", "cabinet",
    "manufacture_year", "insert_date", "update_date", "hash_code",
]

df_final = df_final.select(final_cols)
df_final = df_final.dropDuplicates(["src_slot_id", "src_hall_id", "start_date"])

w_activo = Window.partitionBy("src_slot_id").orderBy(
    F.col("start_date").desc(),
    F.when(F.col("status") == "ACTIVO", 0).otherwise(1)  # ACTIVO primero en caso de empate
)
df_final = (
    df_final
    .withColumn("_rn", F.when(F.col("status") == "ACTIVO", F.row_number().over(w_activo)).otherwise(F.lit(1)))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Añadir id_slot_machine secuencial

# COMMAND ----------

if not spark.catalog.tableExists(target):
    next_id = 1
else:
    next_id = (
        spark.sql(f"SELECT COALESCE(MAX(id_slot_machine), 0) + 1 AS next_id FROM {target}")
        .collect()[0]["next_id"]
    )

print(f"Proximo id_slot_machine inicial: {next_id}")

w = Window.orderBy(F.monotonically_increasing_id())

df_final = (
    df_final
    .withColumn("id_slot_machine", F.row_number().over(w) + (next_id - 1))
    .select(
        "id_slot_machine",
        "source_row_id", "audit_row_id", "machine_row_id", "cod_country",
        "src_slot_id", "src_hall_id", "name", "manufacturer", "theme", "typ_game",
        "bank_id", "denomination", "theoretical_hold", "progressive",
        "start_date", "end_date", "status", "status_orig", "status_date",
        "position_island", "zone", "operational_number", "commercial_line", "cabinet",
        "manufacture_year", "insert_date", "update_date", "hash_code",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. MERGE por source_row_id (estado actual)

# COMMAND ----------

print("Ejecutando MERGE por source_row_id (idempotente)...")

try:
    ensure_table(
        spark,
        catalog_name=target_catalog,
        schema_name=target_schema,
        table_name=target_table,
        schema=df_final.schema,
        schema_evolution=True,
    )

    delta_target = DeltaTable.forName(spark, target)

    (
        delta_target.alias("t")
        .merge(df_final.alias("s"), "t.source_row_id = s.source_row_id")
        .whenMatchedUpdate(condition="t.hash_code <> s.hash_code", set={
            "id_slot_machine":    "s.id_slot_machine",
            "source_row_id":      "s.source_row_id",
            "audit_row_id":       "s.audit_row_id",
            "machine_row_id":     "s.machine_row_id",
            "cod_country":        "s.cod_country",
            "src_slot_id":        "s.src_slot_id",
            "src_hall_id":        "s.src_hall_id",
            "name":               "s.name",
            "manufacturer":       "s.manufacturer",
            "theme":              "s.theme",
            "typ_game":           "s.typ_game",
            "bank_id":            "s.bank_id",
            "denomination":       "s.denomination",
            "theoretical_hold":   "s.theoretical_hold",
            "progressive":        "s.progressive",
            "start_date":         "s.start_date",
            "end_date":           "s.end_date",
            "status":             "s.status",
            "status_orig":        "s.status_orig",
            "status_date":        "s.status_date",
            "position_island":    "s.position_island",
            "zone":               "s.zone",
            "operational_number": "s.operational_number",
            "commercial_line":    "s.commercial_line",
            "cabinet":            "s.cabinet",
            "manufacture_year":   "s.manufacture_year",
            "hash_code":          "s.hash_code",
            "insert_date":        "current_timestamp()",
            "update_date":        "current_timestamp()",
        })
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("MERGE actual completado correctamente.")

except Exception as e:
    print(f"Error durante el MERGE actual: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checkpoint — guardar nuevo valor

# COMMAND ----------

if context.task.write_mode == "incremental":
    new_max_ts = df_hist.agg(F.max("date_control")).collect()[0][0]
    if new_max_ts is not None:
        upsert_checkpoint(
            spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            checkpoint=Checkpoint(
                target_catalog_name=target_catalog,
                target_schema_name=target_schema,
                target_table_name=target_table,
                checkpoint_key=context.task.checkpoint_key,
                checkpoint_type=context.task.checkpoint_type,
                checkpoint_value=str(new_max_ts),
            ),
        )
        print(f"Checkpoint actualizado: {new_max_ts}")
    else:
        print("Sin datos nuevos — checkpoint sin cambios.")
else:
    print(f"Modo {context.task.write_mode} — checkpoint no modificado.")

print("OK - Proceso dim_slot_machine_pan completado correctamente")
