# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `dim_client` — PAN
# MAGIC
# MAGIC Datos maestros de cliente del programa de fidelización de Panamá.
# MAGIC
# MAGIC **Origen:** LHF — `{env}_lhf_coazdwh_space_dm_pan` + `{env}_lhf_coazdwh_space_dm_pan`
# MAGIC
# MAGIC **Destino:** `{env}_gold_client.core.dim_client`
# MAGIC
# MAGIC ---
# MAGIC ## Lógica
# MAGIC
# MAGIC 1. Lectura vía Lakehouse Federation (spark.sql)
# MAGIC 2. Columnas renombradas a nomenclatura Gold directamente en la SELECT
# MAGIC 3. Sobrescritura completa de la tabla destino (carga full)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import ensure_table
from dbx_library.writers import overwrite_table
from dbx_library.transformations import add_ingestion_date_and_timestamp_columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Inicialización del framework

# COMMAND ----------

init_framework()
context = ctx_context.get()

TARGET_TABLE = f"{context.target_catalog_name}.{context.task.target_schema_name}.{context.task.target_table_name}"

DWH_PREFIX = f"{context.env_short}_lhf_coazdwh_space_dwh_pan.dbo"
DM_PREFIX  = f"{context.env_short}_lhf_coazdwh_space_dm_pan.dwh"

print(f"[DIM_CLIENT] DWH prefix: {DWH_PREFIX}")
print(f"[DIM_CLIENT] DM  prefix: {DM_PREFIX}")
print(f"[DIM_CLIENT] Target:     {TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Lectura vía LHF

# COMMAND ----------

df = spark.sql(f"""
    SELECT DISTINCT
        s.Soc_sNumClub                           AS id_club_member,
        s.StSocSie_nId                           AS id_status,
        ss.StSocSie_sNom                         AS status_type,
        CASE WHEN s.SubSeg_nId = 1 THEN 1
             ELSE 0
        END                                      AS is_vip,
        CAST(s.Soc_dAfil AS DATE)                AS club_registration_date,
        CAST(s.FecRegistroRetail AS DATE)        AS club_registration_retail_date,
        s.NomCanalRegistroActual                 AS game_channel,
        s.LinNegFav_nId                          AS id_business_line,
        ln.LinNeg_sNom                           AS business_line_type,
        s.Nivel_nId                              AS id_club_level,
        ni.NomNivel                              AS club_level_type,
        ni.nOrder                                AS club_level_priority,
        sa.Sala_sNumSie                          AS hall_id,
        -- sa.Sala_sNom                             AS hall_name,
        s.Soc_dUltVisi                           AS last_visit_datetime
    FROM
        {DWH_PREFIX}.Socio s
        INNER JOIN (
            SELECT   Soc_sNumClub,
                     MIN(Soc_dPriVisi) AS Soc_dPriVisi
            FROM     {DWH_PREFIX}.Socio
            GROUP BY Soc_sNumClub
        ) AS U
            ON  s.Soc_sNumClub = U.Soc_sNumClub
            AND (s.Soc_dPriVisi = U.Soc_dPriVisi
                 OR (s.Soc_dPriVisi IS NULL AND U.Soc_dPriVisi IS NULL))
        LEFT JOIN {DWH_PREFIX}.Segmento AS sg
            ON s.SubSeg_nId = sg.Seg_nId
        LEFT JOIN {DWH_PREFIX}.LinNeg AS ln
            ON s.LinNegFav_nId = ln.LinNeg_nId
        LEFT JOIN {DWH_PREFIX}.StSocSie AS ss
            ON s.StSocSie_nId = ss.StSocSie_nId
        LEFT JOIN {DWH_PREFIX}.Sala AS sa
            ON s.Soc_SalaFav12SemClub_nId = sa.Sala_nId
        LEFT JOIN {DM_PREFIX}.DimNiveles AS ni
            ON s.Nivel_nId = ni.IdNivel
    WHERE
        COALESCE(s.Soc_sNumClub, '0') <> '0'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Transformaciones

# COMMAND ----------

df = add_ingestion_date_and_timestamp_columns(df)

df = df.cache()
total = df.count()
print(f"  Registros a escribir: {total:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escritura en destino

# COMMAND ----------

try:
    if total > 0:
        ensure_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            schema=df.schema,
            schema_evolution=True,
        )

        overwrite_table(
            df=df,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
        )

        print(f"  dim_client actualizado ({total:,} registros)")
    else:
        print("  Sin datos — no se escribe")

finally:
    df.unpersist()
