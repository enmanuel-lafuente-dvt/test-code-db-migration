# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `fact_promotion` — PAN
# MAGIC
# MAGIC Catálogo de promociones disponibles en Panamá, incluyendo clasificación,
# MAGIC tipo de incentivo, método de entrega y condiciones de redención.
# MAGIC
# MAGIC **Origen:** LHF — `{env}_lhf_coazdwh_space_dm_pan`
# MAGIC
# MAGIC **Destino:** `{env}_gold_client.marketing.fact_promotion`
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

print(f"[FACT_PROMOTION] DWH prefix: {DWH_PREFIX}")
print(f"[FACT_PROMOTION] Target:     {TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Lectura vía LHF

# COMMAND ----------

df = spark.sql(f"""
    SELECT
        P.Prom_nId                       AS id_promotion,
        P.Prom_sNom                      AS promotion,
        P.CategoriaClubProm_nId          AS id_club_category,
        CCp.CategoriaClubPromo_sNom      AS club_category_type,
        P.CategoriaPromo_nId             AS id_promotion_category,
        Cap.CategoriaPromo_sNom          AS promotion_category_type,
        P.SubCategoriaPromo_nId          AS id_promotion_subcategory,
        SCp.SubCategoriaPromo_sNom       AS promotion_subcategory_type,
        P.ObjetivoPromo_nId              AS id_objective,
        Obp.ObjetivoPromo_sNom           AS objective_type,
        P.Prom_dIni                      AS start_datetime,
        P.Prom_dFin                      AS end_datetime,
        P.RecurrenciaPromo_nId           AS id_recurrence,
        Rep.RecurrenciaPromo_sNom        AS recurrence_type,
        P.TipoIncentivoPromo_nId         AS id_incentive,
        TIp.TipoIncentivoPromo_sNom      AS incentive_type,
        P.MetodoEntregaPromo_nId         AS id_delivery_method,
        Mep.MetodoEntregaPromo_sNom      AS delivery_method_type,
        P.TipoRedencionPromo_nId         AS id_redemption,
        TRp.TipoRedencionPromo_sNom      AS redemption_type,
        P.Importe_Promo                  AS amount,
        Cop.CondicionPromo_sNom          AS condition,
        P.ValorCondicion_Promo           AS condition_value,
        P.VigenciaIncentivo_Promo        AS incentive_validity,
        P.VigenciaConsumo_Promo          AS incentive_consumption_validity
    FROM
        {DWH_PREFIX}.Promocion P
        LEFT JOIN {DWH_PREFIX}.CondicionPromo Cop
            ON P.CondicionProm_nId = Cop.CondicionProm_nId
        LEFT JOIN {DWH_PREFIX}.CategoriaClubPromo CCp
            ON P.CategoriaClubProm_nId = CCp.CategoriaClubProm_nId
        LEFT JOIN {DWH_PREFIX}.CategoriaPromo Cap
            ON P.CategoriaPromo_nId = Cap.CategoriaProm_nId
        LEFT JOIN {DWH_PREFIX}.MetodoEntregaPromo Mep
            ON P.MetodoEntregaPromo_nId = Mep.MetodoEntregaPromo_nId
        LEFT JOIN {DWH_PREFIX}.ObjetivoPromo Obp
            ON P.ObjetivoPromo_nId = Obp.ObjetivoPromo_nId
        LEFT JOIN {DWH_PREFIX}.RecurrenciaPromo Rep
            ON P.RecurrenciaPromo_nId = Rep.RecurrenciaPromo_nId
        LEFT JOIN {DWH_PREFIX}.SubCategoriaPromo SCp
            ON P.SubCategoriaPromo_nId = SCp.SubCategoriaPromo_nId
        LEFT JOIN {DWH_PREFIX}.TipoIncentivoPromo TIp
            ON P.TipoIncentivoPromo_nId = TIp.TipoIncentivoPromo_nId
        LEFT JOIN {DWH_PREFIX}.TipoRedencionPromo TRp
            ON P.TipoRedencionPromo_nId = TRp.TipoRedencionPromo_nId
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

        print(f"  fact_promotion actualizado ({total:,} registros)")
    else:
        print("  Sin datos — no se escribe")

finally:
    df.unpersist()
