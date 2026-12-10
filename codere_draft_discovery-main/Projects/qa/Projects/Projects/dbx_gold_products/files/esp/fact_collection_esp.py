# Databricks notebook source
# MAGIC %md
# MAGIC # fct_collection_esp - Recaudación por Slot
# MAGIC
# MAGIC **Query original:** `informe9_recaudacion` &nbsp;|&nbsp; **Tabla Gold:** `fact_collection_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe extrae información detallada de recaudación de slots tipo B,
# MAGIC incluyendo diferencias de contador, ajustes, reparto y gestión de efectivo.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.fct_ingreso`
# MAGIC - `dv_silver_staging.ibm.dim_punto_de_venta`
# MAGIC - `dv_silver_staging.ibm.dim_equipamiento`
# MAGIC - `dv_silver_staging.ibm.dim_ubicacion`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.fact_collection_esp`

# COMMAND ----------

import pyspark.sql.functions as F
from datetime import datetime

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# Parámetros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
dbutils.widgets.text("FECHA_INICIO", "2023-01-01")
dbutils.widgets.text("FECHA_FIN", "")  # Si vacío, usa fecha actual

ENV = dbutils.widgets.get("ENV")
FECHA_INICIO = dbutils.widgets.get("FECHA_INICIO")
FECHA_FIN_PARAM = dbutils.widgets.get("FECHA_FIN")

# Si FECHA_FIN está vacía, usar fecha actual
if not FECHA_FIN_PARAM or FECHA_FIN_PARAM.strip() == "":
    from datetime import datetime
    FECHA_FIN = datetime.now().strftime("%Y-%m-%d")
    print(f"⚠️ FECHA_FIN no especificada, usando fecha actual: {FECHA_FIN}")
else:
    FECHA_FIN = FECHA_FIN_PARAM

# Parámetros del informe
CANALES = ['HOSTELERIA', 'HOTELES', 'OTROS']
SOCIEDADES_EXCLUIDAS = [169, 297, 300]

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_collection_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")
print(f"Fechas: {FECHA_INICIO} a {FECHA_FIN}")
print(f"Sociedades Excluidas: {SOCIEDADES_EXCLUIDAS}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 9 Recaudación ...")
try:
    query_completa = f"""
    SELECT * FROM (
        SELECT DISTINCT
            'España' AS country,
            a.id_maquina AS slot_id,
            a.id_local AS hall_id,
            B.nombre_local AS hall_name,
            B.tipo_local AS hall_type,
            c.jerarquia_productos_subgrupo AS slot_type,
            LAG(a.fecha_recaudacion) OVER (PARTITION BY a.id_maquina, a.id_local ORDER BY a.fecha_recaudacion) AS collection_start_date,
            a.fecha_recaudacion AS collection_end_date,
            LAG(a.fecha_caja) OVER (PARTITION BY a.id_maquina, a.id_local ORDER BY a.fecha_caja) AS cash_start_date,
            a.fecha_caja AS cash_end_date,
            a.dias_transcurridos AS days_between_collections,
            a.neto_eo_liquidacion AS net_operator,
            a.neto_local_liquidacion AS net_partner,
            a.neto_eo_liquidacion + a.neto_local_liquidacion AS gross_revenue,
            a.recaudacion_teorica AS theoretical_revenue,
            a.recaudacion_contadores AS counter_revenue,
            a.diferencias_contador AS counter_revenue_diff,
            a.diferencias_justificadas_sat AS sat_justified_diff,
            a.pasos_sat AS sat_steps_diff,
            a.diferencias_no_justificadas AS unjustified_diff,
            a.diferencias_monedas_falsas AS counterfeit_coins_diff,
            a.diferencias_robo AS theft_diff,
            a.diferencias_redondeo_acumuladas AS accumulated_rounding_diff,
            a.diferencias_redondeo_antes_reparto AS rounding_diff_before_split,
            a.diferencias_redondeo_despues_reparto AS rounding_diff_after_split,
            a.tipo_gasto AS expense_type,
            a.detraccion_tasa AS tax_deduction,
            a.cantidad_fija AS fixed_amount,
            a.incrementoentrada AS input_increment,
            a.incrementosalida AS output_increment,
            c.precio_partida AS slot_game_price,
            a.carga_recaudacion AS collection_adjustment,
            a.ajuste_bote_local AS partner_pot_adjustment,
            a.modulo_iva AS vat_flat_rate,
            a.ajuste_cantidad AS amount_adjustment,
            a.ajustes_hueco AS licensee_adjustment,
            a.ajustes_antes_reparto AS adjustments_before_split,
            a.ajustes_local AS partner_adjustment,
            a.ajustes_eo AS operator_adjustments,
            a.ajustes_despues_reparto_local AS partner_adjustment_after_split,
            a.ajustes_despues_reparto_eo AS operator_adjustments_after_split,
            a.porcentaje_reparto_local AS revenue_share_pcte
        FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.fct_ingreso AS a
        LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_punto_de_venta AS B
            ON a.id_local = B.id_local
        LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_equipamiento AS c
            ON a.id_maquina = c.id_maquina
        LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_ubicacion AS ubi
            ON B.id_local = ubi.id_local
            AND c.id_maquina = ubi.id_maquina
            AND a.fecha_caja > ubi.fecha_instalacion 
            AND (ubi.fecha_retirada >= a.fecha_caja OR ubi.fecha_retirada IS NULL)
        WHERE CAST(a.fecha_caja AS DATE) >= '2022-08-01'
            AND (B.canal_de_negocio IN ('HOSTELERIA', 'OTROS', 'HOTELES'))
            AND c.tipo_maquina = 'B'
            AND a.id_maquina <> 0
            AND c.id_sociedad_facturacion NOT IN (169, 297, 300)
    ) AS XX
    WHERE cash_end_date >= '{FECHA_INICIO}'
        AND cash_end_date < '{FECHA_FIN}'
    """
    
    df_final = spark.sql(query_completa)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

# COMMAND ----------

# Calcular estadísticas
total_registros = df_final.count()
total_halls = df_final.select('hall_id').distinct().count()
total_slots = df_final.select('slot_id').distinct().count()

print("\n" + "=" * 60)
print("RESULTADO FINAL - INFORME 9 RECAUDACIÓN")
print("=" * 60)
print(f"Total de registros: {total_registros:,}")
print(f"Halls únicos: {total_halls:,}")
print(f"Slots únicos: {total_slots:,}")
print("=" * 60)

# Resumen por tipo de local
print("\n📊 Distribución por Tipo de Local:")
df_final.groupBy("hall_type").count().orderBy("hall_type").display()

# Mostrar muestra de datos
print("\n📋 Muestra de datos finales:")
df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_final.schema,
)

print(f"Tabla destino verificada: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write - Full Load (Overwrite)

# COMMAND ----------

print(f"Escribiendo en destino (overwrite): {target_full}")

result = overwrite_table(
    df=df_final,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    writer_options={"overwriteSchema": "true"}
)

print(f"✅ {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación Final

# COMMAND ----------

print("🔍 Validando datos guardados...")
print("-" * 60)

# Leer tabla guardada
df_validacion = spark.table(target_full)

# Mostrar información de la tabla
print(f"Total registros en tabla: {df_validacion.count():,}")
print(f"Columnas: {len(df_validacion.columns)}")
print("\nEsquema de la tabla:")
df_validacion.printSchema()

print("\n✅ Proceso completado exitosamente")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "country":                        "Country the record belongs to",
    "slot_id":                        "Machine ID in SICCOD",
    "hall_id":                        "Local ID in SICCOD",
    "hall_name":                      "Name of the local",
    "hall_type":                      "Type of local (Bar, restaurant, hotel, etc.)",
    "slot_type":                      "Product subgroup hierarchy based on the Siebel model",
    "collection_start_date":          "Previous collection date (start of collection period)",
    "collection_end_date":            "Current collection date (end of collection period)",
    "cash_start_date":                "Previous cash date (start of cash period)",
    "cash_end_date":                  "Current cash date (end of cash period)",
    "days_between_collections":       "Number of days elapsed between the previous and current collection",
    "net_operator":                   "Net settlement corresponding to the operating company",
    "net_partner":                    "Net settlement corresponding to the local",
    "gross_revenue":                  "Gross revenue: sum of operator net and partner net",
    "theoretical_revenue":            "Calculated theoretical revenue",
    "counter_revenue":                "Revenue calculated from the machine counters",
    "counter_revenue_diff":           "Difference between gross revenue and counter revenue",
    "sat_justified_diff":             "Counter differences justified by the SAT",
    "sat_steps_diff":                 "Difference steps managed by the SAT",
    "unjustified_diff":               "Unjustified counter differences",
    "counterfeit_coins_diff":         "Counter differences attributed to counterfeit coins",
    "theft_diff":                     "Counter differences attributed to theft",
    "accumulated_rounding_diff":      "Accumulated rounding differences",
    "rounding_diff_before_split":     "Rounding differences before the split",
    "rounding_diff_after_split":      "Rounding differences after the split",
    "expense_type":                   "Expense type: Fixed Amount, Tax Deduction, Not Applicable",
    "tax_deduction":                  "Tax deduction applied",
    "fixed_amount":                   "Fixed amount applied in the settlement",
    "input_increment":                "Increment in inputs compared to the previous period",
    "output_increment":               "Increment in outputs compared to the previous period",
    "slot_game_price":                "Price per game of the machine in SICCOD",
    "collection_adjustment":          "Collection adjustment. In external sources captures negative machine collections to avoid impacting net amounts",
    "partner_pot_adjustment":         "Local jackpot adjustment",
    "vat_flat_rate":                  "VAT flat rate module applied",
    "amount_adjustment":              "Amount adjustment applied",
    "licensee_adjustment":            "Adjustments associated with the machine slot position",
    "adjustments_before_split":       "Adjustments applied before the split",
    "partner_adjustment":             "Adjustments corresponding to the local",
    "operator_adjustments":           "Adjustments corresponding to the operating company",
    "partner_adjustment_after_split": "Adjustments applied to the local after the split",
    "operator_adjustments_after_split": "Adjustments applied to the operating company after the split",
    "revenue_share_pcte":             "Net revenue share percentage corresponding to the local",
    "update_date":                    "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
