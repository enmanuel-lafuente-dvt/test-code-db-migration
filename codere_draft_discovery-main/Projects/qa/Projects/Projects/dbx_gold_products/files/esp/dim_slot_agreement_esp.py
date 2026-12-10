# Databricks notebook source
# MAGIC %md
# MAGIC # fct_revenue_share_esp - Revenue Share y Contratos
# MAGIC
# MAGIC **Query original:** `informe7.B` &nbsp;|&nbsp; **Tabla Gold:** `dim_slot_agreement_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe extrae información de acuerdos comerciales, revenue share y contratos
# MAGIC para slots tipo B instalados en locales de hostelería, hoteles y otros.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.dim_punto_de_venta`
# MAGIC - `dv_silver_staging.ibm.dim_ubicacion`
# MAGIC - `dv_silver_staging.ibm.dim_equipamiento`
# MAGIC - `dv_silver_staging.ibm.dim_titular_facturacion`
# MAGIC - `dv_silver_staging.ibm.negociacion_porcentaje_reparto_local`
# MAGIC - `dv_silver_staging.ibm.negociacion_derecho_oficial`
# MAGIC - `dv_silver_staging.ibm.negociacion_version`
# MAGIC - `dv_silver_staging.ibm.dim_delegacion_disuelta`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.dim_slot_agreement_esp`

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
ENV = dbutils.widgets.get("ENV")

# Parámetros del informe
FECHA_CORTE_HISTORICO = "2022-12-31"
CANALES = ['HOSTELERIA', 'HOTELES', 'OTROS']

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_slot_agreement_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")
print(f"Fecha Corte Histórico: {FECHA_CORTE_HISTORICO}")
print(f"Canales: {', '.join(CANALES)}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 7 ...")
try:
    query_completa = f"""
    SELECT DISTINCT
        'España' AS country,
        pdv.id_local AS partner_id,
        eq.id_maquina AS slot_id,
        pdv.latitud_gps AS latitude,
        pdv.longitud_gps AS longitude,
        ver.tipo AS agreement_type,
        rc.porcentaje_reparto AS revenue_share_pcte,
        CAST(NULL AS STRING) AS service_cost,
        CAST(NULL AS STRING) AS investment_amount,
        rc.inicio AS agreement_start_date,
        rc.final_2 AS agreement_end_date,
        ubi.id_hueco AS licensee
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_punto_de_venta pdv
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_ubicacion ubi
        ON pdv.id_local = ubi.id_local
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_equipamiento eq
        ON ubi.id_maquina = eq.id_maquina
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_titular_facturacion tf
        ON pdv.id_local = tf.id_local
    LEFT JOIN (
        SELECT *,
            SUBSTRING(porcentaje_reparto, 1, 2) AS pr,
            CASE
                WHEN YEAR(fin) = 2200 THEN fin - INTERVAL 180 YEAR
                WHEN YEAR(fin) = 5017 THEN fin - INTERVAL 3000 YEAR
                WHEN YEAR(fin) = 2924 THEN fin - INTERVAL 900 YEAR
                WHEN YEAR(fin) = 7201 THEN fin - INTERVAL 5180 YEAR
                WHEN YEAR(fin) = 2203 THEN fin - INTERVAL 180 YEAR
                WHEN YEAR(fin) = 2202 THEN fin - INTERVAL 180 YEAR
                ELSE fin
            END AS final_2
        FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_porcentaje_reparto_local
        WHERE porcentaje_reparto <> '0'
            AND porcentaje_reparto IS NOT NULL
            AND prrplcid NOT IN (
                SELECT prrplcid
                FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_porcentaje_reparto_local
                WHERE situacion = 'Inactivo' AND fin IS NULL
            )
    ) rc
        ON pdv.id_local = rc.id_local
        AND rc.inicio <= ubi.fecha_instalacion
        AND (
            COALESCE(TRY_CAST(rc.final_2 AS DATE), TO_DATE('2099-01-01')) >= COALESCE(ubi.fecha_retirada, TO_DATE('2099-01-01'))
            OR rc.final_2 IS NULL
        )
        AND rc.id_hueco = ubi.id_hueco
    LEFT JOIN (
        SELECT do.*
        FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_derecho_oficial do
        RIGHT JOIN (
            SELECT locid, MAX(inicio) AS maxi
            FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_derecho_oficial
            GROUP BY locid
        ) ma ON do.locid = ma.locid AND do.inicio = ma.maxi
    ) cc
        ON pdv.id_local = cc.locid
        AND ubi.fecha_instalacion > cc.inicio
        AND (
            COALESCE(TRY_CAST(cc.fin AS DATE), TO_DATE('2099-01-01')) >= COALESCE(ubi.fecha_retirada, TO_DATE('2099-01-01'))
            OR cc.fin IS NULL
        )
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_version ver
        ON cc.negid = ver.id_version
    WHERE eq.tipo_maquina = 'B'
        AND pdv.id_local <> 0
        AND (ubi.fecha_retirada IS NULL OR ubi.fecha_retirada > '{FECHA_CORTE_HISTORICO}')
        AND pdv.canal_de_negocio IN ('HOSTELERIA', 'HOTELES', 'OTROS')
        AND pdv.id_delegacion NOT IN (
            SELECT id_delegacion
            FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_delegacion_disuelta
        )
    ORDER BY partner_id, slot_id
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
total_partners = df_final.select('partner_id').distinct().count()
total_slots = df_final.select('slot_id').distinct().count()

print("\n" + "=" * 60)
print("RESULTADO FINAL - INFORME 7")
print("=" * 60)
print(f"Total de registros: {total_registros:,}")
print(f"Partners únicos: {total_partners:,}")
print(f"Slots únicos: {total_slots:,}")
print("=" * 60)

# Resumen por tipo de acuerdo
print("\n📊 Distribución por Tipo de Acuerdo:")
df_final.groupBy("agreement_type").count().orderBy("agreement_type").display()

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
    "country":               "Country the record belongs to",
    "partner_id":            "Local ID in SICCOD",
    "slot_id":               "Machine ID in SICCOD",
    "latitude":              "GPS latitude of the point of sale",
    "longitude":             "GPS longitude of the point of sale",
    "agreement_type":        "Type of commercial agreement for the negotiation",
    "revenue_share_pcte":    "Net revenue share percentage corresponding to the local",
    "service_cost":          "Cost to serve (not applicable for Spain)",
    "investment_amount":     "Codere investment associated with the contract (not applicable for Spain)",
    "agreement_start_date": "Start date of the revenue share agreement",
    "agreement_end_date":   "End date of the revenue share agreement",
    "licensee":              "Unique identifier of the slot position (machine position within the local)",
    "update_date":           "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
