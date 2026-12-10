# Databricks notebook source
# MAGIC %md
# MAGIC # dim_partners_esp - Partners (Puntos de Venta) España
# MAGIC
# MAGIC **Query original:** `dataset6_locales` &nbsp;|&nbsp; **Tabla Gold:** `dim_partners_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe consolida información de los puntos de venta (partners/locales) en España,
# MAGIC incluyendo datos de ubicación, titulares, estructura de recaudación y segmentación.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - **Principal**: `dv_silver_staging.ibm.dim_punto_de_venta`
# MAGIC - **Ubicación**: `dv_silver_staging.ibm.dim_ubicacion`
# MAGIC - **Equipamiento**: `dv_silver_staging.ibm.dim_equipamiento`
# MAGIC - **Titular Facturación**: `dv_silver_staging.ibm.dim_titular_facturacion`
# MAGIC - **Interlocutores**: `dv_silver_staging.ibm.dim_interlocutor`
# MAGIC - **Cliente**: `dv_silver_staging.ibm.dim_cliente`
# MAGIC - **Estructura Recaudación**: `dv_silver_staging.ibm.dim_local_estructura_recaudacion`
# MAGIC - **Huecos**: `dv_silver_staging.ibm.dim_hueco`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.dim_partners_esp`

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

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_partners_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")
print(f"Fecha Corte Histórico: {FECHA_CORTE_HISTORICO}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Dataset 6 ...")
try:
    query = f"""
    SELECT DISTINCT
        'España' AS country,
        pdv.id_local AS partner_id,
        pdv.nombre_local AS partner_name,
        pdv.tipo_local AS partner_type,
        inter.nombre AS billing_holder_name,
        pdv.poblacion AS city,
        latitud_gps AS latitude,
        longitud_gps AS longitude,
        pdv.ccaa AS autonomous_community,
        CAST(NULL AS STRING) AS hall_size,
        tf.inicio AS start_date,
        media_bruta_segmento AS gross_average,
        segmento AS segment,
        pdv.delegacion AS slot_owner,
        tf.fin AS billing_holder_end_date,
        pdv.provincia AS province,
        reca.nombre AS collector,
        com.nombre AS sales_rep,
        jf.nombre AS operations_manager,
        numero_huecos AS licensee_count
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_punto_de_venta AS pdv
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_ubicacion AS ubi 
        ON pdv.id_local = ubi.id_local
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_equipamiento AS eq 
        ON ubi.id_maquina = eq.id_maquina
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_titular_facturacion AS tf 
        ON pdv.id_local = tf.id_local
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_interlocutor AS inter 
        ON tf.id_interlocutor = inter.id_interlocutor
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_sociedad AS soc 
        ON id_sociedad_documental = soc.id_sociedad
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_cliente AS cli 
        ON pdv.id_local = cli.id_local
        AND (tf.inicio <= COALESCE(cli.inicio, '2099-12-12') AND COALESCE(tf.fin, '2099-12-12') >= COALESCE(cli.fin, '2099-12-12'))
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_interlocutor AS inter2 
        ON cli.id_interlocutor = inter2.id_interlocutor
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_local_estructura_recaudacion AS er 
        ON pdv.id_local = er.id_local
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_interlocutor AS reca 
        ON er.id_recaudador = reca.id_interlocutor
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_interlocutor AS com 
        ON er.id_comercial = com.id_interlocutor
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_interlocutor AS jf 
        ON er.id_jefe_explotacion = jf.id_interlocutor
    LEFT JOIN (
        SELECT 
            MAX(emplazamiento) AS numero_huecos,
            id_local 
        FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_hueco 
        GROUP BY id_local
    ) AS hue
        ON pdv.id_local = hue.id_local
    WHERE eq.tipo_maquina = 'B' 
        AND pdv.id_local <> 0
        AND (ubi.fecha_retirada IS NULL OR fecha_retirada >= '{FECHA_CORTE_HISTORICO}')
        AND canal_de_negocio IN ('HOSTELERIA', 'HOTELES', 'OTROS')
        AND pdv.id_delegacion NOT IN (
            SELECT id_delegacion 
            FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_delegacion_disuelta)
        AND (tf.fin>='2021-12-31' OR tf.fin is null)
    ORDER BY partner_id, start_date
    """
    
    df_final = spark.sql(query)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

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
# MAGIC ## Análisis de Datos

# COMMAND ----------

print("📊 Distribución por Comunidad Autónoma:")
df_final.groupBy("autonomous_community").count().orderBy(F.desc("count")).display()

print("\n📊 Distribución por Delegación:")
df_final.groupBy("slot_owner").count().orderBy(F.desc("count")).display()

print("\n📊 Distribución por Segmento:")
df_final.groupBy("segment").count().orderBy(F.desc("count")).display()

print(f"\n📊 Partners únicos: {df_final.select('partner_id').distinct().count():,}")

# COMMAND ----------

df_final.display()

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

# Muestra de datos
print("\n📋 Muestra de datos finales:")
df_validacion.display()

print("\n✅ Proceso completado exitosamente")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "country":                  "Country the point of sale belongs to",
    "partner_id":               "Local ID in SICCOD",
    "partner_name":             "Name of the local or warehouse",
    "partner_type":             "Type of local (Bar, restaurant, hotel, etc.)",
    "billing_holder_name":      "Name of the current billing holder of the local",
    "city":                     "Town where the local is located",
    "latitude":                 "GPS latitude of the point of sale",
    "longitude":                "GPS longitude of the point of sale",
    "autonomous_community":     "Autonomous community where the local is located",
    "hall_size":                "Size of the local",
    "start_date":               "Start date of the current billing holder",
    "gross_average":            "Gross average of the segment calculated over the last 12 months",
    "segment":                  "Segment of the local based on gross average: From 0 to 15, From 15 to 30, From 30 to 45, From 45 to 60, From 60 to 80, From 80 and above",
    "slot_owner":               "Delegation where the local is located",
    "billing_holder_end_date":  "End date of the current billing holder",
    "province":                 "Province where the local is located",
    "collector":                "Collector assigned to the point of sale at current date",
    "sales_rep":                "Sales representative assigned to the point of sale at current date",
    "operations_manager":       "Operations manager assigned to the point of sale at current date",
    "licensee_count":           "Number of slot positions available in the local",
    "update_date":              "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
