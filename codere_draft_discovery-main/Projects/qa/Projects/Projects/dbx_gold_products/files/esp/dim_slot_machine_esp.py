# Databricks notebook source
# MAGIC %md
# MAGIC # dim_slot_machine_esp - Equipamiento de Slots España
# MAGIC 
# MAGIC **Query original:** `informe8` &nbsp;|&nbsp; **Tabla Gold:** `dim_slot_machine_esp`
# MAGIC 
# MAGIC ## Descripción
# MAGIC Este informe consolida información de máquinas tragamonedas tipo B en España,
# MAGIC combinando datos de máquinas ubicadas en locales y en almacén.
# MAGIC 
# MAGIC ## Fuentes de datos
# MAGIC - **Local**: `dv_silver_staging.ibm.dim_equipamiento` + `dim_ubicacion`
# MAGIC - **Almacén**: `dv_silver_staging.ibm.dim_equipamiento` + `ubicacion_almacen`
# MAGIC 
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.dim_slot_machine_esp`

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
TARGET_TABLE = "dim_slot_machine_esp"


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

print("Ejecutando query para Informe 8 ...")
try:
    # Query completa con UNION para consolidar local y almacén
    query_completa = f"""
    SELECT DISTINCT
        'España' AS country,
        eq.id_maquina AS slot_id,
        eq.modelo AS slot_name,
        eq.fabricante AS manufacturer,
        CAST(NULL AS STRING) AS theme,
        CAST(NULL AS STRING) AS slot_type,
        CASE WHEN eq.tipo_modelo='BLIGHT' THEN 'Light' ELSE 'Full' END AS is_full,
        CAST(NULL AS STRING) AS price_max,
        eq.precio_partida AS denomination,
        100 - me.porcentaje_reparto AS theoretical_hold,
        CAST(NULL AS STRING) AS progressive,
        ubi.fecha_instalacion AS start_date,
        ubi.fecha_retirada AS end_date,
        CASE
            WHEN eq.situacion_fisica <> 'Fuera de la explotación' THEN 'Active'
            ELSE 'Inactive'
        END AS status,
        soc.sociedad AS society,
        'Local' AS substate,
        ubi.id_hueco AS licensee,
        eq.numero_serie AS serial_number,
        eq.numero_puestos AS seat_count,
        eq.codigo_maquina AS sap_machine_code, 
        eq.jerarquia_productos_subgrupo AS slot_model 
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_equipamiento AS eq
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_ubicacion AS ubi
        ON eq.id_maquina = ubi.id_maquina
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_modelo_equipamiento AS me
        ON eq.id_modelo = me.id_modelo_siccod
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_sociedad AS soc
        ON eq.id_sociedad_documental = soc.id_sociedad
    WHERE eq.tipo_maquina = 'B'
        AND eq.id_maquina <> 0
        AND (ubi.fecha_retirada IS NULL OR ubi.fecha_retirada >= '{FECHA_CORTE_HISTORICO}')

    UNION

    SELECT DISTINCT
        'España' AS country,
        eq.id_maquina AS slot_id,
        eq.modelo AS slot_name,
        eq.fabricante AS manufacturer,
        CAST(NULL AS STRING) AS theme,
        CAST(NULL AS STRING) AS slot_type,
        CASE WHEN eq.tipo_modelo='BLIGHT' THEN 'Light' ELSE 'Full' END AS is_full,
        CAST(NULL AS STRING) AS price_max,
        eq.precio_partida AS denomination,
        100 - me.porcentaje_reparto AS theoretical_hold,
        CAST(NULL AS STRING) AS progressive,
        ubi.fecha_entrada AS start_date,
        ubi.fecha_salida AS end_date,
        CASE WHEN eq.situacion_fisica<>'Fuera de la explotación' THEN 'Active' ELSE 'Inactive' END AS status,
        soc.sociedad AS society,
        'Almacen' AS substate,
        NULL AS licensee,
        eq.numero_serie AS serial_number,
        eq.numero_puestos AS seat_count,
        eq.codigo_maquina AS sap_machine_code,
        eq.jerarquia_productos_subgrupo AS slot_model
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_equipamiento AS eq
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.ubicacion_almacen AS ubi
        ON eq.id_maquina = ubi.id_maquina
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_modelo_equipamiento AS me
        ON eq.id_modelo = me.id_modelo_siccod
    LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_sociedad AS soc
        ON eq.id_sociedad_documental = soc.id_sociedad
    WHERE eq.tipo_maquina = 'B'
        AND eq.id_maquina <> 0
        AND (ubi.fecha_salida IS NULL OR ubi.fecha_salida >= '{FECHA_CORTE_HISTORICO}')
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
total_slots_unicos = df_final.select('slot_id').distinct().count()

print("\n" + "=" * 60)
print("RESULTADO FINAL - INFORME 8")
print("=" * 60)
print(f"Total de registros: {total_registros:,}")
print(f"Slots únicos: {total_slots_unicos:,}")
print("=" * 60)

# Resumen por situación física
print("\n📊 Distribución por Situación Física:")
df_final.groupBy("substate").count().orderBy("substate").display()

# Resumen por status
print("\n📊 Distribución por Status:")
df_final.groupBy("status").count().orderBy("status").display()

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
    "country":          "Country the record belongs to",
    "slot_id":          "Machine ID in SICCOD",
    "slot_name":        "Machine model name",
    "manufacturer":     "Machine manufacturer",
    "theme":            "Game theme (not applicable for Spain)",
    "slot_type":        "Game type (not applicable for Spain)",
    "is_full":          "Model configuration: Light (BLIGHT) or Full",
    "price_max":        "Maximum prize (not applicable for Spain)",
    "denomination":     "Price per game in SICCOD",
    "theoretical_hold": "Theoretical hold: theoretical prize percentage of the model according to SICCOD",
    "progressive":      "Indicates whether the machine is progressive (not applicable for Spain)",
    "start_date":       "Machine installation date at the local",
    "end_date":         "Machine withdrawal date from the local",
    "status":           "Machine status: Active if in operation, Inactive if out of operation",
    "society":          "Documentary society at processing date",
    "substate":         "Physical location of the machine: Local or Almacen",
    "licensee":         "Unique identifier of the slot position (machine position within the local)",
    "serial_number":    "Machine serial number",
    "seat_count":       "Number of seats of the model",
    "sap_machine_code": "SAP machine code (SAP Material + CCAA + Year + Serial number)",
    "slot_model":       "Product subgroup hierarchy based on the Siebel model",
    "update_date":      "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
