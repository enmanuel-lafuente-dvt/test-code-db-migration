# Databricks notebook source
# MAGIC %md
# MAGIC # fct_expirations_esp - Estado de Locales y Autorizaciones
# MAGIC
# MAGIC **Query original:** `informe18` &nbsp;|&nbsp; **Tabla Gold:** `fact_expiration_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe extrae información de locales incluyendo delegación, titular activo,
# MAGIC máquinas instaladas, vencimiento de derechos no oficiales y autorizaciones.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.dim_punto_de_venta`
# MAGIC - `dv_silver_staging.ibm.dim_delegacion`
# MAGIC - `dv_silver_staging.ibm.dim_titular_facturacion`
# MAGIC - `dv_silver_staging.ibm.ubicacion`
# MAGIC - `dv_silver_staging.ibm.negociacion_version`
# MAGIC - `dv_silver_staging.ibm.negociacion_derecho_no_oficial`
# MAGIC - `dv_silver_staging.ibm.autorizacion_hueco`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.fact_expiration_esp`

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

# Source: Silver Staging
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_expiration_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen: {SOURCE_CATALOG}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 18 ...")
try:
    query = f"""
    SELECT 
        d.Delegacion AS slot_owner, 
        pdv.ID_local AS partner_id, 
        pdv.Nombre_local AS partner_name,                         
        CASE WHEN tf.id_interlocutor IS NULL THEN 'No' ELSE 'Si' END AS is_active_holder,              
        (SELECT COUNT(*) 
         FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.ubicacion 
         WHERE id_local = pdv.id_local AND fecha_retirada IS NULL) AS type_b_slot_count,                 
        dno.fin_dno AS unofficial_right_expiry_date,                
        aut.fin_autorizacion AS max_authorization_date                 
    FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_punto_de_venta AS pdv                     
        JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_delegacion d ON pdv.id_delegacion = d.id_delegacion         
        LEFT JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_titular_facturacion tf 
            ON pdv.id_local = tf.id_local AND tf.fin IS NULL              
        LEFT JOIN               
            (           
            SELECT id_local, MAX(d.fin) AS fin_dno       
            FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_version v   
                JOIN {SOURCE_CATALOG}.{SOURCE_SCHEMA}.negociacion_derecho_no_oficial d 
                    ON v.id_version = d.id_version AND v.situacion = 'Aprobada'
            GROUP BY id_local       
            ) AS dno ON pdv.id_local = dno.id_local         
        LEFT JOIN               
            (           
            SELECT id_local, MAX(fecha_fin_real) AS fin_autorizacion       
            FROM {SOURCE_CATALOG}.{SOURCE_SCHEMA}.autorizacion_hueco            
            GROUP BY id_local       
            ) AS aut ON pdv.id_local = aut.id_local         
    WHERE dno.fin_dno IS NOT NULL OR aut.fin_autorizacion IS NOT NULL                   
    ORDER BY 1, 2
    """
    
    df_final = spark.sql(query)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")
    df_final.display()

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
# MAGIC ## Validación Final

# COMMAND ----------

print("🔍 Validando datos guardados...")
print("-" * 60)

df_validacion = spark.table(target_full)
print(f"Total registros en tabla: {df_validacion.count():,}")
print(f"Columnas: {len(df_validacion.columns)}")
print("\nEsquema de la tabla:")
df_validacion.printSchema()
df_validacion.display()

print("\n✅ Proceso completado exitosamente")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "slot_owner":                 "Delegation the local belongs to",
    "partner_id":                 "Local ID in SICCOD",
    "partner_name":               "Name of the local",
    "is_active_holder":           "Indicates whether the local has an active billing holder: Si or No",
    "type_b_slot_count":          "Number of type B machines currently installed in the local (without withdrawal date)",
    "unofficial_right_expiry_date": "Expiry date of the last unofficial right of the approved negotiation for the local",
    "max_authorization_date":     "Maximum end date of the slot position authorizations for the local",
    "update_date":                "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
