# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de punto_de_venta_crm (Staging)
# MAGIC
# MAGIC Framework: **dbx_library**
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla staging `punto_de_venta_crm`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** 
# MAGIC     - `dv_silver_dynamics.esp_cdr.account` (datos CRM de locales/cuentas)
# MAGIC 2.  **Transformación:**
# MAGIC     *   Extracción de columnas relevantes para geolocalización y datos básicos
# MAGIC     *   **LOOKUPS necesarios:**
# MAGIC         - `cdr_comunidadautonoma` â†’ crm_ccaa_des, crm_ccaa_id_siccod
# MAGIC         - `cdr_direccion` â†’ datos DYD completos
# MAGIC         - `cdr_codigopostal`, `cdr_localidad`, `cdr_provincia`, `cdr_tipodevianame`
# MAGIC     *   Mapeo de columnas CRM â†’ staging
# MAGIC 3.  **Carga:**
# MAGIC     *   **Modo:** Sobrescritura completa (OVERWRITE)
# MAGIC 4.  **Destino:** `{env}_silver_staging.ibm.punto_de_venta_crm`
# MAGIC
# MAGIC **Proceso ETL origen (punto_de_venta_crm.dtsx):**
# MAGIC - Lee [crm].[cdr_account] desde BICESSCOMESP
# MAGIC - Múltiples lookups: direcciones, canal negocio, tipo local, delegación, CCAA
# MAGIC - Genera columnas enriquecidas necesarias para dim_punto_de_venta
# MAGIC - Carga en [dbo].[punto_de_venta_crm]

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType
)
from dbx_library.utils import get_spark
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

# Widgets para selección de entorno
from dbx_library.params import get_env
ENV = get_env()

print(f"ðŸ”§ Entorno seleccionado: {ENV}")

# COMMAND ----------

# Inicialización
spark = get_spark()

# Configuración de catálogos
SOURCE_CATALOG_DYNAMICS = get_catalog_name(base_catalog="silver_dynamics", env=ENV)
TARGET_CATALOG_STAGING = get_catalog_name(base_catalog="silver_staging", env=ENV)
SOURCE_SCHEMA = "esp_cdr"
TARGET_SCHEMA = "ibm"

# Tabla Origen
source_table = "account"

# Tabla Destino
target_table = "punto_de_venta_crm"

print(f"Origen: {SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.{source_table}")
print(f"Destino: {TARGET_CATALOG_STAGING}.{TARGET_SCHEMA}.{target_table}")

# COMMAND ----------

# 0. DDL - Schema de la tabla destino
schema = StructType([
    StructField("accountid", StringType(), False, metadata={"comment": "ID único del local en CRM"}),
    StructField("accountnumber", StringType(), True, metadata={"comment": "Número de cuenta"}),
    StructField("name", StringType(), True, metadata={"comment": "Nombre del local"}),
    StructField("address1_line1", StringType(), True, metadata={"comment": "Dirección línea 1"}),
    StructField("address1_line2", StringType(), True, metadata={"comment": "Dirección línea 2"}),
    StructField("address1_line3", StringType(), True, metadata={"comment": "Dirección línea 3"}),
    StructField("address1_city", StringType(), True, metadata={"comment": "Ciudad"}),
    StructField("address1_stateorprovince", StringType(), True, metadata={"comment": "Provincia"}),
    StructField("address1_postalcode", StringType(), True, metadata={"comment": "Código postal"}),
    StructField("address1_country", StringType(), True, metadata={"comment": "País"}),
    StructField("address1_latitude", DoubleType(), True, metadata={"comment": "Latitud GPS"}),
    StructField("address1_longitude", DoubleType(), True, metadata={"comment": "Longitud GPS"}),
    StructField("address1_composite", StringType(), True, metadata={"comment": "Dirección completa"}),
    StructField("address1_telephone1", StringType(), True, metadata={"comment": "Teléfono 1"}),
    StructField("address1_telephone2", StringType(), True, metadata={"comment": "Teléfono 2"}),
    StructField("address1_telephone3", StringType(), True, metadata={"comment": "Teléfono 3"}),
    StructField("address1_fax", StringType(), True, metadata={"comment": "Fax"}),
    StructField("emailaddress1", StringType(), True, metadata={"comment": "Email principal"}),
    StructField("websiteurl", StringType(), True, metadata={"comment": "Página web"}),
    StructField("telephone1", StringType(), True, metadata={"comment": "Teléfono principal"}),
    StructField("telephone2", StringType(), True, metadata={"comment": "Teléfono secundario"}),
    StructField("telephone3", StringType(), True, metadata={"comment": "Teléfono terciario"}),
    StructField("createdon", TimestampType(), True, metadata={"comment": "Fecha creación en CRM"}),
    StructField("modifiedon", TimestampType(), True, metadata={"comment": "Fecha última modificación"}),
    StructField("statecode", IntegerType(), True, metadata={"comment": "Estado del registro"}),
    StructField("statuscode", IntegerType(), True, metadata={"comment": "Estado del registro (código)"}),
    StructField("latitud_gps", DoubleType(), True, metadata={"comment": "Latitud GPS (alias de address1_latitude)"}),
    StructField("longitud_gps", DoubleType(), True, metadata={"comment": "Longitud GPS (alias de address1_longitude)"}),
    StructField("crm_ccaa_des", StringType(), True, metadata={"comment": "Descripción CCAA desde CRM"}),
    StructField("crm_ccaa_id_siccod", StringType(), True, metadata={"comment": "ID SICCOD de CCAA desde cdr_comunidadautonoma.cdr_idsiccod"}),
    StructField("dyd_crm_id_direccion", StringType(), True, metadata={"comment": "ID dirección DYD desde cdr_direccion.cdr_codigointerno"}),
    StructField("dyd_crm_id_cp_char", StringType(), True, metadata={"comment": "Código postal DYD desde cdr_codigopostal.cdr_name"}),
    StructField("dyd_crm_id_poblacion", StringType(), True, metadata={"comment": "ID población DYD desde cdr_localidad.cdr_cpobla"}),
    StructField("dyd_crm_des_poblacion", StringType(), True, metadata={"comment": "Nombre de población DYD"}),
    StructField("dyd_crm_id_provincia", StringType(), True, metadata={"comment": "ID provincia DYD"}),
    StructField("dyd_crm_id_tipo_via", StringType(), True, metadata={"comment": "ID tipo vía DYD"}),
    StructField("numero_locales_proximos", IntegerType(), True, metadata={"comment": "Número de locales cercanos (cálculo distancias)"})
])

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG_STAGING,
    schema_name=TARGET_SCHEMA,
    table_name=target_table,
    schema=schema
)

print(f"âœ“ Tabla {TARGET_CATALOG_STAGING}.{TARGET_SCHEMA}.{target_table} verificada/creada")

# COMMAND ----------

# 1. Extracción - Leer datos de origen
print(f"--- Leyendo datos de {SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.{source_table} ---")
df_source = read_catalog(spark, SOURCE_CATALOG_DYNAMICS, SOURCE_SCHEMA, source_table)
print(f"Registros totales en account (CRM): {df_source.count()}")

# COMMAND ----------

# 2. Transformación - Selección y mapeo con LOOKUPS necesarios
print("--- Transformando datos con lookups ---")

try:
    # Tablas lookup necesarias (según DTSX punto_de_venta_crm.dtsx)
    # Ruta: dv_silver_dynamics.esp_cdr.cdr_*
    lookup_ccaa = f"{SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.cdr_comunidadautonoma"
    lookup_direccion = f"{SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.cdr_direccion"
    lookup_cp = f"{SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.cdr_codigopostal"
    lookup_localidad = f"{SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.cdr_localidad"
    lookup_provincia = f"{SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.cdr_provincia"
    lookup_tipo_via = f"{SOURCE_CATALOG_DYNAMICS}.{SOURCE_SCHEMA}.cdr_tipodevianame"
    
    # Verificar existencia de tablas lookup
    ccaa_exists = spark.catalog.tableExists(lookup_ccaa)
    direccion_exists = spark.catalog.tableExists(lookup_direccion)
    localidad_exists = spark.catalog.tableExists(lookup_localidad)
    cp_exists = spark.catalog.tableExists(lookup_cp)
    provincia_exists = spark.catalog.tableExists(lookup_provincia)
    tipo_via_exists = spark.catalog.tableExists(lookup_tipo_via)
    
    print(f"Lookup CCAA: {lookup_ccaa} - {'âœ“' if ccaa_exists else 'âœ—'}")
    print(f"Lookup Dirección: {lookup_direccion} - {'âœ“' if direccion_exists else 'âœ—'}")
    print(f"Lookup Localidad: {lookup_localidad} - {'âœ“' if localidad_exists else 'âœ—'}")
    print(f"Lookup Código Postal: {lookup_cp} - {'âœ“' if cp_exists else 'âœ—'}")
    print(f"Lookup Provincia: {lookup_provincia} - {'âœ“' if provincia_exists else 'âœ—'}")
    print(f"Lookup Tipo Vía: {lookup_tipo_via} - {'âœ“' if tipo_via_exists else 'âœ—'}")
    
    # Base: Seleccionar columnas de account
    df_base = df_source.select(
        # Identificadores
        F.upper(F.col("accountid")).cast("string").alias("accountid"),
        F.col("accountnumber").cast("string"),
        F.col("name").cast("string"),
        
        # IDs para lookups
        F.col("cdr_comunidadautonomaid").alias("ccaa_id"),
        F.col("cdr_direccionid").alias("direccion_id"),
        
        # Dirección principal (address1)
        F.col("address1_line1").cast("string"),
        F.col("address1_line2").cast("string"),
        F.col("address1_line3").cast("string"),
        F.col("address1_city").cast("string"),
        F.col("address1_stateorprovince").cast("string"),
        F.col("address1_postalcode").cast("string"),
        F.col("address1_country").cast("string"),
        F.col("address1_latitude").cast("double"),
        F.col("address1_longitude").cast("double"),
        F.col("address1_composite").cast("string"),
        
        # Contacto
        F.col("address1_telephone1").cast("string"),
        F.col("address1_telephone2").cast("string"),
        F.col("address1_telephone3").cast("string"),
        F.col("address1_fax").cast("string"),
        F.col("emailaddress1").cast("string"),
        F.col("websiteurl").cast("string"),
        F.col("telephone1").cast("string"),
        F.col("telephone2").cast("string"),
        F.col("telephone3").cast("string"),
        
        # Auditoría
        F.col("createdon").cast("timestamp"),
        F.col("modifiedon").cast("timestamp"),
        F.col("statecode").cast("int"),
        F.col("statuscode").cast("int")
    )
    
    # LOOKUP 1: Comunidad Autónoma (CRÍTICO para id_siccod_ccaa)
    if ccaa_exists:
        print(f"âœ“ Aplicando lookup con {lookup_ccaa}")
        df_ccaa = spark.table(lookup_ccaa).select(
            F.col("cdr_comunidadautonomaid").alias("ccaa_lookup_id"),
            F.col("cdr_name").alias("crm_ccaa_des"),
            F.col("cdr_idsiccod").cast("string").alias("crm_ccaa_id_siccod")
        )
        df_with_ccaa = df_base.join(df_ccaa, F.col("ccaa_id") == F.col("ccaa_lookup_id"), "left") \
                               .drop("ccaa_lookup_id", "ccaa_id")
    else:
        print(f"âš ï¸ Tabla {lookup_ccaa} no existe, omitiendo lookup CCAA")
        df_with_ccaa = df_base.withColumn("crm_ccaa_des", F.lit(None).cast("string")) \
                               .withColumn("crm_ccaa_id_siccod", F.lit(None).cast("string")) \
                               .drop("ccaa_id")
    
    # LOOKUP 2: Dirección DYD (para campos dyd_crm_*)
    if direccion_exists:
        print(f"âœ“ Aplicando lookup con {lookup_direccion}")
        df_direccion = spark.table(lookup_direccion).select(
            F.col("cdr_direccionid").alias("dir_lookup_id"),
            F.col("cdr_codigointerno").cast("string").alias("dyd_crm_id_direccion"),  # Código de dirección DYD
            F.col("cdr_codigopostalid").alias("cp_id"),
            F.col("cdr_poblacionid").alias("pob_id"),
            F.col("cdr_provinciaid").alias("prov_id"),
            F.col("cdr_tipodeviaid").alias("tipo_via_id")
        )
        df_with_dir = df_with_ccaa.join(df_direccion, F.col("direccion_id") == F.col("dir_lookup_id"), "left") \
                                   .drop("dir_lookup_id", "direccion_id")
    else:
        print(f"âš ï¸ Tabla {lookup_direccion} no existe, omitiendo lookup Dirección DYD")
        df_with_dir = df_with_ccaa.withColumn("dyd_crm_id_direccion", F.lit(None).cast("string")) \
                                   .withColumn("cp_id", F.lit(None)) \
                                   .withColumn("pob_id", F.lit(None)) \
                                   .withColumn("prov_id", F.lit(None)) \
                                   .withColumn("tipo_via_id", F.lit(None)) \
                                   .drop("direccion_id")
    
    # LOOKUP 3: Código Postal (para dyd_crm_id_cp_char)
    if cp_exists:
        print(f"âœ“ Aplicando lookup con {lookup_cp}")
        df_cp = spark.table(lookup_cp).select(
            F.col("cdr_codigopostalid").alias("cp_lookup_id"),
            F.col("cdr_name").alias("cp_codigo")
        )
        df_with_cp = df_with_dir.join(df_cp, F.col("cp_id") == F.col("cp_lookup_id"), "left") \
                                 .drop("cp_lookup_id", "cp_id")
    else:
        print(f"âš ï¸ Tabla {lookup_cp} no existe, omitiendo lookup Código Postal")
        df_with_cp = df_with_dir.withColumn("cp_codigo", F.lit(None).cast("string")) \
                                  .drop("cp_id")
    
    # LOOKUP 4: Localidad (para dyd_crm_id_poblacion y dyd_crm_des_poblacion)
    if localidad_exists:
        print(f"âœ“ Aplicando lookup con {lookup_localidad}")
        df_localidad = spark.table(lookup_localidad).select(
            F.col("cdr_localidadid").alias("localidad_lookup_id"),
            F.col("cdr_cpobla").alias("pob_codigo"),
            F.col("cdr_name").alias("localidad_nombre")
        )
        df_with_localidad = df_with_cp.join(df_localidad, F.col("pob_id") == F.col("localidad_lookup_id"), "left") \
                                       .drop("localidad_lookup_id", "pob_id")
    else:
        print(f"âš ï¸ Tabla {lookup_localidad} no existe, omitiendo lookup Localidad")
        df_with_localidad = df_with_cp.withColumn("pob_codigo", F.lit(None).cast("string")) \
                                        .withColumn("localidad_nombre", F.lit(None).cast("string")) \
                                        .drop("pob_id")
    
    # LOOKUP 5: Provincia (para dyd_crm_id_provincia)
    if provincia_exists:
        print(f"âœ“ Aplicando lookup con {lookup_provincia}")
        df_provincia = spark.table(lookup_provincia).select(
            F.col("cdr_provinciaid").alias("provincia_lookup_id"),
            F.col("cdr_codprovincia").alias("prov_codigo")
        )
        df_with_provincia = df_with_localidad.join(df_provincia, F.col("prov_id") == F.col("provincia_lookup_id"), "left") \
                                              .drop("provincia_lookup_id", "prov_id")
    else:
        print(f"âš ï¸ Tabla {lookup_provincia} no existe, omitiendo lookup Provincia")
        df_with_provincia = df_with_localidad.withColumn("prov_codigo", F.lit(None).cast("string")) \
                                               .drop("prov_id")
    
    # LOOKUP 6: Tipo Vía (para dyd_crm_id_tipo_via)
    if tipo_via_exists:
        print(f"âœ“ Aplicando lookup con {lookup_tipo_via}")
        df_tipo_via = spark.table(lookup_tipo_via).select(
            F.col("cdr_tipodeviaid").alias("tipo_via_lookup_id"),
            F.col("cdr_name").alias("tipo_via_nombre")
        )
        df_with_tipo_via = df_with_provincia.join(df_tipo_via, F.col("tipo_via_id") == F.col("tipo_via_lookup_id"), "left") \
                                             .drop("tipo_via_lookup_id", "tipo_via_id")
    else:
        print(f"âš ï¸ Tabla {lookup_tipo_via} no existe, omitiendo lookup Tipo Vía")
        df_with_tipo_via = df_with_provincia.withColumn("tipo_via_nombre", F.lit(None).cast("string")) \
                                              .drop("tipo_via_id")
    
    # Transformación final: añadir campos calculados/alias
    df_transformed = df_with_tipo_via.select(
        "*",
        # Alias para GPS (dim_punto_de_venta espera estos nombres)
        F.col("address1_latitude").alias("latitud_gps"),
        F.col("address1_longitude").alias("longitud_gps"),
        
        # Campos DYD con códigos correctos (no GUIDs) - ya tienen los nombres correctos desde lookups
        F.col("cp_codigo").alias("dyd_crm_id_cp_char"),
        # dyd_crm_id_direccion ya tiene el nombre correcto desde el lookup
        F.col("pob_codigo").cast("string").alias("dyd_crm_id_poblacion"),
        F.col("localidad_nombre").alias("dyd_crm_des_poblacion"),
        F.col("prov_codigo").alias("dyd_crm_id_provincia"),
        F.col("tipo_via_nombre").alias("dyd_crm_id_tipo_via"),
        
        # Campo calculado: numero_locales_proximos (por ahora NULL, requiere cálculo de distancias)
        F.lit(None).cast("int").alias("numero_locales_proximos")
    ).drop("cp_codigo", "pob_codigo", "prov_codigo", "tipo_via_nombre")
    
    # Filtrar registros válidos (con accountid)
    df_filtered = df_transformed.filter(F.col("accountid").isNotNull())
    
    print(f"Registros después de transformación: {df_filtered.count()}")
    
except Exception as e:
    print(f"Error en transformación: {e}")
    raise e

# COMMAND ----------

# 3. Carga - Sobrescritura completa
try:
    print(f"--- Escribiendo en {TARGET_CATALOG_STAGING}.{TARGET_SCHEMA}.{target_table} ---")
    
    overwrite_table(
        df=df_filtered,
        catalog_name=TARGET_CATALOG_STAGING,
        schema_name=TARGET_SCHEMA,
        table_name=target_table
    )
    
    print(f"âœ“ Carga completada exitosamente")
    result_count = spark.table(f"{TARGET_CATALOG_STAGING}.{TARGET_SCHEMA}.{target_table}").count()
    print(f"Total registros en {TARGET_CATALOG_STAGING}.{TARGET_SCHEMA}.{target_table}: {result_count}")
    
except Exception as e:
    print(f"Error en carga: {e}")
    raise e

# COMMAND ----------

# 4. Validación
print("--- Validación de datos ---")
df_result = spark.table(f"{TARGET_CATALOG_STAGING}.{TARGET_SCHEMA}.{target_table}")

print(f"Total registros: {df_result.count()}")
print(f"Registros con GPS: {df_result.filter((F.col('address1_latitude').isNotNull()) & (F.col('address1_longitude').isNotNull())).count()}")
print(f"Registros con dirección: {df_result.filter(F.col('address1_line1').isNotNull()).count()}")
print(f"Registros con teléfono: {df_result.filter(F.col('telephone1').isNotNull()).count()}")
print(f"Registros con email: {df_result.filter(F.col('emailaddress1').isNotNull()).count()}")

print("Muestra de datos:")
df_result.select(
    "accountid", "accountnumber", "name", "address1_city", 
    "address1_postalcode", "address1_latitude", "address1_longitude"
).show(10, truncate=False)

print("Distribución por provincia (top 10):")
df_result.groupBy("address1_stateorprovince").count() \
    .orderBy(F.desc("count")).show(10, truncate=False)
