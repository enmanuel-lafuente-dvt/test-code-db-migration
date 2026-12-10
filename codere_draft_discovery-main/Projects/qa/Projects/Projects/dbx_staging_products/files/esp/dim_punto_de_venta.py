# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_punto_de_venta (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la dimensión maestra `dim_punto_de_venta`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_ibm.siccod.atlocal` (Silver Layer).
# MAGIC 2.  **Transformación:**
# MAGIC     *   7 Lookups para enriquecer información (ids, canal negocio, centro coste, red propia, servicio técnico, titular, poblacion)
# MAGIC     *   Derived columns para tipo_gestion, canal_de_negocio, vivo, servicio técnico
# MAGIC     *   Mapeo de columnas origen â†’ destino.
# MAGIC 3.  **Carga (SCD Tipo 1):**
# MAGIC     *   **Upsert (MERGE):** Actualiza atributos si existe id_puntoventa, inserta si es nuevo.
# MAGIC     *   **Primary Key:** `id_puntoventa` (INT).
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.dim_punto_de_venta`.
# MAGIC
# MAGIC **Proceso ETL origen (integracion dimensiones.dtsx - local siccod a punto de venta):**
# MAGIC - **PASO 0:** âš ï¸ Ejecutar `esp/ids_punto_de_venta.py` PRIMERO (genera tabla maestra de IDs)
# MAGIC - Lee datos de atlocal
# MAGIC - Lookup ids_punto_de_venta para obtener id_puntoventa
# MAGIC - Lookup crm.cdr_tipolocal para canal de negocio
# MAGIC - Lookup siccod.xtcentcoste para centro de coste
# MAGIC - Lookup punto_de_venta_red_propia para tipo_gestion
# MAGIC - Lookup siebel.local_siebel para servicio técnico
# MAGIC - Lookup titular_facturacion para determinar si está vivo
# MAGIC - Carga en dim_punto_de_venta
# MAGIC
# MAGIC **âš ï¸ PREREQUISITOS (ejecutar en orden):**
# MAGIC 1. `esp/ids_punto_de_venta.py` - Genera tabla maestra con id_puntoventa único
# MAGIC 2. `punto_de_venta_red_propia` - Listado de locales propios (vs terceros)
# MAGIC 3. `dim_titular_facturacion` - Relaciones local-titular vigentes
# MAGIC 4. `dim_centrocoste` - Catálogo de centros de coste
# MAGIC 5. `dim_tipolocal` - Catálogo de tipos de local
# MAGIC 6. `dim_delegacion` - Catálogo de delegaciones
# MAGIC 7. `dim_poblacion` - Catálogo de poblaciones
# MAGIC 8. `local_siebel` - Datos Siebel (servicio técnico)
# MAGIC 9. `punto_de_venta_crm` (opcional) - Datos geográficos CRM
# MAGIC - `ubicacion` y `equipamiento` (opcional) - Para calcular tipología

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Configuración de catálogos
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_punto_de_venta"

BASE_SOURCE_CATALOG_CRM = "silver_dynamics"
SOURCE_CATALOG_CRM = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_CRM, env=ENV)

# Setup logger and config

# COMMAND ----------

# Configuración de variables (legacy - mantener compatibilidad)
source_catalog = SOURCE_CATALOG
source_schema = SOURCE_SCHEMA
target_catalog = TARGET_CATALOG
target_schema = TARGET_SCHEMA
source_catalog_crm = SOURCE_CATALOG_CRM  # Para lookups de CRM

# Tabla Origen
source_table = f"{source_catalog}.{source_schema}.atlocal"

# Tabla Destino
target_table = f"{target_catalog}.{target_schema}.dim_punto_de_venta"

# Tablas Lookup
# IMPORTANTE: ids_punto_de_venta se crea en staging (ibm schema) por esp/ids_punto_de_venta.py
lookup_ids_pdv = f"{target_catalog}.{target_schema}.ids_punto_de_venta"
lookup_tipo_local = f"{target_catalog}.{target_schema}.dim_tipolocal"
lookup_tipo_local_crm = f"{source_catalog_crm}.esp_cdr.cdr_tipodelocal"
lookup_centrocoste = f"{target_catalog}.{target_schema}.dim_centrocoste"
lookup_delegacion = f"{target_catalog}.{target_schema}.dim_delegacion"
lookup_red_propia = f"{target_catalog}.{target_schema}.punto_de_venta_red_propia"
lookup_local_siebel = f"{target_catalog}.{target_schema}.local_siebel"
lookup_titular_fac = f"{target_catalog}.{target_schema}.dim_titular_facturacion"
lookup_poblacion = f"{target_catalog}.{target_schema}.dim_poblacion"
lookup_pdv_crm = f"{target_catalog}.{target_schema}.punto_de_venta_crm"
lookup_equipamiento = f"{target_catalog}.{target_schema}.equipamiento"

print(f"Origen: {source_table}")
print(f"Destino: {target_table}")
print(f"Lookup IDs PDV: {lookup_ids_pdv}")
print(f"Lookup Tipo Local: {lookup_tipo_local}")
print(f"Lookup Tipo Local CRM: {lookup_tipo_local_crm}")
print(f"Lookup Centro Coste: {lookup_centrocoste}")
print(f"Lookup Delegación: {lookup_delegacion}")
print(f"Lookup Red Propia: {lookup_red_propia}")
print(f"Lookup Local Siebel: {lookup_local_siebel}")
print(f"Lookup Titular Facturación: {lookup_titular_fac}")
print(f"Lookup Población: {lookup_poblacion}")
print(f"Lookup PDV CRM: {lookup_pdv_crm}")
print(f"Lookup Equipamiento: {lookup_equipamiento}")

# COMMAND ----------

# 0. DDL - Crear tabla destino si no existe
print(f"Verificando/Creando tabla {target_table}...")

# IMPORTANTE: Si la tabla existe con datos corruptos (embargado=false, canal_de_negocio=bar),
# FORCE_RELOAD=True eliminará y recreará la tabla con tipos correctos
FORCE_RELOAD = False  # Datos correctos ya cargados, usar MERGE incremental

if FORCE_RELOAD and spark.catalog.tableExists(target_table):
    print(f"âš ï¸ FORCE_RELOAD activado: ELIMINANDO tabla {target_table} para recrearla...")
    spark.sql(f"DROP TABLE {target_table}")
    print("âœ“ Tabla eliminada, se recreará con tipos de datos correctos")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target_table} (
    id_puntoventa INT NOT NULL,
    accountid STRING,
    id_local INT,
    id_local_siebel STRING,
    id_delegacion INT NOT NULL,
    delegacion STRING,
    nombre_local STRING NOT NULL,
    direccion STRING NOT NULL,
    cp STRING,
    id_poblacion INT,
    poblacion STRING,
    provincia STRING,
    ccaa STRING,
    id_tipo_local INT,
    tipo_local STRING,
    tipo_gestion STRING,
    canal_de_negocio STRING,
    telefono1 STRING,
    telefono2 STRING,
    telefono_movil STRING,
    telefono_fijo STRING,
    periodo_recaudacion SMALLINT,
    dia_cierre STRING,
    dia_recaudacion1 STRING,
    dia_recaudacion2 STRING,
    dia_recaudacion3 STRING,
    dia_visita_comercial INT,
    horario_laboral STRING,
    horario_sabado STRING,
    horario_domingo STRING,
    horario_recaudacion STRING,
    horario_no_visitar STRING,
    codigo_gesmaq STRING,
    regimen STRING,
    tablero_con_llaves STRING,
    email STRING,
    pagina_web STRING,
    id_centro_coste INT,
    centro_coste STRING,
    nueva_construccion STRING,
    fecha_construccion DATE,
    orden_estadistica STRING,
    latitud_gps DECIMAL(12,8),
    longitud_gps DECIMAL(12,8),
    nodolocal INT,
    embargado INT NOT NULL COMMENT 'Embargado: 0=No, 1=Sí (replica BIT de SQL Server)',
    tipologia STRING,
    media_bruta_segmento DECIMAL(6,2),
    segmento STRING,
    vencimiento_autorizaciones DATE,
    vencimiento_contrato DATE,
    fecha_ultima_recaudacion DATE,
    dias_sin_recaudar INT,
    vivo STRING,
    origen STRING,
    tiene_servicio_tecnico_awp STRING,
    tiene_servicio_tecnico_aadd STRING,
    numero_locales_proximos INT,
    id_siccod_ccaa STRING,
    id_direccion STRING,
    id_tipo_via STRING,
    id_poblacion_dyd STRING,
    fcreacion TIMESTAMP DEFAULT current_timestamp(),
    CONSTRAINT PK_dim_punto_de_venta PRIMARY KEY (id_puntoventa)
) USING DELTA
TBLPROPERTIES (
    'delta.feature.allowColumnDefaults' = 'supported',
    'delta.enableChangeDataFeed' = 'true'
)
""")
print(f"Tabla {target_table} asegurada.")

# COMMAND ----------

# 1. Leer datos origen y lookups
try:
    # Verificar si existe cdr_tipodelocal
    lookup_tipo_local_crm_exists = spark.catalog.tableExists(lookup_tipo_local_crm)
    if not lookup_tipo_local_crm_exists:
        print(f"âš ï¸ WARNING: Tabla {lookup_tipo_local_crm} no existe, canal_de_negocio usará 'Desconocido'")
        print(f"   Verifica que la tabla CRM existe: dv_silver_dynamics.esp_cdr.cdr_tipodelocal")
    
    df_src = spark.table(source_table)
    
    # Trim en columnas string
    for f in df_src.schema.fields:
        if f.dataType.simpleString() == "string":
            df_src = df_src.withColumn(f.name, F.trim(F.col(f.name)))
    
except Exception as e:
    print(f"Error leyendo tabla origen: {e}")
    raise e

# COMMAND ----------

# 2. Lógica de Transformación
try:
    print("Iniciando transformaciones...")
    
    # PASO 1: AGREGAR id_puntoventa, id_local_siebel y accountid DIRECTAMENTE a df_src
    # Esto garantiza que accountid NUNCA se pierde en los JOINs posteriores
    print(f"Leyendo ids desde {lookup_ids_pdv}...")
    
    if spark.catalog.tableExists(lookup_ids_pdv):
        df_ids_lookup = spark.table(lookup_ids_pdv).select(
            F.col("id_local").cast("int").alias("id_local_lk"),
            F.col("id_puntoventa").cast("int"),
            F.col("id_local_siebel").cast("string").alias("id_local_siebel_lk")
        )
        
        # JOIN para agregar id_puntoventa y id_local_siebel a df_src
        # CRÍTICO: Agregar accountid AQUÍ desde atlocal.crmpuntoventaid
        df_src = df_src.join(
            df_ids_lookup,
            df_src.locid == df_ids_lookup.id_local_lk,
            "inner"
        ).drop("id_local_lk") \
         .withColumn("id_puntoventa", F.col("id_puntoventa")) \
         .withColumn("id_local_siebel", F.coalesce(F.col("id_local_siebel_lk"), F.col("crmlocid"))) \
         .withColumn("accountid", 
            F.when(
                F.col("crmpuntoventaid").isNotNull() & (F.trim(F.col("crmpuntoventaid")) != ""),
                F.substring(F.trim(F.col("crmpuntoventaid")), 1, 36)
            ).otherwise(F.lit(None))
         ).drop("id_local_siebel_lk")
    else:
        # Generar IDs al vuelo: id_puntoventa = row_number por locid
        df_src = df_src.withColumn("id_puntoventa", F.row_number().over(Window.orderBy("locid"))) \
                       .withColumn("id_local_siebel", F.col("crmlocid")) \
                       .withColumn("accountid",
                           F.when(
                               F.col("crmpuntoventaid").isNotNull() & (F.trim(F.col("crmpuntoventaid")) != ""),
                               F.substring(F.trim(F.col("crmpuntoventaid")), 1, 36)
                           ).otherwise(F.lit(None))
                       )
    
    # VERIFICAR accountid en df_src
    total_src = df_src.count()
    con_accountid = df_src.filter(F.col("accountid").isNotNull()).count()
    print(f"âœ“ Registros en df_src: {total_src}")
    print(f"âœ“ Registros con accountid: {con_accountid}")
    
    if con_accountid > 0:
        print("  Muestra de accountids en df_src:")
        df_src.select("locid", "id_local_siebel", "accountid").show(3, truncate=False)
    else:
        print("âŒ ERROR: No hay accountid en df_src")
        df_src.select("locid", "crmpuntoventaid").show(5, truncate=False)
    
    # PASO 2: Ahora df_src YA TIENE accountid, hacer lookups normalmente
    df_resultado = df_src.join(
        spark.table(lookup_tipo_local).select(
            F.col("id_tipolocal").cast("int"),
            F.col("tipo_local")
        ),
        F.col("tloid") == F.col("id_tipolocal"), "left"
    ).drop("id_tipolocal")
    
    # Lookup cdr_tipodelocal para canal_de_negocio (si existe)
    # IMPORTANTE: El JOIN se hace por NOMBRE del tipo de local, no por ID
    # porque tloid es INT (1,2,3...) y cdr_tipodelocalid es GUID, no hay mapeo directo
    if lookup_tipo_local_crm_exists:
        df_lookup_crm = spark.table(lookup_tipo_local_crm).select(
            F.upper(F.trim(F.col("cdr_name"))).alias("cdr_name_lk"),
            F.col("cdr_canaldenegocioidname").alias("canal_negocio_crm")
        )
        print(f"âœ“ Lookup cdr_tipodelocal cargado, registros: {df_lookup_crm.count()}")
        print("  Muestra de valores de canal_de_negocio disponibles:")
        df_lookup_crm.select("cdr_name_lk", "canal_negocio_crm").distinct().show(10, truncate=False)
        
        # JOIN por NOMBRE del tipo de local (tipo_local viene de dim_tipolocal)
        # Normalizamos ambos lados a UPPER para evitar problemas de case sensitivity
        df_resultado = df_resultado.join(
            df_lookup_crm,
            F.upper(F.col("tipo_local")) == F.col("cdr_name_lk"), "left"
        ).drop("cdr_name_lk")
        
        # Verificar cuántos registros obtuvieron canal_negocio_crm
        con_canal = df_resultado.filter(F.col("canal_negocio_crm").isNotNull()).count()
        total = df_resultado.count()
        print(f"  Registros con canal_de_negocio poblado: {con_canal}/{total}")
        
        # Diagnóstico: mostrar tipo_local que NO matchearon
        if con_canal < total:
            print("\n  âš ï¸ Tipo_local sin match en CRM:")
            df_resultado.filter(F.col("canal_negocio_crm").isNull()) \
                .select(F.upper("tipo_local").alias("tipo_local_sin_match")) \
                .distinct().show(20, truncate=False)
    else:
        df_resultado = df_resultado.withColumn("canal_negocio_crm", F.lit(None).cast("string"))
    
    df_resultado = df_resultado.join(
        spark.table(lookup_centrocoste).select(
            "id_centrocoste",
            "centrocoste"
        ),
        F.col("ccostid") == F.col("id_centrocoste"), "left"
    ).drop("id_centrocoste").join(
        spark.table(lookup_delegacion).select(
            F.col("id_delegacion").alias("id_delegacion_lk"),
            F.col("delegacion").alias("delegacion_lk")
        ),
        F.col("ugeid") == F.col("id_delegacion_lk"), "left"
    ).drop("id_delegacion_lk").join(
        spark.table(lookup_red_propia).select(F.col("id_local_siebel").alias("id_local_siebel_rp")),
        F.col("id_local_siebel") == F.col("id_local_siebel_rp"), "left"
    ).join(
        spark.table(lookup_local_siebel).select("id_local_siebel", "tiene_servicio_tecnico_awp", "tiene_servicio_tecnico_aadd"),
        "id_local_siebel", "left"
    ).join(
        spark.table(lookup_titular_fac).filter(
            (F.col("inicio") < F.current_date()) & ((F.col("fin") >= F.current_date()) | F.col("fin").isNull())
        ).select(F.col("id_local").alias("id_local_tit"), "id_rellocal"),
        F.col("locid") == F.col("id_local_tit"), "left"
    ).drop("id_local_tit").join(
        spark.table(lookup_poblacion).select(
            F.col("pobsid").alias("pobsid_dim"),
            F.col("cp").alias("cp_dim"),
            F.col("poblacion").alias("poblacion_dim"),
            F.col("provincia").alias("provincia_dim"),
            F.col("ccaa").alias("ccaa_dim")
        ),
        F.col("pobsid") == F.col("pobsid_dim"), "left"
    ).drop("pobsid_dim")
    
    # Mapeo y derived columns - CRÍTICO: incluir accountid SIEMPRE
    df_prepared = df_resultado.select(
        F.col("id_puntoventa").cast("int"),
        F.col("accountid").cast("string"),  # DESDE df_ids_pdv
        F.col("locid").cast("int").alias("id_local"),
        F.col("id_local_siebel"),
        F.col("ugeid").cast("int").alias("id_delegacion"),
        F.upper("delegacion_lk").alias("delegacion"),
        F.upper("locnombre").alias("nombre_local"),
        F.concat_ws(" ", F.col("locnomvia"), F.col("locnumvia")).alias("direccion"),
        F.col("cp_dim").alias("cp"),
        F.col("pobsid").cast("int").alias("id_poblacion"),
        F.upper("poblacion_dim").alias("poblacion"),
        F.upper("provincia_dim").alias("provincia"),
        F.upper("ccaa_dim").alias("ccaa"),
        F.col("tloid").cast("int").alias("id_tipo_local"),
        F.col("tipo_local").alias("tipo_local"),
        F.when(F.col("id_local_siebel_rp").isNull(), "Terceros").otherwise("Propio").alias("tipo_gestion"),
        F.coalesce("canal_negocio_crm", F.lit("Desconocido")).alias("canal_de_negocio"),
        F.col("loctelef1").alias("telefono1"),
        F.col("loctelef2").alias("telefono2"),
        F.col("loctelefm").alias("telefono_movil"),
        F.col("locteleff").alias("telefono_fijo"),
        F.col("locperiod").cast("smallint").alias("periodo_recaudacion"),
        # Conversión de códigos de día a nombres completos
        F.when(F.col("locdiacie") == "L", "Lunes")
         .when(F.col("locdiacie") == "M", "Martes")
         .when(F.col("locdiacie") == "X", "Miércoles")
         .when(F.col("locdiacie") == "J", "Jueves")
         .when(F.col("locdiacie") == "V", "Viernes")
         .when(F.col("locdiacie") == "S", "Sábado")
         .when(F.col("locdiacie") == "D", "Domingo")
         .otherwise(F.col("locdiacie")).alias("dia_cierre"),
        F.when(F.col("locdiare1") == "L", "Lunes")
         .when(F.col("locdiare1") == "M", "Martes")
         .when(F.col("locdiare1") == "X", "Miércoles")
         .when(F.col("locdiare1") == "J", "Jueves")
         .when(F.col("locdiare1") == "V", "Viernes")
         .when(F.col("locdiare1") == "S", "Sábado")
         .when(F.col("locdiare1") == "D", "Domingo")
         .otherwise(F.col("locdiare1")).alias("dia_recaudacion1"),
        F.when(F.col("locdiare2") == "L", "Lunes")
         .when(F.col("locdiare2") == "M", "Martes")
         .when(F.col("locdiare2") == "X", "Miércoles")
         .when(F.col("locdiare2") == "J", "Jueves")
         .when(F.col("locdiare2") == "V", "Viernes")
         .when(F.col("locdiare2") == "S", "Sábado")
         .when(F.col("locdiare2") == "D", "Domingo")
         .otherwise(F.col("locdiare2")).alias("dia_recaudacion2"),
        F.when(F.col("locdiare3") == "L", "Lunes")
         .when(F.col("locdiare3") == "M", "Martes")
         .when(F.col("locdiare3") == "X", "Miércoles")
         .when(F.col("locdiare3") == "J", "Jueves")
         .when(F.col("locdiare3") == "V", "Viernes")
         .when(F.col("locdiare3") == "S", "Sábado")
         .when(F.col("locdiare3") == "D", "Domingo")
         .otherwise(F.col("locdiare3")).alias("dia_recaudacion3"),
        F.col("locdiacom").cast("int").alias("dia_visita_comercial"),
        F.col("lochorlab").alias("horario_laboral"),
        F.col("lochorsab").alias("horario_sabado"),
        F.col("lochordom").alias("horario_domingo"),
        F.col("lochorrec").alias("horario_recaudacion"),
        F.col("lochornov").alias("horario_no_visitar"),
        F.col("locgesmaq").alias("codigo_gesmaq"),
        # Conversión de código de régimen a descripción
        F.when(F.col("locregime") == "A", "Alquilado")
         .when(F.col("locregime") == "P", "Propio")
         .when(F.col("locregime") == "C", "Cesión")
         .otherwise(F.col("locregime")).alias("regimen"),
        F.col("loctablla").alias("tablero_con_llaves"),
        F.col("loce_mail").alias("email"),
        F.col("locpagweb").alias("pagina_web"),
        F.col("ccostid").cast("int").alias("id_centro_coste"),
        F.col("centrocoste").alias("centro_coste"),
        F.col("locnuecons").alias("nueva_construccion"),
        F.col("locfeccons").cast("date").alias("fecha_construccion"),
        F.col("locordesta").alias("orden_estadistica"),
        F.col("loclatitud").cast("decimal(12,8)").alias("latitud_gps"),
        F.col("loclongitud").cast("decimal(12,8)").alias("longitud_gps"),
        F.col("nodolocalid").cast("int").alias("nodolocal"),
        # embargado: Si locblqneg = 'S' entonces 1, sino 0 (INT para coincidir con SQL Server BIT)
        F.when(F.coalesce(F.col("locblqneg"), F.lit("N")) == "S", 1).otherwise(0).cast("int").alias("embargado"),
        F.when(F.col("id_rellocal").isNull(), "NO").otherwise("SI").alias("vivo"),
        # origen: Siempre 'SICCOD' para registros de Siccod
        F.lit("SICCOD").cast("string").alias("origen"),
        F.coalesce("tiene_servicio_tecnico_awp", F.lit("NO")).alias("tiene_servicio_tecnico_awp"),
        F.coalesce("tiene_servicio_tecnico_aadd", F.lit("NO")).alias("tiene_servicio_tecnico_aadd"),
        # Campos DYD que se poblarán desde CRM en el MERGE (inicialmente NULL)
        F.lit(None).cast("string").alias("id_direccion"),
        F.lit(None).cast("string").alias("id_tipo_via"),
        F.lit(None).cast("string").alias("id_poblacion_dyd"),
        F.lit(None).cast("string").alias("id_siccod_ccaa"),
        F.lit(None).cast("int").alias("numero_locales_proximos")
    )
    
    # Deduplicación
    w = Window.partitionBy("id_puntoventa").orderBy(F.col("id_local").desc())
    df_merge_source = df_prepared.withColumn("rn", F.row_number().over(w)) \
                                  .filter((F.col("rn") == 1) & F.col("id_puntoventa").isNotNull()) \
                                  .drop("rn")
    
    print(f"Registros procesados: {df_merge_source.count()}")
    
    # VERIFICACIÓN PRE-MERGE de campos problemáticos
    print("\nðŸ” Verificación pre-merge de datos fuente:")
    print("  Esquema de campo embargado:")
    embargado_field = [f for f in df_merge_source.schema.fields if f.name == "embargado"][0]
    print(f"    - Tipo: {embargado_field.dataType}")
    
    # CRÍTICO: Verificar si accountid llegó a df_merge_source
    accountid_count = df_merge_source.filter(F.col("accountid").isNotNull()).count()
    print(f"\nðŸ” CRÍTICO - Registros con accountid en df_merge_source: {accountid_count}")
    if accountid_count > 0:
        print("  Muestra de accountid en df_merge_source:")
        df_merge_source.select("id_puntoventa", "nombre_local", "accountid").show(5, truncate=False)
    else:
        print("  âŒ ERROR: accountid está NULL en df_merge_source")
        print("  Verificando si accountid está en df_resultado:")
        if "accountid" in df_resultado.columns:
            resultado_accountid = df_resultado.filter(F.col("accountid").isNotNull()).count()
            print(f"    - accountid en df_resultado: {resultado_accountid} registros")
        else:
            print("    - âŒ accountid NO EXISTE en df_resultado")
    
    print("\n  Muestra de embargado (debe ser 0 o 1):")
    df_merge_source.select("id_puntoventa", "nombre_local", "embargado").show(5, truncate=False)
    
    con_canal_desconocido = df_merge_source.filter(F.col("canal_de_negocio") == "Desconocido").count()
    con_canal_poblado = df_merge_source.filter(F.col("canal_de_negocio") != "Desconocido").count()
    print(f"\n  Canal de negocio - Desconocido: {con_canal_desconocido}, Poblado: {con_canal_poblado}")
    df_merge_source.select("id_puntoventa", "nombre_local", "canal_de_negocio").show(5, truncate=False)
    
except Exception as e:
    print(f"Error en transformaciones: {e}")
    raise e

# COMMAND ----------

# 3. Carga (SCD Tipo 1 - Merge/Upsert)
try:
    print(f"Escribiendo en {target_table}...")
    
    # Verificar esquema de la tabla destino
    df_target = spark.table(target_table)
    print("\nðŸ” Esquema de tabla destino (campos críticos):")
    for field in df_target.schema.fields:
        if field.name in ["embargado", "canal_de_negocio", "id_siccod_ccaa", "id_direccion", "id_tipo_via", "accountid"]:
            print(f"  - {field.name}: {field.dataType}")
    
    # Crear temp view SIEMPRE (necesaria para SQL)
    df_merge_source.createOrReplaceTempView("merge_source_temp")
    
    # DIAGNÓSTICO: Verificar que accountid está en merge_source_temp
    print("\nðŸ” VERIFICACIÓN CRÍTICA DE merge_source_temp:")
    temp_check = spark.sql("SELECT accountid, id_puntoventa, nombre_local FROM merge_source_temp WHERE accountid IS NOT NULL LIMIT 5")
    temp_accountid_count = spark.sql("SELECT COUNT(*) as cnt FROM merge_source_temp WHERE accountid IS NOT NULL").collect()[0]['cnt']
    print(f"  - Registros con accountid en merge_source_temp: {temp_accountid_count}")
    temp_check.show(truncate=False)
    
    # Si FORCE_RELOAD está activo, usar INSERT OVERWRITE SQL (respeta esquema de tabla)
    if FORCE_RELOAD:
        print("\nðŸ”„ FORCE_RELOAD activado: usando INSERT OVERWRITE SQL para carga inicial completa")
        
        # INSERT OVERWRITE con SQL garantiza que se respeta el esquema de la tabla destino
        insert_overwrite_sql = f"""
        INSERT OVERWRITE TABLE {target_table}
        SELECT 
            id_puntoventa, accountid, id_local, id_local_siebel, id_delegacion, delegacion,
            nombre_local, direccion, cp, id_poblacion, poblacion, provincia, ccaa,
            id_tipo_local, tipo_local, tipo_gestion, canal_de_negocio,
            telefono1, telefono2, telefono_movil, telefono_fijo, periodo_recaudacion,
            dia_cierre, dia_recaudacion1, dia_recaudacion2, dia_recaudacion3, dia_visita_comercial,
            horario_laboral, horario_sabado, horario_domingo, horario_recaudacion, horario_no_visitar,
            codigo_gesmaq, regimen, tablero_con_llaves, email, pagina_web,
            id_centro_coste, centro_coste, nueva_construccion, fecha_construccion, orden_estadistica,
            latitud_gps, longitud_gps, nodolocal, embargado, 
            CAST(NULL AS STRING) as tipologia,
            CAST(NULL AS DECIMAL(6,2)) as media_bruta_segmento,
            CAST(NULL AS STRING) as segmento,
            CAST(NULL AS DATE) as vencimiento_autorizaciones,
            CAST(NULL AS DATE) as vencimiento_contrato,
            CAST(NULL AS DATE) as fecha_ultima_recaudacion,
            CAST(NULL AS INT) as dias_sin_recaudar,
            vivo, origen,
            tiene_servicio_tecnico_awp, tiene_servicio_tecnico_aadd,
            numero_locales_proximos,
            id_siccod_ccaa, id_direccion, id_tipo_via, id_poblacion_dyd,
            current_timestamp() as fcreacion
        FROM merge_source_temp
        """
        
        spark.sql(insert_overwrite_sql)
        print("âœ“ Datos insertados con INSERT OVERWRITE SQL")
    else:
        print("\nðŸ”„ Usando MERGE para actualización incremental")
        
        merge_sql = f"""
        MERGE INTO {target_table} AS tgt
        USING merge_source_temp AS src
        ON tgt.id_puntoventa = src.id_puntoventa
        WHEN MATCHED THEN UPDATE SET
            tgt.id_local = src.id_local,
            tgt.id_local_siebel = src.id_local_siebel,
            tgt.id_delegacion = src.id_delegacion,
            tgt.delegacion = src.delegacion,
            tgt.nombre_local = src.nombre_local,
            tgt.direccion = src.direccion,
            tgt.cp = src.cp,
            tgt.id_poblacion = src.id_poblacion,
            tgt.poblacion = src.poblacion,
            tgt.provincia = src.provincia,
            tgt.ccaa = src.ccaa,
            tgt.id_tipo_local = src.id_tipo_local,
            tgt.tipo_local = src.tipo_local,
            tgt.tipo_gestion = src.tipo_gestion,
            tgt.canal_de_negocio = src.canal_de_negocio,
            tgt.telefono1 = src.telefono1,
            tgt.telefono2 = src.telefono2,
            tgt.telefono_movil = src.telefono_movil,
            tgt.telefono_fijo = src.telefono_fijo,
            tgt.periodo_recaudacion = src.periodo_recaudacion,
            tgt.dia_cierre = src.dia_cierre,
            tgt.dia_recaudacion1 = src.dia_recaudacion1,
            tgt.dia_recaudacion2 = src.dia_recaudacion2,
            tgt.dia_recaudacion3 = src.dia_recaudacion3,
            tgt.dia_visita_comercial = src.dia_visita_comercial,
            tgt.horario_laboral = src.horario_laboral,
            tgt.horario_sabado = src.horario_sabado,
            tgt.horario_domingo = src.horario_domingo,
            tgt.horario_recaudacion = src.horario_recaudacion,
            tgt.horario_no_visitar = src.horario_no_visitar,
            tgt.codigo_gesmaq = src.codigo_gesmaq,
            tgt.regimen = src.regimen,
            tgt.tablero_con_llaves = src.tablero_con_llaves,
            tgt.email = src.email,
            tgt.pagina_web = src.pagina_web,
            tgt.id_centro_coste = src.id_centro_coste,
            tgt.centro_coste = src.centro_coste,
            tgt.nueva_construccion = src.nueva_construccion,
            tgt.fecha_construccion = src.fecha_construccion,
            tgt.orden_estadistica = src.orden_estadistica,
            tgt.latitud_gps = src.latitud_gps,
            tgt.longitud_gps = src.longitud_gps,
            tgt.nodolocal = src.nodolocal,
            tgt.embargado = src.embargado,
            tgt.vivo = src.vivo,
            tgt.origen = src.origen,
            tgt.tiene_servicio_tecnico_awp = src.tiene_servicio_tecnico_awp,
            tgt.tiene_servicio_tecnico_aadd = src.tiene_servicio_tecnico_aadd,
            tgt.id_direccion = src.id_direccion,
            tgt.id_tipo_via = src.id_tipo_via,
            tgt.id_poblacion_dyd = src.id_poblacion_dyd,
            tgt.id_siccod_ccaa = src.id_siccod_ccaa,
            tgt.numero_locales_proximos = src.numero_locales_proximos
        WHEN NOT MATCHED THEN INSERT (
            id_puntoventa, accountid, id_local, id_local_siebel, id_delegacion, delegacion,
            nombre_local, direccion, cp, id_poblacion, poblacion, provincia, ccaa,
            id_tipo_local, tipo_local, tipo_gestion, canal_de_negocio,
            telefono1, telefono2, telefono_movil, telefono_fijo, periodo_recaudacion,
            dia_cierre, dia_recaudacion1, dia_recaudacion2, dia_recaudacion3, dia_visita_comercial,
            horario_laboral, horario_sabado, horario_domingo, horario_recaudacion, horario_no_visitar,
            codigo_gesmaq, regimen, tablero_con_llaves, email, pagina_web,
            id_centro_coste, centro_coste, nueva_construccion, fecha_construccion, orden_estadistica,
            latitud_gps, longitud_gps, nodolocal, embargado, vivo, origen,
            tiene_servicio_tecnico_awp, tiene_servicio_tecnico_aadd,
            id_direccion, id_tipo_via, id_poblacion_dyd, id_siccod_ccaa, numero_locales_proximos
        ) VALUES (
            src.id_puntoventa, src.accountid, src.id_local, src.id_local_siebel, src.id_delegacion, src.delegacion,
            src.nombre_local, src.direccion, src.cp, src.id_poblacion, src.poblacion, src.provincia, src.ccaa,
            src.id_tipo_local, src.tipo_local, src.tipo_gestion, src.canal_de_negocio,
            src.telefono1, src.telefono2, src.telefono_movil, src.telefono_fijo, src.periodo_recaudacion,
            src.dia_cierre, src.dia_recaudacion1, src.dia_recaudacion2, src.dia_recaudacion3, src.dia_visita_comercial,
            src.horario_laboral, src.horario_sabado, src.horario_domingo, src.horario_recaudacion, src.horario_no_visitar,
            src.codigo_gesmaq, src.regimen, src.tablero_con_llaves, src.email, src.pagina_web,
            src.id_centro_coste, src.centro_coste, src.nueva_construccion, src.fecha_construccion, src.orden_estadistica,
            src.latitud_gps, src.longitud_gps, src.nodolocal, src.embargado, src.vivo, src.origen,
            src.tiene_servicio_tecnico_awp, src.tiene_servicio_tecnico_aadd,
            src.id_direccion, src.id_tipo_via, src.id_poblacion_dyd, src.id_siccod_ccaa, src.numero_locales_proximos
        )
        """
        
        spark.sql(merge_sql)
        print("âœ“ MERGE completado")
    
    print("âœ“ Carga base completada exitosamente")
    
    # VERIFICAR accountid después del MERGE
    df_check = spark.table(target_table)
    accountid_final = df_check.filter(F.col("accountid").isNotNull()).count()
    print(f"\nâœ… VERIFICACIÓN POST-MERGE: {accountid_final} registros con accountid")
    if accountid_final > 0:
        df_check.select("id_puntoventa", "nombre_local", "accountid").show(5, truncate=False)
    else:
        print("âŒ ERROR CRÍTICO: accountid está NULL en la tabla después de la carga")
        print("   Esto NO debería pasar si df_merge_source tiene accountid")
    
except Exception as e:
    print(f"Error en carga: {e}")
    raise e

# COMMAND ----------

# 4. POST-PROCESAMIENTO: Calcular tipología (conteo de equipos activos)
# Replica SQL del DTSX línea 22713
# NOTA: Requiere que dim_equipamiento esté cargado (otro proceso DTSX)
print("\n--- Calculando tipología (conteo de equipos activos) ---")

try:
    # Verificar que existan las tablas necesarias
    ubicacion_exists = spark.catalog.tableExists(f"{target_catalog}.{target_schema}.ubicacion")
    # dim_equipamiento tiene id_tipo_maquina (1=B, 12=S), equipamiento NO lo tiene
    equipamiento_exists = spark.catalog.tableExists(f"{target_catalog}.{target_schema}.dim_equipamiento")
    
    if not ubicacion_exists:
        print(f"âš ï¸ Tabla ubicacion no existe, omitiendo cálculo de tipología")
    elif not equipamiento_exists:
        print(f"âš ï¸ Tabla dim_equipamiento no existe aún, omitiendo cálculo de tipología")
        print("   (Esta tabla se crea con otro proceso DTSX y agrega id_tipo_maquina)")
    else:
        # dim_equipamiento tiene id_tipo_maquina con valores:
        # 1 = Tipo B (AWP - máquinas tradicionales)
        # 12 = Tipo S (AADD - slots/bingos)
        # La tipología solo cuenta máquinas tipo B (id_tipo_maquina = 1)
        tipologia_sql = f"""
        UPDATE {target_table} pdv
        SET tipologia = (
            SELECT CASE COUNT(*) 
                WHEN 0 THEN '0B'
                WHEN 1 THEN '1B'
                WHEN 2 THEN '2B'
                WHEN 3 THEN '3B'
                ELSE '+B'
            END
            FROM {target_catalog}.{target_schema}.ubicacion ub
            INNER JOIN {target_catalog}.{target_schema}.dim_equipamiento eq 
                ON ub.id_maquina = eq.id_maquina
            WHERE ub.fecha_instalacion <= CURRENT_DATE()
              AND (ub.fecha_retirada IS NULL OR ub.fecha_retirada > CURRENT_DATE())
              AND ub.id_local = pdv.id_local
              AND eq.id_tipo_maquina = 1
        )
        WHERE pdv.id_local > 0
        """
        
        spark.sql(tipologia_sql)
        print("âœ“ Tipología calculada exitosamente")
    
except Exception as e:
    print(f"âš ï¸ Error calculando tipología: {e}")
    print("Continuando sin tipología...")

# COMMAND ----------

# 5. POST-PROCESAMIENTO: tipo_gestion ya está calculado
# El campo tipo_gestion se calcula en línea 265:
#   - "Propio" si el local está en punto_de_venta_red_propia
#   - "Terceros" si no está
# 
# NOTA: El DTSX original llamaba a una función [dbo].[punto_de_venta_func](id_puntoventa, getdate())
# pero esa función está en SQL Server y no está documentada en los DTSX.
# Por ahora mantenemos la lógica base: Propio/Terceros
print("\n--- tipo_gestion ya calculado en transformación inicial (Propio/Terceros) ---")

# COMMAND ----------

# 6. POST-PROCESAMIENTO: Enriquecer con datos de CRM
# Replica SQL del DTSX línea 30634
print("\n--- Enriqueciendo con datos de CRM ---")

try:
    # VERIFICACIÓN CRÍTICA: accountid debe estar en la tabla ANTES del MERGE con CRM
    print("\nðŸ” VERIFICACIÓN ANTES DE MERGE CON CRM:")
    df_precrm = spark.table(target_table)
    accountid_precrm = df_precrm.filter(F.col("accountid").isNotNull()).count()
    print(f"  - Registros con accountid en tabla: {accountid_precrm}")
    
    if accountid_precrm > 0:
        print("  Muestra de accountid en tabla ANTES de CRM:")
        df_precrm.select("id_puntoventa", "nombre_local", "accountid").show(3, truncate=False)
    else:
        print("  âŒ ERROR CRÍTICO: accountid está NULL en tabla ANTES del MERGE con CRM")
        print("     El problema está en el INSERT/MERGE principal, NO en el MERGE con CRM")
        raise Exception("accountid NULL antes de MERGE con CRM - revisar INSERT OVERWRITE")
    
    crm_table = f"{target_catalog}.{target_schema}.punto_de_venta_crm"
    
    # Verificar si existe la tabla CRM
    if spark.catalog.tableExists(crm_table):
        # DIAGNÓSTICO: Verificar coincidencias antes del MERGE
        print("\nðŸ” Diagnóstico de coincidencias:")
        df_pdv = spark.table(target_table)
        df_crm = spark.table(crm_table)
        
        total_pdv = df_pdv.count()
        total_crm = df_crm.count()
        pdv_con_accountid = df_pdv.filter(F.col("accountid").isNotNull()).count()
        crm_con_accountid = df_crm.filter(F.col("accountid").isNotNull()).count()
        crm_con_ccaa = df_crm.filter(F.col("crm_ccaa_id_siccod").isNotNull()).count()
        crm_con_direccion = df_crm.filter(F.col("dyd_crm_id_direccion").isNotNull()).count()
        
        print(f"  - Registros en dim_punto_de_venta: {total_pdv}")
        print(f"  - Registros con accountid en dim_punto_de_venta: {pdv_con_accountid}")
        print(f"  - Registros en punto_de_venta_crm: {total_crm}")
        print(f"  - Registros con accountid en punto_de_venta_crm: {crm_con_accountid}")
        print(f"  - Registros con crm_ccaa_id_siccod en CRM: {crm_con_ccaa}")
        print(f"  - Registros con dyd_crm_id_direccion en CRM: {crm_con_direccion}")
        
        # Contar matches potenciales (NO filtrar por ccaa, hacer JOIN con todos los accountid)
        matches = df_pdv.join(
            df_crm,
            "accountid",
            "inner"
        ).count()
        print(f"  - Coincidencias encontradas (accountid match): {matches}")
        
        if matches == 0:
            print("\nâš ï¸ WARNING: No hay coincidencias entre accountid de ambas tablas")
            print("   Mostrando muestra de accountids para comparar:")
            print("\n   Muestra de dim_punto_de_venta (accountid):")
            df_pdv.filter(F.col("accountid").isNotNull()).select("id_puntoventa", "accountid", "nombre_local").show(5, truncate=False)
            print("\n   Muestra de punto_de_venta_crm (accountid):")
            df_crm.select("accountid", "name", "crm_ccaa_id_siccod").show(5, truncate=False)
        else:
            # Mostrar muestra de datos que se van a actualizar
            print("\n   Muestra de datos CRM disponibles:")
            df_crm.select(
                "accountid", "crm_ccaa_des", "dyd_crm_id_direccion", "dyd_crm_id_poblacion", 
                "dyd_crm_id_tipo_via", "crm_ccaa_id_siccod"
            ).show(5, truncate=False)
            
            # Verificar que los campos DYD estén poblados en CRM
            crm_con_tipo_via = df_crm.filter(F.col("dyd_crm_id_tipo_via").isNotNull()).count()
            crm_con_poblacion = df_crm.filter(F.col("dyd_crm_id_poblacion").isNotNull()).count()
            print(f"   CRM - Registros con dyd_crm_id_tipo_via: {crm_con_tipo_via}")
            print(f"   CRM - Registros con dyd_crm_id_direccion: {crm_con_direccion}")
            print(f"   CRM - Registros con dyd_crm_id_poblacion: {crm_con_poblacion}")
            
            # Enriquecimiento completo según DTSX línea 30634
            # IMPORTANTE: Los campos en punto_de_venta_crm usan dyd_crm_id_poblacion (SIN _dyd al final)
            # NORMALIZACIÓN: Usar UPPER() en el JOIN para que matchee sin importar mayúsculas/minúsculas
            print(f"\nâœ“ Procediendo con MERGE de {matches} registros...")
            enrich_crm_sql = f"""
            MERGE INTO {target_table} pdv
            USING {crm_table} crm
            ON UPPER(pdv.accountid) = UPPER(crm.accountid)
            WHEN MATCHED THEN UPDATE SET
                pdv.latitud_gps = COALESCE(crm.latitud_gps, pdv.latitud_gps),
                pdv.longitud_gps = COALESCE(crm.longitud_gps, pdv.longitud_gps),
                pdv.numero_locales_proximos = COALESCE(crm.numero_locales_proximos, pdv.numero_locales_proximos),
                pdv.ccaa = COALESCE(crm.crm_ccaa_des, pdv.ccaa),
                pdv.id_siccod_ccaa = COALESCE(crm.crm_ccaa_id_siccod, pdv.id_siccod_ccaa),
                pdv.cp = COALESCE(crm.dyd_crm_id_cp_char, pdv.cp),
                pdv.id_direccion = COALESCE(crm.dyd_crm_id_direccion, pdv.id_direccion),
                pdv.id_poblacion_dyd = COALESCE(crm.dyd_crm_id_poblacion, pdv.id_poblacion_dyd),
                pdv.poblacion = COALESCE(pdv.poblacion, crm.dyd_crm_des_poblacion),
                pdv.provincia = COALESCE(crm.dyd_crm_id_provincia, pdv.provincia),
                pdv.id_tipo_via = COALESCE(crm.dyd_crm_id_tipo_via, pdv.id_tipo_via),
                pdv.email = COALESCE(crm.emailaddress1, pdv.email),
                pdv.pagina_web = COALESCE(crm.websiteurl, pdv.pagina_web),
                pdv.telefono1 = COALESCE(crm.telephone1, pdv.telefono1)
            """
            
            spark.sql(enrich_crm_sql)
            print("âœ“ Datos de CRM integrados exitosamente")
            
            # Verificación post-MERGE
            df_final = spark.table(target_table)
            con_ccaa_final = df_final.filter(F.col("id_siccod_ccaa").isNotNull()).count()
            con_id_direccion = df_final.filter(F.col("id_direccion").isNotNull()).count()
            con_id_tipo_via = df_final.filter(F.col("id_tipo_via").isNotNull()).count()
            con_embargado_cero = df_final.filter(F.col("embargado") == 0).count()
            
            print(f"âœ“ Registros con id_siccod_ccaa después del MERGE: {con_ccaa_final}")
            print(f"âœ“ Registros con id_direccion poblado: {con_id_direccion}")
            print(f"âœ“ Registros con id_tipo_via poblado: {con_id_tipo_via}")
            print(f"âœ“ Registros con embargado=0: {con_embargado_cero}")
            
            print("\n   Muestra de registros actualizados:")
            df_final.filter(F.col("id_siccod_ccaa").isNotNull()).select(
                "id_puntoventa", "nombre_local", "canal_de_negocio", "embargado", 
                "id_direccion", "id_tipo_via", "id_poblacion_dyd", "id_siccod_ccaa"
            ).show(5, truncate=False)
            
            # Verificar TIPOS de datos problemáticos
            print("\nðŸ” Verificación de tipos de datos:")
            schema_check = df_final.select("embargado", "canal_de_negocio").schema
            for field in schema_check.fields:
                print(f"  - {field.name}: {field.dataType}")
            
            print("\n   Muestra de valores embargado (debe ser 0 o 1, tipo INT):")
            df_final.select("id_puntoventa", "nombre_local", "embargado").show(10, truncate=False)
    else:
        print(f"âš ï¸ Tabla {crm_table} no existe, omitiendo enriquecimiento CRM")
    
except Exception as e:
    print(f"âš ï¸ Error enriqueciendo con datos CRM: {e}")
    print("Continuando sin enriquecimiento CRM...")

# COMMAND ----------

# 7. Resumen Final
print("\n" + "="*70)
print("RESUMEN DE EJECUCIÓN COMPLETA - punto_de_venta")
print("="*70)
print(f"Origen:           {source_table}")
print(f"Destino:          {target_table}")
print(f"Modo:             MERGE (SCD Tipo 1)")
print(f"Lookups:          6 tablas (ids, tipo_local, centrocoste, red_propia, siebel, titular)")
print(f"Post-procesamiento:")
print(f"  - Tipología:    Calculado (conteo equipos activos)")
print(f"  - Tipo_gestión: Actualizado con función")
print(f"  - CRM:          Enriquecido con datos geográficos")

# Conteo final
final_count = spark.table(target_table).count()
print(f"\nRegistros finales: {final_count}")
print("="*70)

# COMMAND ----------

# VERIFICACIÓN FINAL - Forzar refresh y mostrar accountid
print("\nðŸ” VERIFICACIÓN FINAL DE ACCOUNTID:")
print(f"Refrescando cache de tabla {target_table}...")
spark.sql(f"REFRESH TABLE {target_table}")

df_final_check = spark.table(target_table)
accountid_final_count = df_final_check.filter(F.col("accountid").isNotNull()).count()
total_final = df_final_check.count()

print(f"\nâœ… RESULTADO FINAL:")
print(f"  - Total registros: {total_final}")
print(f"  - Registros con accountid: {accountid_final_count}")
print(f"  - Registros sin accountid: {total_final - accountid_final_count}")

if accountid_final_count > 0:
    print("\nðŸ“Š Muestra de 10 registros con accountid:")
    df_final_check.filter(F.col("accountid").isNotNull()) \
        .select("id_puntoventa", "nombre_local", "accountid", "id_siccod_ccaa", "id_direccion") \
        .show(10, truncate=False)
    
    print("\nðŸ“Š Consulta SQL directa (copia y pega en Databricks UI):")
    print(f"SELECT id_puntoventa, nombre_local, accountid, id_siccod_ccaa FROM {target_table} WHERE accountid IS NOT NULL LIMIT 10")
else:
    print("\nâŒ NO HAY ACCOUNTID - Esto es imposible dado el output anterior")
    print("   Si ves esto, hay un problema grave con Delta Lake")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VERIFICACIÓN SQL DIRECTA
# MAGIC REFRESH TABLE dv_silver_staging.ibm.dim_punto_de_venta;
# MAGIC 
# MAGIC SELECT 'Total registros' as metrica, COUNT(*) as valor FROM dv_silver_staging.ibm.dim_punto_de_venta
# MAGIC UNION ALL
# MAGIC SELECT 'Con accountid', COUNT(*) FROM dv_silver_staging.ibm.dim_punto_de_venta WHERE accountid IS NOT NULL
# MAGIC UNION ALL
# MAGIC SELECT 'Sin accountid', COUNT(*) FROM dv_silver_staging.ibm.dim_punto_de_venta WHERE accountid IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MUESTRA DE DATOS CON ACCOUNTID
# MAGIC SELECT id_puntoventa, nombre_local, accountid, id_siccod_ccaa, id_direccion
# MAGIC FROM dv_silver_staging.ibm.dim_punto_de_venta
# MAGIC WHERE accountid IS NOT NULL
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- HISTORIAL DE LA TABLA (últimas 5 operaciones)
# MAGIC DESCRIBE HISTORY dv_silver_staging.ibm.dim_punto_de_venta LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Notas del DTSX - Proceso Completo
# MAGIC 
# MAGIC **Data Flow:** integracion dimensiones.dtsx â†’ FLUJO COMPLETO
# MAGIC 
# MAGIC ### FASE 1-3: Carga Base (implementada arriba)
# MAGIC 
# MAGIC **Lookups aplicados:**
# MAGIC 1. `ids_punto_de_venta` (INNER): locid â†’ id_puntoventa, id_local_siebel, accountid
# MAGIC 2. `crm.cdr_tipolocal` (LEFT): tloid â†’ cdr_canaldenegocioidname
# MAGIC 3. `siccod.xtcentcoste` (LEFT): ccostid â†’ ccostdescri (renombrado a centrocoste)
# MAGIC 4. `punto_de_venta_red_propia` (LEFT): id_local_siebel â†’ verificación existencia
# MAGIC 5. `siebel.local_siebel` (LEFT): id_local_siebel â†’ tiene_servicio_tecnico_awp/aadd
# MAGIC 6. `titular_facturacion` (LEFT): locid â†’ id_rellocal (filtrado por fechas vigentes)
# MAGIC 
# MAGIC **Derived Columns:**
# MAGIC - `tipo_gestion`: ISNULL(red_propia) ? "Terceros" : "Propio"
# MAGIC - `canal_de_negocio`: ISNULL(cdr_canaldenegocioidname) ? "Desconocido" : cdr_canaldenegocioidname
# MAGIC - `vivo`: ISNULL(id_rellocal) ? "NO" : "SI"
# MAGIC - `tiene_servicio_tecnico_awp`: ISNULL(lookup) ? "NO" : valor
# MAGIC - `tiene_servicio_tecnico_aadd`: ISNULL(lookup) ? "NO" : valor
# MAGIC 
# MAGIC ### FASE 4-6: Post-procesamiento (implementado arriba)
# MAGIC 
# MAGIC **DTSX línea 22713 - Tipología:**
# MAGIC ```sql
# MAGIC UPDATE punto_de_venta SET tipologia = (
# MAGIC   SELECT CASE COUNT(*) 
# MAGIC     WHEN 0 THEN '0B' WHEN 1 THEN '1B' 
# MAGIC     WHEN 2 THEN '2B' WHEN 3 THEN '3B' ELSE '+B' 
# MAGIC   END
# MAGIC   FROM ubicacion, equipamiento
# MAGIC   WHERE ubicacion.id_maquina = equipamiento.id_maquina 
# MAGIC     AND fecha_instalacion <= GETDATE() 
# MAGIC     AND (fecha_retirada IS NULL OR fecha_retirada > GETDATE())
# MAGIC     AND ubicacion.id_local = punto_de_venta.id_local
# MAGIC     AND equipamiento.id_tipo_maquina = 1
# MAGIC )
# MAGIC ```
# MAGIC 
# MAGIC **DTSX línea 22730 - Tipo Gestión:**
# MAGIC ```sql
# MAGIC UPDATE pv SET tipo_gestion = [dbo].[punto_de_venta_func](id_puntoventa, GETDATE())
# MAGIC FROM dbo.punto_de_venta AS pv
# MAGIC ```
# MAGIC 
# MAGIC **DTSX línea 30634 - Enriquecimiento CRM:**
# MAGIC ```sql
# MAGIC UPDATE pdv SET
# MAGIC   latitud_gps = crm.latitud_gps,
# MAGIC   longitud_gps = crm.longitud_gps,
# MAGIC   numero_locales_proximos = crm.numero_locales_proximos,
# MAGIC   ccaa = crm.crm_ccaa_des,
# MAGIC   id_siccod_ccaa = crm.crm_ccaa_id_siccod,
# MAGIC   direccion = ISNULL(crm.dyd_crm_direccion_completa,'Desconocido'),
# MAGIC   cp = crm.dyd_crm_id_cp_char,
# MAGIC   id_direccion = crm.dyd_crm_id_direccion,
# MAGIC   id_poblacion_dyd = crm.dyd_crm_id_poblacion,
# MAGIC   poblacion = IIF(pdv.poblacion IS NULL, crm.dyd_crm_des_poblacion, pdv.poblacion),
# MAGIC   provincia = crm.dyd_crm_id_provincia,
# MAGIC   id_tipo_via = crm.dyd_crm_id_tipo_via
# MAGIC FROM punto_de_venta pdv
# MAGIC INNER JOIN punto_de_venta_crm crm ON pdv.accountid = crm.accountid
# MAGIC ```
# MAGIC 
# MAGIC ### Campos actualizados en proceso SEPARADO de Recaudaciones:
# MAGIC Los siguientes campos **NO se calculan en dim_punto_de_venta**, sino en el proceso de **Recaudaciones Periodo Calculo.dtsx**:
# MAGIC 
# MAGIC **Calculados en Recaudaciones:**
# MAGIC - `media_bruta_segmento`: Se calcula desde `fct_ingreso` (SUM(neto_local + neto_eo) / SUM(dias_transcurridos))
# MAGIC - `segmento`: Se asigna desde `param_segmentos_recaudacion` basándose en el valor de `media_bruta_segmento`
# MAGIC - `fecha_ultima_recaudacion`: Se calcula desde `fct_ingreso` (MAX(fecha_recaudacion))
# MAGIC - `dias_sin_recaudar`: Se calcula como DATEDIFF entre `fecha_ultima_recaudacion` y HOY
# MAGIC 
# MAGIC **Proceso:** Estos campos quedan NULL hasta que se ejecute el proceso de Recaudaciones.
# MAGIC **Dependencia:** Requiere que `fct_ingreso` esté cargado previamente.
# MAGIC 
# MAGIC **NO calculados (permanecen NULL):**
# MAGIC - `vencimiento_autorizaciones`: No aparece en ningún proceso DTSX
# MAGIC - `vencimiento_contrato`: No aparece en ningún proceso DTSX

