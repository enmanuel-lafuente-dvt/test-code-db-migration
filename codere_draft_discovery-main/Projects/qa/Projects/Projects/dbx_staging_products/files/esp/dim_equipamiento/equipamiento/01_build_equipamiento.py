# Databricks notebook source
# MAGIC %md
# MAGIC # ConstrucciÃ³n de Tabla Intermedia: Equipamiento
# MAGIC
# MAGIC **Fuente SSIS:** 02_build_equipamiento
# MAGIC
# MAGIC Este notebook construye la tabla intermedia `equipamiento` combinando datos de SICCOD,
# MAGIC enriqueciendo con tablas maestras y aplicando lÃ³gica de negocio compleja.
# MAGIC
# MAGIC ## Flujo del Proceso
# MAGIC
# MAGIC 1. **Truncate:** Limpieza de tabla intermedia
# MAGIC 2. **Carga Base:** Lectura desde atmaquina (Silver)
# MAGIC 3. **SituaciÃ³n FÃ­sica:** ActualizaciÃ³n de valores por defecto
# MAGIC 4. **Sociedades:** 5 actualizaciones (FacturaciÃ³n, Propietaria, Documental, SAP, Defaults)
# MAGIC 5. **Ubicaciones:** Primera instalaciÃ³n, ubicaciÃ³n actual, inactividad
# MAGIC 6. **Fabricante:** Enriquecimiento con nombre
# MAGIC 7. **Complemento SIEBEL:** Datos adicionales del CRM (opcional)
# MAGIC
# MAGIC ## Prerequisitos
# MAGIC - Tablas maestras cargadas (ejecutar tablas_maestras primero)
# MAGIC - Acceso a Silver Layer (atmaquina)
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.equipamiento`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
from dbx_library.params import get_env
ENV = get_env()

source_catalog = get_catalog_name(base_catalog="silver_ibm", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

# MAGIC %md
# MAGIC ## ConfiguraciÃ³n

# COMMAND ----------

# Fecha de ejecuciÃ³n
fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha de ejecuciÃ³n: {fecha_ejecucion}")
print("=" * 80)

# Variables de configuraciÃ³n
source_schema = "siccod"
target_schema = "ibm"

# Tablas Silver SICCOD
table_atmaquina_full = f"{source_catalog}.{source_schema}.atmaquina"
table_atmodelo_full = f"{source_catalog}.{source_schema}.atmodelo"
table_xttipomaquina_full = f"{source_catalog}.{source_schema}.xttipomaquina"
table_xtunigestion_full = f"{source_catalog}.{source_schema}.xtunigestion"  # Tabla origen de delegaciones
table_xtcomunidad_full = f"{source_catalog}.{source_schema}.xtcomunidad"
table_htsitmaq_full = f"{source_catalog}.{source_schema}.htsitmaq"  # Tabla de situaciÃ³n fÃ­sica

# Tablas Maestras (Staging)
table_fabricante_full = f"{target_catalog}.{target_schema}.fabricante"
table_maquina_sociedad_full = f"{target_catalog}.{target_schema}.maquina_sociedad"
table_sociedad_full = f"{target_catalog}.{target_schema}.sociedad"
table_ubicacion_full = f"{target_catalog}.{target_schema}.ubicacion"
table_localinactividad_full = f"{target_catalog}.{target_schema}.localinactividad"
table_modelo_equipamiento_full = f"{target_catalog}.{target_schema}.modelo_equipamiento"

# Tabla Siebel (opcional)
table_siebel_full = f"{target_catalog}.{target_schema}.maquina_siebel"

# Tabla Destino
table_equipamiento_full = f"{target_catalog}.{target_schema}.equipamiento"

print(f"ðŸ“‚ Origen principal: {table_atmaquina_full}")
print(f"ðŸŽ¯ Destino: {table_equipamiento_full}")
print("=" * 80)



# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 1: Truncate/Limpiar Tabla Destino

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 1: Limpiando tabla equipamiento...")
print("=" * 80)

try:
    spark.sql(f"DELETE FROM {table_equipamiento_full} WHERE 1=1")
    print("âœ… Tabla equipamiento limpiada")
except Exception as e:
    print(f"âš ï¸ Tabla no existe o error: {e}")
    print("   Se crearÃ¡ en la primera carga")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 2: Carga Base desde atmaquina

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 2: Carga base desde atmaquina y tablas para LOOKUPs...")
print("=" * 80)

try:
    print("  ðŸ“¥ Cargando tablas fuente...")
    df_atmaquina = spark.table(table_atmaquina_full)
    
    # âš ï¸ EXCLUSIÃ“N CRÃTICA: MÃ¡quina 152571 excluida segÃºn lÃ³gica SSIS original
    # DTSX: WHERE maqid <> 152571
    df_atmaquina = df_atmaquina.filter(F.col("maqid") != 152571)
    print(f"  âš ï¸ ExclusiÃ³n aplicada: maqid <> 152571")
    
    df_modelo = spark.table(table_atmodelo_full)
    df_tipo_maquina = spark.table(table_xttipomaquina_full)
    df_xtunigestion = spark.table(table_xtunigestion_full)  # Tabla de delegaciones (xtunigestion)
    df_comunidad = spark.table(table_xtcomunidad_full)
    df_modelo_equipamiento = spark.table(table_modelo_equipamiento_full)
    df_htsitmaq = spark.table(table_htsitmaq_full)  # Tabla de situaciÃ³n fÃ­sica
    
    # Preparar htsitmaq: obtener la Ãºltima situaciÃ³n por mÃ¡quina (MAX(idsitmaq))
    # Equivalente al DTSX: SELECT MAX(idsitmaq) FROM htsitmaq_stg WHERE maqid = atmaquina_stg.maqid
    print("  ðŸ”— Preparando tabla de situaciÃ³n fÃ­sica (htsitmaq)...")
    
    # Obtener el MAX(idsitmaq) por maqid
    df_htsitmaq_max = df_htsitmaq.groupBy("maqid").agg(
        F.max("idsitmaq").alias("max_idsitmaq")
    )
    
    # JOIN para obtener locid y almid de la Ãºltima situaciÃ³n
    df_htsitmaq_latest = df_htsitmaq_max.alias("hmax").join(
        df_htsitmaq.alias("hsit"),
        (F.col("hmax.maqid") == F.col("hsit.maqid")) & 
        (F.col("hmax.max_idsitmaq") == F.col("hsit.idsitmaq")),
        "inner"
    ).select(
        F.col("hmax.maqid").alias("maqid_sit"),
        F.col("hsit.locid").alias("locid_sit"),
        F.col("hsit.almid").alias("almid_sit")
    )
    
    print("  ðŸ”— Aplicando JOINs para enriquecimiento...")
    # JOIN con modelo para obtener descripciÃ³n, tipo y material SAP
    df_base = df_atmaquina.join(
        df_modelo.select(
            F.col("tmoid").alias("tmoid_modelo"),
            F.col("tmodescri").alias("modelo_desc"),
            F.col("tmaid").alias("tmaid_modelo"),
            F.col("tmomatnr").alias("material_sap_modelo")
        ),
        df_atmaquina.tmoid == F.col("tmoid_modelo"),
        "left"
    )
    
    # JOIN con tipo_maquina para obtener descripciÃ³n del tipo
    df_base = df_base.join(
        df_tipo_maquina.select(
            F.col("tmaid").alias("tmaid_tipo"),
            F.col("tmadescri").alias("tipo_maquina_desc")
        ),
        F.col("tmaid_modelo") == F.col("tmaid_tipo"),
        "left"
    )
    
    # JOIN con xtunigestion para obtener nombre de delegaciÃ³n
    # (xtunigestion es la tabla origen de delegaciones: ugeid = id_delegacion, ugedescri = nombre delegaciÃ³n)
    df_base = df_base.join(
        df_xtunigestion.select(
            F.col("ugeid").alias("ugeid_deleg"),
            F.col("ugedescri").alias("delegacion_desc")
        ),
        df_atmaquina.ugeid == F.col("ugeid_deleg"),
        "left"
    )
    
    # JOIN con comunidad para obtener nombre CCAA
    df_base = df_base.join(
        df_comunidad.select(
            F.col("coaid").alias("coaid_com"),
            F.col("coadescri").alias("ccaa_desc")
        ),
        df_atmaquina.coaid == F.col("coaid_com"),
        "left"
    )
    
    # JOIN con modelo_equipamiento para obtener datos SIEBEL (numero_puestos, multipuesto, linea_negocio, tipo_modelo, till_slot, jerarquias)
    # DTSX: JOIN modelo_equipamiento ON atmaquina_stg.tmoid = modelo_equipamiento.id_modelo
    df_base = df_base.join(
        df_modelo_equipamiento.select(
            F.col("id_modelo").alias("id_modelo_meq"),
            F.col("numero_puestos").alias("numero_puestos_modelo"),
            F.col("multipuesto").alias("multipuesto_modelo"),
            F.col("linea_negocio").alias("linea_negocio_modelo"),
            F.col("tipo_modelo").alias("tipo_modelo_modelo"),
            F.col("till_slot").alias("till_slot_modelo"),
            F.col("jerarquia_productos_negocio").alias("jerar_negocio_modelo"),
            F.col("jerarquia_productos_grupo").alias("jerar_grupo_modelo"),
            F.col("jerarquia_productos_subgrupo").alias("jerar_subgrupo_modelo")
        ),
        df_atmaquina.tmoid == F.col("id_modelo_meq"),
        "left"
    )
    
    # JOIN con htsitmaq para obtener situaciÃ³n fÃ­sica (locid, almid)
    # DTSX: (SELECT situacion_fisica FROM htsitmaq WHERE idsitmaq = MAX(idsitmaq) AND maqid = atmaquina.maqid)
    df_base = df_base.join(
        df_htsitmaq_latest,
        df_atmaquina.maqid == F.col("maqid_sit"),
        "left"
    )
    
    # LOOKUP a maquina_siebel para obtener id_equipo_sap y local_actual_siebel
    # DTSX (integracion dimensiones.dtsx): Lookup "maquina siebel"
    # Clave: crmmaqid (SICCOD) = id_maquina_siebel (maquina_siebel)
    # Devuelve: id_equipo_sap_lk, local_actual_siebel_lk
    print("  ðŸ”— Aplicando Lookup a maquina_siebel para id_equipo_sap y local_actual_siebel...")
    try:
        df_maquina_siebel = read_catalog(spark, target_catalog, target_schema, "maquina_siebel").select(
            F.col("id_maquina_siebel").alias("id_maquina_siebel_lk"),
            F.col("id_equipo_sap").alias("id_equipo_sap_lk"),
            F.col("local_actual_siebel").alias("local_actual_siebel_lk")
        )
        
        df_base = df_base.join(
            df_maquina_siebel,
            df_atmaquina.crmmaqid == F.col("id_maquina_siebel_lk"),
            "left"
        )
        print("  âœ… Lookup maquina_siebel aplicado")
    except Exception as e:
        print(f"  âš ï¸ No se pudo cargar maquina_siebel para lookup: {e}")
        print("  Continuando sin id_equipo_sap ni local_actual_siebel...")
        df_base = df_base.withColumn("id_equipo_sap_lk", F.lit(None).cast("int")) \
                         .withColumn("local_actual_siebel_lk", F.lit(None).cast("string"))
    
    print("  ðŸ”§ Aplicando transformaciones y mapeo de campos...")
    # Mapeo de campos segÃºn DDL real de equipamiento
    df_equipamiento_base = df_base.select(
        # PK: terminaljuego_id (generado desde codigo_maquina)
        F.coalesce(F.col("crmmaqid"), F.concat(F.lit("MAQ"), F.col("maqid").cast("string"))).alias("terminaljuego_id"),
        
        # IDs y cÃ³digos base
        F.col("maqid").cast("int").alias("id_maquina"),
        F.col("crmmaqid").alias("id_maquina_siebel"),
        F.col("codmaq").alias("codigo_maquina"),
        # DTSX (integracion dimensiones.dtsx): Lookup maquina_siebel -> id_equipo_sap_lk
        F.col("id_equipo_sap_lk").cast("int").alias("id_equipo_sap"),
        F.col("guidcrm").alias("cdr_equipamientoid"),
        
        # DelegaciÃ³n
        F.col("ugeid").cast("int").alias("id_delegacion"),
        F.col("delegacion_desc").alias("delegacion"),
        
        # Modelo y tipo mÃ¡quina (ENRIQUECIDO con LOOKUPs)
        F.col("tmoid").cast("int").alias("id_modelo"),
        F.col("tmoid").cast("string").alias("modelo_id"),
        F.col("modelo_desc").alias("modelo"),
        F.col("tmaid_modelo").cast("int").alias("id_tipo_maquina"),
        F.col("tipo_maquina_desc").alias("tipo_maquina"),
        
        # Fechas y aÃ±o
        F.year(F.col("maqfecfab")).alias("anyo"),
        
        # Comunidad autÃ³noma
        F.col("coaid").cast("int").alias("id_comunidad"),
        F.col("ccaa_desc").alias("ccaa"),
        
        # Campos derivados de codigo_maquina
        F.substring(F.col("codmaq"), 1, 2).alias("campo2_codigo_maquina"),
        
        # Otros campos base
        # DTSX: maqsersap -> numero_serie (NO maqnserie)
        F.col("maqsersap").alias("numero_serie"),
        F.col("maqnumgui").alias("guia_circulacion"),
        # DTSX: maqnumhom -> numero_explotacion
        F.col("maqnumhom").alias("numero_explotacion"),
        F.col("material_sap_modelo").alias("material_sap"),
        
        # Fabricante y proveedor (IDs - nombres se llenan despuÃ©s)
        F.col("fypidfab").cast("int").alias("id_fabricante"),
        F.lit(None).cast("string").alias("fabricante"),
        F.col("fypidpro").cast("int").alias("id_proveedor"),
        F.lit(None).cast("string").alias("proveedor"),
        
        # Fecha fabricaciÃ³n y antigÃ¼edad
        F.col("maqfecfab").cast("date").alias("fecha_fabricacion"),
        F.when(F.col("maqfecfab").isNotNull(), 
               F.year(F.current_date()) - F.year(F.col("maqfecfab"))
        ).otherwise(None).cast("int").alias("antiguedad"),
        
        # Flags y cargas - DTSX mapeos desde atmaquina_stg
        # maqsegesp -> seguimiento_especial, maqesreci -> transformada
        # maqcareo -> carga_eo, maqcarloc -> carga_local, maqcarter -> carga_terceros
        # maqcarrec -> carga_recaudacion, maqporpre -> porcentaje_premios
        F.col("maqsegesp").alias("seguimiento_especial"),
        F.col("maqesreci").alias("transformada"),
        F.col("maqcareo").cast("decimal(12,4)").alias("carga_eo"),
        F.col("maqcarloc").cast("decimal(12,4)").alias("carga_local"),
        F.col("maqcarter").cast("decimal(12,4)").alias("carga_terceros"),
        F.col("maqcarrec").cast("decimal(12,4)").alias("carga_recaudacion"),
        F.col("maqporpre").cast("decimal(7,4)").alias("porcentaje_premios"),
        
        # Fechas adicionales - DTSX: maqfecinsp -> vencimiento_inspeccion
        F.col("maqfecinsp").cast("date").alias("vencimiento_inspeccion"),
        F.col("maqfecnguia").cast("date").alias("expedicion"),
        F.col("maqnumhom").alias("homologacion"),
        
        # SituaciÃ³n fÃ­sica - LÃ³gica del DTSX basada en htsitmaq.locid y htsitmaq.almid:
        # CASE WHEN locid IS NULL THEN 
        #   (CASE WHEN almid IS NULL THEN 'Fuera de la explotaciÃ³n' ELSE 'AlmacÃ©n' END) 
        # ELSE 'Local' END
        F.when(F.col("locid_sit").isNotNull(), F.lit("Local"))
         .when(F.col("locid_sit").isNull() & F.col("almid_sit").isNotNull(), F.lit("AlmacÃ©n"))
         .when(F.col("locid_sit").isNull() & F.col("almid_sit").isNull(), F.lit("Fuera de la explotaciÃ³n"))
         .otherwise(None).alias("situacion_fisica"),
        F.lit(None).cast("date").alias("fecha_ultima_recaudacion"),
        
        # Sociedades (se llenan en paso 5)
        F.lit(None).cast("int").alias("id_sociedad_facturacion"),
        F.lit(None).cast("int").alias("id_sociedad_propietaria"),
        F.lit(None).cast("int").alias("id_sociedad_documental"),
        F.lit(None).cast("string").alias("sociedad_sap"),
        
        # Tipo modelo y caracterÃ­sticas (desde modelo_equipamiento con SIEBEL)
        # DTSX: modelo_equipamiento.tipo_modelo, modelo_equipamiento.till_slot, etc.
        F.col("tipo_modelo_modelo").alias("tipo_modelo"),
        F.coalesce(F.col("numero_puestos_modelo"), F.lit(1)).cast("int").alias("numero_puestos"),
        F.coalesce(F.col("multipuesto_modelo"), F.lit(0)).cast("int").alias("multipuesto"),
        F.coalesce(F.col("linea_negocio_modelo"), F.lit("DESCONOCIDO")).alias("linea_negocio"),
        
        # UbicaciÃ³n e inactividad (se llenan en paso 6)
        F.lit(None).cast("date").alias("fecha_primera_instalacion"),
        F.lit(None).cast("int").alias("local_actual"),
        F.lit(None).cast("int").alias("hueco_actual"),
        F.lit(None).cast("int").alias("inactiva"),
        F.lit(None).cast("int").alias("dias_inactividad"),
        F.lit(None).cast("string").alias("motivo_inactividad"),
        
        # Otros campos
        F.lit(None).cast("int").alias("numero_nr"),
        F.lit("SICCOD").alias("origen"),
        F.lit(None).cast("int").alias("dias_sin_recaudar"),
        # DTSX: modelo_equipamiento.till_slot
        F.col("till_slot_modelo").alias("till_slot"),
        
        # JerarquÃ­as de productos (desde modelo_equipamiento/SIEBEL)
        # DTSX: modelo_equipamiento.jerarquia_productos_*
        F.col("jerar_negocio_modelo").alias("jerarquia_productos_negocio"),
        F.col("jerar_grupo_modelo").alias("jerarquia_productos_grupo"),
        F.col("jerar_subgrupo_modelo").alias("jerarquia_productos_subgrupo"),
        # DTSX (integracion dimensiones.dtsx): Lookup maquina_siebel -> local_actual_siebel_lk
        F.col("local_actual_siebel_lk").alias("local_actual_siebel"),
        
        # Metadatos
        F.current_timestamp().alias("fcreacion"),
        F.lit(None).cast("timestamp").alias("fmodificacion")
    )
    
    # Asegurar tabla y escribir carga inicial
    ensure_table(
        spark=spark,
        catalog_name=target_catalog,
        schema_name=target_schema,
        table_name="equipamiento",
        schema=df_equipamiento_base.schema
    )
    
    overwrite_table(
        df=df_equipamiento_base,
        catalog_name=target_catalog,
        schema_name=target_schema,
        table_name="equipamiento"
    )
    
    count_inicial = read_catalog(spark, target_catalog, target_schema, "equipamiento").count()
    print(f"âœ… Carga base completada: {count_inicial:,} registros")
    
except Exception as e:
    print(f"âŒ Error en carga base: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Actualizar SituaciÃ³n FÃ­sica

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 3: Actualizando situaciÃ³n fÃ­sica (valores sin cÃ³digo)...")
print("=" * 80)

# Actualizar solo los registros que no tienen situaciÃ³n fÃ­sica definida (NULL)
# Los valores 2, 3, 4 ya fueron transformados en PASO 1
spark.sql(f"""
    UPDATE {table_equipamiento_full}
    SET situacion_fisica = 'Sin entrada en el sistema',
        fmodificacion = current_timestamp()
    WHERE situacion_fisica IS NULL
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE situacion_fisica = 'Sin entrada en el sistema'").collect()[0]['cnt']
print(f"âœ… SituaciÃ³n fÃ­sica por defecto: {updated:,} registros sin cÃ³digo")

# Mostrar distribuciÃ³n de situaciones fÃ­sicas
print("\nðŸ“Š DistribuciÃ³n de situaciÃ³n fÃ­sica:")
spark.sql(f"""
    SELECT situacion_fisica, COUNT(*) as total
    FROM {table_equipamiento_full}
    GROUP BY situacion_fisica
    ORDER BY total DESC
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4: GestiÃ³n de Errores de Sociedad Documental

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 4: Preparando tabla de errores de sociedad documental...")
print("=" * 80)

# Lista de id_maquina con errores de sociedad documental (hardcodeado temporalmente)
# TODO: Migrar a tabla cuando estÃ© disponible en el entorno
errores_sociedad_documental = [
    0, 152835, 154395, 152858, 154398, 156268, 156265, 154396, 152859, 155802,
    155782, 140445, 155751, 156269, 154394, 155797, 152812, 152829, 152809, 152758, 155801
]

# Crear vista temporal con los IDs de error
df_errores = spark.createDataFrame([(id,) for id in errores_sociedad_documental], ["id_maquina"])
df_errores.createOrReplaceTempView("sociedad_documental_error")

count_errors = len(errores_sociedad_documental)
print(f"âœ… Tabla de errores preparada: {count_errors:,} registros (hardcodeado)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 5: Actualizar Sociedades

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 5: Actualizando sociedades...")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Sociedad de FacturaciÃ³n

# COMMAND ----------

print("  ðŸ“‹ 5.1 Sociedad de FacturaciÃ³n...")

spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING (
        SELECT DISTINCT
            ms.id_maquina,
            FIRST_VALUE(ms.id_sociedad) OVER (
                PARTITION BY ms.id_maquina 
                ORDER BY ms.fecha_inicio DESC
            ) as id_sociedad
        FROM {table_maquina_sociedad_full} ms
        WHERE ms.tipo = 'FA' -- Facturacion
            AND ms.fecha_inicio <= CURRENT_DATE()
            AND (ms.fecha_fin IS NULL OR ms.fecha_fin >= CURRENT_DATE())
    ) AS source
    ON target.id_maquina = source.id_maquina
    WHEN MATCHED THEN UPDATE SET 
        target.id_sociedad_facturacion = source.id_sociedad,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE id_sociedad_facturacion IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Sociedad de facturaciÃ³n: {updated:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.2 Sociedad Propietaria

# COMMAND ----------

print("  ðŸ“‹ 5.2 Sociedad Propietaria...")

spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING (
        SELECT DISTINCT
            ms.id_maquina,
            FIRST_VALUE(ms.id_sociedad) OVER (
                PARTITION BY ms.id_maquina 
                ORDER BY ms.fecha_inicio DESC
            ) as id_sociedad
        FROM {table_maquina_sociedad_full} ms
        WHERE ms.tipo = 'PR'
            AND ms.fecha_inicio <= CURRENT_DATE()
            AND (ms.fecha_fin IS NULL OR ms.fecha_fin >= CURRENT_DATE())
    ) AS source
    ON target.id_maquina = source.id_maquina
    WHEN MATCHED THEN UPDATE SET 
        target.id_sociedad_propietaria = source.id_sociedad,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE id_sociedad_propietaria IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Sociedad propietaria: {updated:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.3 Sociedad Documental (excluyendo errores)

# COMMAND ----------

print("  ðŸ“‹ 5.3 Sociedad Documental...")

spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING (
        SELECT DISTINCT
            ms.id_maquina,
            FIRST_VALUE(ms.id_sociedad) OVER (
                PARTITION BY ms.id_maquina 
                ORDER BY ms.fecha_inicio DESC
            ) as id_sociedad
        FROM {table_maquina_sociedad_full} ms
        WHERE ms.tipo = 'DO'
            AND ms.fecha_inicio <= CURRENT_DATE()
            AND (ms.fecha_fin IS NULL OR ms.fecha_fin >= CURRENT_DATE())
            AND ms.id_maquina NOT IN (SELECT id_maquina FROM sociedad_documental_error)
    ) AS source
    ON target.id_maquina = source.id_maquina
    WHEN MATCHED THEN UPDATE SET 
        target.id_sociedad_documental = source.id_sociedad,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE id_sociedad_documental IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Sociedad documental: {updated:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.4 Sociedad SAP

# COMMAND ----------

print("  ðŸ“‹ 5.4 Sociedad SAP...")
spark.sql(f"""
MERGE INTO {table_equipamiento_full} AS target
USING (
  SELECT id_maquina, sociedad_sap
  FROM (
    SELECT 
      e.id_maquina,
      s.sociedad_sap,
      ROW_NUMBER() OVER (
        PARTITION BY e.id_maquina
        ORDER BY s.fmodificacion DESC, s.fcreacion DESC
      ) AS rn
    FROM {table_equipamiento_full} e
    INNER JOIN {table_sociedad_full} s 
      ON e.id_sociedad_facturacion = s.id_sociedad
  )
  WHERE rn = 1
) AS source
ON target.id_maquina = source.id_maquina
WHEN MATCHED THEN UPDATE SET 
  target.sociedad_sap = source.sociedad_sap,
  target.fmodificacion = current_timestamp()
""")


updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE sociedad_sap IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Sociedad SAP: {updated:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.5 Valores por Defecto para Sociedades

# COMMAND ----------

print("  ðŸ“‹ 5.5 Aplicando valores por defecto...")

spark.sql(f"""
    UPDATE {table_equipamiento_full}
    SET 
        id_sociedad_documental = COALESCE(id_sociedad_documental, -1),
        id_sociedad_facturacion = COALESCE(id_sociedad_facturacion, -1),
        id_sociedad_propietaria = COALESCE(id_sociedad_propietaria, -1),
        fmodificacion = current_timestamp()
    WHERE id_sociedad_documental IS NULL 
       OR id_sociedad_facturacion IS NULL 
       OR id_sociedad_propietaria IS NULL
""")

print("  âœ… Valores por defecto aplicados")
print("âœ… ActualizaciÃ³n de sociedades completada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 6: Actualizar Ubicaciones e Inactividad

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 6: Actualizando ubicaciones e inactividad...")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.1 Fecha Primera InstalaciÃ³n

# COMMAND ----------

print("  ðŸ“‹ 6.1 Fecha primera instalaciÃ³n...")

spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING (
        SELECT 
            id_maquina,
            MIN(fecha_instalacion) as fecha_primera_instalacion
        FROM {table_ubicacion_full}
        WHERE fecha_instalacion IS NOT NULL
        GROUP BY id_maquina
    ) AS source
    ON target.id_maquina = source.id_maquina
    WHEN MATCHED THEN UPDATE SET 
        target.fecha_primera_instalacion = source.fecha_primera_instalacion,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE fecha_primera_instalacion IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Fecha primera instalaciÃ³n: {updated:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 Local y Hueco Actual (solo ubicaciones Ãºnicas)

# COMMAND ----------

print("  ðŸ“‹ 6.2 Local y hueco actual...")

spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING (
        WITH ubicaciones_activas AS (
            SELECT 
                id_maquina,
                id_local,
                id_hueco,
                COUNT(*) OVER (PARTITION BY id_maquina) as num_ubicaciones
            FROM {table_ubicacion_full}
            WHERE fecha_instalacion <= CURRENT_DATE()
                AND (fecha_retirada IS NULL OR fecha_retirada > CURRENT_DATE())
        )
        SELECT 
            id_maquina,
            id_local as local_actual,
            id_hueco as hueco_actual
        FROM ubicaciones_activas
        WHERE num_ubicaciones = 1
    ) AS source
    ON target.id_maquina = source.id_maquina
    WHEN MATCHED THEN UPDATE SET 
        target.local_actual = source.local_actual,
        target.hueco_actual = source.hueco_actual,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE local_actual IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Local y hueco actual: {updated:,} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 Resetear Campos de Inactividad

# COMMAND ----------

print("  ðŸ“‹ 6.3 Reseteando campos de inactividad...")

spark.sql(f"""
    UPDATE {table_equipamiento_full}
    SET 
        inactiva = NULL,
        dias_inactividad = NULL,
        motivo_inactividad = NULL,
        fmodificacion = current_timestamp()
    WHERE inactiva IS NOT NULL 
       OR dias_inactividad IS NOT NULL 
       OR motivo_inactividad IS NOT NULL
""")

print("  âœ… Campos de inactividad reseteados")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.4 Marcar Inactividad

# COMMAND ----------

print("  ðŸ“‹ 6.4 Marcando inactividad...")

spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING (
        SELECT 
            e.id_maquina,
            1 as inactiva,
            li.dias as dias_inactividad,
            li.motivo as motivo_inactividad
        FROM {table_equipamiento_full} e
        INNER JOIN {table_localinactividad_full} li
            ON e.local_actual = li.id_local
            AND (e.hueco_actual = li.id_hueco OR li.id_hueco IS NULL)
        WHERE li.inicio <= CURRENT_DATE()
            AND (li.fin IS NULL OR li.fin > CURRENT_DATE())
    ) AS source
    ON target.id_maquina = source.id_maquina
    WHEN MATCHED THEN UPDATE SET 
        target.inactiva = source.inactiva,
        target.dias_inactividad = source.dias_inactividad,
        target.motivo_inactividad = source.motivo_inactividad,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE inactiva = 1").collect()[0]['cnt']
print(f"  âœ… Inactividad marcada: {updated:,} registros")
print("âœ… Ubicaciones e inactividad completadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 7: Actualizar Fabricante y Proveedor

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 7: Actualizando fabricante y proveedor...")
print("=" * 80)

# 7.1 Actualizar Fabricante
print("  ðŸ“‹ 7.1 Fabricante...")
spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING {table_fabricante_full} AS source
    ON coalesce(target.id_fabricante, target.id_proveedor) = source.id_fabricante
    WHEN MATCHED THEN UPDATE SET 
        target.fabricante = source.fabricante,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE fabricante IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Fabricante actualizado: {updated:,} registros")

# 7.2 Actualizar Proveedor (mismo patrÃ³n)
print("  ðŸ“‹ 7.2 Proveedor...")
# Nota: La tabla 'fabricante' contiene tanto fabricantes como proveedores
spark.sql(f"""
    MERGE INTO {table_equipamiento_full} AS target
    USING {table_fabricante_full} AS source
    ON target.id_proveedor = source.id_fabricante
    WHEN MATCHED THEN UPDATE SET 
        target.proveedor = source.fabricante,
        target.fmodificacion = current_timestamp()
""")

updated = spark.sql(f"SELECT COUNT(*) as cnt FROM {table_equipamiento_full} WHERE proveedor IS NOT NULL").collect()[0]['cnt']
print(f"  âœ… Proveedor actualizado: {updated:,} registros")

print("âœ… Fabricante y proveedor actualizados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 8: Insertar MÃ¡quinas de SIEBEL (que no existen en SICCOD)
# MAGIC
# MAGIC **IMPORTANTE:** Este paso NO es un enriquecimiento, es una **INSERCIÃ“N** de mÃ¡quinas
# MAGIC que solo existen en SIEBEL y no tienen correspondencia en SICCOD.
# MAGIC
# MAGIC LÃ³gica SSIS: `WHERE m.id_maquina_siebel NOT IN (SELECT DISTINCT terminaljuego_id FROM equipamiento)`

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 8: Insertando mÃ¡quinas de SIEBEL (no existentes en SICCOD)...")
print("=" * 80)

try:
    # Verificar si existe tabla SIEBEL
    df_siebel = read_catalog(spark, target_catalog, target_schema, "maquina_siebel")
    
    print("âœ… Tabla siebel.maquina_siebel encontrada")
    
    # Cargar tablas de lookup para delegaciÃ³n y comunidad
    df_delegacion = read_catalog(spark, target_catalog, target_schema, "delegacion") if spark.catalog.tableExists(f"{target_catalog}.{target_schema}.delegacion") else None
    df_comunidad_lookup = read_catalog(spark, source_catalog, source_schema, "xtcomunidad")
    
    # Obtener los terminaljuego_id existentes en equipamiento (ya cargados de SICCOD)
    df_existentes = read_catalog(spark, target_catalog, target_schema, "equipamiento").select("terminaljuego_id").distinct()
    
    # Filtrar mÃ¡quinas SIEBEL que NO existen en equipamiento
    # SSIS: WHERE m.id_maquina_siebel NOT IN (SELECT DISTINCT terminaljuego_id FROM equipamiento)
    df_siebel_nuevas = df_siebel.join(
        df_existentes,
        df_siebel["id_maquina_siebel"] == df_existentes["terminaljuego_id"],
        "left_anti"  # Equivalente a NOT IN
    )
    
    count_nuevas = df_siebel_nuevas.count()
    print(f"  ðŸ“Š MÃ¡quinas SIEBEL sin correspondencia en SICCOD: {count_nuevas:,}")
    
    if count_nuevas > 0:
        # LEFT JOIN con delegacion para obtener nombre
        if df_delegacion is not None:
            df_siebel_nuevas = df_siebel_nuevas.join(
                df_delegacion.select(
                    F.col("id_delegacion").alias("id_deleg_lkp"),
                    F.col("delegacion").alias("delegacion_lkp")
                ),
                df_siebel_nuevas["id_delegacion"] == F.col("id_deleg_lkp"),
                "left"
            )
        else:
            df_siebel_nuevas = df_siebel_nuevas.withColumn("delegacion_lkp", F.lit(None).cast("string"))
        
        # LEFT JOIN con comunidadautonoma para obtener nombre
        df_siebel_nuevas = df_siebel_nuevas.join(
            df_comunidad_lookup.select(
                F.col("coaid").alias("coaid_lkp"),
                F.col("coadescri").alias("ccaa_lkp")
            ),
            df_siebel_nuevas["id_comunidad"] == F.col("coaid_lkp"),
            "left"
        )
        
        # Mapear campos para INSERT en equipamiento
        # Derived Column SSIS: origen_new = "SIEBEL", terminaljuego_id_new = id_maquina_siebel
        df_insert_siebel = df_siebel_nuevas.select(
            # PK: terminaljuego_id = id_maquina_siebel (segÃºn Derived Column del SSIS)
            F.col("id_maquina_siebel").alias("terminaljuego_id"),
            
            # IDs
            F.col("id_maquina").cast("int").alias("id_maquina"),
            F.col("id_maquina_siebel").alias("id_maquina_siebel"),
            F.col("codigo_maquina").alias("codigo_maquina"),
            F.col("id_equipo_sap").cast("int").alias("id_equipo_sap"),
            F.lit(None).cast("string").alias("cdr_equipamientoid"),
            
            # DelegaciÃ³n
            F.col("id_delegacion").cast("int").alias("id_delegacion"),
            F.coalesce(F.col("delegacion_lkp"), F.col("delegacion") if "delegacion" in df_siebel_nuevas.columns else F.lit(None)).alias("delegacion"),
            
            # Modelo
            F.col("id_modelo").cast("int").alias("id_modelo"),
            F.col("id_modelo").cast("string").alias("modelo_id"),
            F.col("modelo").alias("modelo"),
            F.col("id_tipo_maquina").cast("int").alias("id_tipo_maquina"),
            F.col("tipo_maquina").alias("tipo_maquina"),
            
            # Temporal
            F.col("anyo").cast("int").alias("anyo"),
            
            # Comunidad
            F.col("id_comunidad").cast("int").alias("id_comunidad"),
            F.coalesce(F.col("ccaa_lkp"), F.lit(None)).alias("ccaa"),
            
            # CÃ³digos
            F.col("campo2_codigo_maquina").alias("campo2_codigo_maquina"),
            F.col("numero_serie").alias("numero_serie"),
            F.col("guia_circulacion").alias("guia_circulacion"),
            F.col("numero_explotacion").alias("numero_explotacion"),
            F.col("material_sap").alias("material_sap"),
            F.lit(None).cast("string").alias("sociedad_sap"),
            
            # Fabricante/Proveedor
            F.col("id_fabricante").cast("int").alias("id_fabricante"),
            F.lit(None).cast("string").alias("fabricante"),
            F.col("id_proveedor").cast("int").alias("id_proveedor"),
            F.lit(None).cast("string").alias("proveedor"),
            
            # Fechas y antigÃ¼edad
            F.col("fecha_fabricacion").cast("date").alias("fecha_fabricacion"),
            # SSIS: DATEDIFF(mm, fecha_fabricacion, GETDATE()) - antigÃ¼edad en MESES
            F.when(F.col("fecha_fabricacion").isNotNull(),
                   F.months_between(F.current_date(), F.col("fecha_fabricacion")).cast("int")
            ).otherwise(None).alias("antiguedad"),
            
            # Flags
            F.col("seguimiento_especial").alias("seguimiento_especial"),
            F.col("transformada").alias("transformada"),
            
            # Cargas
            F.col("carga_eo").cast("decimal(12,4)").alias("carga_eo"),
            F.col("carga_local").cast("decimal(12,4)").alias("carga_local"),
            F.col("carga_terceros").cast("decimal(12,4)").alias("carga_terceros"),
            F.col("carga_recaudacion").cast("decimal(12,4)").alias("carga_recaudacion"),
            F.col("porcentaje_premios").cast("decimal(7,4)").alias("porcentaje_premios"),
            
            # DocumentaciÃ³n
            F.col("vencimiento_inspeccion").cast("date").alias("vencimiento_inspeccion"),
            F.col("expedicion").cast("date").alias("expedicion"),
            F.col("homologacion").alias("homologacion"),
            
            # Estado
            F.col("situacion_fisica").alias("situacion_fisica"),
            F.col("ultima_recaudacion").cast("date").alias("fecha_ultima_recaudacion"),
            
            # Sociedades (vienen de SIEBEL)
            F.col("id_sociedad_facturacion").cast("int").alias("id_sociedad_facturacion"),
            F.col("id_sociedad_propietaria").cast("int").alias("id_sociedad_propietaria"),
            F.col("id_sociedad_documental").cast("int").alias("id_sociedad_documental"),
            
            # Modelo adicional
            F.col("tipo_modelo").alias("tipo_modelo"),
            F.col("numero_puestos").cast("int").alias("numero_puestos"),
            F.col("multipuesto").cast("int").alias("multipuesto"),
            F.col("linea_negocio").alias("linea_negocio"),
            
            # UbicaciÃ³n (no aplica para SIEBEL en carga inicial)
            F.lit(None).cast("date").alias("fecha_primera_instalacion"),
            F.lit(None).cast("int").alias("local_actual"),
            F.lit(None).cast("int").alias("hueco_actual"),
            F.lit(None).cast("int").alias("inactiva"),
            F.lit(None).cast("int").alias("dias_inactividad"),
            F.lit(None).cast("string").alias("motivo_inactividad"),
            
            # Otros
            F.lit(None).cast("int").alias("numero_nr"),
            F.lit("SIEBEL").alias("origen"),  # âš ï¸ CRÃTICO: origen = 'SIEBEL' (Derived Column SSIS)
            F.lit(None).cast("int").alias("dias_sin_recaudar"),
            F.col("till_slot").alias("till_slot"),
            
            # JerarquÃ­as (vienen directamente de SIEBEL)
            F.col("jerarquia_productos_negocio").alias("jerarquia_productos_negocio"),
            F.col("jerarquia_productos_grupo").alias("jerarquia_productos_grupo"),
            F.col("jerarquia_productos_subgrupo").alias("jerarquia_productos_subgrupo"),
            F.col("local_actual_siebel").alias("local_actual_siebel"),
            
            # Metadatos
            F.coalesce(F.col("fcreacion"), F.current_timestamp()).alias("fcreacion"),
            F.current_timestamp().alias("fmodificacion")
        )
        
        # INSERT en equipamiento (APPEND, no overwrite)
        df_insert_siebel.write.format("delta").mode("append").saveAsTable(table_equipamiento)
        
        print(f"âœ… Insertadas {count_nuevas:,} mÃ¡quinas de SIEBEL con origen='SIEBEL'")
        
        # Verificar distribuciÃ³n por origen
        print("\nðŸ“Š DistribuciÃ³n por origen despuÃ©s del INSERT:")
        spark.sql(f"""
            SELECT origen, COUNT(*) as total
            FROM {table_equipamiento}
            GROUP BY origen
            ORDER BY total DESC
        """).show(truncate=False)
    else:
        print("  â„¹ï¸ No hay mÃ¡quinas nuevas de SIEBEL para insertar")
    
except Exception as e:
    print(f"âš ï¸ Tabla SIEBEL no disponible o error: {e}")
    print("   Continuando sin datos SIEBEL...")
    import traceback
    traceback.print_exc()

print("âœ… Paso SIEBEL completado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones Finales

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ” VALIDACIONES FINALES")
print("=" * 80)

df_final = read_catalog(spark, target_catalog, target_schema, "equipamiento")

# 1. Total registros
total_registros = df_final.count()
print(f"\nðŸ“Š Total registros en equipamiento: {total_registros:,}")

# 2. Verificar duplicados en PK (terminaljuego_id)
duplicados = df_final.groupBy("terminaljuego_id").count().filter(F.col("count") > 1).count()
print(f"\n{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados en PK (terminaljuego_id): {duplicados}")

# 7b. Verificar duplicados en id_maquina
dup_maquina = df_final.groupBy("id_maquina").count().filter(F.col("count") > 1).count()
print(f"{'âœ…' if dup_maquina == 0 else 'âš ï¸'} Duplicados en id_maquina: {dup_maquina}")

# MÃ¡quinas Ãºnicas
unicas = df_final.select("id_maquina").distinct().count()
print(f"ðŸ“Š MÃ¡quinas Ãºnicas: {unicas:,}")

# 3. Sociedades

# 8b. DistribuciÃ³n por lÃ­nea de negocio
print("\nðŸ“Š DistribuciÃ³n por lÃ­nea de negocio:")
df_final.groupBy("linea_negocio") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

# 8c. DistribuciÃ³n por tipo de mÃ¡quina
print("\nðŸ“Š DistribuciÃ³n por tipo de mÃ¡quina:")
df_final.filter(F.col("tipo_maquina").isNotNull()) \
        .groupBy("tipo_maquina") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(truncate=False)

# 3. Sociedades
sin_facturacion = df_final.filter(F.col("id_sociedad_facturacion") == -1).count()
sin_propietaria = df_final.filter(F.col("id_sociedad_propietaria") == -1).count()
sin_documental = df_final.filter(F.col("id_sociedad_documental") == -1).count()

print("\nðŸ“Š Sociedades:")
print(f"   Sin facturaciÃ³n: {sin_facturacion:,}")
print(f"   Sin propietaria: {sin_propietaria:,}")
print(f"   Sin documental: {sin_documental:,}")

# 4. Ubicaciones
con_ubicacion = df_final.filter(F.col("local_actual").isNotNull()).count()
sin_ubicacion = total_registros - con_ubicacion
pct_ubicacion = (con_ubicacion / total_registros * 100) if total_registros > 0 else 0
print(f"\nðŸ“Š Ubicaciones:")
print(f"   Con ubicaciÃ³n: {con_ubicacion:,} ({pct_ubicacion:.1f}%)")
print(f"   Sin ubicaciÃ³n: {sin_ubicacion:,} ({100-pct_ubicacion:.1f}%)")

# 5. Inactividad
inactivas = df_final.filter(F.col("inactiva") == 1).count()
pct_inactivas = (inactivas / total_registros * 100) if total_registros > 0 else 0
print(f"\nðŸ“Š Inactividad:")
print(f"   MÃ¡quinas inactivas: {inactivas:,} ({pct_inactivas:.1f}%)")

# 6. Fabricantes
con_fabricante = df_final.filter(F.col("fabricante").isNotNull()).count()
pct_fabricante = (con_fabricante / total_registros * 100) if total_registros > 0 else 0
print(f"\nðŸ“Š Fabricantes:")
print(f"   Con fabricante: {con_fabricante:,} ({pct_fabricante:.1f}%)")

# 7. Duplicados
duplicados = df_final.groupBy("id_maquina").count().filter(F.col("count") > 1).count()
print(f"\n{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados: {duplicados}")

# 8. Top 5 fabricantes
print("\nðŸ“Š Top 5 fabricantes:")
df_final.filter(F.col("fabricante").isNotNull()) \
        .groupBy("fabricante") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(5, truncate=False)

# 9. Muestra de datos
print("\nðŸ“Š Muestra de datos:")
df_final.select(
    "id_maquina", "numero_serie", "fabricante", 
    "id_sociedad_facturacion", "local_actual", "inactiva"
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen de EjecuciÃ³n

# COMMAND ----------

fin_ejecucion = datetime.now()
duracion = (fin_ejecucion - fecha_ejecucion).total_seconds()

print("\n" + "=" * 80)
print("âœ… CONSTRUCCIÃ“N DE EQUIPAMIENTO COMPLETADA")
print("=" * 80)
print(f"Fecha inicio:  {fecha_ejecucion}")
print(f"Fecha fin:     {fin_ejecucion}")
print(f"DuraciÃ³n:      {duracion:.1f} segundos ({duracion/60:.1f} minutos)")
print(f"Total registros: {total_registros:,}")
print(f"\nTabla creada: {table_equipamiento_full}")
print("\nðŸŽ¯ PrÃ³ximo paso: Ejecutar construcciÃ³n de dim_equipamiento (FASE 3)")
print("=" * 80)
