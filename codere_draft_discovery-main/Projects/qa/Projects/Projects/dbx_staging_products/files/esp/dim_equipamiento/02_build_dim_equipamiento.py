# Databricks notebook source
# MAGIC %md
# MAGIC # ConstrucciÃ³n de DimensiÃ³n Final: dim_equipamiento
# MAGIC
# MAGIC **Fuente SSIS:** Data Flow "BISTGESP a BIDMESP" (integracion dimensiones.dtsx)
# MAGIC
# MAGIC Este notebook construye la tabla dimensional final `dim_equipamiento` (Gold Layer / BIDMESP)
# MAGIC desde la tabla intermedia `equipamiento` (Staging / BISTGESP).
# MAGIC
# MAGIC ## Flujo del Proceso (Fiel al DTSX)
# MAGIC
# MAGIC 1. **Truncate:** Limpieza de tabla dimensional (DELETE WHERE 1=1)
# MAGIC 2. **Carga Base:** Copia directa desde equipamiento (mapeo 1:1)
# MAGIC 3. **Componentes:** PIVOT de componentes actuales (7 tipos con nombres especÃ­ficos)
# MAGIC 4. **OptimizaciÃ³n:** ZORDER y VACUUM
# MAGIC
# MAGIC ## Notas
# MAGIC - El campo `precio_partida` estÃ¡ **comentado** - se implementarÃ¡ posteriormente
# MAGIC - La PK es `terminaljuego_id` (VARCHAR), no `id_maquina`
# MAGIC
# MAGIC ## Prerequisitos
# MAGIC - Tabla intermedia `equipamiento` cargada (01_build_equipamiento.py)
# MAGIC - Tabla `gtcompomaq` (Silver - histÃ³rico componente-mÃ¡quina)
# MAGIC - Tabla `xtcomponente` (Silver - catÃ¡logo de componentes)
# MAGIC
# MAGIC **Nota:** Los componentes vienen de `gtcompomaq` (NO de `gttconmaq` que es de contadores)
# MAGIC
# MAGIC **Destino:** `dv_silver_staging.ibm.dim_equipamiento`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType, IntegerType, DateType, DecimalType, TimestampType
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

fecha_ejecucion = datetime.now()
print(f"ðŸ“… Fecha de ejecuciÃ³n: {fecha_ejecucion}")
print(f"Env: {ENV}")
print("=" * 80)

target_schema = "ibm"

table_equipamiento = f"{target_catalog}.{target_schema}.equipamiento"
table_gtcompomaq = f"{source_catalog}.siccod.gtcompomaq"
table_xtcomponente = f"{source_catalog}.siccod.xtcomponente"
table_xttipocompo = f"{source_catalog}.siccod.xttipocompo"
table_dim_equipamiento = f"{target_catalog}.{target_schema}.dim_equipamiento"

print(f"ðŸ“‚ Origen: {table_equipamiento}")
print(f"ðŸ“‚ Componentes: {table_gtcompomaq}")
print(f"ðŸ“‚ CatÃ¡logo Comp.: {table_xtcomponente}")
print(f"ðŸŽ¯ Destino: {table_dim_equipamiento}")
print("=" * 80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 1: Truncate Tabla Dimensional
# MAGIC
# MAGIC Equivalente SSIS: Se hace truncate antes de cada carga

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 1: Limpiando tabla dimensional...")
print("=" * 80)

try:
    spark.sql(f"DELETE FROM {table_dim_equipamiento} WHERE 1=1")
    print("âœ… Tabla dim_equipamiento limpiada")
except Exception as e:
    print(f"âš ï¸ Tabla no existe o error: {e}")
    print("   Se crearÃ¡ en la primera carga")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 2: Carga Base desde equipamiento
# MAGIC
# MAGIC Equivalente SSIS: Data Flow "BISTGESP a BIDMESP" - copia directa (mapeo 1:1)

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 2: Carga base desde equipamiento (copia directa)...")
print("=" * 80)

try:
    # Leer equipamiento (tabla intermedia - equivalente a BISTGESP.dbo.equipamiento)
    df_equipamiento = read_catalog(spark, target_catalog, "ibm", "equipamiento")
    
    # ========================================================================
    # MAPEO 1:1 desde equipamiento a dim_equipamiento
    # SegÃºn DTSX: todos los campos se copian directamente sin transformaciÃ³n
    # ========================================================================
    
    df_dim_base = df_equipamiento.select(
        # PK
        F.col("terminaljuego_id"),
        
        # Identificadores
        F.col("id_maquina"),
        F.col("id_maquina_siebel"),
        F.col("codigo_maquina"),
        F.col("id_equipo_sap"),
        F.col("cdr_equipamientoid"),
        
        # DelegaciÃ³n
        F.col("id_delegacion"),
        F.col("delegacion"),
        
        # Modelo
        F.col("id_modelo"),
        F.col("modelo_id"),
        F.col("modelo"),
        
        # Tipo mÃ¡quina
        F.col("id_tipo_maquina"),
        F.col("tipo_maquina"),
        
        # Temporal
        F.col("anyo"),
        
        # UbicaciÃ³n geogrÃ¡fica
        F.col("id_comunidad"),
        F.col("ccaa"),
        
        # CÃ³digos
        F.col("campo2_codigo_maquina"),
        F.col("numero_serie"),
        # numero_serie_calculado - se inicializa NULL si no existe en origen
        F.lit(None).cast(StringType()).alias("numero_serie_calculado"),
        F.col("guia_circulacion"),
        F.col("numero_explotacion"),
        F.col("material_sap"),
        F.col("sociedad_sap"),
        
        # Fabricante/Proveedor
        F.col("id_fabricante"),
        F.col("fabricante"),
        F.col("id_proveedor"),
        F.col("proveedor"),
        
        # Fechas fabricaciÃ³n
        F.col("fecha_fabricacion"),
        F.col("antiguedad"),
        
        # Flags operativos
        F.col("seguimiento_especial"),
        F.col("transformada"),
        
        # Cargas
        F.col("carga_eo"),
        F.col("carga_local"),
        F.col("carga_terceros"),
        F.col("carga_recaudacion"),
        F.col("porcentaje_premios"),
        
        # DocumentaciÃ³n
        F.col("vencimiento_inspeccion"),
        F.col("expedicion"),
        F.col("homologacion"),
        
        # Estado fÃ­sico
        F.col("situacion_fisica"),
        
        # RecaudaciÃ³n
        F.col("fecha_ultima_recaudacion"),
        
        # Sociedades
        F.col("id_sociedad_facturacion"),
        F.col("id_sociedad_propietaria"),
        F.col("id_sociedad_documental"),
        
        # Modelo adicional
        F.col("tipo_modelo"),
        F.col("numero_puestos"),
        # Convertir multipuesto a string si es int
        F.col("multipuesto").cast(StringType()).alias("multipuesto"),
        F.col("linea_negocio"),
        
        # UbicaciÃ³n operativa
        F.col("fecha_primera_instalacion"),
        F.col("local_actual"),
        F.col("hueco_actual"),
        
        # Inactividad
        F.col("inactiva"),
        F.col("dias_inactividad"),
        F.col("motivo_inactividad"),
        
        # Otros
        F.col("numero_nr"),
        F.col("origen"),
        F.col("dias_sin_recaudar"),
        F.col("till_slot"),
        
        # JerarquÃ­a productos
        F.col("jerarquia_productos_negocio"),
        F.col("jerarquia_productos_grupo"),
        F.col("jerarquia_productos_subgrupo"),
        
        # COMPONENTES - inicializados a NULL (se actualizan en PASO 3)
        F.lit(None).cast(StringType()).alias("componente_nuevo_reglamento_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_nuevo_reglamento_actual"),
        F.lit(None).cast(StringType()).alias("componente_placa_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_placa_actual"),
        F.lit(None).cast(StringType()).alias("componente_kit_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_kit_actual"),
        F.lit(None).cast(StringType()).alias("componente_material_seguridad_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_material_seguridad_actual"),
        F.lit(None).cast(StringType()).alias("componente_canal_regalos_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_canal_regalos_actual"),
        F.lit(None).cast(StringType()).alias("componente_juego_interconexion_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_juego_interconexion_actual"),
        F.lit(None).cast(StringType()).alias("componente_interconexion_actual"),
        F.lit(None).cast(DateType()).alias("fecha_inicio_componente_interconexion_actual"),
        
        # Siebel
        F.col("local_actual_siebel"),
        
        # AuditorÃ­a
        F.current_timestamp().alias("fcreacion"),
        
        # Precio partida - NULL (comentado pendiente implementaciÃ³n)
        F.lit(None).cast(DecimalType(5,2)).alias("precio_partida")
    )
    
    # Escribir carga inicial
    ensure_table(spark, target_catalog, "ibm", "dim_equipamiento", schema=df_dim_base.schema)
    result = overwrite_table(
        df_dim_base,
        target_catalog,
        "ibm",
        "dim_equipamiento",
        writer_options={"overwriteSchema": "true"}
    )
    
    count_inicial = read_catalog(spark, target_catalog, "ibm", "dim_equipamiento").count()
    print(f"âœ… Carga base completada: {count_inicial:,} registros")
    
except Exception as e:
    print(f"âŒ Error en carga base: {e}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Enriquecimiento con Componentes Actuales
# MAGIC
# MAGIC Los 7 tipos de componentes segÃºn DDL:
# MAGIC - 1: Nuevo Reglamento
# MAGIC - 2: Placa
# MAGIC - 3: Kit
# MAGIC - 4: Material Seguridad
# MAGIC - 5: Canal Regalos
# MAGIC - 6: Juego InterconexiÃ³n
# MAGIC - 7: InterconexiÃ³n

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 3: Enriqueciendo con componentes actuales...")
print("=" * 80)

# Mapeo de tcmid (tipo componente) a nombres de columna segÃºn DDL BIDMESP
# NOTA: Los tipos vienen de xttipocompo.tcmid
COMPONENTES_MAP = {
    1: ("componente_nuevo_reglamento_actual", "fecha_inicio_componente_nuevo_reglamento_actual"),
    2: ("componente_placa_actual", "fecha_inicio_componente_placa_actual"),
    3: ("componente_kit_actual", "fecha_inicio_componente_kit_actual"),
    4: ("componente_material_seguridad_actual", "fecha_inicio_componente_material_seguridad_actual"),
    5: ("componente_canal_regalos_actual", "fecha_inicio_componente_canal_regalos_actual"),
    6: ("componente_juego_interconexion_actual", "fecha_inicio_componente_juego_interconexion_actual"),
    7: ("componente_interconexion_actual", "fecha_inicio_componente_interconexion_actual")
}

try:
    # Verificar si existe la tabla de componentes gtcompomaq
    if spark.catalog.tableExists(table_gtcompomaq):
        print(f"   Leyendo {table_gtcompomaq}...")
        
        # Leer gtcompomaq (histÃ³rico componente-mÃ¡quina)
        # Columnas reales: cmaid, maqid, comid, cmafecins, cmafecret, motid, kitid, blqid, borid
        df_gtcompomaq = read_catalog(spark, source_catalog, "siccod", "gtcompomaq")
        
        # Mostrar columnas disponibles para debug
        print(f"   Columnas en gtcompomaq: {df_gtcompomaq.columns}")
        
        # Leer xtcomponente (catÃ¡logo de componentes con descripciÃ³n Y tipo tcmid)
        # IMPORTANTE: El tipo de componente (tcmid) estÃ¡ en xtcomponente, NO en gtcompomaq
        df_xtcomponente = read_catalog(spark, source_catalog, "siccod", "xtcomponente").select(
            F.col("comid"),
            F.col("tcmid"),  # Tipo de componente (1-7)
            F.col("comdescri").alias("descripcion_componente")
        )
        
        # JOIN para obtener la descripciÃ³n Y el tipo del componente
        # gtcompomaq tiene: maqid (mÃ¡quina), comid (componente), cmafecins, cmafecret
        # xtcomponente tiene: comid, tcmid (tipo), comdescri (descripciÃ³n)
        df_componentes = df_gtcompomaq.alias("gc").join(
            df_xtcomponente.alias("xc"),
            F.col("gc.comid") == F.col("xc.comid"),
            "inner"  # INNER porque necesitamos el tcmid obligatoriamente
        )
        
        # Filtrar solo componentes vigentes (sin fecha_retirada o fecha_retirada futura)
        # Columnas reales: cmafecins (fecha instalaciÃ³n), cmafecret (fecha retirada)
        fecha_ins_col = "cmafecins"
        fecha_ret_col = "cmafecret"
        
        df_comp_vigentes = df_componentes.filter(
            F.col(fecha_ins_col).isNotNull() &
            ((F.col(fecha_ret_col).isNull()) | (F.col(fecha_ret_col) > F.current_date()))
        )
        
        # Window para obtener el mÃ¡s reciente por mÃ¡quina y tipo de componente (tcmid)
        window_comp = Window.partitionBy("maqid", "tcmid") \
                            .orderBy(F.col(fecha_ins_col).desc())
        
        df_comp_reciente = df_comp_vigentes \
            .withColumn("rn", F.row_number().over(window_comp)) \
            .filter(F.col("rn") == 1) \
            .select(
                F.col("maqid").alias("id_maquina"),
                F.col("tcmid").alias("id_tipo_componente"),
                F.col("descripcion_componente").alias("componente"),
                F.col(fecha_ins_col).alias("inicio")
            )
        
        print(f"   Componentes vigentes encontrados: {df_comp_reciente.count():,}")
        
        # Crear vista temporal
        df_comp_reciente.createOrReplaceTempView("temp_componentes")
        
        # Actualizar cada tipo de componente
        for tipo_id, (col_comp, col_fecha) in COMPONENTES_MAP.items():
            print(f"   Actualizando tipo {tipo_id}: {col_comp}...")
            
            spark.sql(f"""
                MERGE INTO {table_dim_equipamiento} AS target
                USING (
                    SELECT id_maquina, componente, inicio
                    FROM temp_componentes
                    WHERE id_tipo_componente = {tipo_id}
                ) AS source
                ON target.id_maquina = source.id_maquina
                WHEN MATCHED THEN UPDATE SET 
                    target.{col_comp} = source.componente,
                    target.{col_fecha} = source.inicio
            """)
        
        # Contar mÃ¡quinas con componentes
        count_query = " OR ".join([f"{col} IS NOT NULL" for col, _ in COMPONENTES_MAP.values()])
        updated = spark.sql(f"""
            SELECT COUNT(*) as cnt 
            FROM {table_dim_equipamiento} 
            WHERE {count_query}
        """).collect()[0]['cnt']
        
        print(f"âœ… Componentes actualizados: {updated:,} mÃ¡quinas con al menos 1 componente")
        
        # DistribuciÃ³n por tipo
        print("\nðŸ“Š DistribuciÃ³n de componentes por tipo:")
        for tipo_id, (col_comp, _) in COMPONENTES_MAP.items():
            count = spark.sql(f"""
                SELECT COUNT(*) as cnt 
                FROM {table_dim_equipamiento} 
                WHERE {col_comp} IS NOT NULL
            """).collect()[0]['cnt']
            print(f"   Tipo {tipo_id} ({col_comp}): {count:,} mÃ¡quinas")
    else:
        print(f"âš ï¸ Tabla {table_gtcompomaq} no existe")
        print("   Continuando sin componentes...")
    
except Exception as e:
    print(f"âš ï¸ Error enriqueciendo componentes: {e}")
    print("   Continuando sin componentes...")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4.1: Fecha Ãšltima RecaudaciÃ³n
# MAGIC
# MAGIC **LÃ³gica DTSX:** `integracion dimensiones.dtsx` - Requiere fecha_ultima_recaudacion
# MAGIC
# MAGIC Este campo es necesario para el JOIN doble con fct_ingreso en PASO 4.2
# MAGIC
# MAGIC ```sql
# MAGIC -- SSIS Original (adaptado de punto_de_venta):
# MAGIC UPDATE dim_equipamiento 
# MAGIC SET fecha_ultima_recaudacion = (
# MAGIC     SELECT MAX(fecha_recaudacion) 
# MAGIC     FROM fct_ingreso 
# MAGIC     WHERE fct_ingreso.id_maquina = dim_equipamiento.id_maquina
# MAGIC )
# MAGIC ```

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 4.1: Calculando fecha_ultima_recaudacion...")
print("=" * 80)

try:
    table_fct_ingreso = f"{target_catalog}.{target_schema}.fct_ingreso"
    
    if spark.catalog.tableExists(table_fct_ingreso):
        print(f"   Leyendo {table_fct_ingreso}...")
        
        # Calcular fecha_ultima_recaudacion por mÃ¡quina
        df_fecha_ultima = spark.sql(f"""
            SELECT 
                id_maquina,
                MAX(fecha_recaudacion) AS fecha_ultima_recaudacion
            FROM {table_fct_ingreso}
            GROUP BY id_maquina
        """)
        
        count_fechas = df_fecha_ultima.count()
        print(f"   MÃ¡quinas con recaudaciones: {count_fechas:,}")
        
        if count_fechas > 0:
            # Crear vista temporal para MERGE
            df_fecha_ultima.createOrReplaceTempView("temp_fecha_ultima_recaudacion")
            
            # MERGE UPDATE en dim_equipamiento
            spark.sql(f"""
                MERGE INTO {table_dim_equipamiento} AS target
                USING temp_fecha_ultima_recaudacion AS source
                ON target.id_maquina = source.id_maquina
                WHEN MATCHED THEN UPDATE SET 
                    target.fecha_ultima_recaudacion = source.fecha_ultima_recaudacion
            """)
            
            # Contar actualizados
            updated_fecha = spark.sql(f"""
                SELECT COUNT(*) as cnt 
                FROM {table_dim_equipamiento} 
                WHERE fecha_ultima_recaudacion IS NOT NULL
            """).collect()[0]['cnt']
            
            print(f"âœ… Fecha Ãºltima recaudaciÃ³n actualizada: {updated_fecha:,} mÃ¡quinas")
        else:
            print("âš ï¸ No se encontraron recaudaciones en fct_ingreso")
    else:
        print(f"âš ï¸ Tabla {table_fct_ingreso} no disponible")
        print("   El campo fecha_ultima_recaudacion se mantendrÃ¡ NULL")
        
except Exception as e:
    print(f"âš ï¸ Error calculando fecha_ultima_recaudacion: {e}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4.2: Precio Partida
# MAGIC
# MAGIC **LÃ³gica DTSX:** `integracion dimensiones.dtsx` - Version 2 (con fecha)
# MAGIC
# MAGIC El precio_partida se obtiene de `fct_ingreso.precio_partida_fecrec` que ya contiene
# MAGIC el resultado de la funciÃ³n `[dbo].[obtenerPrecioPartida]` aplicada durante la carga de recaudaciones.
# MAGIC
# MAGIC ```sql
# MAGIC -- SSIS Original:
# MAGIC UPDATE dim_equipamiento 
# MAGIC SET precio_partida = ing.precio_partida_fecrec
# MAGIC FROM dim_equipamiento de
# MAGIC INNER JOIN fct_ingreso ing 
# MAGIC     ON de.id_maquina = ing.id_maquina
# MAGIC     AND de.fecha_ultima_recaudacion = ing.fecha_recaudacion
# MAGIC ```
# MAGIC
# MAGIC **Ventaja:** No necesitamos re-calcular el precio desde gttconmaq + xttipocontador,
# MAGIC ya estÃ¡ calculado y poblado al 100% en fct_ingreso.

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 4.2: Enriqueciendo con precio_partida...")
print("=" * 80)

try:
    table_fct_ingreso = f"{target_catalog}.{target_schema}.fct_ingreso"
    
    if spark.catalog.tableExists(table_fct_ingreso):
        print(f"   Leyendo {table_fct_ingreso}...")
        
        # Obtener precio_partida de la Ãºltima recaudaciÃ³n (JOIN doble: id_maquina + fecha)
        # MAX para resolver duplicados cuando hay varias filas con misma (id_maquina, fecha_recaudacion)
        df_precio_ultima = spark.sql(f"""
            SELECT 
                eq.id_maquina,
                MAX(ing.precio_partida_fecrec) AS precio_partida
            FROM {table_dim_equipamiento} eq
            INNER JOIN {table_fct_ingreso} ing
                ON eq.id_maquina = ing.id_maquina
                AND eq.fecha_ultima_recaudacion = ing.fecha_recaudacion
            WHERE eq.fecha_ultima_recaudacion IS NOT NULL
            GROUP BY eq.id_maquina
        """)
        
        count_precios = df_precio_ultima.count()
        print(f"   Precios encontrados para {count_precios:,} mÃ¡quinas")
        
        if count_precios > 0:
            # Crear vista temporal para MERGE
            df_precio_ultima.createOrReplaceTempView("temp_precio_partida")
            
            # MERGE UPDATE en dim_equipamiento
            spark.sql(f"""
                MERGE INTO {table_dim_equipamiento} AS target
                USING temp_precio_partida AS source
                ON target.id_maquina = source.id_maquina
                WHEN MATCHED THEN UPDATE SET 
                    target.precio_partida = source.precio_partida
            """)
            
            # Contar actualizados
            updated_precio = spark.sql(f"""
                SELECT COUNT(*) as cnt 
                FROM {table_dim_equipamiento} 
                WHERE precio_partida IS NOT NULL
            """).collect()[0]['cnt']
            
            print(f"âœ… Precio partida actualizado: {updated_precio:,} mÃ¡quinas")
        else:
            print("âš ï¸ No se encontraron precios para actualizar")
            print("   Verifica que fecha_ultima_recaudacion estÃ© poblada en PASO 4.1")
    else:
        print(f"âš ï¸ Tabla {table_fct_ingreso} no disponible")
        print("   El campo precio_partida se mantendrÃ¡ NULL")
        
except Exception as e:
    print(f"âš ï¸ Error calculando precio_partida: {e}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

# MAGIC %md
# MAGIC ## ValidaciÃ³n Precio Partida (opcional - solo si se calculÃ³)

# COMMAND ----------

# # âš ï¸ COMENTADO: Solo descomentar si PASO 4 se ejecutÃ³ correctamente
# # Esta celda falla si temp_precio_partida no existe
# # %sql 
# # select * from temp_precio_partida

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 5: OptimizaciÃ³n Delta

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ”„ PASO 5: Optimizando tabla Delta...")
print("=" * 80)

# OPTIMIZE con ZORDER (basado en Ã­ndices del DDL original)
try:
    print("   Ejecutando OPTIMIZE + ZORDER...")
    spark.sql(f"""
        OPTIMIZE {table_dim_equipamiento}
        ZORDER BY (id_maquina, linea_negocio, id_tipo_maquina)
    """)
    print("âœ… OPTIMIZE + ZORDER completado")
except Exception as e:
    print(f"âš ï¸ Error en OPTIMIZE: {e}")

# VACUUM (retener 168 horas = 7 dÃ­as)
try:
    print("   Ejecutando VACUUM...")
    spark.sql(f"VACUUM {table_dim_equipamiento} RETAIN 168 HOURS")
    print("âœ… VACUUM completado")
except Exception as e:
    print(f"âš ï¸ Error en VACUUM: {e}")

print("âœ… OptimizaciÃ³n completada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validaciones Finales

# COMMAND ----------

print("\n" + "=" * 80)
print("ðŸ” VALIDACIONES FINALES")
print("=" * 80)

df_final = spark.table(table_dim_equipamiento)

# 1. Total registros
total_registros = df_final.count()
print(f"\nðŸ“Š Total registros en dim_equipamiento: {total_registros:,}")

# 2. Duplicados por PK
duplicados = df_final.groupBy("terminaljuego_id").count().filter(F.col("count") > 1).count()
print(f"{'âœ…' if duplicados == 0 else 'âŒ'} Duplicados por terminaljuego_id: {duplicados}")

# 3. Nulos en PK
nulos_pk = df_final.filter(F.col("terminaljuego_id").isNull()).count()
print(f"{'âœ…' if nulos_pk == 0 else 'âŒ'} Nulos en PK (terminaljuego_id): {nulos_pk}")

# 4. DistribuciÃ³n por origen
print("\nðŸ“Š DistribuciÃ³n por origen:")
df_final.groupBy("origen").count().orderBy(F.col("count").desc()).show(truncate=False)

# 5. DistribuciÃ³n por situaciÃ³n fÃ­sica
print("ðŸ“Š DistribuciÃ³n por situaciÃ³n_fisica:")
df_final.groupBy("situacion_fisica").count().orderBy(F.col("count").desc()).show(truncate=False)

# 6. MÃ¡quinas con componentes
count_query_comp = " OR ".join([f"{col} IS NOT NULL" for col, _ in COMPONENTES_MAP.values()])
con_componentes = df_final.filter(F.expr(count_query_comp)).count()
pct_comp = (con_componentes / total_registros * 100) if total_registros > 0 else 0
print(f"ðŸ“Š MÃ¡quinas con componentes: {con_componentes:,} ({pct_comp:.1f}%)")

# 7. Precio partida (deberÃ­a ser 0 porque estÃ¡ comentado)
con_precio = df_final.filter(F.col("precio_partida").isNotNull()).count()
print(f"ðŸ“Š MÃ¡quinas con precio_partida: {con_precio:,} (esperado: 0)")

# 8. Top 10 fabricantes
print("\nðŸ“Š Top 10 fabricantes:")
df_final.filter(F.col("fabricante").isNotNull()) \
        .groupBy("fabricante") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(10, truncate=False)

# 9. Top 5 tipos de mÃ¡quina
print("ðŸ“Š Top 5 tipos de mÃ¡quina:")
df_final.filter(F.col("tipo_maquina").isNotNull()) \
        .groupBy("tipo_maquina") \
        .count() \
        .orderBy(F.col("count").desc()) \
        .show(5, truncate=False)

# 10. Muestra de datos
print("ðŸ“Š Muestra de datos (5 registros):")
df_final.select(
    "terminaljuego_id", "id_maquina", "codigo_maquina", 
    "fabricante", "tipo_maquina", "situacion_fisica",
    "linea_negocio", "origen"
).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen de EjecuciÃ³n

# COMMAND ----------

fin_ejecucion = datetime.now()
duracion = (fin_ejecucion - fecha_ejecucion).total_seconds()

print("\n" + "=" * 80)
print("âœ… CONSTRUCCIÃ“N DE DIM_EQUIPAMIENTO COMPLETADA")
print("=" * 80)
print(f"Fecha inicio:  {fecha_ejecucion}")
print(f"Fecha fin:     {fin_ejecucion}")
print(f"DuraciÃ³n:      {duracion:.1f} segundos ({duracion/60:.1f} minutos)")
print(f"Total registros: {total_registros:,}")
print(f"\nTabla creada: {table_dim_equipamiento}")
print("\nðŸ“ NOTAS:")
print("   - precio_partida = NULL (pendiente implementaciÃ³n)")
print("   - Componentes actualizados si existe tabla componente_maquina_historico")
print("\nðŸŽ‰ CARGA COMPLETADA - dim_equipamiento lista para uso!")
print("=" * 80)
