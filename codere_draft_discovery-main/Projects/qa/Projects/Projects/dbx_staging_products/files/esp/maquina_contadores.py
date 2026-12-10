# Databricks notebook source
# MAGIC %md
# MAGIC # Staging: maquina_contadores
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC **Descripción:** Este notebook replica la lógica del SSIS (Recaudaciones Periodo Calculo.dtsx) para crear 
# MAGIC la tabla `maquina_contadores` que se usa para calcular los incrementos de contadores por recaudación.
# MAGIC
# MAGIC ## Flujo SSIS Original:
# MAGIC 1. **SICCOD â†’ htcontador_stg**: Lee htcontador de Informix filtrando por periodo
# MAGIC 2. **htcontador_stg + xttipocontador_stg â†’ maquina_contadores_stg**: 
# MAGIC    - Deriva E_M (ELECTRONICO/MECANICO) basado en tcocodigo
# MAGIC    - Deriva M_B (BILLETE/MONEDA) basado en tcoclamon
# MAGIC    - Calcula ubicacion basado en tcositgeo
# MAGIC    - Calcula rango con RANK() OVER (PARTITION BY maqid, tcoid ORDER BY confeclec)
# MAGIC 3. **Calcular incrementos**:
# MAGIC    - Identifica contador anterior (rango - 1)
# MAGIC    - incrementoentrada = entrada - entrada_anterior
# MAGIC    - incrementosalida = salida - salida_anterior
# MAGIC    - incrementodiferencia = incrementoentrada - incrementosalida
# MAGIC 4. **maquina_contadores_stg â†’ maquina_contadores**: Carga final
# MAGIC
# MAGIC ## Tabla Destino
# MAGIC - `dv_silver_staging.ibm.maquina_contadores`
# MAGIC
# MAGIC ## Campos Clave para fct_ingreso
# MAGIC - `id_recaudacion` (recid): Para JOIN con htrecaudacion
# MAGIC - `incrementoentrada`, `incrementosalida`: Sumados por recaudación
# MAGIC - `entra_en_calculo`: Filtro 'S'
# MAGIC - `E_M`: ELECTRONICO o MECANICO (según reccalele de htrecaudacion)
# MAGIC - `precio_partida`: Precio por partida del tipo de contador

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, LongType, IntegerType, StringType, 
    DateType, DecimalType, TimestampType
)
from datetime import datetime
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuración

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# ===================================
# Widgets de Configuración
# ===================================

from dbx_library.params import get_env
ENV = get_env()

# ===================================
# Source (Silver)
# ===================================
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_QUALIFIED = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}"

# ===================================
# Target (Staging)
# ===================================
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "maquina_contadores"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE_HTCONTADOR = f"{SOURCE_QUALIFIED}.htcontador"
SOURCE_TABLE_XTTIPOCONTADOR = f"{SOURCE_QUALIFIED}.xttipocontador"

print(f"ðŸ“… Fecha ejecución: {datetime.now()}")
print(f"ðŸ”¹ Origen htcontador: {SOURCE_TABLE_HTCONTADOR}")
print(f"ðŸ”¹ Origen xttipocontador: {SOURCE_TABLE_XTTIPOCONTADOR}")
print(f"ðŸ”¹ Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL - Crear Tabla Destino

# COMMAND ----------

print(f"Verificando/Creando tabla {TARGET_QUALIFIED}...")

# Nota: Se mantiene spark.sql() por el campo IDENTITY (GENERATED ALWAYS AS IDENTITY)
# que no se puede definir fácilmente con StructType
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET_QUALIFIED} (
    -- Identificador único (autogenerado)
    maqcontid BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'ID único del registro de contador',
    
    -- Claves de relación
    id_contador INT NOT NULL COMMENT 'ID del contador (conid de htcontador)',
    id_recaudacion INT COMMENT 'ID de la recaudación (recid)',
    id_tipocontador INT COMMENT 'ID del tipo de contador (tcoid)',
    id_maquina INT COMMENT 'ID de la máquina (maqid)',
    
    -- Fechas
    fecha DATE COMMENT 'Fecha de lectura del contador',
    fecha_hora TIMESTAMP COMMENT 'Fecha y hora de lectura',
    
    -- Valores de contador
    entrada INT COMMENT 'Valor de entrada del contador',
    salida INT COMMENT 'Valor de salida del contador',
    
    -- Clasificaciones derivadas del tipo de contador
    E_M STRING COMMENT 'Tipo: ELECTRONICO o MECANICO (basado en tcocodigo)',
    M_B STRING COMMENT 'Tipo: BILLETE o MONEDA (basado en tcoclamon)',
    ubicacion STRING COMMENT 'Ubicación del contador (basado en tcositgeo)',
    
    -- Precio y cálculo
    precio_partida DECIMAL(10,4) COMMENT 'Precio por partida (tcoprepar)',
    entra_en_calculo STRING COMMENT 'Indica si entra en cálculo S/N (tcoentcal)',
    
    -- Tipo de movimiento
    tipo_movimiento STRING COMMENT 'Tipo de movimiento (contipmvt)',
    jugada STRING COMMENT 'Tipo de jugada (conjugada)',
    
    -- Incrementos calculados
    incrementoentrada INT COMMENT 'Incremento entrada = entrada - entrada_anterior',
    incrementosalida INT COMMENT 'Incremento salida = salida - salida_anterior',
    incrementodiferencia INT COMMENT 'Calculado: incrementoentrada - incrementosalida',
    
    -- Auxiliares para cálculo de incrementos
    orden_incremento INT COMMENT 'Rango/orden del contador por máquina y tipo',
    id_contador_anterior INT COMMENT 'ID del contador anterior (para cálculo de incrementos)',
    
    -- Auditoría
    fcreacion TIMESTAMP COMMENT 'Fecha de creación del registro',
    origen STRING COMMENT 'Sistema origen',
    
    -- Campos adicionales (para compatibilidad con BISTGESP)
    id_local INT COMMENT 'ID del local',
    id_puntoventa INT COMMENT 'ID del punto de venta',
    id_terminaljuego STRING COMMENT 'ID del terminal de juego',
    id_motivo INT COMMENT 'ID del motivo'
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
)
COMMENT 'Tabla de contadores de máquinas con incrementos calculados - Migración SSIS'
""")

print(f"âœ… Tabla {TARGET_QUALIFIED} asegurada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: Lectura de Datos Origen

# COMMAND ----------

try:
    print("ðŸ“– Leyendo tablas origen...")
    
    # Leer htcontador (carga completa)
    df_htcontador = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "htcontador")
    print(f"   htcontador: {df_htcontador.count():,} registros totales")
    
    # Leer xttipocontador (catálogo de tipos de contador)
    df_xttipocontador = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xttipocontador")
    print(f"   xttipocontador: {df_xttipocontador.count():,} registros")
    
    # Usar todos los contadores (carga completa sin filtro de periodo)
    df_htcontador_filtrado = df_htcontador
    print(f"   âœ… Carga completa: {df_htcontador_filtrado.count():,} registros")
    
except Exception as e:
    print(f"âŒ Error leyendo tablas origen: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: JOIN con xttipocontador y Transformaciones
# MAGIC
# MAGIC Lógica SSIS para derivar campos:
# MAGIC - **E_M**: 'ELECTRONICO' si tcocodigo='E', sino 'MECANICO'
# MAGIC - **M_B**: 'BILLETE' si tcoclamon='B', sino 'MONEDA'
# MAGIC - **ubicacion**: Basado en tcositgeo (D=DERECHA, I=IZQUIERDA, U=UNICO, etc.)
# MAGIC - **rango**: RANK() OVER (PARTITION BY maqid, tcoid ORDER BY confeclec ASC, conid ASC)

# COMMAND ----------

try:
    print("ðŸ”„ Aplicando transformaciones...")
    
    # Preparar lookup de tipo de contador
    df_tipo_lookup = df_xttipocontador.select(
        F.col("tcoid").alias("lkp_tcoid"),
        F.col("tcocodigo"),      # E=Electrónico, M=Mecánico
        F.col("tcoentcal"),      # S=Sí entra en cálculo
        F.col("tcoclamon"),      # B=Billete, M=Moneda
        F.col("tcoprepar"),      # Precio partida
        F.col("tcositgeo")       # Situación geográfica
    )
    
    # JOIN htcontador + xttipocontador
    df_joined = df_htcontador_filtrado.join(
        df_tipo_lookup,
        df_htcontador_filtrado["tcoid"] == df_tipo_lookup["lkp_tcoid"],
        "left"
    )
    
    # Mapeo de tcositgeo a ubicacion (según SSIS)
    ubicacion_mapping = F.when(F.col("tcositgeo") == "D", "DERECHA") \
        .when(F.col("tcositgeo") == "I", "IZQUIERDA") \
        .when(F.col("tcositgeo") == "U", "UNICO") \
        .when(F.col("tcositgeo") == "P", "PRIMERO") \
        .when(F.col("tcositgeo") == "S", "SEGUNDO") \
        .when(F.col("tcositgeo") == "T", "TERCERO") \
        .when(F.col("tcositgeo") == "C", "CUARTO") \
        .when(F.col("tcositgeo") == "Q", "QUINTO") \
        .when(F.col("tcositgeo") == "X", "SEXTO") \
        .when(F.col("tcositgeo") == "R", "PRODUCTO") \
        .when(F.col("tcositgeo") == "Y", "PRODUCTO PRIMERO") \
        .when(F.col("tcositgeo") == "Z", "PRODUCTO SEGUNDO") \
        .when(F.col("tcositgeo") == "M", "SEPTIMO") \
        .when(F.col("tcositgeo") == "O", "OCTAVO") \
        .when(F.col("tcositgeo") == "N", "NOVENO") \
        .when(F.col("tcositgeo") == "E", "DECIMO") \
        .when(F.col("tcositgeo") == "4", "DATAFONO UNICO") \
        .when(F.col("tcositgeo") == "5", "DATAFONO PRIMERO") \
        .when(F.col("tcositgeo") == "6", "DATAFONO SEGUNDO") \
        .when(F.col("tcositgeo") == "7", "DATAFONO TERCERO") \
        .when(F.col("tcositgeo") == "3", "PRODUCTO TERCERO") \
        .otherwise(F.col("tcositgeo"))
    
    # Calcular rango por máquina y tipo de contador
    window_rango = Window.partitionBy("maqid", "tcoid").orderBy(F.col("confeclec").asc(), F.col("conid").asc())
    
    # Aplicar transformaciones
    df_transformed = df_joined.select(
        # ID único del contador
        F.col("conid").cast("int").alias("id_contador"),
        
        # Claves de relación
        F.col("recid").cast("int").alias("id_recaudacion"),
        F.col("tcoid").cast("int").alias("id_tipocontador"),
        F.col("maqid").cast("int").alias("id_maquina"),
        
        # Fechas
        F.col("confeclec").cast("date").alias("fecha"),
        F.col("confeclec").cast("timestamp").alias("fecha_hora"),
        
        # Valores de contador
        F.col("conentrad").cast("int").alias("entrada"),  # Nota: columna es conentrad (sin 'a' final)
        F.col("consalida").cast("int").alias("salida"),
        
        # Clasificaciones derivadas
        F.when(F.col("tcocodigo") == "E", "ELECTRONICO").otherwise("MECANICO").alias("E_M"),
        F.when(F.col("tcoclamon") == "B", "BILLETE").otherwise("MONEDA").alias("M_B"),
        ubicacion_mapping.alias("ubicacion"),
        
        # Precio y cálculo
        F.col("tcoprepar").cast("decimal(10,4)").alias("precio_partida"),
        F.col("tcoentcal").alias("entra_en_calculo"),
        
        # Tipo de movimiento
        F.col("contipmvt").alias("tipo_movimiento"),
        F.col("conclase").alias("jugada"),  # Nota: conjugada no existe, usar conclase
        
        # Rango para cálculo de incrementos
        F.rank().over(window_rango).cast("int").alias("orden_incremento"),
        
        # Campos adicionales - no hay locid en htcontador
        F.lit(None).cast("int").alias("id_local")
    )
    
    print(f"   âœ… Transformaciones aplicadas: {df_transformed.count():,} registros")

except Exception as e:
    print(f"âŒ Error en transformaciones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 4: Calcular Incrementos
# MAGIC
# MAGIC Lógica SSIS:
# MAGIC 1. Identificar contador anterior (mismo maqid, mismo tcoid, rango - 1)
# MAGIC 2. incrementoentrada = entrada - entrada_anterior
# MAGIC 3. incrementosalida = salida - salida_anterior
# MAGIC 4. Si no hay anterior, usar entrada/salida directamente
# MAGIC 5. incrementodiferencia = incrementoentrada - incrementosalida

# COMMAND ----------

try:
    print("ðŸ“Š Calculando incrementos...")
    
    # Window para obtener el valor anterior (LAG)
    window_anterior = Window.partitionBy("id_maquina", "id_tipocontador").orderBy("orden_incremento")
    
    df_with_incrementos = df_transformed \
        .withColumn("entrada_anterior", F.lag("entrada").over(window_anterior)) \
        .withColumn("salida_anterior", F.lag("salida").over(window_anterior)) \
        .withColumn("id_contador_anterior", F.lag("id_contador").over(window_anterior)) \
        .withColumn(
            "incrementoentrada",
            F.when(
                F.col("entrada_anterior").isNull(),
                F.coalesce(F.col("entrada"), F.lit(0))  # Si no hay anterior, usar entrada
            ).otherwise(
                F.col("entrada") - F.col("entrada_anterior")
            ).cast("int")
        ) \
        .withColumn(
            "incrementosalida",
            F.when(
                F.col("salida_anterior").isNull(),
                F.coalesce(F.col("salida"), F.lit(0))  # Si no hay anterior, usar salida
            ).otherwise(
                F.col("salida") - F.col("salida_anterior")
            ).cast("int")
        ) \
        .withColumn(
            "incrementodiferencia",
            (F.col("incrementoentrada") - F.col("incrementosalida")).cast("int")
        ) \
        .drop("entrada_anterior", "salida_anterior")
    
    print(f"   âœ… Incrementos calculados")
    
    # Mostrar estadísticas
    stats = df_with_incrementos.agg(
        F.count("*").alias("total_registros"),
        F.sum(F.when(F.col("entra_en_calculo") == "S", 1).otherwise(0)).alias("entran_en_calculo"),
        F.sum(F.when(F.col("E_M") == "ELECTRONICO", 1).otherwise(0)).alias("electronicos"),
        F.sum(F.when(F.col("E_M") == "MECANICO", 1).otherwise(0)).alias("mecanicos"),
        F.avg("incrementoentrada").alias("avg_incr_entrada"),
        F.avg("incrementosalida").alias("avg_incr_salida")
    ).collect()[0]
    
    print(f"   ðŸ“ˆ Estadísticas:")
    print(f"      Total registros: {stats['total_registros']:,}")
    print(f"      Entran en cálculo: {stats['entran_en_calculo']:,}")
    print(f"      Electrónicos: {stats['electronicos']:,}")
    print(f"      Mecánicos: {stats['mecanicos']:,}")
    print(f"      Promedio incremento entrada: {stats['avg_incr_entrada']:.2f}" if stats['avg_incr_entrada'] else "      Promedio incremento entrada: N/A")

except Exception as e:
    print(f"âŒ Error en cálculo de incrementos: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 5: Preparar DataFrame Final

# COMMAND ----------

try:
    print("ðŸŽ¯ Preparando DataFrame final...")
    
    # Seleccionar y ordenar columnas según DDL destino
    df_final = df_with_incrementos.select(
        # El campo maqcontid es IDENTITY, no lo incluimos
        "id_contador",
        "id_recaudacion",
        "id_tipocontador",
        "id_maquina",
        "fecha",
        "fecha_hora",
        "entrada",
        "salida",
        "E_M",
        "M_B",
        "ubicacion",
        "precio_partida",
        "entra_en_calculo",
        "tipo_movimiento",
        "jugada",
        "incrementoentrada",
        "incrementosalida",
        "incrementodiferencia",
        "orden_incremento",
        "id_contador_anterior",
        F.current_timestamp().alias("fcreacion"),
        F.lit("SICCOD").alias("origen"),
        "id_local",
        F.lit(None).cast("int").alias("id_puntoventa"),
        F.lit(None).cast("string").alias("id_terminaljuego"),
        F.lit(None).cast("int").alias("id_motivo")
    )
    
    print(f"   âœ… DataFrame listo con {df_final.count():,} registros")

except Exception as e:
    print(f"âŒ Error preparando DataFrame final: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 6: Carga a Delta Lake (MERGE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 6: Carga a Delta Lake

# COMMAND ----------

try:
    print(f"ðŸ’¾ Cargando datos a {TARGET_QUALIFIED}...")
    
    # Carga completa: OVERWRITE de toda la tabla
    overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    # Verificar carga
    final_count = spark.table(TARGET_QUALIFIED).count()
    print(f"   âœ… Carga completada. Total registros en tabla: {final_count:,}")

except Exception as e:
    print(f"âŒ Error en carga: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 7: Validaciones

# COMMAND ----------

try:
    print("ðŸ” Ejecutando validaciones...")
    
    df_loaded = spark.table(TARGET_QUALIFIED)
    
    # 1. Conteo general
    total = df_loaded.count()
    print(f"   Total registros: {total:,}")
    
    # 2. Verificar que hay incrementos calculados
    con_incrementos = df_loaded.filter(
        (F.col("incrementoentrada").isNotNull()) | (F.col("incrementosalida").isNotNull())
    ).count()
    print(f"   Con incrementos calculados: {con_incrementos:,}")
    
    # 3. Verificar distribución E_M
    print("   Distribución E_M:")
    df_loaded.groupBy("E_M").count().show()
    
    # 4. Verificar entra_en_calculo
    print("   Distribución entra_en_calculo:")
    df_loaded.groupBy("entra_en_calculo").count().show()
    
    # 5. Verificar que los datos se pueden agregar para fct_ingreso
    print("   Muestra de agregados por recaudación (primeros 10):")
    df_loaded.filter(F.col("entra_en_calculo") == "S") \
        .groupBy("id_recaudacion", "E_M") \
        .agg(
            F.sum("incrementoentrada").alias("sum_incr_entrada"),
            F.sum("incrementosalida").alias("sum_incr_salida"),
            F.sum("incrementodiferencia").alias("sum_incr_dif"),
            F.max("precio_partida").alias("max_precio_partida")
        ) \
        .orderBy("id_recaudacion") \
        .limit(10) \
        .show()
    
    print("âœ… Validaciones completadas")

except Exception as e:
    print(f"âš ï¸ Error en validaciones (no crítico): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen Final

# COMMAND ----------

print("=" * 60)
print("ðŸ“Š RESUMEN DE CARGA - maquina_contadores")
print("=" * 60)
print(f"   Modo: CARGA COMPLETA")
print(f"   Tabla destino: {TARGET_QUALIFIED}")
print(f"   Registros cargados: {spark.table(TARGET_QUALIFIED).count():,}")
print("=" * 60)
print("âœ… Proceso completado exitosamente")
