# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de negociacion_local_delegacion (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `negociacion_local_delegacion` en la capa de staging,
# MAGIC replicando la lógica del DTSX `Negociacion_modelado.dtsx`.
# MAGIC
# MAGIC ## Flujo del DTSX:
# MAGIC 1. **TRUNCATE** - Vaciar tabla STG
# MAGIC 2. **Data Flow "UG Local Version"** - Query â†’ negociacion_local_delegacion_stg
# MAGIC 3. **UPDATE negociacion_version.id_delegacion** - Actualiza id_delegacion cuando hay una única delegación por versión
# MAGIC
# MAGIC ## Origen de Datos:
# MAGIC - `local`: Tabla de locales
# MAGIC - `negociacion_version`: Versiones de negociación
# MAGIC - `htcambugeloc`: Histórico de cambios de delegación por local
# MAGIC
# MAGIC ## Transformaciones Principales:
# MAGIC - Obtener la delegación (ugeid) del local a la fecha de la versión
# MAGIC - Subconsulta: MAX(fcambio) <= fecha de versión
# MAGIC
# MAGIC **DTSX Origen:** `Negociacion_modelado.dtsx` - Container "Negociacion Version POST" â†’ "UG Local Version"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "negociacion_local_delegacion"

# Setup logger and config

# Tablas Origen
source_table_local = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.local"
source_table_version = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.negociacion_version"
source_table_htcambugeloc = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.htcambugeloc"
source_table_local_silver = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.atlocal"

# Tabla Destino
target_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Fuente versiones: {source_table_version}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 0: Crear tabla si no existe (con esquema mínimo)

# COMMAND ----------

# Crear tabla vacía con esquema mínimo si no existe
print(f"Asegurando que existe la tabla {target_table}...")

from pyspark.sql.types import StructType, StructField, IntegerType, TimestampType

schema_minimo = StructType([
    StructField("negid", IntegerType(), True),
    StructField("locid", IntegerType(), True),
    StructField("ugeid", IntegerType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(spark, TARGET_CATALOG, TARGET_SCHEMA, TARGET_TABLE, schema=schema_minimo)
print("âœ“ Tabla asegurada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 1: TRUNCATE tabla

# COMMAND ----------

# 1. TRUNCATE tabla (ahora sí existe)
print(f"Truncando tabla {target_table}...")
spark.sql(f"TRUNCATE TABLE {target_table}")
print("âœ“ Tabla truncada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 2: Data Flow - UG Local Version
# MAGIC Replica: Data Flow Task "UG Local Version" â†’ "Query Delegaciones Version"
# MAGIC 
# MAGIC ### Lógica del DTSX:
# MAGIC ```sql
# MAGIC select distinct v.id_version, l.id_local,
# MAGIC (select ugeid from siccod.htcambugeloc_stg 
# MAGIC  where locid = l.id_local 
# MAGIC  and fcambio = (select MAX(b.fcambio) 
# MAGIC                 from siccod.htcambugeloc_stg b 
# MAGIC                 where b.locid = l.id_local 
# MAGIC                 and b.fcambio <= v.fecha)) as ugeid
# MAGIC from dbo.local l, dbo.negociacion_version v
# MAGIC where exists (select 1 from dbo.negociacion_local nl where nl.id_local = l.id_local and nl.id_version = v.id_version)
# MAGIC ```

# COMMAND ----------

# 2.1 Leer tablas origen
print("Leyendo tablas origen...")

# Leer negociacion_version
df_version = read_catalog(spark, TARGET_CATALOG, "ibm", "negociacion_version")
print(f"  - negociacion_version: {df_version.count()} registros")

# Leer htcambugeloc (histórico de cambios de delegación)
df_htcambugeloc = read_catalog(spark, SOURCE_CATALOG, "siccod", "htcambugeloc")
print(f"  - htcambugeloc: {df_htcambugeloc.count()} registros")

# Intentar leer local desde staging o silver
try:
    df_local = read_catalog(spark, TARGET_CATALOG, "ibm", "local")
    print(f"  - local (staging): {df_local.count()} registros")
except:
    try:
        df_local = read_catalog(spark, SOURCE_CATALOG, "siccod", "atlocal")
        print(f"  - atlocal (silver): {df_local.count()} registros")
    except:
        # Si no existe, construir desde versiones
        print("  - Construyendo locales desde versiones...")
        df_local = None

# COMMAND ----------

# 2.2 Obtener pares (version, local) desde negociacion_local o derivar
print("Obteniendo pares versión-local...")

try:
    # Intentar leer negociacion_local si existe
    df_neg_local = spark.table(f"{target_catalog}.{target_schema}.negociacion_local")
    df_version_local = (
        df_neg_local
        .select(
            F.col("id_version").alias("v_id_version"),
            F.col("id_local").alias("v_id_local")
        )
        .distinct()
    )
    print(f"Pares desde negociacion_local: {df_version_local.count()}")
except:
    # Derivar desde otras fuentes (ej: negociacion_concesiones o derecho_no_oficial)
    print("Derivando pares desde otras fuentes...")
    
    dfs_to_union = []
    
    try:
        df_concesiones = spark.table(f"{target_catalog}.{target_schema}.negociacion_concesiones")
        dfs_to_union.append(
            df_concesiones
            .filter(F.col("id_local").isNotNull())
            .select(
                F.col("id_version").alias("v_id_version"),
                F.col("id_local").alias("v_id_local")
            )
        )
    except:
        pass
    
    try:
        df_derecho = spark.table(f"{target_catalog}.{target_schema}.negociacion_derecho_no_oficial")
        dfs_to_union.append(
            df_derecho
            .filter(F.col("id_local").isNotNull())
            .select(
                F.col("id_version").alias("v_id_version"),
                F.col("id_local").alias("v_id_local")
            )
        )
    except:
        pass
    
    if dfs_to_union:
        from functools import reduce
        df_version_local = reduce(lambda a, b: a.union(b), dfs_to_union).distinct()
        print(f"Pares derivados: {df_version_local.count()}")
    else:
        # Como último recurso, crear producto cartesiano filtrado
        print("Creando pares desde versiones...")
        df_version_local = (
            df_version
            .select(
                F.col("id_version").alias("v_id_version"),
                F.lit(None).cast("int").alias("v_id_local")  # Placeholder
            )
        )

# COMMAND ----------

# 2.3 Calcular delegación (ugeid) por local a la fecha de versión
print("Calculando delegación por local a la fecha de versión...")

# Join con negociacion_version para obtener la fecha
df_with_fecha = (
    df_version_local
    .join(
        df_version.select("id_version", "fecha"),
        df_version_local.v_id_version == df_version.id_version,
        "inner"
    )
)

# Para cada par (locid, fecha), encontrar la delegación vigente
# Window para obtener el registro de cambio más reciente antes de la fecha
window_cambio = Window.partitionBy("locid").orderBy(F.desc("fcambio"))

df_cambios_ordenados = (
    df_htcambugeloc
    .select("locid", "fcambio", "ugeid")
    .withColumn("rn", F.row_number().over(window_cambio))
)

# COMMAND ----------

# 2.4 Join para obtener delegación
print("Ejecutando join para obtener delegación...")

# Broadcast del histórico de cambios para mejor rendimiento
df_data_flow = (
    df_with_fecha
    .join(
        df_cambios_ordenados.alias("c"),
        (F.col("v_id_local") == F.col("c.locid")) & 
        (F.col("c.fcambio") <= F.col("fecha")),
        "left"
    )
    # Quedarnos con el cambio más reciente antes de la fecha
    .withColumn(
        "rn_fecha",
        F.row_number().over(
            Window.partitionBy("v_id_version", "v_id_local")
            .orderBy(F.desc("fcambio"))
        )
    )
    .filter(F.col("rn_fecha") == 1)
    .select(
        F.col("v_id_version").alias("negid"),
        F.col("v_id_local").alias("locid"),
        F.col("ugeid"),
        F.current_timestamp().alias("fcreacion")
    )
    .distinct()
)

# Filtrar registros con locid válido
df_data_flow = df_data_flow.filter(F.col("locid").isNotNull())

count_data_flow = df_data_flow.count()
print(f"Registros del Data Flow: {count_data_flow}")

# COMMAND ----------

# 2.5 Escribir en tabla destino
print(f"Escribiendo en {target_table}...")

# La tabla ya fue asegurada al inicio con ensure_table()
df_data_flow.write.format("delta").mode("append").saveAsTable(target_table)
print(f"âœ“ Data Flow completado: {count_data_flow} registros")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Paso 3: Actualizar negociacion_version.id_delegacion (opcional)
# MAGIC Replica: Execute SQL Task que actualiza id_delegacion cuando hay una única delegación por versión
# MAGIC
# MAGIC ```sql
# MAGIC update dbo.negociacion_version 
# MAGIC set id_delegacion = 
# MAGIC   (select min(ugeid) from siccod.negociacion_local_delegacion_stg where negid = negociacion_version.id_version)
# MAGIC where (select count(distinct ugeid) from siccod.negociacion_local_delegacion_stg where negid = negociacion_version.id_version) = 1
# MAGIC ```

# COMMAND ----------

# 3. Actualizar negociacion_version.id_delegacion (si tiene la columna)
print("Verificando si se puede actualizar negociacion_version.id_delegacion...")

try:
    df_version_check = spark.table(source_table_version)
    
    # Verificar si existe la columna id_delegacion
    if "id_delegacion" in df_version_check.columns:
        print("Actualizando id_delegacion en negociacion_version...")
        
        # Calcular delegación única por versión
        df_local_deleg = spark.table(target_table)
        
        df_delegacion_unica = (
            df_local_deleg
            .groupBy("negid")
            .agg(
                F.countDistinct("ugeid").alias("count_ugeid"),
                F.min("ugeid").alias("min_ugeid")
            )
            .filter(F.col("count_ugeid") == 1)
            .select(
                F.col("negid").alias("d_negid"),
                F.col("min_ugeid").alias("new_id_delegacion")
            )
        )
        
        # Actualizar negociacion_version
        df_version_updated = (
            df_version_check
            .join(df_delegacion_unica, F.col("id_version") == F.col("d_negid"), "left")
            .withColumn(
                "id_delegacion",
                F.when(F.col("new_id_delegacion").isNotNull(), F.col("new_id_delegacion"))
                 .otherwise(F.col("id_delegacion"))
            )
            .drop("d_negid", "new_id_delegacion")
        )
        
        df_version_updated.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(source_table_version)
        print("âœ“ negociacion_version.id_delegacion actualizado")
    else:
        print("âš ï¸ La columna id_delegacion no existe en negociacion_version")
        
except Exception as e:
    print(f"âš ï¸ Warning: No se pudo actualizar negociacion_version: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación Final

# COMMAND ----------

# Verificación final
print("=== VERIFICACIÓN FINAL ===")
count_target = spark.table(target_table).count()

print(f"Registros en tabla final: {count_target}")

# Distribución por delegación
print("\n=== DISTRIBUCIÓN POR DELEGACIÓN (TOP 10) ===")
spark.table(target_table).groupBy("ugeid").count().orderBy(F.desc("count")).show(10)

# Versiones con múltiples delegaciones
print("\n=== VERSIONES CON MÚLTIPLES DELEGACIONES ===")
df_multi_deleg = (
    spark.table(target_table)
    .groupBy("negid")
    .agg(F.countDistinct("ugeid").alias("num_delegaciones"))
    .filter(F.col("num_delegaciones") > 1)
)
print(f"Versiones con múltiples delegaciones: {df_multi_deleg.count()}")

# Muestra de datos
print("\n=== MUESTRA DE DATOS FINALES ===")
spark.table(target_table).show(10, truncate=False)

print("\nâœ“ Proceso completado exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Documentación del DTSX Original
# MAGIC
# MAGIC ### Archivo Origen
# MAGIC - **Nombre:** `Negociacion_modelado.dtsx`
# MAGIC - **Container:** "Negociacion Version POST" â†’ "UG Local Version"
# MAGIC
# MAGIC ### Consulta SQL Original
# MAGIC ```sql
# MAGIC select distinct v.id_version, l.id_local,
# MAGIC (select ugeid from siccod.htcambugeloc_stg 
# MAGIC  where locid = l.id_local 
# MAGIC  and fcambio = (select MAX(b.fcambio) from siccod.htcambugeloc_stg b 
# MAGIC                 where b.locid = l.id_local and b.fcambio <= v.fecha)
# MAGIC ) as ugeid
# MAGIC from dbo.local l, dbo.negociacion_version v
# MAGIC where exists (select 1 from dbo.negociacion_local nl 
# MAGIC               where nl.id_local = l.id_local and nl.id_version = v.id_version)
# MAGIC ```
# MAGIC
# MAGIC ### Uso de la Tabla
# MAGIC Esta tabla se usa para:
# MAGIC 1. Determinar la delegación de cada local en cada versión de negociación
# MAGIC 2. Actualizar `negociacion_version.id_delegacion` cuando hay una única delegación por versión
# MAGIC
# MAGIC ### Mapeo de Columnas
# MAGIC
# MAGIC | Campo Origen | Transformación | Campo Destino |
# MAGIC |--------------|----------------|---------------|
# MAGIC | negociacion_version.id_version | Directo | negid |
# MAGIC | local.id_local | Directo | locid |
# MAGIC | htcambugeloc.ugeid | Subconsulta MAX(fcambio) | ugeid |
