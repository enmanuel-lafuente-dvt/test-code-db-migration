# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de sesion_contadores
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `sesion_contadores`.
# MAGIC
# MAGIC **LÃ³gica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_betslots_systems.icx_system.contadores` (Delta Lake).
# MAGIC 2.  **TransformaciÃ³n:**
# MAGIC     * Parse de fecha y hora desde `read_date`
# MAGIC     * CÃ¡lculo de `FechaJornada` (jornada de juego considerando que inicia a las 04:00)
# MAGIC     * CÃ¡lculo de `hora_orden` (hora normalizada, +24 si < 4)
# MAGIC     * Filtrado por `InSession` in ('0', '1', '2')
# MAGIC 3.  **Carga (Incremental):**
# MAGIC     * **DELETE + INSERT:** Borra registros >= fecha jornada mÃ¡xima, luego inserta.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.sesion_contadores`.
# MAGIC
# MAGIC **Flujo:**
# MAGIC - contadores (silver) â†’ sesion_contadores (staging)
# MAGIC - Esta es la primera tabla del flujo de sesiones
# MAGIC
# MAGIC **ParÃ¡metros:**
# MAGIC - `ENV`: Entorno (dev/qa/prod)
# MAGIC - `RECREATE_TABLE`: Si true, elimina y recrea la tabla (Ãºtil para resolver conflictos de esquema)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType
from delta.tables import DeltaTable

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
dbutils.widgets.dropdown("RECREATE_TABLE", "false", ["false", "true"])
from dbx_library.params import get_env
ENV = get_env()
RECREATE_TABLE = dbutils.widgets.get("RECREATE_TABLE") == "true"

source_catalog = "dv_silver_betslots_systems"
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

target_schema = "ibm"

source_table = f"{source_catalog}.icx_system.contadores"
target_table = f"{target_catalog}.{target_schema}.sesion_contadores"

print(f"Origen: {source_table}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL - Crear tabla destino si no existe

# COMMAND ----------

# Dropar tabla si se solicita recreaciÃ³n (Ãºtil para resolver conflictos de esquema)
if RECREATE_TABLE:
    print(f"âš ï¸ RECREATE_TABLE=true, eliminando tabla {target_table}...")
    spark.sql(f"DROP TABLE IF EXISTS {target_table}")
    print("âœ… Tabla eliminada")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target_table} (
    DeviceCode STRING,
    DeviceId STRING,
    E_Bill_1000 INT,
    E_Bill_2000 INT,
    E_Bill_500 INT,
    E_Bill_5000 INT,
    E_Mon_10 INT,
    E_Mon_100 INT,
    E_Mon_20 INT,
    E_Mon_200 INT,
    E_Mon_50 INT,
    PartitionKey STRING,
    R_Parcial_Ent INT,
    R_Parcial_Sal INT,
    R_total___ent INT,
    R_total___sal INT,
    long STRING,
    fecha STRING,
    fecha_hora STRING,
    read_date STRING,
    RowKey STRING,
    S_Bill_1000 INT,
    S_Bill_2000 INT,
    S_Bill_500 INT,
    S_Bill_5000 INT,
    S_Mon_10 INT,
    S_Mon_100 INT,
    S_Mon_20 INT,
    S_Mon_200 INT,
    S_Mon_50 INT,
    Tot_Partidas1A BIGINT,
    Tot_Partidas2A BIGINT,
    Tot_Partidas3A BIGINT,
    InSession BIGINT,
    Fech_hor TIMESTAMP,
    Credits BIGINT,
    CreditsPlayed BIGINT,
    CreditsWon BIGINT,
    GamesPlayed BIGINT,
    GamesWon BIGINT,
    hora_orden INT,
    FechaJornada DATE
)
USING DELTA
COMMENT 'Tabla staging de sesiones de contadores - Primera transformaciÃ³n desde silver.contadores'
""")

print(f"âœ… Tabla {target_table} verificada/creada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Obtener Ãºltima FechaJornada para carga incremental (- 2 dÃ­as)

# COMMAND ----------

if RECREATE_TABLE:
    print("ðŸ”„ RECREATE_TABLE=true â†’ Carga completa (OVERWRITE)")
    ultima_fecha_jornada = "1900-01-01"  # No se usa, pero se define para evitar errores
else:
    try:
        max_fecha_result = spark.sql(f"""
            SELECT DATE_SUB(COALESCE(MAX(CAST(FechaJornada AS DATE)), CAST('1900-01-03' AS DATE)), 2) AS UltimaFechaJornada
            FROM {target_table}
        """).collect()
        
        ultima_fecha_jornada = max_fecha_result[0]["UltimaFechaJornada"]
        print(f"ðŸ“… Ãšltima FechaJornada en destino (- 2 dÃ­as): {ultima_fecha_jornada}")
        print(f"   â†’ Se borrarÃ¡n y recargarÃ¡n los Ãºltimos 2 dÃ­as de datos")
    except Exception as e:
        print(f"âš ï¸ No se pudo obtener Ãºltima fecha, iniciando carga completa: {e}")
        ultima_fecha_jornada = "1900-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Borrar registros a reprocesar (solo si modo incremental)

# COMMAND ----------

if not RECREATE_TABLE:
    try:
        print(f"ðŸ—‘ï¸ Borrando registros con FechaJornada >= {ultima_fecha_jornada}...")
        registros_borrados = spark.sql(f"""
            DELETE FROM {target_table}
            WHERE FechaJornada >= '{ultima_fecha_jornada}'
        """)
        print(f"âœ… Registros borrados correctamente")
    except Exception as e:
        print(f"âš ï¸ Error al borrar registros (puede ser normal si la tabla estÃ¡ vacÃ­a): {e}")
else:
    print("â© Saltando DELETE (modo OVERWRITE)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer datos origen

# COMMAND ----------

print("ðŸ“– Leyendo datos desde tabla contadores...")
df_contadores = read_catalog(spark, source_catalog, "icx_system", "contadores")

print(f"Total registros en contadores: {df_contadores.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones

# COMMAND ----------

print("ðŸ”„ Aplicando transformaciones...")

# Paso 1: Parsear read_date para extraer long, fecha y fecha_hora
# read_date viene con formato: "YYYY-MM-DDTHH:MM:SS" o similar
# - long = SUBSTRING(read_date, 1, 10)  -> "YYYY-MM-DD"
# - fecha = SUBSTRING(read_date, CHARINDEX('T', read_date) + 1, 8)  -> "HH:MM:SS"
# - fecha_hora = CONCAT(long, ' ', fecha)  -> "YYYY-MM-DD HH:MM:SS"

df_parsed = df_contadores \
    .withColumn("long", F.substring(F.col("read_date"), 1, 10)) \
    .withColumn("fecha", 
        F.when(F.col("read_date").contains("T"),
            F.substring(F.col("read_date"), F.expr("instr(read_date, 'T') + 1"), 8)
        ).otherwise(
            F.substring(F.col("read_date"), 12, 8)  # Por si no tiene 'T'
        )
    ) \
    .withColumn("fecha_hora", 
        F.concat(
            F.col("long"), 
            F.lit(" "), 
            F.col("fecha")
        )
    )

# Paso 2: Convertir fecha_hora a timestamp (Fech_hor)
df_with_timestamp = df_parsed \
    .withColumn("Fech_hor", F.to_timestamp(F.col("fecha_hora"), "yyyy-MM-dd HH:mm:ss"))

# Paso 3: Calcular hora_orden
# Si HOUR(Fech_hor) < 4 entonces HOUR + 24, sino HOUR
df_with_hora_orden = df_with_timestamp \
    .withColumn("hora_orden", 
        F.when(F.hour(F.col("Fech_hor")) < 4, 
            F.hour(F.col("Fech_hor")) + 24
        ).otherwise(
            F.hour(F.col("Fech_hor"))
        )
    )

# Paso 4: Calcular FechaJornada
# Query original: CASE WHEN convert(varchar(2), Fecha) >= '04:00' THEN CONVERT(DATE, long) ELSE DATEADD(dd, -1, CONVERT(DATE, long)) END
# Extrae primeros 2 chars de fecha (hora "HH") y compara >= "04"
# Si hora >= 4 AM, usa la fecha del dÃ­a (long), sino resta 1 dÃ­a
df_with_fecha_jornada = df_with_hora_orden \
    .withColumn("FechaJornada",
        F.when(F.substring(F.col("fecha"), 1, 2).cast("int") >= 4,
            F.to_date(F.col("long"), "yyyy-MM-dd")
        ).otherwise(
            F.date_sub(F.to_date(F.col("long"), "yyyy-MM-dd"), 1)
        )
    )

# Paso 5: No es necesario convertir InSession - ya viene como BIGINT
df_transformed = df_with_fecha_jornada

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtrados

# COMMAND ----------

print("ðŸ” Aplicando filtros...")

# Filtro 1: InSession in (0, 1, 2)
df_filtered = df_transformed.filter(
    F.col("InSession").isin([0, 1, 2])
)

# Filtro 2: Incremental - Solo si NO es RECREATE_TABLE
if RECREATE_TABLE:
    print("   Modo OVERWRITE: procesando TODOS los registros")
    df_incremental = df_filtered
else:
    print(f"   Modo INCREMENTAL: filtrando FechaJornada >= {ultima_fecha_jornada}")
    df_incremental = df_filtered.filter(
        F.col("FechaJornada") >= F.lit(ultima_fecha_jornada)
    )

print(f"Registros despuÃ©s de filtros: {df_incremental.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SelecciÃ³n de columnas finales

# COMMAND ----------

# Seleccionar las columnas en el orden del DDL
# IMPORTANTE: Cast explÃ­cito a BIGINT para columnas Tot_Partidas (evitar overflow INT)
df_final = df_incremental.select(
    "DeviceCode",
    "DeviceId",
    "E_Bill_1000",
    "E_Bill_2000",
    "E_Bill_500",
    "E_Bill_5000",
    "E_Mon_10",
    "E_Mon_100",
    "E_Mon_20",
    "E_Mon_200",
    "E_Mon_50",
    "PartitionKey",
    "R_Parcial_Ent",
    "R_Parcial_Sal",
    "R_total___ent",
    "R_total___sal",
    "long",
    "fecha",
    "fecha_hora",
    "read_date",
    "RowKey",
    "S_Bill_1000",
   "S_Bill_2000",
    "S_Bill_500",
    "S_Bill_5000",
    "S_Mon_10",
    "S_Mon_100",
    "S_Mon_20",
    "S_Mon_200",
    "S_Mon_50",
    F.col("Tot_Partidas1A").cast("bigint").alias("Tot_Partidas1A"),
    F.col("Tot_Partidas2A").cast("bigint").alias("Tot_Partidas2A"),
    F.col("Tot_Partidas3A").cast("bigint").alias("Tot_Partidas3A"),
    "InSession",
    "Fech_hor",
    "Credits",
    "CreditsPlayed",
    "CreditsWon",
    "GamesPlayed",
    "GamesWon",
    "hora_orden",
    "FechaJornada"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga a tabla destino

# COMMAND ----------

print(f"ðŸ’¾ Escribiendo {df_final.count():,} registros en {target_table}...")

if RECREATE_TABLE:
    print("   Modo: OVERWRITE (recreando tabla con nuevo esquema)")
    df_final.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(target_table)
else:
    print("   Modo: APPEND (incremental)")
    df_final.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(target_table)

print("âœ… Carga completada exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## VerificaciÃ³n final

# COMMAND ----------

total_registros = spark.sql(f"SELECT COUNT(*) as total FROM {target_table}").collect()[0]["total"]
print(f"ðŸ“Š Total registros en {target_table}: {total_registros:,}")

# Mostrar muestra de los Ãºltimos registros cargados
print("\nðŸ“‹ Muestra de registros cargados:")
spark.sql(f"""
    SELECT DeviceCode, DeviceId, Fech_hor, hora_orden, FechaJornada, InSession, Credits
    FROM {target_table}
    ORDER BY FechaJornada DESC, Fech_hor DESC
    LIMIT 10
""").display()
