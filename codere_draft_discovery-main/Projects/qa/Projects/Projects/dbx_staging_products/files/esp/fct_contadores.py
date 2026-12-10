# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de FctContadores
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla de hechos `FctContadores` (Contadores de máquinas).
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `REP_Interconexion_ESP.dbo.contadores` (Azure SQL).
# MAGIC 2.  **Transformación:**
# MAGIC     *   Agrupación por hora (trunca read_date a la hora).
# MAGIC     *   Agregaciones MAX para la mayoría de contadores.
# MAGIC     *   SUM para Credits.
# MAGIC     *   Cálculo de read_date_max.
# MAGIC 3.  **Carga (Append Incremental):**
# MAGIC     *   **DELETE + INSERT:** Borra registros >= fecha máxima - 2 días, luego inserta.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.fct_contadores`.
# MAGIC
# MAGIC **Proceso ETL origen (02 - Carga DM.dtsx):**
# MAGIC - Lee datos de REP_Interconexion_ESP.dbo.contadores
# MAGIC - Agrupa por DeviceCode, PartitionKey, DeviceId y hora (truncada)
# MAGIC - Aplica MAX/SUM a los contadores
# MAGIC - Carga en interconexion.FctContadores
# MAGIC - Borrado incremental: elimina registros >= fecha_maxima - 2 días

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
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

source_catalog = get_catalog_name(base_catalog="silver_betslots_systems", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

target_schema = "ibm"

source_table = f"{source_catalog}.icx_system.contadores"
target_table = f"{target_catalog}.{target_schema}.fct_contadores"

print(f"Origen: {source_table}")
print(f"Destino: {target_table}")

# COMMAND ----------

# 1. Obtener última fecha de carga (restar 2 días para reprocesar)
if RECREATE_TABLE:
    ultima_fecha = "1900-01-01"
    print("RECREATE_TABLE=true â†’ Carga completa desde el origen")
else:
    try:
        max_fecha_result = spark.sql(f"""
            SELECT DATEADD(day, -2, COALESCE(CAST(MAX(FechaLecturaRegistro) AS DATE), '1900-01-03')) AS UltimaFechaLecturaRegistro
            FROM {target_table}
        """).collect()
        
        ultima_fecha = max_fecha_result[0]["UltimaFechaLecturaRegistro"]
        print(f"Última fecha de carga (- 2 días): {ultima_fecha}")
    except Exception as e:
        print(f"No se pudo obtener última fecha, iniciando carga completa: {e}")
        ultima_fecha = "1900-01-03"

# COMMAND ----------

# 2. Borrar registros a reprocesar
if not RECREATE_TABLE:
    try:
        print(f"Borrando registros >= {ultima_fecha}...")
        spark.sql(f"""
            DELETE FROM {target_table}
            WHERE FechaLecturaRegistroMax >= '{ultima_fecha}'
        """)
        print("Registros borrados correctamente.")
    except Exception as e:
        print(f"Error al borrar registros: {e}")
else:
    print("RECREATE_TABLE=true â†’ Saltando DELETE (modo OVERWRITE)")

# COMMAND ----------

# 3. Leer datos origen
try:
    df_src = read_catalog(spark, source_catalog, "icx_system", "contadores")
except Exception as e:
    print(f"Error leyendo tabla origen: {e}")
    raise e

# COMMAND ----------

# 4. Lógica de Transformación
try:
    print("Iniciando transformaciones...")

    # 4.1 Filtrado incremental
    insession_normalized = F.trim(F.col("InSession").cast("string"))
    excluded_324_325 = df_src.filter(insession_normalized.isin("324", "325")).count()
    print(f"Registros origen con InSession 324/325 (se excluirán): {excluded_324_325}")

    df_filtered = df_src.filter(
        (F.col("read_date") >= ultima_fecha)
        & (
            F.col("InSession").isNull()
            | (~insession_normalized.isin("324", "325"))
        )
    )
    
    print(f"Registros origen después de filtrado: {df_filtered.count()}")

    # 4.2 Limpieza de datos: IIF(Credits IS NULL OR Credits=-1, 0, Credits)
    # Se aplica antes de la agregación para replicar el subquery del SQL original
    df_cleaned = df_filtered \
        .withColumn("Credits", F.when((F.col("Credits").isNull()) | (F.col("Credits") == -1), 0).otherwise(F.col("Credits"))) \
        .withColumn("CreditsPlayed", F.when((F.col("CreditsPlayed").isNull()) | (F.col("CreditsPlayed") == -1), 0).otherwise(F.col("CreditsPlayed"))) \
        .withColumn("CreditsWon", F.when((F.col("CreditsWon").isNull()) | (F.col("CreditsWon") == -1), 0).otherwise(F.col("CreditsWon"))) \
        .withColumn("GamesPlayed", F.when((F.col("GamesPlayed").isNull()) | (F.col("GamesPlayed") == -1), 0).otherwise(F.col("GamesPlayed"))) \
        .withColumn("GamesWon", F.when((F.col("GamesWon").isNull()) | (F.col("GamesWon") == -1), 0).otherwise(F.col("GamesWon")))

    # 4.3 Transformación: Truncar read_date a la hora (eliminar minutos y segundos)
    # CONVERT(datetime2, CONVERT(varchar(13), read_date, 120) + ':00:00')
    df_transformed = df_cleaned.withColumn(
        "read_date_truncated",
        F.date_trunc("hour", F.col("read_date"))
    ).withColumn(
        "read_date_max_calc",
        F.col("read_date")
    )

    # 4.4 Agrupación y agregaciones (GROUP BY DeviceCode, PartitionKey, read_date_truncated, DeviceId)
    df_aggregated = df_transformed.groupBy(
        "DeviceCode",
        "PartitionKey",
        "read_date_truncated",
        "DeviceId"
    ).agg(
        F.max("RowKey").alias("RowKey"),
        F.max("read_date_max_calc").alias("read_date_max"),
        F.max("E_Bill_1000").alias("EntradaBilletes10"),
        F.max("E_Bill_2000").alias("EntradaBilletes20"),
        F.max("E_Bill_500").alias("EntradaBilletes5"),
        F.max("E_Bill_5000").alias("EntradaBilletes50"),
        F.max("E_Mon_10").alias("EntradaMonedas010"),
        F.max("E_Mon_100").alias("EntradaMonedas1"),
        F.max("E_Mon_20").alias("EntradaMonedas020"),
        F.max("E_Mon_200").alias("EntradaMonedas2"),
        F.max("E_Mon_50").alias("EntradaMonedas050"),
        F.max("R_Parcial_Ent").alias("ContadorParcialEntradas"),
        F.max("R_Parcial_Sal").alias("ContadorParcialSalidas"),
        F.max("R_total___ent").alias("ContadorTotalEntradas"),
        F.max("R_total___sal").alias("ContadorTotalSalidas"),
        F.max("S_Bill_1000").alias("SalidaBilletes10"),
        F.max("S_Bill_2000").alias("SalidaBilletes20"),
        F.max("S_Bill_500").alias("SalidaBilletes5"),
        F.max("S_Bill_5000").alias("SalidaBilletes50"),
        F.max("S_Mon_10").alias("SalidaMonedas010"),
        F.max("S_Mon_100").alias("SalidaMonedas1"),
        F.max("S_Mon_20").alias("SalidaMonedas020"),
        F.max("S_Mon_200").alias("SalidaMonedas2"),
        F.max("S_Mon_50").alias("SalidaMonedas050"),
        F.max("Tot_Partidas1A").alias("Partidas1A"),
        F.max("Tot_Partidas2A").alias("Partidas2A"),
        F.max("Tot_Partidas3A").alias("Partidas3A"),
        F.sum("Credits").alias("Creditos"),
        F.max("CreditsPlayed").alias("CreditosJugados"),
        F.max("CreditsWon").alias("CreditosGanados"),
        F.max("GamesPlayed").alias("JuegosJugados"),
        F.max("GamesWon").alias("JuegosGanados")
    )

    # 4.5 Construcción de campos finales
    df_final = df_aggregated.select(
        F.col("RowKey"),
        F.col("DeviceId"),
        F.col("DeviceCode").alias("IdMaquina"),
        F.col("read_date_truncated").cast("timestamp").alias("FechaLecturaRegistro"),
        F.col("PartitionKey"),
        F.col("EntradaBilletes10").cast("int"),
        F.col("EntradaBilletes20").cast("int"),
        F.col("EntradaBilletes5").cast("int"),
        F.col("EntradaBilletes50").cast("int"),
        F.col("EntradaMonedas010").cast("int"),
        F.col("EntradaMonedas1").cast("int"),
        F.col("EntradaMonedas020").cast("int"),
        F.col("EntradaMonedas2").cast("int"),
        F.col("EntradaMonedas050").cast("int"),
        F.col("SalidaBilletes20").cast("int"),
        F.col("SalidaBilletes10").cast("int"),
        F.col("SalidaBilletes5").cast("int"),
        F.col("SalidaBilletes50").cast("int"),
        F.col("SalidaMonedas010").cast("int"),
        F.col("SalidaMonedas1").cast("int"),
        F.col("SalidaMonedas020").cast("int"),
        F.col("SalidaMonedas2").cast("int"),
        F.col("SalidaMonedas050").cast("int"),
        F.col("ContadorTotalSalidas").cast("int"),
        F.col("ContadorTotalEntradas").cast("int"),
        F.col("ContadorParcialSalidas").cast("int"),
        F.col("ContadorParcialEntradas").cast("int"),
        F.col("Partidas1A").cast("int"),
        F.col("Partidas2A").cast("int"),
        F.col("Partidas3A").cast("int"),
        F.lit(None).cast("int").alias("ubilomaid"),
        F.col("read_date_max").cast("timestamp").alias("FechaLecturaRegistroMax"),
        F.lit(None).cast("smallint").alias("Err1"),
        F.lit(None).cast("string").alias("CampoErr1"),
        F.col("Creditos").cast("int").alias("Credits"),
        F.col("CreditosJugados").cast("int").alias("CreditsPlayed"),
        F.col("CreditosGanados").cast("int").alias("CreditsWon"),
        F.col("JuegosJugados").cast("int").alias("GamesPlayed"),
        F.col("JuegosGanados").cast("int").alias("GamesWon"),
        F.current_timestamp().alias("fcreacion"),
        F.current_timestamp().alias("fmodificacion")
    )

    print(f"Total de registros a cargar: {df_final.count()}")

    # 5. Carga (INSERT - Append Mode)
    print(f"Insertando registros en {target_table}...")
    
    # Asegurar tabla existe
    ensure_table(spark, target_catalog, "ibm", "fct_contadores", schema=df_final.schema)

    if RECREATE_TABLE:
        print("   Modo: OVERWRITE (recreando tabla con nuevo esquema)")
        df_final.write \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .format("delta") \
            .saveAsTable(target_table)
    else:
        df_final.write \
            .mode("append") \
            .format("delta") \
            .saveAsTable(target_table)

    print(f"Carga completada exitosamente en {target_table}.")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación o carga de {target_table}")
    print(f"Detalle del error: {str(e)}")
    raise e

