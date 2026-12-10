# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de FctContadoresIncremental
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla de hechos `FctContadoresIncremental` (Contadores incrementales con diferencias).
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `fct_contadores` (tabla base de contadores agregados por hora).
# MAGIC 2.  **Transformación:**
# MAGIC     *   Filtra registros donde al menos un contador <> 0.
# MAGIC     *   Usa LAG() window function para calcular diferencias entre lectura actual y anterior por IdMaquina.
# MAGIC     *   Calcula DiferenciaSegundosLecturaAnterior entre lecturas consecutivas.
# MAGIC     *   JOIN con dim_ubicacion para obtener ubilomaid válido en la fecha de lectura.
# MAGIC     *   Para cada contador: diferencia = valor_actual - valor_anterior (o valor_actual si es primera lectura).
# MAGIC 3.  **Carga (Append Incremental):**
# MAGIC     *   **DELETE + INSERT:** Borra registros > fecha máxima - 2 días, luego inserta.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.fct_contadores_incremental`.
# MAGIC
# MAGIC **Proceso ETL origen (02 - Carga DM.dtsx):**
# MAGIC - Lee datos de interconexion.FctContadores
# MAGIC - Calcula diferencias incrementales usando LAG() por máquina
# MAGIC - Hace JOIN con Dim_Ubicacion para obtener ubilomaid
# MAGIC - Carga en interconexion.FctContadoresIncremental
# MAGIC - Borrado incremental: elimina registros > fecha_maxima - 2 días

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

target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

target_schema = "ibm"

source_table = f"{target_catalog}.{target_schema}.fct_contadores"
dim_ubicacion_table = f"{target_catalog}.{target_schema}.dim_ubicacion"
target_table = f"{target_catalog}.{target_schema}.fct_contadores_incremental"

print(f"Origen: {source_table}")
print(f"Dim Ubicacion: {dim_ubicacion_table}")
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

# 2. Borrar registros a reprocesar (Nota: en el DTSX usa > en vez de >=)
if not RECREATE_TABLE:
    try:
        print(f"Borrando registros > {ultima_fecha}...")
        spark.sql(f"""
            DELETE FROM {target_table}
            WHERE FechaLecturaRegistroMax > '{ultima_fecha}'
        """)
        print("Registros borrados correctamente.")
    except Exception as e:
        print(f"Error al borrar registros: {e}")
else:
    print("RECREATE_TABLE=true â†’ Saltando DELETE (modo OVERWRITE)")

# COMMAND ----------
try:
    df_src = read_catalog(spark, target_catalog, "ibm", "fct_contadores")
    df_ubicacion = read_catalog(spark, target_catalog, "ibm", "dim_ubicacion")
except Exception as e:
    print(f"Error leyendo tablas origen: {e}")
    raise e

# COMMAND ----------

# 4. Lógica de Transformación
try:
    print("Iniciando transformaciones...")

    # 4.1 Filtrado: Solo registros donde al menos un contador <> 0
    df_filtered = df_src.filter(
        (F.col("EntradaBilletes10") != 0) |
        (F.col("EntradaBilletes20") != 0) |
        (F.col("EntradaBilletes5") != 0) |
        (F.col("EntradaBilletes50") != 0) |
        (F.col("EntradaMonedas010") != 0) |
        (F.col("EntradaMonedas1") != 0) |
        (F.col("EntradaMonedas020") != 0) |
        (F.col("EntradaMonedas2") != 0) |
        (F.col("EntradaMonedas050") != 0) |
        (F.col("SalidaBilletes10") != 0) |
        (F.col("SalidaBilletes20") != 0) |
        (F.col("SalidaBilletes5") != 0) |
        (F.col("SalidaBilletes50") != 0) |
        (F.col("SalidaMonedas010") != 0) |
        (F.col("SalidaMonedas1") != 0) |
        (F.col("SalidaMonedas020") != 0) |
        (F.col("SalidaMonedas2") != 0) |
        (F.col("SalidaMonedas050") != 0)
    )
    
    print(f"Registros con contadores <> 0: {df_filtered.count()}")

    # 4.2 Definir ventana para calcular LAG por IdMaquina ordenado por FechaLecturaRegistro
    window_spec = Window.partitionBy("IdMaquina").orderBy("FechaLecturaRegistro")

    # 4.3 Calcular diferencias incrementales usando LAG
    # Para cada campo: ISNULL(valor_actual - LAG(valor_actual), valor_actual)
    df_with_lag = df_filtered.withColumn(
        "FechaLecturaAnterior",
        F.lag("FechaLecturaRegistro", 1).over(window_spec)
    ).withColumn(
        # Diferencia en segundos (negativa porque es hacia atrás en el tiempo)
        "DiferenciaSegundosLecturaAnterior",
        F.when(
            F.col("FechaLecturaAnterior").isNotNull(),
            -1 * (F.unix_timestamp("FechaLecturaRegistro") - F.unix_timestamp("FechaLecturaAnterior"))
        ).otherwise(None).cast("bigint")
    )

    # Calcular diferencias incrementales para cada contador
    # Patrón: coalesce(valor - lag(valor), valor)
    contadores = [
        "EntradaBilletes10", "EntradaBilletes20", "EntradaBilletes5", "EntradaBilletes50",
        "EntradaMonedas010", "EntradaMonedas1", "EntradaMonedas020", "EntradaMonedas2", "EntradaMonedas050",
        "ContadorParcialEntradas", "ContadorParcialSalidas",
        "ContadorTotalEntradas", "ContadorTotalSalidas",
        "SalidaBilletes10", "SalidaBilletes20", "SalidaBilletes5", "SalidaBilletes50",
        "SalidaMonedas010", "SalidaMonedas1", "SalidaMonedas020", "SalidaMonedas2", "SalidaMonedas050",
        "Partidas1A", "Partidas2A", "Partidas3A",
        "Credits", "CreditsPlayed", "CreditsWon", "GamesPlayed", "GamesWon"
    ]

    df_incremental = df_with_lag
    for contador in contadores:
        df_incremental = df_incremental.withColumn(
            f"{contador}_Incremental",
            F.coalesce(
                F.col(contador) - F.lag(contador, 1).over(window_spec),
                F.col(contador)
            )
        )

    # 4.4 Agregar por los campos necesarios (según el GROUP BY del SQL original)
    df_aggregated = df_incremental.groupBy(
        "IdMaquina",
        "RowKey",
        "DeviceId",
        "FechaLecturaRegistro"
    ).agg(
        F.max("FechaLecturaRegistroMax").alias("FechaLecturaRegistroMax"),
        F.max("DiferenciaSegundosLecturaAnterior").alias("DiferenciaSegundosLecturaAnterior"),
        F.max("EntradaBilletes10_Incremental").alias("EntradaBilletes10"),
        F.max("EntradaBilletes20_Incremental").alias("EntradaBilletes20"),
        F.max("EntradaBilletes5_Incremental").alias("EntradaBilletes5"),
        F.max("EntradaBilletes50_Incremental").alias("EntradaBilletes50"),
        F.max("EntradaMonedas010_Incremental").alias("EntradaMonedas010"),
        F.max("EntradaMonedas1_Incremental").alias("EntradaMonedas1"),
        F.max("EntradaMonedas020_Incremental").alias("EntradaMonedas020"),
        F.max("EntradaMonedas2_Incremental").alias("EntradaMonedas2"),
        F.max("EntradaMonedas050_Incremental").alias("EntradaMonedas050"),
        F.max("ContadorParcialEntradas_Incremental").alias("ContadorParcialEntradas"),
        F.max("ContadorParcialSalidas_Incremental").alias("ContadorParcialSalidas"),
        F.max("ContadorTotalEntradas_Incremental").alias("ContadorTotalEntradas"),
        F.max("ContadorTotalSalidas_Incremental").alias("ContadorTotalSalidas"),
        F.max("SalidaBilletes10_Incremental").alias("SalidaBilletes10"),
        F.max("SalidaBilletes20_Incremental").alias("SalidaBilletes20"),
        F.max("SalidaBilletes5_Incremental").alias("SalidaBilletes5"),
        F.max("SalidaBilletes50_Incremental").alias("SalidaBilletes50"),
        F.max("SalidaMonedas010_Incremental").alias("SalidaMonedas010"),
        F.max("SalidaMonedas1_Incremental").alias("SalidaMonedas1"),
        F.max("SalidaMonedas020_Incremental").alias("SalidaMonedas020"),
        F.max("SalidaMonedas2_Incremental").alias("SalidaMonedas2"),
        F.max("SalidaMonedas050_Incremental").alias("SalidaMonedas050"),
        F.max("Partidas1A_Incremental").alias("Partidas1A"),
        F.max("Partidas2A_Incremental").alias("Partidas2A"),
        F.max("Partidas3A_Incremental").alias("Partidas3A"),
        F.max("Credits_Incremental").alias("Credits"),
        F.max("CreditsPlayed_Incremental").alias("CreditsPlayed"),
        F.max("CreditsWon_Incremental").alias("CreditsWon"),
        F.max("GamesPlayed_Incremental").alias("GamesPlayed"),
        F.max("GamesWon_Incremental").alias("GamesWon")
    )

    # 4.5 JOIN con Dim_Ubicacion para obtener ubilomaid
    # Usa fecha_instalacion_registro (= fecha_instalacion + 1 día en transiciones consecutivas)
    # para replicar la lógica de v_Dim_Ubicacion de BI y evitar dobles matches en días de transición.
    df_with_ubicacion = df_aggregated.alias("a").join(
        df_ubicacion.alias("u"),
        (F.col("a.IdMaquina") == F.col("u.id_maquina")) &
        (F.to_date(F.col("a.FechaLecturaRegistro")).between(
            F.coalesce(F.col("u.fecha_instalacion_registro"), F.col("u.fecha_instalacion")),
            F.coalesce(F.col("u.fecha_retirada"), F.current_date())
        )),
        "inner"
    )

    # 4.6 Filtrado incremental (WHERE FechaLecturaRegistro > ?)
    df_final_filtered = df_with_ubicacion.filter(F.col("a.FechaLecturaRegistro") > ultima_fecha)

    # 4.7 Selección final de columnas
    df_final = df_final_filtered.select(
        F.col("a.IdMaquina"),
        F.col("a.RowKey"),
        F.col("u.ubilomaid").cast("int"),
        F.col("a.DeviceId"),
        F.col("a.FechaLecturaRegistro").cast("timestamp"),
        F.col("a.FechaLecturaRegistroMax").cast("timestamp"),
        F.col("a.DiferenciaSegundosLecturaAnterior").cast("bigint"),
        F.col("a.EntradaBilletes10").cast("bigint"),
        F.col("a.EntradaBilletes20").cast("bigint"),
        F.col("a.EntradaBilletes5").cast("bigint"),
        F.col("a.EntradaBilletes50").cast("bigint"),
        F.col("a.EntradaMonedas010").cast("bigint"),
        F.col("a.EntradaMonedas1").cast("bigint"),
        F.col("a.EntradaMonedas020").cast("bigint"),
        F.col("a.EntradaMonedas2").cast("bigint"),
        F.col("a.EntradaMonedas050").cast("bigint"),
        F.col("a.ContadorParcialEntradas").cast("bigint"),
        F.col("a.ContadorParcialSalidas").cast("bigint"),
        F.col("a.ContadorTotalEntradas").cast("bigint"),
        F.col("a.ContadorTotalSalidas").cast("bigint"),
        F.col("a.SalidaBilletes10").cast("bigint"),
        F.col("a.SalidaBilletes20").cast("bigint"),
        F.col("a.SalidaBilletes5").cast("bigint"),
        F.col("a.SalidaBilletes50").cast("bigint"),
        F.col("a.SalidaMonedas010").cast("bigint"),
        F.col("a.SalidaMonedas1").cast("bigint"),
        F.col("a.SalidaMonedas020").cast("bigint"),
        F.col("a.SalidaMonedas2").cast("bigint"),
        F.col("a.SalidaMonedas050").cast("bigint"),
        F.col("a.Partidas1A").cast("bigint"),
        F.col("a.Partidas2A").cast("bigint"),
        F.col("a.Partidas3A").cast("bigint"),
        F.col("a.Credits").cast("int"),
        F.col("a.CreditsPlayed").cast("int"),
        F.col("a.CreditsWon").cast("int"),
        F.col("a.GamesPlayed").cast("int"),
        F.col("a.GamesWon").cast("int"),
        F.current_timestamp().alias("fcreacion"),
        F.current_timestamp().alias("fmodificacion")
    )

    print(f"Total de registros a cargar: {df_final.count()}")

    # 5. Carga (INSERT - Append Mode)
    print(f"Insertando registros en {target_table}...")
    
    # Asegurar tabla existe
    ensure_table(spark, target_catalog, "ibm", "fct_contadores_incremental", schema=df_final.schema)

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
