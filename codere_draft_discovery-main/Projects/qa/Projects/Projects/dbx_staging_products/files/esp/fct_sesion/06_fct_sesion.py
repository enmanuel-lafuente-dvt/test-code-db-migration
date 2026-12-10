# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de fct_sesion (TABLA FINAL)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla final `fct_sesion`.
# MAGIC
# MAGIC **LÃ³gica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_staging.ibm.fct_sesiones_contadores` (Delta Lake).
# MAGIC 2.  **Joins:**
# MAGIC     * LEFT JOIN con Dim_Ubicacion 
# MAGIC     * LEFT JOIN con dim_punto_de_venta
# MAGIC     * LEFT JOIN con dim_equipamiento
# MAGIC     * LEFT JOIN con fct_sesion_media
# MAGIC 3.  **TransformaciÃ³n:**
# MAGIC     * Calcula TODAS las diferencias (fin - inicio) para billetes, monedas, contadores, partidas
# MAGIC     * Calcula FechaJornada y FechaRegistro
# MAGIC     * Calcula hora_fin_calculada para sesion_original=1 usando tiempo_medio_partidas
# MAGIC     * Calcula partidas calculadas (usa medias si sesion_original=1)
# MAGIC     * Calcula diferencias de contadores parcial/total en euros
# MAGIC     * Calcula diferencia de tiempo en segundos y minutos
# MAGIC 4.  **Carga (Incremental):**
# MAGIC     * **DELETE + INSERT:** Borra registros >= fecha - 2 dÃ­as, luego inserta.
# MAGIC 5.  **Destino:** `dv_silver_staging.ibm.fct_sesion`.
# MAGIC
# MAGIC **Flujo:**
# MAGIC - fct_sesiones_contadores + dims + fct_sesion_media â†’ **fct_sesion**
# MAGIC - Esta es la TABLA FINAL del flujo de sesiones

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import IntegerType, StringType, DoubleType, TimestampType, DateType
from delta.tables import DeltaTable
from datetime import timedelta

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

source_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)
gold_catalog = get_catalog_name(base_catalog="gold_products", env=ENV)


# COMMAND ----------

target_schema = "ibm"
gold_schema = "esp"

source_table = f"{source_catalog}.{target_schema}.fct_sesiones_contadores"
target_table = f"{target_catalog}.{target_schema}.fct_sesion"
dim_ubicacion_table = f"{gold_catalog}.{gold_schema}.dim_ubicacion"
dim_punto_venta_table = f"{gold_catalog}.{gold_schema}.dim_punto_de_venta"
dim_equipamiento_table = f"{gold_catalog}.{gold_schema}.dim_equipamiento"
dim_cliente_table = f"{source_catalog}.{target_schema}.dim_cliente"
dim_titular_facturacion_table = f"{source_catalog}.{target_schema}.dim_titular_facturacion"
fct_sesion_media_table = f"{source_catalog}.{target_schema}.fct_sesion_media"

print(f"Origen sesiones: {source_table}")
print(f"Dim UbicaciÃ³n: {dim_ubicacion_table}")
print(f"Dim Punto Venta: {dim_punto_venta_table}")
print(f"Dim Equipamiento: {dim_equipamiento_table}")
print(f"Dim Cliente: {dim_cliente_table}")
print(f"Dim Titular FacturaciÃ³n: {dim_titular_facturacion_table}")
print(f"Fct Sesion Media: {fct_sesion_media_table}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Obtener Ãºltima fecha para carga incremental (- 2 dÃ­as)

# COMMAND ----------

if RECREATE_TABLE:
    print("ðŸ”„ RECREATE_TABLE=true â†’ Carga completa (OVERWRITE)")
    ultima_fecha = "1900-01-01"
else:
    try:
        max_fecha_result = spark.sql(f"""
            SELECT DATE_SUB(COALESCE(MAX(CAST(fecha AS DATE)), CAST('1900-01-03' AS DATE)), 2) AS UltimaFecha
            FROM {target_table}
        """).collect()
        
        ultima_fecha = max_fecha_result[0]["UltimaFecha"]
        print(f"ðŸ“… Ãšltima fecha en destino (- 2 dÃ­as): {ultima_fecha}")
        print(f"   â†’ Se borrarÃ¡n y recargarÃ¡n los Ãºltimos 2 dÃ­as de datos")
    except Exception as e:
        print(f"âš ï¸ No se pudo obtener Ãºltima fecha, iniciando carga completa: {e}")
        ultima_fecha = "1900-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar tablas requeridas

# COMMAND ----------

# Verificar existencia de dimensiones y buscar alternativas
dims_info = {}

for dim_name, table_path in [
    ("dim_ubicacion", dim_ubicacion_table),
    ("dim_punto_de_venta", dim_punto_venta_table),
    ("dim_equipamiento", dim_equipamiento_table),
    ("dim_cliente", dim_cliente_table),
    ("dim_titular_facturacion", dim_titular_facturacion_table),
    ("fct_sesion_media", fct_sesion_media_table)
]:
    if spark.catalog.tableExists(table_path):
        print(f"âœ… {dim_name} encontrada: {table_path}")
        dims_info[dim_name] = {"exists": True, "table": table_path}
    else:
        # Buscar en staging
        alt_table = f"{source_catalog}.{target_schema}.{dim_name}"
        if spark.catalog.tableExists(alt_table):
            print(f"âœ… {dim_name} encontrada en staging: {alt_table}")
            dims_info[dim_name] = {"exists": True, "table": alt_table}
        else:
            print(f"âŒ {dim_name} NO encontrada")
            dims_info[dim_name] = {"exists": False, "table": None}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer datos origen

# COMMAND ----------

print("ðŸ“– Leyendo datos desde fct_sesiones_contadores...")
df_sesiones = read_catalog(spark, source_catalog, target_schema, "fct_sesiones_contadores")

print(f"Total registros en fct_sesiones_contadores: {df_sesiones.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular campos derivados base

# COMMAND ----------

print("ðŸ”„ Calculando campos derivados base...")

df_base = df_sesiones \
    .withColumn("hora_inicio_id", F.substring(F.col("hora_inicio"), 1, 2).cast(StringType())) \
    .withColumn("hora_fin_id", F.substring(F.col("hora_fin"), 1, 2).cast(StringType())) \
    .withColumn("FechaJornada",
        F.when(F.substring(F.col("hora_inicio"), 1, 2).cast("int") >= 4,
            F.to_date(F.col("fecha"), "yyyy-MM-dd")
        ).otherwise(
            F.date_sub(F.to_date(F.col("fecha"), "yyyy-MM-dd"), 1)
        )
    ) \
    .withColumn("FechaRegistro", F.to_date(F.col("fecha"), "yyyy-MM-dd")) \
    .withColumn("id_maquina_row_key", F.concat(F.col("id_maquina"), F.lit("_"), F.col("id")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular todas las diferencias (fin - inicio)

# COMMAND ----------

print("ðŸ”„ Calculando diferencias de contadores...")

df_with_diff = df_base \
    .withColumn("diferencias_EntradaBilletes10", F.col("EntradaBilletes10_fin").cast("bigint") - F.col("EntradaBilletes10").cast("bigint")) \
    .withColumn("diferencias_EntradaBilletes20", F.col("EntradaBilletes20_fin").cast("bigint") - F.col("EntradaBilletes20").cast("bigint")) \
    .withColumn("diferencias_EntradaBilletes5", F.col("EntradaBilletes5_fin").cast("bigint") - F.col("EntradaBilletes5").cast("bigint")) \
    .withColumn("diferencias_EntradaBilletes50", F.col("EntradaBilletes50_fin").cast("bigint") - F.col("EntradaBilletes50").cast("bigint")) \
    .withColumn("diferencias_EntradaMonedas010", F.col("EntradaMonedas010_fin").cast("bigint") - F.col("EntradaMonedas010").cast("bigint")) \
    .withColumn("diferencias_EntradaMonedas1", F.col("EntradaMonedas1_fin").cast("bigint") - F.col("EntradaMonedas1").cast("bigint")) \
    .withColumn("diferencias_EntradaMonedas020", F.col("EntradaMonedas020_fin").cast("bigint") - F.col("EntradaMonedas020").cast("bigint")) \
    .withColumn("diferencias_EntradaMonedas2", F.col("EntradaMonedas2_fin").cast("bigint") - F.col("EntradaMonedas2").cast("bigint")) \
    .withColumn("diferencias_EntradaMonedas050", F.col("EntradaMonedas050_fin").cast("bigint") - F.col("EntradaMonedas050").cast("bigint")) \
    .withColumn("diferencias_ContadorParcialEntradas", F.col("ContadorParcialEntradas_fin").cast("bigint") - F.col("ContadorParcialEntradas").cast("bigint")) \
    .withColumn("diferencias_ContadorParcialSalidas", F.col("ContadorParcialSalidas_fin").cast("bigint") - F.col("ContadorParcialSalidas").cast("bigint")) \
    .withColumn("diferencias_ContadorTotalEntradas", F.col("ContadorTotalEntradas_fin").cast("bigint") - F.col("ContadorTotalEntradas").cast("bigint")) \
    .withColumn("diferencias_ContadorTotalSalidas", F.col("ContadorTotalSalidas_fin").cast("bigint") - F.col("ContadorTotalSalidas").cast("bigint")) \
    .withColumn("diferencias_SalidaBilletes10", F.col("SalidaBilletes10_fin").cast("bigint") - F.col("SalidaBilletes10").cast("bigint")) \
    .withColumn("diferencias_SalidaBilletes20", F.col("SalidaBilletes20_fin").cast("bigint") - F.col("SalidaBilletes20").cast("bigint")) \
    .withColumn("diferencias_SalidaBilletes5", F.col("SalidaBilletes5_fin").cast("bigint") - F.col("SalidaBilletes5").cast("bigint")) \
    .withColumn("diferencias_SalidaBilletes50", F.col("SalidaBilletes50_fin").cast("bigint") - F.col("SalidaBilletes50").cast("bigint")) \
    .withColumn("diferencias_SalidaMonedas010", F.col("SalidaMonedas010_fin").cast("bigint") - F.col("SalidaMonedas010").cast("bigint")) \
    .withColumn("diferencias_SalidaMonedas1", F.col("SalidaMonedas1_fin").cast("bigint") - F.col("SalidaMonedas1").cast("bigint")) \
    .withColumn("diferencias_SalidaMonedas020", F.col("SalidaMonedas020_fin").cast("bigint") - F.col("SalidaMonedas020").cast("bigint")) \
    .withColumn("diferencias_SalidaMonedas2", F.col("SalidaMonedas2_fin").cast("bigint") - F.col("SalidaMonedas2").cast("bigint")) \
    .withColumn("diferencias_SalidaMonedas050", F.col("SalidaMonedas050_fin").cast("bigint") - F.col("SalidaMonedas050").cast("bigint")) \
    .withColumn("diferencias_Partidas1A", F.col("Partidas1A_fin").cast("bigint") - F.col("Partidas1A").cast("bigint")) \
    .withColumn("diferencias_Partidas2A", F.col("Partidas2A_fin").cast("bigint") - F.col("Partidas2A").cast("bigint")) \
    .withColumn("diferencias_Partidas3A", F.col("Partidas3A_fin").cast("bigint") - F.col("Partidas3A").cast("bigint")) \
    .withColumn("Credits", F.coalesce(F.col("Credits"), F.lit(0))) \
    .withColumn("Credits_fin", F.coalesce(F.col("Credits_fin"), F.lit(0))) \
    .withColumn("diferencias_Credits", F.col("Credits_fin") - F.col("Credits")) \
    .withColumn("diferencias_CreditsPlayed", 
        F.when(F.col("CreditsPlayed_fin").isNotNull(),
            F.coalesce(F.col("GamesPlayed_fin"), F.lit(0)) - F.coalesce(F.col("CreditsPlayed"), F.lit(0))
        ).otherwise(0)
    ) \
    .withColumn("diferencias_CreditsWon",
        F.when(F.col("CreditsWon_fin").isNotNull(),
            F.coalesce(F.col("CreditsWon_fin"), F.lit(0)) - F.coalesce(F.col("CreditsWon"), F.lit(0))
        ).otherwise(0)
    ) \
    .withColumn("diferencias_GamesPlayed",
        F.when(F.col("CreditsPlayed_fin").isNotNull(),
            F.coalesce(F.col("CreditsPlayed_fin"), F.lit(0)) - F.coalesce(F.col("GamesPlayed"), F.lit(0))
        ).otherwise(0)
    ) \
    .withColumn("diferencias_GamesWon",
        F.when(F.col("GamesWon_fin").isNotNull(),
            F.coalesce(F.col("GamesWon_fin"), F.lit(0)) - F.coalesce(F.col("GamesWon"), F.lit(0))
        ).otherwise(0)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## JOINs con dimensiones

# COMMAND ----------

print("ðŸ”— Realizando JOINs con dimensiones...")

# JOIN con Dim_Ubicacion
if dims_info["dim_ubicacion"]["exists"]:
    df_ubicacion = spark.table(dims_info["dim_ubicacion"]["table"])
    df_with_ubicacion = df_with_diff.alias("se").join(
        df_ubicacion.alias("U"),
        (F.col("se.id_maquina") == F.col("U.id_maquina")) &
        (F.col("se.FechaRegistro") >= F.col("U.fecha_instalacion")) &
        (F.col("se.FechaRegistro") <= F.coalesce(F.col("U.fecha_retirada"), F.current_date())),
        "left"
    ).select(
        F.col("se.*"),
        F.col("U.ubilomaid"),
        F.col("U.id_local")
    )
else:
    df_with_ubicacion = df_with_diff \
        .withColumn("ubilomaid", F.lit(None).cast(StringType())) \
        .withColumn("id_local", F.lit(None).cast(StringType()))

# JOIN con dim_punto_de_venta
if dims_info["dim_punto_de_venta"]["exists"]:
    df_punto_venta = spark.table(dims_info["dim_punto_de_venta"]["table"])
    df_with_pdv = df_with_ubicacion.alias("se").join(
        df_punto_venta.alias("PdV"),
        F.col("se.id_local") == F.col("PdV.id_local"),
        "left"
    ).select(
        F.col("se.*"),
        F.col("PdV.id_delegacion")
    )
else:
    df_with_pdv = df_with_ubicacion \
        .withColumn("id_delegacion", F.lit(None).cast(StringType()))

# JOIN con dim_cliente (para obtener cliente con vigencia temporal)
if dims_info["dim_cliente"]["exists"]:
    df_cliente = spark.table(dims_info["dim_cliente"]["table"])
    df_with_cliente = df_with_pdv.alias("a").join(
        df_cliente.alias("c"),
        (F.col("a.id_local") == F.col("c.id_local")) &
        (F.col("a.fecha") > F.col("c.inicio")) &
        ((F.col("a.fecha") <= F.col("c.fin")) | F.col("c.fin").isNull()),
        "left"
    ).select(
        F.col("a.*"),
        F.col("c.id_rellocal").alias("cliente")
    )
else:
    df_with_cliente = df_with_pdv \
        .withColumn("cliente", F.lit(None).cast(IntegerType()))

# JOIN con dim_titular_facturacion (para obtener titularfacturacion con vigencia temporal)
if dims_info["dim_titular_facturacion"]["exists"]:
    df_titular = spark.table(dims_info["dim_titular_facturacion"]["table"])
    df_with_titular = df_with_cliente.alias("a").join(
        df_titular.alias("tf"),
        (F.col("a.id_local") == F.col("tf.id_local")) &
        (F.col("a.fecha") > F.col("tf.inicio")) &
        ((F.col("a.fecha") <= F.col("tf.fin")) | F.col("tf.fin").isNull()),
        "left"
    ).select(
        F.col("a.*"),
        F.col("tf.id_rellocal").alias("titularfacturacion")
    )
else:
    df_with_titular = df_with_cliente \
        .withColumn("titularfacturacion", F.lit(None).cast(IntegerType()))

# JOIN con dim_equipamiento
if dims_info["dim_equipamiento"]["exists"]:
    df_equipamiento = spark.table(dims_info["dim_equipamiento"]["table"])
    df_with_eq = df_with_titular.alias("a").join(
        df_equipamiento.alias("eq"),
        F.col("a.id_maquina") == F.col("eq.id_maquina"),
        "left"
    ).select(
        F.col("a.*"),
        F.coalesce(F.col("eq.numero_puestos"), F.lit(1)).alias("numero_puestos"),
        F.coalesce(F.col("eq.precio_partida"), F.lit(0.0)).alias("precio_partida")
    )
else:
    df_with_eq = df_with_titular \
        .withColumn("numero_puestos", F.lit(1)) \
        .withColumn("precio_partida", F.lit(0.0))

# JOIN con fct_sesion_media
if dims_info["fct_sesion_media"]["exists"]:
    df_media = spark.table(dims_info["fct_sesion_media"]["table"])
    df_with_media = df_with_eq.alias("a").join(
        df_media.alias("media"),
        (F.col("a.id_maquina") == F.col("media.id_maquina")) &
        ((F.col("a.id_local") == F.col("media.id_local")) | 
         (F.col("a.id_local").isNull() & F.col("media.id_local").isNull())),
        "left"
    ).select(
        F.col("a.*"),
        F.col("media.tiempo_medio_partidas"),
        F.col("media.media_partidas1a"),
        F.col("media.media_partidas2a"),
        F.col("media.media_partidas3a")
    )
else:
    df_with_media = df_with_eq \
        .withColumn("tiempo_medio_partidas", F.lit(0.0)) \
        .withColumn("media_partidas1a", F.lit(0.0)) \
        .withColumn("media_partidas2a", F.lit(0.0)) \
        .withColumn("media_partidas3a", F.lit(0.0))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular diferencias de contadores y en euros

# COMMAND ----------

print("ðŸ’¶ Calculando diferencias en euros...")

df_with_euros = df_with_media \
    .withColumn("diferencias_ContadorParcial",
        F.col("diferencias_ContadorParcialEntradas") - F.col("diferencias_ContadorParcialSalidas")
    ) \
    .withColumn("diferencias_ContadorTotal",
        F.col("diferencias_ContadorTotalEntradas") - F.col("diferencias_ContadorTotalSalidas")
    ) \
    .withColumn("diferencias_ContadorParcial_euro",
        (F.col("diferencias_ContadorParcialEntradas") - F.col("diferencias_ContadorParcialSalidas")) * F.col("precio_partida")
    ) \
    .withColumn("diferencias_ContadorTotal_euro",
        (F.col("diferencias_ContadorTotalEntradas") - F.col("diferencias_ContadorTotalSalidas")) * F.col("precio_partida")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular hora_fin_calculada y partidas calculadas

# COMMAND ----------

print("ðŸ”„ Calculando hora_fin_calculada y partidas calculadas...")

# hora_fin_calculada: si sesion_original=1, usar tiempo_medio_partidas, sino usar hora_correcta_fin
# DATEADD(second, tiempo_medio_partidas * (sum partidas), hora_correcta)

df_calculos = df_with_euros \
    .withColumn("segundos_estimados",
        F.col("tiempo_medio_partidas") * (
            F.col("diferencias_Partidas1A") + 
            F.col("diferencias_Partidas2A") + 
            F.col("diferencias_Partidas3A")
        )
    ) \
    .withColumn("hora_fin_calculada",
        F.when(F.col("sesion_original") == 1,
            F.date_format(
                F.expr("timestamp_seconds(unix_timestamp(fecha_h_1) + segundos_estimados)"),
                "HH:mm:ss"
            )
        ).otherwise(F.col("hora_correcta_fin"))
    ) \
    .withColumn("partidas1a_calculada",
        F.when(F.col("sesion_original") == 1, F.col("media_partidas1a")).otherwise(F.col("diferencias_Partidas1A"))
    ) \
    .withColumn("partidas2a_calculada",
        F.when(F.col("sesion_original") == 1, F.col("media_partidas2a")).otherwise(F.col("diferencias_Partidas2A"))
    ) \
    .withColumn("partidas3a_calculada",
        F.when(F.col("sesion_original") == 1, F.col("media_partidas3a")).otherwise(F.col("diferencias_Partidas3A"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular hora_inicioid

# COMMAND ----------

df_calculos = df_calculos \
    .withColumn("hora_inicioid",
        F.when(F.substring(F.col("hora_inicio_id"), 1, 1) == "0",
            F.substring(F.col("hora_inicio_id"), 2, 1)
        ).otherwise(F.col("hora_inicio_id"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular franjas horarias

# COMMAND ----------

df_calculos = df_calculos \
    .withColumn("franja_horaria_inicio",
        F.concat(
            F.substring(F.col("hora_inicio"), 1, 2),
            F.lit(":00:00")
        )
    ) \
    .withColumn("franja_horaria_fin",
        F.concat(
            F.substring(F.col("hora_fin"), 1, 2),
            F.lit(":00:00")
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular fecha_h_2 (timestamp fin corregido)

# COMMAND ----------

print("ðŸ“… Calculando timestamp final corregido...")

# Si las primeras 2 posiciones de hora_fin_calculada < '05' y >= '05', usar FechaJornada, sino usar fecha
df_calculos_2 = df_calculos \
    .withColumn("fecha_h_2_str",
        F.when(
            (F.substring(F.col("hora_fin_calculada"), 1, 2).cast("int") < 5) &
            (F.substring(F.col("hora_fin_calculada"), 1, 2).cast("int") >= 5),
            F.concat(
                F.date_format(F.col("FechaJornada"), "yyyy-MM-dd"),
                F.lit(" "),
                F.substring(F.col("hora_fin_calculada"), 1, 11)
            )
        ).otherwise(
            F.concat(
                F.col("fecha"),
                F.lit(" "),
                F.substring(F.col("hora_fin_calculada"), 1, 11)
            )
        )
    ) \
    .withColumn("fecha_h_2", F.to_timestamp(F.col("fecha_h_2_str"), "yyyy-MM-dd HH:mm:ss")) \
    .drop("fecha_h_2_str")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular diferencias de tiempo

# COMMAND ----------

print("â±ï¸ Calculando diferencias de tiempo...")

df_final_calcs = df_calculos_2 \
    .withColumn("diferencia_tiempo_segundos",
        F.unix_timestamp(F.col("fecha_h_2")) - F.unix_timestamp(F.col("fecha_h_1"))
    ) \
    .withColumn("diferencia_tiempo_minutos",
        (F.unix_timestamp(F.col("fecha_h_2")) - F.unix_timestamp(F.col("fecha_h_1"))) / 60
    ) \
    .withColumn("segundos_sobran_minutos",
        (F.unix_timestamp(F.col("fecha_h_2")) - F.unix_timestamp(F.col("fecha_h_1"))) -
        ((F.unix_timestamp(F.col("fecha_h_2")) - F.unix_timestamp(F.col("fecha_h_1"))) / 60).cast("bigint") * 60
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtro incremental y borrado

# COMMAND ----------

print(f"ðŸ” Aplicando filtro incremental...")

if RECREATE_TABLE:
    print("   Modo OVERWRITE: procesando TODOS los registros")
    df_incremental = df_final_calcs
else:
    print(f"   Modo INCREMENTAL: filtrando fecha >= {ultima_fecha}")
    df_incremental = df_final_calcs.filter(
        F.to_date(F.col("fecha"), "yyyy-MM-dd") >= F.lit(ultima_fecha)
    )

print(f"Registros despuÃ©s de filtro incremental: {df_incremental.count():,}")

# COMMAND ----------

# Borrar registros existentes antes de insertar (solo si modo incremental)
if not RECREATE_TABLE:
    try:
        print(f"ðŸ—‘ï¸ Borrando registros con fecha >= {ultima_fecha}...")
        spark.sql(f"""
            DELETE FROM {target_table}
            WHERE CAST(fecha AS DATE) >= '{ultima_fecha}'
        """)
        print(f"âœ… Registros borrados correctamente")
    except Exception as e:
        if "Table or view not found" in str(e) or "does not exist" in str(e):
            print(f"âš ï¸ Tabla no existe aÃºn, serÃ¡ creada en el primer INSERT")
        else:
            print(f"âš ï¸ Error al borrar registros: {e}")
else:
    print("â© Saltando DELETE (modo OVERWRITE)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga a tabla destino

# COMMAND ----------

print(f"ðŸ’¾ Escribiendo {df_incremental.count():,} registros en {target_table}...")

if RECREATE_TABLE:
    print("   Modo: OVERWRITE (recreando tabla con nuevo esquema)")
    df_incremental.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(target_table)
else:
    print("   Modo: APPEND (incremental)")
    df_incremental.write \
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

# Mostrar estadÃ­sticas
print("\nðŸ“‹ EstadÃ­sticas de la tabla:")
spark.sql(f"""
    SELECT 
        COUNT(DISTINCT id_maquina) as total_maquinas,
        COUNT(DISTINCT id_local) as total_locales,
        SUM(diferencias_Partidas1A + diferencias_Partidas2A + diferencias_Partidas3A) as total_partidas,
        AVG(diferencia_tiempo_minutos) as promedio_minutos_sesion,
        SUM(diferencias_ContadorTotal_euro) as total_euros
    FROM {target_table}
""").display()

# Mostrar muestra de registros
print("\nðŸ“‹ Muestra de registros finales:")
spark.sql(f"""
    SELECT id_maquina, fecha, hora_inicio, hora_fin_calculada, 
           diferencia_tiempo_minutos, diferencias_ContadorTotal_euro,
           diferencias_Partidas1A + diferencias_Partidas2A + diferencias_Partidas3A as total_partidas
    FROM {target_table}
    ORDER BY fecha DESC, id_maquina
    LIMIT 10
""").display()
