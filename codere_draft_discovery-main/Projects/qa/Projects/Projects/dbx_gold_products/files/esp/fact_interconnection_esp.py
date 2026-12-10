# Databricks notebook source
# MAGIC %md
# MAGIC # fct_interconnection_esp - Interconexión por Slot
# MAGIC
# MAGIC **Query original:** `informe9_interconexion` &nbsp;|&nbsp; **Tabla Gold:** `fact_interconnection_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe extrae información detallada de contadores de interconexión de slots tipo B,
# MAGIC incluyendo CoinIn, CoinOut, partidas jugadas y detalle de monedas/billetes.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.fct_contadores`
# MAGIC - `dv_silver_staging.ibm.fct_contadores_incremental`
# MAGIC - `dv_silver_staging.ibm.dim_ubicacion`
# MAGIC - `dv_silver_staging.ibm.dim_punto_de_venta`
# MAGIC - `dv_silver_staging.ibm.dim_equipamiento`
# MAGIC - `dv_silver_ibm.siccod.gttconmaq`
# MAGIC - `dv_silver_ibm.siccod.xttipocontador`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.fact_interconnection_esp`

# COMMAND ----------

import pyspark.sql.functions as F
from datetime import datetime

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

# Parámetros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
ENV = dbutils.widgets.get("ENV")

# Parámetros del informe
FECHA_INICIO = "2023-01-01"
FECHA_FIN = datetime.now().strftime("%Y-%m-%d")
FECHA_CORTE_HISTORICO = "2022-08-01"
CANALES = ['HOSTELERIA', 'HOTELES', 'OTROS']
SALA_ONLINE = -1

# Source: Silver Staging y Silver IBM
BASE_SOURCE_CATALOG_STAGING = "silver_staging"
SOURCE_CATALOG_STAGING = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_STAGING, env=ENV)
BASE_SOURCE_CATALOG_IBM = "silver_ibm"
SOURCE_CATALOG_IBM = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG_IBM, env=ENV)
SOURCE_SCHEMA = "ibm"
SOURCE_SCHEMA_IBM = "siccod"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_interconnection_esp"


# Referencias completas
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Catálogo Origen Staging: {SOURCE_CATALOG_STAGING}")
print(f"Catálogo Origen IBM: {SOURCE_CATALOG_IBM}")
print(f"Destino: {target_full}")
print(f"Fecha Inicio: {FECHA_INICIO}")
print(f"Fecha Fin: {FECHA_FIN}")
print(f"Fecha Corte Histórico: {FECHA_CORTE_HISTORICO}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query y Transformación

# COMMAND ----------

print("Ejecutando query para Informe 9 Interconexión ...")
try:
    query_completa = f"""
    SELECT * FROM (
        SELECT *
        FROM (
            SELECT 
                'España' AS country,
                C.IdMaquina AS slot_id,
                u.id_local AS hall_id,
                B.nombre_local AS hall_name,
                B.tipo_local AS hall_type,
                C.FechaLecturaRegistro AS start_date,
                LEAD(C.FechaLecturaRegistro) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS end_date,
                C.ContadorTotalEntradas * CAST(COALESCE(d.precio_partida, PP.tcoprepar) AS DECIMAL(4,2)) AS coins_in,
                C.ContadorTotalSalidas * CAST(COALESCE(d.precio_partida, PP.tcoprepar) AS DECIMAL(4,2)) AS coins_out,
                C.ContadorTotalEntradas * CAST(COALESCE(d.precio_partida, PP.tcoprepar) AS DECIMAL(4,2)) - C.ContadorTotalSalidas * CAST(COALESCE(d.precio_partida, PP.tcoprepar) AS DECIMAL(4,2)) AS counter_revenue,
                C.Partidas1A AS slot_games_020, 
            C.Partidas2A AS slot_games_060,
            C.Partidas3A AS slot_games_1, 
            C.Partidas1A + C.Partidas2A + C.Partidas3A AS slot_games_played,
            LAG(C.FechaLecturaRegistro) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS control_date,
            d.precio_partida AS slot_game_price,
            a.EntradaMonedas010 - LAG(a.EntradaMonedas010) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_in_010,
            a.EntradaMonedas020 - LAG(a.EntradaMonedas020) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_in_020,
            a.EntradaMonedas050 - LAG(a.EntradaMonedas050) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_in_050,
            a.EntradaMonedas1 - LAG(a.EntradaMonedas1) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_in_1,
            a.EntradaMonedas2 - LAG(a.EntradaMonedas2) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_in_2,
            a.EntradaBilletes5 - LAG(a.EntradaBilletes5) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_in_5,
            a.EntradaBilletes10 - LAG(a.EntradaBilletes10) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_in_10,
            a.EntradaBilletes20 - LAG(a.EntradaBilletes20) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_in_20,
            a.EntradaBilletes50 - LAG(a.EntradaBilletes50) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_in_50,
            a.SalidaMonedas010 - LAG(a.SalidaMonedas010) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_out_010,
            a.SalidaMonedas020 - LAG(a.SalidaMonedas020) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_out_020,
            a.SalidaMonedas050 - LAG(a.SalidaMonedas050) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_out_050,
            a.SalidaMonedas1 - LAG(a.SalidaMonedas1) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_out_1,
            a.SalidaMonedas2 - LAG(a.SalidaMonedas2) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS coins_out_2,
            a.SalidaBilletes5 - LAG(a.SalidaBilletes5) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_out_5,
            a.SalidaBilletes10 - LAG(a.SalidaBilletes10) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_out_10,
                a.SalidaBilletes20 - LAG(a.SalidaBilletes20) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_out_20,
                a.SalidaBilletes50 - LAG(a.SalidaBilletes50) OVER (PARTITION BY C.IdMaquina, u.id_local ORDER BY C.FechaLecturaRegistro) AS bills_out_50
            FROM {SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA}.fct_contadores AS a
            LEFT JOIN {SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA}.fct_contadores_incremental AS C 
                ON a.IdMaquina = C.IdMaquina AND a.RowKey = C.RowKey
            LEFT JOIN {SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA}.dim_ubicacion AS u 
                ON C.IdMaquina = u.id_maquina
                AND TO_DATE(C.FechaLecturaRegistro) BETWEEN u.fecha_instalacion_registro AND COALESCE(u.fecha_retirada, CURRENT_DATE())
            LEFT JOIN {SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA}.dim_punto_de_venta AS B 
                ON u.id_local = B.id_local 
            LEFT JOIN {SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA}.dim_equipamiento AS d 
                ON C.IdMaquina = d.id_maquina
            LEFT JOIN (
                SELECT
                    m.id_maquina,
                    MIN(t.tcoprepar) AS tcoprepar
                FROM {SOURCE_CATALOG_STAGING}.{SOURCE_SCHEMA}.dim_equipamiento AS m
                LEFT JOIN {SOURCE_CATALOG_IBM}.{SOURCE_SCHEMA_IBM}.gttconmaq AS con 
                    ON m.id_maquina = con.maqid
                LEFT JOIN {SOURCE_CATALOG_IBM}.{SOURCE_SCHEMA_IBM}.xttipocontador AS t 
                    ON con.tcoid = t.tcoid
                WHERE 
                    t.tcocodigo = 'E' 
                    AND t.tcoentcal = 'S'
                    AND con.tcmfecret IS NULL 
                GROUP BY m.id_maquina
            ) AS PP 
                ON d.id_maquina = PP.id_maquina
            WHERE B.canal_de_negocio IN ('HOSTELERIA', 'HOTELES', 'OTROS')
                AND d.tipo_maquina = 'B'
                AND C.FechaLecturaRegistro >= '{FECHA_INICIO}'
        ) AS tabla_final WHERE control_date IS NOT NULL
    ) AS XX
    """
    
    df_final = spark.sql(query_completa)
    df_final = df_final.withColumn("update_date", F.current_timestamp())
    record_count = df_final.count()
    
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e
# COMMAND ----------

# Calcular estadísticas
total_registros = df_final.count()
total_halls = df_final.select('hall_id').distinct().count()
total_slots = df_final.select('slot_id').distinct().count()

print("\n" + "=" * 60)
print("RESULTADO FINAL - INFORME 9 INTERCONEXIÓN")
print("=" * 60)
print(f"Total de registros: {total_registros:,}")
print(f"Halls únicos: {total_halls:,}")
print(f"Slots únicos: {total_slots:,}")
print("=" * 60)

# Resumen por tipo de local
print("\n📊 Distribución por Tipo de Local:")
df_final.groupBy("hall_type").count().orderBy("hall_type").display()

# Mostrar muestra de datos
print("\n📋 Muestra de datos finales:")
df_final.display()
# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_final.schema,
)

print(f"Tabla destino verificada: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write - Full Load (Overwrite)

# COMMAND ----------

print(f"Escribiendo en destino (overwrite): {target_full}")

result = overwrite_table(
    df=df_final,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    writer_options={"overwriteSchema": "true"}
)

print(f"✅ {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación Final

# COMMAND ----------

print("🔍 Validando datos guardados...")
print("-" * 60)

# Leer tabla guardada
df_validacion = spark.table(target_full)

# Mostrar información de la tabla
print(f"Total registros en tabla: {df_validacion.count():,}")
print(f"Columnas: {len(df_validacion.columns)}")
print("\nEsquema de la tabla:")
df_validacion.printSchema()

print("\n✅ Proceso completado exitosamente")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "country":       "Country the record belongs to",
    "slot_id":       "Machine ID in SICCOD",
    "hall_id":       "Local ID in SICCOD",
    "hall_name":     "Name of the local",
    "hall_type":     "Type of local (Bar, restaurant, hotel, etc.)",
    "start_date":    "Timestamp of the current counter reading (time the record is produced)",
    "end_date":      "Timestamp of the next counter reading (end of the hourly period)",
    "coins_in":      "Cash in euros: total entries multiplied by the game price (Cash In)",
    "coins_out":     "Cash out in euros: total exits multiplied by the game price (Cash Out)",
    "counter_revenue": "Counter revenue in euros: CoinIn minus CoinOut",
    "slot_games_020": "Number of 0.20 euro games played (type 1A)",
    "slot_games_060": "Number of 0.60 euro games played (type 2A)",
    "slot_games_1":   "Number of 1 euro games played (type 3A)",
    "slot_games_played": "Total number of games played: sum of 1A, 2A and 3A games",
    "control_date":  "Timestamp of the previous counter reading (for series continuity control)",
    "slot_game_price": "Price per game of the machine in SICCOD",
    "coins_in_010":  "Counter difference for 0.10 euro coin entries (current minus previous reading)",
    "coins_in_020":  "Counter difference for 0.20 euro coin entries (current minus previous reading)",
    "coins_in_050":  "Counter difference for 0.50 euro coin entries (current minus previous reading)",
    "coins_in_1":    "Counter difference for 1 euro coin entries (current minus previous reading)",
    "coins_in_2":    "Counter difference for 2 euro coin entries (current minus previous reading)",
    "bills_in_5":    "Counter difference for 5 euro bill entries (current minus previous reading)",
    "bills_in_10":   "Counter difference for 10 euro bill entries (current minus previous reading)",
    "bills_in_20":   "Counter difference for 20 euro bill entries (current minus previous reading)",
    "bills_in_50":   "Counter difference for 50 euro bill entries (current minus previous reading)",
    "coins_out_010": "Counter difference for 0.10 euro coin exits (current minus previous reading)",
    "coins_out_020": "Counter difference for 0.20 euro coin exits (current minus previous reading)",
    "coins_out_050": "Counter difference for 0.50 euro coin exits (current minus previous reading)",
    "coins_out_1":   "Counter difference for 1 euro coin exits (current minus previous reading)",
    "coins_out_2":   "Counter difference for 2 euro coin exits (current minus previous reading)",
    "bills_out_5":   "Counter difference for 5 euro bill exits (current minus previous reading)",
    "bills_out_10":  "Counter difference for 10 euro bill exits (current minus previous reading)",
    "bills_out_20":  "Counter difference for 20 euro bill exits (current minus previous reading)",
    "bills_out_50":  "Counter difference for 50 euro bill exits (current minus previous reading)",
    "update_date":   "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")
