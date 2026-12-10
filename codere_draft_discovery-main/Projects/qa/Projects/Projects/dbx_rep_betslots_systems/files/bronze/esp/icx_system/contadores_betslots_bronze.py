# Databricks notebook source
# MAGIC %md
# MAGIC # contadores_betslots_bronze_NEW - Carga incremental desde volumen
# MAGIC
# MAGIC ## Descripción
# MAGIC Lee ficheros `.parquet` depositados por el desarrollador en el volumen
# MAGIC `/Volumes/dv_landing_area/esp/icx_system/contadores_inc/` y los carga
# MAGIC incrementalmente en `contadores` mediante MERGE (upsert SCD1).
# MAGIC
# MAGIC ## Lógica de checkpoint
# MAGIC - Se inspecciona el nombre del último fichero procesado almacenado en `contadores.fichero_origen`
# MAGIC - Solo se procesan ficheros con fecha en el nombre **mayor** que el último procesado
# MAGIC - Formato esperado: `contadores_YYYYMMDD.parquet`
# MAGIC
# MAGIC ## Columnas de auditoría añadidas
# MAGIC - `fichero_origen`: nombre del fichero parquet de origen
# MAGIC - `fecha_carga`: timestamp de cuándo se ejecutó la carga

# COMMAND ----------

import re

import pyspark.sql.functions as F

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
dbutils.widgets.text("FORCE_FULL_LOAD", "false")
dbutils.widgets.text("SPECIFIC_FILE", "")  # ej: contadores_20260512.parquet

ENV = dbutils.widgets.get("ENV")
FORCE_FULL_LOAD = dbutils.widgets.get("FORCE_FULL_LOAD").lower() == "true"
SPECIFIC_FILE = dbutils.widgets.get("SPECIFIC_FILE").strip()

# Volumen origen (landing area)
VOLUME_PATH = "/Volumes/dv_landing_area/esp/icx_system/contadores_inc"
FILE_PATTERN = r"contadores_(\d{8})\.parquet"

# Destino bronze
BASE_TARGET_CATALOG = "bronze_betslots_systems"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "icx_system"
TARGET_TABLE = "contadores"
TARGET_TABLE_FULL = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Clave primaria para MERGE
PRIMARY_KEYS = ["PartitionKey", "RowKey"]

print(f"[INFO] Entorno: {ENV} | Destino: {TARGET_TABLE_FULL} | FORCE_FULL_LOAD: {FORCE_FULL_LOAD} | SPECIFIC_FILE: '{SPECIFIC_FILE}'")

# COMMAND ----------
# MAGIC %md
# MAGIC ## PASO 0: Añadir columnas de auditoría si la tabla ya existe sin ellas

# COMMAND ----------

if spark.catalog.tableExists(TARGET_TABLE_FULL):
    for col_name, col_type in [
        ("fichero_origen", "STRING"),
        ("fecha_carga", "TIMESTAMP"),
    ]:
        try:
            spark.sql(f"ALTER TABLE {TARGET_TABLE_FULL} ADD COLUMN {col_name} {col_type}")
            print(f"[PASO 0] Columna '{col_name}' añadida a {TARGET_TABLE_FULL}")
        except Exception:
            pass  # ya existe

# COMMAND ----------
# MAGIC %md
# MAGIC ## PASO 1: Listar ficheros disponibles en el volumen

# COMMAND ----------

# Listar todos los parquets del volumen con fecha válida en el nombre
ficheros_disponibles = []
for f in dbutils.fs.ls(VOLUME_PATH):
    match = re.match(FILE_PATTERN, f.name)
    if match:
        fecha_str = match.group(1)  # YYYYMMDD
        ficheros_disponibles.append({
            "nombre": f.name,
            "path": f.path,
        })

# Ordenar cronológicamente por nombre (formato YYYYMMDD garantiza orden lexicográfico)
ficheros_disponibles.sort(key=lambda x: x["nombre"])
if ficheros_disponibles:
    print(f"[PASO 1] {len(ficheros_disponibles)} fichero(s) encontrado(s) en el volumen: {', '.join(f['nombre'] for f in ficheros_disponibles)}")
else:
    print("[PASO 1] No se encontraron ficheros en el volumen.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## PASO 2: Checkpoint — determinar último fichero procesado

# COMMAND ----------

# SPECIFIC_FILE tiene prioridad sobre todo lo demás
if SPECIFIC_FILE:
    ficheros_a_procesar = [f for f in ficheros_disponibles if f["nombre"] == SPECIFIC_FILE]
    if not ficheros_a_procesar:
        raise ValueError(f"[PASO 2] Fichero '{SPECIFIC_FILE}' no encontrado en el volumen.")
    print(f"[PASO 2] SPECIFIC_FILE='{SPECIFIC_FILE}' → forzando recarga de ese fichero.")
else:
    ultimo_fichero_procesado = None

    if not FORCE_FULL_LOAD and spark.catalog.tableExists(TARGET_TABLE_FULL):
        result = spark.sql(f"""
            SELECT MAX(fichero_origen) AS ultimo_fichero
            FROM {TARGET_TABLE_FULL}
            WHERE fichero_origen IS NOT NULL
        """).collect()[0][0]
        if result is not None:
            ultimo_fichero_procesado = result

    if ultimo_fichero_procesado:
        ficheros_a_procesar = [
            f for f in ficheros_disponibles
            if f["nombre"] > ultimo_fichero_procesado
        ]
        print(f"[PASO 2] Checkpoint: último procesado = {ultimo_fichero_procesado}. Ficheros nuevos: {len(ficheros_a_procesar)}")
    else:
        ficheros_a_procesar = ficheros_disponibles
        print(f"[PASO 2] Sin checkpoint previo {'(FORCE_FULL_LOAD)' if FORCE_FULL_LOAD else '(carga inicial)'}. Ficheros a procesar: {len(ficheros_a_procesar)}")

    if not ficheros_a_procesar:
        print("[PASO 2] No hay ficheros nuevos. Proceso finalizado.")
        dbutils.notebook.exit("NO_NEW_FILES")

# COMMAND ----------
# MAGIC %md
# MAGIC ## PASO 3: Leer y procesar ficheros nuevos

# COMMAND ----------

total_procesados = 0

for fichero in ficheros_a_procesar:
    # Leer parquet
    df_raw = spark.read.format("parquet") \
        .option("mergeSchema", "true") \
        .load(fichero["path"])

    # Añadir columnas de auditoría
    df = df_raw \
        .withColumn("fichero_origen", F.lit(fichero["nombre"])) \
        .withColumn("fecha_carga", F.current_timestamp())

    # NULL o -1 en contadores numéricos → 0
    _cols_fix = ["Credits", "CreditsPlayed", "CreditsWon", "GamesPlayed", "GamesWon"]
    for _c in _cols_fix:
        if _c in df.columns:
            df = df.withColumn(_c, F.when((F.col(_c).isNull()) | (F.col(_c) == -1), F.lit(0)).otherwise(F.col(_c)))

    row_count = df.count()

    if row_count == 0:
        print(f"[PASO 3] {fichero['nombre']} → vacío, saltando.")
        continue

    # Crear tabla si no existe (primera carga)
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df.schema,
        cluster_by=PRIMARY_KEYS,
    )

    # MERGE por PartitionKey + RowKey
    merge_condition = " AND ".join([f"target.{pk} = source.{pk}" for pk in PRIMARY_KEYS])
    df.createOrReplaceTempView("_merge_source")
    spark.sql(f"""
        MERGE INTO {TARGET_TABLE_FULL} AS target
        USING _merge_source AS source
        ON {merge_condition}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    total_procesados += row_count
    print(f"[PASO 3] {fichero['nombre']} → {row_count:,} registros cargados con éxito.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## PASO 4: Validación final

# COMMAND ----------

total_tabla = spark.sql(f"SELECT COUNT(*) AS cnt FROM {TARGET_TABLE_FULL}").collect()[0][0]
print(f"[PASO 4] Registros cargados en esta ejecución: {total_procesados:,} | Total en tabla: {total_tabla:,}")

spark.sql(f"""
    SELECT fichero_origen, COUNT(*) AS total
    FROM {TARGET_TABLE_FULL}
    WHERE fichero_origen IS NOT NULL
    GROUP BY fichero_origen
    ORDER BY fichero_origen DESC
    LIMIT 10
""").show(truncate=False)
