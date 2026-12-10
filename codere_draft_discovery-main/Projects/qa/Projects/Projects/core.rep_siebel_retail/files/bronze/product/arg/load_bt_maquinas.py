# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Carga de `bt_maquinas` - Procesamiento por Archivo
# MAGIC
# MAGIC **Objetivo:** Cargar CSVs desde Unity Catalog Volume a tabla Delta Bronze.
# MAGIC
# MAGIC **Estrategia:** Procesar archivo por archivo. DELETE por nombre_fichero + fecha_fichero, luego APPEND.
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────┐
# MAGIC │  PARA CADA ARCHIVO en /bt_maquina/                              │
# MAGIC │  ┌──────────────────────────────────────────────────────────┐   │
# MAGIC │  │  1. Extraer nombre_fichero (UPPER) y fecha_fichero       │   │
# MAGIC │  │  2. Leer CSV del archivo                                 │   │
# MAGIC │  │  3. DELETE WHERE nombre_fichero = X AND fecha_fichero = Y│   │
# MAGIC │  │  4. APPEND datos + columnas nombre_fichero, fecha_fichero│   │
# MAGIC │  │  5. Mover archivo a /procesado/                          │   │
# MAGIC │  └──────────────────────────────────────────────────────────┘   │
# MAGIC └─────────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC **Nota:** Datos cargados previamente (sin nombre_fichero/fecha_fichero) no se ven afectados.
# MAGIC
# MAGIC **Origen:** `/Volumes/dv_landing_area/arg/retail_data/master_data/Contadores/bt_maquina/*.csv`
# MAGIC
# MAGIC **Destino:** `{env}_bronze_siebel.psieaparg.bt_maquinas`
# MAGIC
# MAGIC **Procesados:** `/Volumes/dv_landing_area/arg/retail_data/master_data/Contadores/bt_maquina/procesado/`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType
from datetime import datetime
import re

# COMMAND ----------

# -------------------------------------------------------------------------
# 1. CONFIGURACIÓN
# -------------------------------------------------------------------------

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import get_catalog_name

init_framework()
_env = ctx_context.get().job.env  # 'dev' | 'qa' | 'prod'

# La landing de contadores es un volumen unico en dev; qa/prod lo leen cross-catalog.
CATALOG_VOLUME_PATH = "/Volumes/dv_landing_area/arg/retail_data/master_data/Contadores/bt_maquina/"
PROCESSED_PATH      = "/Volumes/dv_landing_area/arg/retail_data/master_data/Contadores/bt_maquina/procesado/"
ERROR_PATH          = "/Volumes/dv_landing_area/arg/retail_data/master_data/Contadores/bt_maquina/error/"
TARGET_TABLE        = f"{get_catalog_name('bronze_siebel', _env)}.psieaparg.bt_maquinas"
LOG_TABLE_NAME      = "bt_maquinas"

print(f"Origen:     {CATALOG_VOLUME_PATH}")
print(f"Procesados: {PROCESSED_PATH}")
print(f"Errores:    {ERROR_PATH}")
print(f"Destino:    {TARGET_TABLE}")

# COMMAND ----------

# -------------------------------------------------------------------------
# 2. ESQUEMA CSV
# -------------------------------------------------------------------------
# id_tie_dia se mantiene como STRING — Bronze no transforma fechas

csv_schema = StructType([
    StructField("id_tie_dia",               StringType(), True),
    StructField("id_maq_puesto",            StringType(), True),
    StructField("uid",                      StringType(), True),
    StructField("id_maq_sala",              StringType(), True),
    StructField("id_maq_estado_historico",  StringType(), True),
    StructField("id_maq_sala_historica",    StringType(), True),
    StructField("i_partidas",               StringType(), True),
    StructField("i_total_in",               StringType(), True),
    StructField("i_total_out",              StringType(), True),
    StructField("i_jackpot",                StringType(), True),
    StructField("i_porc_dev_teorico",       StringType(), True),
    StructField("i_max_bet",                StringType(), True),
    StructField("i_valor_credito",          StringType(), True),
    StructField("i_valor_token",            StringType(), True),
    StructField("i_top_award",              StringType(), True),
    StructField("i_top_award_con_bonus",    StringType(), True),
    StructField("i_coef_multiplicador",     StringType(), True),
    StructField("i_cotizacion",             StringType(), True),
    StructField("i_win",                    StringType(), True),
    StructField("i_drop",                   StringType(), True),
    StructField("i_token",                  StringType(), True)
])

# COMMAND ----------

# -------------------------------------------------------------------------
# 3. FUNCIONES AUXILIARES
# -------------------------------------------------------------------------

def log_event(tabla, mensaje, level="INFO"):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] [{tabla}] : {mensaje}")

def extract_date_from_filename(filename):
    """
    Extrae la fecha del nombre del archivo.
    Formato esperado: Bingo_Lanus_DDMMYYYY.csv → date(YYYY, MM, DD)
    """
    match = re.search(r'(\d{2})(\d{2})(\d{4})\.csv$', filename, re.IGNORECASE)
    if match:
        day   = int(match.group(1))
        month = int(match.group(2))
        year  = int(match.group(3))
        try:
            return datetime(year, month, day).date()
        except ValueError:
            return None
    return None

def move_file_to_processed(source_file, processed_path, file_date):
    filename   = source_file.split("/")[-1]
    month_path = f"{processed_path}{file_date.year}/{file_date.month:02d}/"
    dest_file  = f"{month_path}{filename}"
    try:
        dbutils.fs.mkdirs(month_path)
        dbutils.fs.mv(source_file, dest_file)
        return True
    except Exception as e:
        log_event(LOG_TABLE_NAME, f"Error moviendo archivo: {e}", "WARNING")
        return False

def move_file_to_error(source_file, error_path):
    filename  = source_file.split("/")[-1]
    dest_file = f"{error_path}{filename}"
    try:
        dbutils.fs.mkdirs(error_path)
        dbutils.fs.mv(source_file, dest_file)
        return True
    except Exception as e:
        log_event(LOG_TABLE_NAME, f"Error moviendo a /error/: {e}", "WARNING")
        return False

# COMMAND ----------

# -------------------------------------------------------------------------
# 4. EVOLUCIÓN DE ESQUEMA (compatibilidad con datos históricos)
# -------------------------------------------------------------------------
# Si la tabla ya existe sin las nuevas columnas, las añadimos con valor NULL

if spark.catalog.tableExists(TARGET_TABLE):
    existing_cols = [f.name for f in spark.table(TARGET_TABLE).schema.fields]
    if "nombre_fichero" not in existing_cols:
        spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD COLUMN nombre_fichero STRING")
        log_event(LOG_TABLE_NAME, "Columna nombre_fichero añadida a la tabla.")
    if "fecha_fichero" not in existing_cols:
        spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD COLUMN fecha_fichero DATE")
        log_event(LOG_TABLE_NAME, "Columna fecha_fichero añadida a la tabla.")

# COMMAND ----------

# -------------------------------------------------------------------------
# 5. LISTAR ARCHIVOS PENDIENTES
# -------------------------------------------------------------------------

try:
    dbutils.fs.mkdirs(PROCESSED_PATH)
except:
    pass

try:
    all_files = dbutils.fs.ls(CATALOG_VOLUME_PATH)
    csv_files = [f.path for f in all_files if f.path.endswith('.csv') and '/procesado/' not in f.path and '/error/' not in f.path]
    csv_files.sort()
except Exception as e:
    log_event(LOG_TABLE_NAME, f"Error listando archivos: {e}", "ERROR")
    csv_files = []

print(f"Archivos pendientes: {len(csv_files)}")

if len(csv_files) == 0:
    print("No hay archivos nuevos para procesar.")
    dbutils.notebook.exit("No hay archivos nuevos")

# COMMAND ----------

# -------------------------------------------------------------------------
# 6. PROCESAR CADA ARCHIVO
# -------------------------------------------------------------------------

target_columns = [
    "id_tie_dia", "id_maq_puesto", "uid", "id_maq_sala", "id_maq_estado_historico",
    "id_maq_sala_historica", "i_partidas", "i_total_in", "i_total_out", "i_jackpot",
    "i_porc_dev_teorico", "i_max_bet", "i_valor_credito", "i_valor_token", "i_top_award",
    "i_top_award_con_bonus", "i_coef_multiplicador", "i_cotizacion", "i_win", "i_drop",
    "i_token", "nombre_fichero", "fecha_fichero"
]

total_files     = len(csv_files)
processed_count = 0
error_count     = 0
total_records   = 0

log_event(LOG_TABLE_NAME, f"Iniciando procesamiento de {total_files} archivos...")

for file_path in csv_files:
    filename = file_path.split("/")[-1]

    # a) Extraer fecha y nombre del archivo
    file_date = extract_date_from_filename(filename)

    if not file_date:
        log_event(LOG_TABLE_NAME, f"No se pudo extraer fecha de: {filename}", "WARNING")
        if move_file_to_error(file_path, ERROR_PATH):
            log_event(LOG_TABLE_NAME, f"{filename} → /error/")
        error_count += 1
        continue

    nombre_fichero_upper = filename.upper()
    log_event(LOG_TABLE_NAME, f"Procesando: {filename} → fecha_fichero: {file_date}")

    try:
        # b) Leer CSV
        df_raw = spark.read \
            .option("header", "true") \
            .option("sep", ";") \
            .schema(csv_schema) \
            .csv(file_path)

        # c) Añadir columnas de trazabilidad — sin transformar id_tie_dia
        df_final = df_raw \
            .withColumn("nombre_fichero", F.lit(nombre_fichero_upper)) \
            .withColumn("fecha_fichero",  F.lit(str(file_date)).cast(DateType())) \
            .select(*target_columns)

        count = df_final.count()

        if count > 0:
            # d) DELETE + APPEND
            if spark.catalog.tableExists(TARGET_TABLE):
                spark.sql(f"""
                    DELETE FROM {TARGET_TABLE}
                    WHERE nombre_fichero = '{nombre_fichero_upper}'
                      AND fecha_fichero  = '{file_date}'
                """)
                # Castear columnas al tipo exacto de la tabla para evitar conflictos de esquema
                table_schema = spark.table(TARGET_TABLE).schema
                for field in table_schema.fields:
                    if field.name in df_final.columns:
                        df_final = df_final.withColumn(field.name, F.col(field.name).cast(field.dataType))
                df_final.write.format("delta").mode("append").saveAsTable(TARGET_TABLE)
            else:
                df_final.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)

            total_records += count
            log_event(LOG_TABLE_NAME, f"{count} registros insertados.")
        else:
            log_event(LOG_TABLE_NAME, f"Archivo vacío o sin datos válidos: {filename}")

        # e) Mover archivo a procesados
        if move_file_to_processed(file_path, PROCESSED_PATH, file_date):
            log_event(LOG_TABLE_NAME, f"{filename} → /procesado/")

        processed_count += 1

    except Exception as e:
        log_event(LOG_TABLE_NAME, f"Error procesando {filename}: {e}", "ERROR")
        error_count += 1
        continue

# COMMAND ----------

# -------------------------------------------------------------------------
# 7. RESUMEN FINAL
# -------------------------------------------------------------------------

print("\n" + "="*60)
print("RESUMEN DE CARGA")
print("="*60)
print(f"Total archivos encontrados: {total_files}")
print(f"Archivos procesados OK:     {processed_count}")
print(f"Archivos con error:         {error_count}")
print(f"Total registros insertados: {total_records:,}")
print("="*60)

if error_count > 0:
    log_event(LOG_TABLE_NAME, f"Proceso completado con {error_count} errores", "WARNING")
else:
    log_event(LOG_TABLE_NAME, "Proceso completado exitosamente")
