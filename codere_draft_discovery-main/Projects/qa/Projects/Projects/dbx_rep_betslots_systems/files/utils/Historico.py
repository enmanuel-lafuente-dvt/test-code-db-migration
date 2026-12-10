# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC 📘 Carga Histórica Siebel (RAW)
# MAGIC ----------------------------------------------------------  
# MAGIC Realiza la carga inicial (backfill) de las tablas Siebel  desde el catálogo linkeado hacia el entorno RAW en Delta.  
# MAGIC
# MAGIC Las tablas pequeñas se cargan completas y la tabla grande (CX_ASSET_AUDIT) por bloques según last_upd.
# MAGIC
# MAGIC Registra el progreso en la tabla de control load_checkpoint.
# MAGIC  

# COMMAND ----------

# Databricks Notebook: Carga Histórica Siebel (RAW)
# ==================================================

from pyspark.sql import functions as F
from pyspark.sql.functions import expr
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from datetime import datetime

# --------------------------------------------------
# 1️⃣ Parámetros base
# --------------------------------------------------

LINKED_CATALOG = "dv_lhf_siebel_pan_psieappan"   # origen (linkeado)
RAW_CATALOG = "dv_raw_siebel"         # destino (Delta)
SCHEMA = "dbo"                   # esquema de trabajo
SCHEMA_target = 'psieappan'

CONTROL_CATALOG = "dv_raw_siebel"
CONTROL_SCHEMA = "config"
CONTROL_TABLE = f"{CONTROL_CATALOG}.{CONTROL_SCHEMA}.load_checkpoint"


# Tabla(s)
TABLAS_PEQUENAS = ["maestrosalas01"]



# --------------------------------------------------
# 3️⃣ Helper: Registrar progreso en tabla de control
# --------------------------------------------------

# Estructura del esquema de control

CONTROL_SCHEMA_STRUCT = StructType([
    StructField("source_name", StringType(), True),
    StructField("schema_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("last_id", StringType(), True),
    StructField("last_data_date", StringType(), True),   # 👈 string (no timestamp)
    StructField("column_name_data_date", StringType(), True),
    StructField("load_type", StringType(), True),
    StructField("type_key", StringType(), True),
    StructField("process_date", TimestampType(), True)
])

def log_control(table_name, last_data_date, load_type="HISTORICO", type_key="LAST_UPD"):
    # Convertir la fecha a string si no lo es
    if last_data_date is not None and not isinstance(last_data_date, str):
        last_data_date = str(last_data_date)

    log_df = spark.createDataFrame([
        ("Siebel", SCHEMA, table_name, None, last_data_date, "last_upd", load_type, type_key, datetime.now())
    ], schema=CONTROL_SCHEMA_STRUCT)

    log_df.write.mode("append").format("delta").saveAsTable(CONTROL_TABLE)
    print(f"🧾 Control actualizado para {table_name}: hasta {last_data_date}")

# --------------------------------------------------
# 4️⃣ Carga histórica de tablas pequeñas (directa)
# --------------------------------------------------

for tabla in TABLAS_PEQUENAS:
    source = f"{LINKED_CATALOG}.{SCHEMA}.{tabla}"
    target = f"{RAW_CATALOG}.{SCHEMA_target}.{tabla}"   
    
    print(f"🚀 Cargando tabla pequeña: {tabla}")
    df = spark.table(source)
    df.write.format("delta").mode("overwrite").saveAsTable(target)
    count = df.count()
    print(f"✅ Cargada {tabla} con {count} registros")

    max_dt = df.agg(F.max("LAST_UPD")).first()[0] if "LAST_UPD" in df.columns else None
    if max_dt:
        log_control(tabla, max_dt)

# --------------------------------------------------
# 6️⃣ Finalización
# --------------------------------------------------
print("\n🎉 Carga histórica completada con éxito.")


# COMMAND ----------


TABLA_GRANDE = "CX_ASSET_AUDIT"

table_name = TABLA_GRANDE
source = f"{LINKED_CATALOG}.{SCHEMA}.{table_name}"
target = f"{RAW_CATALOG}.{SCHEMA_target}.{table_name}"

print(f"\n🚀 Cargando tabla grande por bloques: {table_name}")

# --- Paso 1: obtener rango de fechas en origen ---
df_limits = spark.table(source).agg(F.min("LAST_UPD"), F.max("LAST_UPD")).first()
min_dt, max_dt = df_limits
print(f"📅 Rango histórico completo: {min_dt} → {max_dt}")


# COMMAND ----------

# --------------------------------------------------
# 5️⃣ Carga histórica tabla grande CX_ASSET_AUDIT
# --------------------------------------------------

from datetime import timedelta

TABLA_GRANDE = "CX_ASSET_AUDIT"

table_name = TABLA_GRANDE
source = f"{LINKED_CATALOG}.{SCHEMA}.{table_name}"
target = f"{RAW_CATALOG}.{SCHEMA_target}.{table_name}"

print(f"\n🚀 Cargando tabla grande por bloques: {table_name}")

# --- Paso 1: obtener rango de fechas en origen ---
df_limits = spark.table(source).agg(F.min("LAST_UPD"), F.max("LAST_UPD")).first()
min_dt, max_dt = df_limits
print(f"📅 Rango histórico completo: {min_dt} → {max_dt}")

# --- Paso 2: revisar si ya hay progreso previo ---
try:
    last_logged = (
        spark.table(CONTROL_TABLE)
        .filter((F.col("table_name") == table_name) &
            (F.col("load_type") == "HISTORICO") &
            F.col("schema_na") == "dbo")
        .agg(F.max("last_data_date"))
        .first()[0]
    )
except Exception:
    last_logged = None

if last_logged:
    print(f"🔁 Reanudando desde último bloque procesado: {last_logged}")
    current = datetime.fromisoformat(str(last_logged))
else:
    print("🆕 No hay registro previo, iniciando desde el inicio del rango.")
    current = min_dt

# --- Paso 3: procesar por bloques ---
BATCH_DAYS = 7

while current < max_dt:
    next_dt = current + timedelta(days=BATCH_DAYS)
    print(f"\n📦 Procesando bloque: {current} → {next_dt}")

    # Leer bloque desde origen
    df_batch = (
        spark.table(source)
        .filter((F.col("LAST_UPD") >= current) & (F.col("LAST_UPD") < next_dt))
    )

    batch_count = df_batch.count()
    if batch_count == 0:
        print(f"⚠️ Bloque vacío {current} → {next_dt}")
        current = next_dt
        continue

    # Insertar bloque en Delta
    df_batch.write.format("delta").mode("append").saveAsTable(target)
    print(f"✅ Bloque insertado con {batch_count} registros")

    # Registrar progreso de bloque
    log_control(table_name, next_dt)

    # Avanzar
    current = next_dt
    

# --- Paso 4: registro final ---
log_control(table_name, max_dt)
print(f"\n🎯 Carga completada hasta {max_dt}")
