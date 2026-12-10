# Databricks notebook source
# MAGIC %md
# MAGIC **Funciones Comunes:**
# MAGIC - log_event(): Función para registrar en la tabla de log procesos las ejecuciones de cada proceso. 
# MAGIC - log_checkpoint()
# MAGIC - ensure_table(target_full: str, catalog_table: str): Función que se encarga de verificar si la tabla existe, y su esquema entre el origen y el destino
# MAGIC

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.utils import AnalysisException

# COMMAND ----------

log_schema = StructType([
    StructField("fecha_registro", TimestampType(), True),
    StructField("proceso", StringType(), True),
    StructField("entidad", StringType(), True),
    StructField("paso", StringType(), True),
    StructField("estado", StringType(), True),
    StructField("mensaje", StringType(), True)
])

def log_event(paso, estado, mensaje, entidad=None, log_table=None, proceso_nombre="proceso_generico"):
    """Registra un evento o error del proceso en la tabla de logs."""
    
    # Verificar si la tabla existe
    try:
        spark.table(log_table)
    except AnalysisException:
        print(f"ℹ️ La tabla de log '{log_table}' no existe. Creándola...")
        spark.createDataFrame([], schema=log_schema) \
             .write.format("delta").mode("overwrite") \
             .saveAsTable(log_table)
    
    # Insertar fila
    data = [(datetime.now(timezone.utc), proceso_nombre, str(entidad) if entidad else None, paso, estado, mensaje)]
    spark.createDataFrame(data, schema=log_schema) \
         .write.format("delta").mode("append") \
         .saveAsTable(log_table)

    print(f"🪵 Log → {estado}: {mensaje}")
 

# COMMAND ----------



def log_checkpoint(source_name, schema_name, table_name, last_id, last_data_date,
                   column_name_data_date, load_type, type_key, schema_table_log):
    """
    Inserta un nuevo registro de checkpoint en la tabla Delta especificada.
    Si la tabla no existe, la crea automáticamente.
    """
    # 1️⃣ Verificar si la tabla existe (y crearla si no)
    try:
        spark.table(schema_table_log)
    except AnalysisException:
        print(f"ℹ️ La tabla de checkpoint '{schema_table_log}' no existe. Creándola...")
        ddl = """
        source_name STRING,
        schema_name STRING,
        table_name STRING,
        last_id STRING,
        last_data_date STRING,
        column_name_data_date STRING,
        load_type STRING,
        type_key STRING,
        process_date TIMESTAMP
        """
        spark.sql(f"CREATE TABLE IF NOT EXISTS {schema_table_log} ({ddl}) USING DELTA")

    # 2️⃣ Preparar el esquema para el registro
    schema = StructType([
        StructField("source_name", StringType(), True),
        StructField("schema_name", StringType(), True),
        StructField("table_name", StringType(), True),
        StructField("last_id", StringType(), True),
        StructField("last_data_date", StringType(), True),
        StructField("column_name_data_date", StringType(), True),
        StructField("load_type", StringType(), True),
        StructField("type_key", StringType(), True),
        StructField("process_date", TimestampType(), True),
    ])

    # 3️⃣ Crear el registro
    now = datetime.now(timezone.utc)
   
    data = [(source_name, schema_name, table_name, str(last_id) if last_id else None,
             last_data_date, column_name_data_date, load_type, type_key, now)]

    df = spark.createDataFrame(data, schema=schema)

    # 4️⃣ Guardar en Delta
    df.write.format("delta").mode("append").saveAsTable(schema_table_log)
    print(f"📌 Checkpoint guardado en '{schema_table_log}' para tabla '{table_name}'")


# COMMAND ----------

def ensure_table(target_full: str, catalog_table: str):
    """
    Verifica que la tabla  tenga el mismo esquema que la de catálogo.
    Si no existe, la crea.
    Si faltan columnas, las agrega.
    """
    from pyspark.sql.utils import AnalysisException

    catalog_df = spark.table(catalog_table)
    catalog_schema = dict(catalog_df.dtypes)

    target_catalog, target_schema, target_table = target_full.split(".")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{target_schema}")

    try:
        silver_df = spark.read.table(target_full)
        silver_cols = set(silver_df.columns)
        catalog_cols = set(catalog_df.columns)

        missing_cols = list(catalog_cols - silver_cols)

        if missing_cols:
            print(f"⚠️ Faltan columnas en Silver: {missing_cols}")
            for col in missing_cols:
                spark_type = catalog_schema[col]
                spark.sql(f"ALTER TABLE {target_full} ADD COLUMNS ({col} {spark_type})")
            print(f"✅ Estructura de {target_full} actualizada con columnas del catálogo.")
        else:
            print(f"✅ Tabla {target_full} ya tiene todas las columnas del catálogo.")

    except AnalysisException:
        # Si no existe la tabla, la creamos desde catálogo
        print(f"🆕 Tabla {target_full} no existe. Creando desde el esquema del catálogo...")
        catalog_df.limit(0).write.format("delta").mode("overwrite").saveAsTable(target_full)
        print(f"✅ Tabla {target_full} creada con esquema del catálogo.")
