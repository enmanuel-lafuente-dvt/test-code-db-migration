# Databricks notebook source
# MAGIC %md
# MAGIC # 🔄 Utilidades de Transformación Silver
# MAGIC 
# MAGIC Este notebook contiene funciones genéricas para la promoción de datos desde la capa Bronze a la capa Silver.
# MAGIC 
# MAGIC ## Funciones disponibles:
# MAGIC 
# MAGIC ### `ingest_silver_table`
# MAGIC Lee una tabla de la capa Bronze, aplica limpiezas estándar y escribe en la capa Silver.
# MAGIC 
# MAGIC **Parámetros:**
# MAGIC * `source_table` (str): Nombre de la tabla origen en Bronze (ej: "dv_bronze_betslots_systems.betslots.crespo_recaudaciones_esp").
# MAGIC * `target_table` (str): Nombre de la tabla destino en Silver (ej: "dv_silver_betslots_systems.betslots.crespo_recaudaciones_esp").
# MAGIC * `write_mode` (str): Modo de escritura: 'append', 'overwrite' o 'merge'.
# MAGIC * `primary_keys` (list): Lista de columnas PK para el merge.
# MAGIC * `partition_by` (str): Columna de particionamiento.
# MAGIC 
# MAGIC **Transformaciones Estándar:**
# MAGIC * `trim`: Se eliminan espacios en blanco al inicio y final de todas las columnas de texto.
# MAGIC * `silver_ingestion_timestamp`: Se añade fecha de procesamiento en Silver.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, col, trim
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %run ../config/environment_config

# COMMAND ----------

# MAGIC %run ./delta_utils

# COMMAND ----------

def ingest_silver_table(
    source_table: str,
    target_table: str,
    write_mode: str = "append",
    primary_keys: list = None,
    partition_by: str = None
):
    """
    Ingesta datos de Bronze a Silver con limpieza estándar.
    
    Parámetros:
    -----------
    source_table : str
        Nombre completo de la tabla origen en Bronze
    target_table : str
        Nombre completo de la tabla destino en Silver
    write_mode : str
        Modo de escritura: 'append', 'overwrite' o 'merge'
    primary_keys : list
        Lista de columnas clave primaria (requerido para merge)
    partition_by : str
        Columna para particionar (opcional)
    """
    spark = SparkSession.builder.getOrCreate()
    
    # Resolver catálogos dinámicamente si vienen hardcodeados
    if source_table.startswith("dv_bronze_betslots_systems."):
        source_table = source_table.replace("dv_bronze_betslots_systems.", f"{config.bronze_catalog}.")
        
    if target_table.startswith("dv_silver_betslots_systems."):
        target_table = target_table.replace("dv_silver_betslots_systems.", f"{config.silver_catalog}.")
    
    # 1. Leer de Bronze
    print(f"📖 Leyendo desde Bronze: {source_table}...")
    try:
        df = spark.read.table(source_table)
        row_count = df.count()
        print(f"   ✅ {row_count:,} registros leídos")
    except Exception as e:
        print(f"❌ Error leyendo la tabla {source_table}. Asegúrate de que existe.")
        raise e
    
    # 2. Transformaciones Estándar (Limpieza)
    print("🧹 Aplicando transformaciones estándar...")
    
    # Convertir columnas numéricas de STRING a BIGINT (si vienen de Bronze con tipos STRING)
    columnas_numericas = [
        "R_total___ent", "R_total___sal", "R_Parcial_Ent", "R_Parcial_Sal",
        "E_Mon_10", "E_Mon_20", "E_Mon_50", "E_Mon_100", "E_Mon_200",
        "S_Mon_10", "S_Mon_20", "S_Mon_50", "S_Mon_100", "S_Mon_200",
        "E_Bill_500", "E_Bill_1000", "E_Bill_2000", "E_Bill_5000",
        "S_Bill_500", "S_Bill_1000", "S_Bill_2000", "S_Bill_5000",
        "Tot_Partidas1A", "Tot_Partidas2A", "Tot_Partidas3A",
        "Credits", "CreditsPlayed", "CreditsWon", "GamesPlayed", "GamesWon"
    ]
    
    for col_name in columnas_numericas:
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast("bigint"))
    
    print("   ✅ Columnas numéricas convertidas de STRING a BIGINT")
    
    # Trim en columnas de tipo string
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            df = df.withColumn(field.name, trim(col(field.name)))
    
    print("   ✅ Trim aplicado a columnas de texto")
    
    # Eliminar columnas de metadatos de Bronze que no se requieren en Silver (si existen)
    cols_to_drop = []
    for col_name in ["source_system", "source_table", "bronze_ingestion_timestamp"]:
        if col_name in df.columns:
            cols_to_drop.append(col_name)
    
    if cols_to_drop:
        df = df.drop(*cols_to_drop)
        print(f"   ✅ Columnas de metadatos Bronze eliminadas: {', '.join(cols_to_drop)}")
            
    # 3. Añadir metadatos Silver
    df_silver = df.withColumn("silver_ingestion_timestamp", current_timestamp())
    print("   ✅ Timestamp de ingesta Silver añadido")
    
    # 4. Escribir a Silver usando la función genérica (que incluye logging)
    audit_table = f"{config.silver_catalog}.{config.config_schema}.log_proceso"
    
    print(f"💾 Escribiendo a Silver: {target_table}...")
    write_delta_table(
        df=df_silver,
        target_table=target_table,
        write_mode=write_mode,
        primary_keys=primary_keys,
        partition_by=partition_by,
        audit_table=audit_table
    )
    
    print(f"🎯 Ingestión a Silver completada exitosamente")
    print(f"   📊 Tabla destino: {target_table}")
    print(f"   📝 Modo de escritura: {write_mode}")
    if primary_keys:
        print(f"   🔑 Claves primarias: {', '.join(primary_keys)}")
