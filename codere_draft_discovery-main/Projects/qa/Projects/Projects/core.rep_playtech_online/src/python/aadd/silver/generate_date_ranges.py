# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Generación de Rangos de Fechas
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook genera bloques de fechas en formato JSON para dividir la carga de tablas con gran volumen de datos. A partir de una tabla pasada por parámetros, se identifican la fecha mínima registrada y la última fecha cargada. Con esta información, se calculan bloques de fechas que distribuyen de forma equilibrada la cantidad estimada de filas por bloque. Esta estrategia permite procesar los datos de manera paralela, optimizando la eficiencia y facilitando cargas masivas en procesos de ingesta.
# MAGIC
# MAGIC Este notebook no define rutas ni nombres directamente:  
# MAGIC - **Recibe todos los parámetros** (como rutas de origen y destino, nombres de tablas, formatos de archivos, etc.) mediante parámetros de entrada que el usuario deberá definir y controlar, como parte del doble control necesario para asegurar el éxito en workflows de alta demanda.
# MAGIC
# MAGIC - Esta estructura permite reutilizar el notebook en múltiples procesos de ingesta, simplemente modificando los parámetros, sin necesidad de alterar la lógica interna del mismo.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql import functions as F
from utils.logs import Log
from utils import functions_util, functions_delta
from datetime import datetime, timedelta
import json
import math

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/playtech/{notebook_name}/"
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("date_ini",'',"date_ini")
dbutils.widgets.text("date_fin",'',"date_fin")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.removeAll()

# COMMAND ----------

# MAGIC %md
# MAGIC ##Get Widget 

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    SRC_CATALOG=f"{CATALOG_PREFIX}"+dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA=dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE=dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"
    
    DST_CATALOG= f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA=dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE=dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

    MODE = dbutils.widgets.get("MODE")
    
    #Config Checkpoint
    SCHEMA_CHECKPOINT= dbutils.widgets.get("SCHEMA_CHECKPOINT")
    CHECKPOINT_TABLE = dbutils.widgets.get("CHECKPOINT_TABLE")

    PRIMARY_KEY=dbutils.widgets.get("PRIMARY_KEY")
    BLOCK_FIELD=dbutils.widgets.get("BLOCK_FIELD")
    
    # Obtener fechas si están especificadas
    DATE_INI = dbutils.widgets.get("DATE_INI")
    DATE_FIN = dbutils.widgets.get("DATE_FIN")
    
    # Obtener parámetros de configuración
    ROWS_OBJECTIVE_PER_BLOCK = int(dbutils.widgets.get("ROWS_OBJECTIVE_PER_BLOCK"))
    MAX_BLOQUES = int(dbutils.widgets.get("MAX_BLOCKS"))
    MIN_HORAS_SALTO = float(dbutils.widgets.get("MIN_HOURS_BLOCK_SIZE"))  # float para permitir 0.5, 0.25, etc.
    
    log.info(f"MODE: {MODE}")
    log.info(f"DATE_INI: {DATE_INI}")
    log.info(f"DATE_FIN: {DATE_FIN}")
    log.info(f"ROWS_OBJECTIVE_PER_BLOCK: {ROWS_OBJECTIVE_PER_BLOCK}")
    log.info(f"MAX_BLOQUES: {MAX_BLOQUES}")
    log.info(f"MIN_HORAS_SALTO: {MIN_HORAS_SALTO}")
    
except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calculate date ranges based on MODE

# COMMAND ----------

try: 
    ranges = []
    
    log.info(f"START TO CALCULATE DATE RANGES FOR MODE: {MODE}")

    # Read statistics from the source table using SQL for optimal Federation pushdown
    source_stats = spark.sql(f"""
        SELECT 
            MIN({BLOCK_FIELD}) as min_date,
            MAX({BLOCK_FIELD}) as max_date,
            COUNT(*) as total_rows
        FROM {SRC_FULL_TABLE_NAME}
    """).first()

    source_min_date = source_stats["min_date"]
    source_max_date = source_stats["max_date"]
    source_total_rows = source_stats["total_rows"]

    log.info(f"Source table stats - min_date: {source_min_date}, max_date: {source_max_date}, total_rows: {source_total_rows}")

    # Determinar las fechas de inicio y fin según el modo
    if MODE == "Full":
        # Modo Full: desde mínimo hasta máximo de origen
        start_date = source_min_date
        end_date = source_max_date
        log.info(f"FULL MODE: Processing from {start_date} to {end_date}")
        
    elif MODE == "ByDate":
        # Modo ByDate: usar las fechas proporcionadas por el usuario
        if not DATE_INI or not DATE_FIN or DATE_INI == 'null' or DATE_FIN == 'null':
            raise ValueError("ByDate mode requires DATE_INI and DATE_FIN parameters")
        
        # Parsear las fechas proporcionadas
        if len(DATE_INI) == 10:
            date_ini_str = DATE_INI + " 00:00:00"
        else:
            date_ini_str = DATE_INI
            
        if len(DATE_FIN) == 10:
            date_fin_str = DATE_FIN + " 23:59:59"
        else:
            date_fin_str = DATE_FIN
            
        start_date = datetime.strptime(date_ini_str, "%Y-%m-%d %H:%M:%S")
        end_date = datetime.strptime(date_fin_str, "%Y-%m-%d %H:%M:%S")
        log.info(f"BYDATE MODE: Processing from {start_date} to {end_date}")
        
    elif MODE == "Incremental":
        # Modo Incremental: desde último checkpoint o máximo de destino hasta máximo de origen
        log.info("INCREMENTAL MODE: Checking for checkpoint...")
        
        # Intentar obtener el último checkpoint
        checkpoint_date = None
        try:
            checkpoint_query = f"""
                SELECT last_data_date 
                FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{CHECKPOINT_TABLE}
                WHERE table_name = '{DST_TABLE}' 
                AND schema_name = '{DST_SCHEMA}'
                ORDER BY process_date DESC
                LIMIT 1
            """
            checkpoint_result = spark.sql(checkpoint_query).first()
            if checkpoint_result and checkpoint_result["last_data_date"]:
                checkpoint_date = checkpoint_result["last_data_date"]
                log.info(f"Found checkpoint date: {checkpoint_date}")
        except Exception as e:
            log.warning(f"Could not read checkpoint: {e}")
        
        # Si no hay checkpoint, intentar con el máximo de la tabla destino
        if not checkpoint_date:
            log.info("No checkpoint found, checking destination table...")
            try:
                # Verificar si la tabla destino existe
                table_exists = spark.sql(f"SHOW TABLES IN {DST_CATALOG}.{DST_SCHEMA} LIKE '{DST_TABLE}'").count() > 0
                
                if table_exists:
                    # Obtener el máximo de la tabla destino
                    max_dest_query = f"SELECT MAX({BLOCK_FIELD}) as max_date FROM {DST_FULL_TABLE_NAME}"
                    max_dest_result = spark.sql(max_dest_query).first()
                    if max_dest_result and max_dest_result["max_date"]:
                        checkpoint_date = max_dest_result["max_date"]
                        log.info(f"Using max date from destination table: {checkpoint_date}")
                    else:
                        # Tabla existe pero está vacía -> usar mínimo de origen (comportamiento Full)
                        checkpoint_date = source_min_date
                        log.warning(f"Destination table exists but is empty. Using source min date for FULL load: {checkpoint_date}")
                else:
                    # Tabla no existe -> usar mínimo de origen (comportamiento Full)
                    checkpoint_date = source_min_date
                    log.warning(f"No checkpoint found and destination table does not exist. Performing FULL load from: {checkpoint_date}")
            except Exception as e:
                log.error(f"Error checking destination table: {e}")
                raise
        
        # Establecer las fechas
        start_date = checkpoint_date
        end_date = source_max_date
        log.info(f"INCREMENTAL MODE: Processing from {start_date} to {end_date}")
    
    else:
        raise ValueError(f"Unknown MODE: {MODE}")
    
    # Validaciones comunes
    if start_date > end_date:
        log.warning(f"Start date {start_date} is after end date {end_date}. No data to process.")
        ranges = []
    elif start_date == end_date:
        # Caso especial: todos los registros comparten el mismo timestamp
        log.info(f"Start date equals end date ({start_date}). Generating single block.")
        ranges.append({
            "date_ini": start_date.strftime("%Y-%m-%d %H:%M:%S"),
            "date_fin": (start_date + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S"),
            "MODE": MODE
        })
    else:
        # Calcular el número de filas estimadas en el rango
        if MODE == "Full":
            estimated_rows = source_total_rows
        else:
            # Para ByDate e Incremental, estimar proporcionalmente
            total_hours_source = ((source_max_date - source_min_date).total_seconds() / 3600) + 1
            range_hours = ((end_date - start_date).total_seconds() / 3600) + 1
            estimated_rows = int(source_total_rows * (range_hours / total_hours_source))
        
        log.info(f"Estimated rows in range: {estimated_rows:,}")
        
        # Calcular total de horas y filas por hora
        total_hours = ((end_date - start_date).total_seconds() / 3600) + 1
        rows_per_hour = estimated_rows / total_hours if total_hours > 0 else estimated_rows

        # Factor de escala para grandes volúmenes
        factor_escala = 1
        if estimated_rows > 50000000:
            factor_escala = 2
        if estimated_rows > 500000000:
            factor_escala = 4
        if estimated_rows > 1000000000:
            factor_escala = 8
        log.info(f"Scale factor: {factor_escala}") 
        
        # Calcular salto en horas
        horas_por_objetivo = math.ceil(ROWS_OBJECTIVE_PER_BLOCK / rows_per_hour) if rows_per_hour > 0 else 1
        horas_por_max_bloques = math.ceil(total_hours / MAX_BLOQUES)
        salto_con_escala = max(1, int(horas_por_objetivo * factor_escala))
        
        # Define final jump considering all constraints
        step_hours = max(MIN_HORAS_SALTO, horas_por_objetivo, horas_por_max_bloques, salto_con_escala)

        log.info(f"Calculated step: {step_hours} hours ({step_hours/24:.2f} days)") 
        log.info(f"Estimated blocks: {math.ceil(total_hours / step_hours)}") 
        log.info(f"Approx rows per block: {math.ceil(estimated_rows / math.ceil(total_hours / step_hours)):,}") 

        # Generar los rangos
        current = start_date
        while current < end_date:
            next_date = current + timedelta(hours=step_hours)
            if next_date >= end_date:
                next_date = end_date + timedelta(hours=1)
            ranges.append({
                "date_ini": current.strftime("%Y-%m-%d %H:%M:%S"),
                "date_fin": next_date.strftime("%Y-%m-%d %H:%M:%S"),
                "MODE": MODE
            })
            current = next_date

    # Guardar los rangos generados
    log.info(f"Generated {len(ranges)} date ranges")
    dbutils.jobs.taskValues.set(key="range_dates", value=json.dumps(ranges, indent=2))
    print(json.dumps(ranges, indent=2))
    
except Exception as ex:
    log.error(f"ERROR GENERATING DATE RANGES FOR MODE {MODE} -->{ex}")    
    raise ex

# COMMAND ----------

log.close()
log.merge_logs()
