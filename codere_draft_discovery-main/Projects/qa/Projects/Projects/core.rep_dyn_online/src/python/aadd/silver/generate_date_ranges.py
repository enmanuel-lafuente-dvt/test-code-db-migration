# Databricks notebook source
# MAGIC %md
# MAGIC ### Notebook de Generación de Rangos de ID
# MAGIC
# MAGIC **Descripción:**  
# MAGIC Este notebook genera bloques de ID en formato JSON para dividir la carga de tablas con gran volumen de datos. A partir de una tabla pasada por parámetros, se identifican el ID mínimo registrado y el último cargado. Con esta información, se calculan bloques de ID que distribuyen de forma equilibrada la cantidad estimada de filas por bloque. Esta estrategia permite procesar los datos de manera paralela, optimizando la eficiencia y facilitando cargas masivas en procesos de ingesta.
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

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json
import math
import builtins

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
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/{notebook_name}/"
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
#dbutils.widgets.text("DATE_INI",'',"DATE_INI")
#dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
#dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.dropdown("LICENSE", "victoria", ["victoria", "madrid", "valencia"])
#dbutils.widgets.removeAll()

# COMMAND ----------

try:
    log.info(f"GET Widgets")
    SRC_CATALOG=f"{CATALOG_PREFIX}"+dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA=dbutils.widgets.get("SRC_SCHEMA")
    SRC_TABLE=dbutils.widgets.get("SRC_TABLE")
    SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

    DST_CATALOG=f"{CATALOG_PREFIX}"+dbutils.widgets.get("DST_CATALOG")
    DST_SCHEMA=dbutils.widgets.get("DST_SCHEMA")
    DST_TABLE=dbutils.widgets.get("DST_TABLE")
    DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"    

    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")
    INCREMENTAL_FIELD = dbutils.widgets.get("INCREMENTAL_FIELD")
    log.info(f"SRC_CATALOG: {SRC_CATALOG}")
    log.info(f"SRC_SCHEMA: {SRC_SCHEMA}")
    log.info(f"SRC_TABLE: {SRC_TABLE}")
    log.info(f"SRC_FULL_TABLE_NAME: {SRC_FULL_TABLE_NAME}")
    log.info(f"PRIMARY_KEY: {PRIMARY_KEY}")
    log.info(f"INCREMENTAL_FIELD: {INCREMENTAL_FIELD}")
    log.info(f"DST_CATALOG: {DST_CATALOG}")
    log.info(f"DST_SCHEMA: {DST_SCHEMA}")
    log.info(f"DST_TABLE: {DST_TABLE}")
    log.info(f"DST_FULL_TABLE_NAME: {DST_FULL_TABLE_NAME}")

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Blocks

# COMMAND ----------

#At this point, if we have MODE = 'Full' the process will generate blocks of dates that will be used for an iterative and massive load
try: 
    ranges = []
    
    log.info(f"START TO CALCULATE THRESHOLD")

    rows_objetive_per_block = 400000 #Target row size per load block
    max_bloques = 250 #Upper limit on iterations 
    min_dias_salto = 1

    # Read statistics from the table and bring the minimum, maximum and count date values
    df = spark.read.table(SRC_FULL_TABLE_NAME)
    stats = df.select(
        min(col(INCREMENTAL_FIELD)).alias("min_date"),
        max(col(INCREMENTAL_FIELD)).alias("max_date"),
        count("*").alias("total_rows")
    ).first()

    min_date = stats["min_date"]
    max_date = stats["max_date"]
    total_rows = stats["total_rows"]

    log.info(f"min_date: {min_date}")
    log.info(f"max_date: {max_date}")
    log.info(f"total_rows: {total_rows}") 

    # Calculate total days and rows per day
    total_days = (max_date - min_date).days + 1
    rows_per_day = total_rows / total_days if total_days > 0 else total_rows

    # factor_escala: Scale factor for large volumes. 
    # It aims to progressively increase the jump size in days if the data volume (total_rows) is very large:
    factor_escala = 1
    if total_rows >= 100000000 and total_rows <500000000:
        factor_escala = 2
    elif total_rows >= 500000000 and total_rows <1000000000:
        factor_escala = 4
    elif total_rows >= 1000000000:
        factor_escala = 8


    log.info(f"factor escala: {factor_escala}") 
    
    # Calculate leap days: 

    #Know how many days are needed to reach, on average, a block containing approximately rows_objetive_per_block rows:
    dias_por_objetivo = math.ceil(rows_objetive_per_block / rows_per_day) if rows_per_day > 0 else 1

    #Avoid generating more than the number of blocks marked in the variable: max_blocks:
    dias_por_max_bloques = math.ceil(total_days / max_bloques)

    #Apply the scale factor to the base calculation of days per block. If there is a lot of data, the jumps are automatically increased.
    salto_con_escala = builtins.max(1, int(dias_por_objetivo * factor_escala))

    # Define the final jump taking into account four constraints previously stated:
    step_days = builtins.max(min_dias_salto, dias_por_objetivo, dias_por_max_bloques, salto_con_escala)

    log.info(f"Salto calculado: {step_days} días") 
    log.info(f"Bloques estimados: {math.ceil(total_days / step_days)}") 
    log.info(f"Filas aprox por bloque: {math.ceil(total_rows / math.ceil(total_days / step_days)):,}") 

    current = min_date
    while current < max_date:
        next_date = current + timedelta(days=step_days)
        if next_date > max_date:
            next_date = max_date + timedelta(days=1)
        ranges.append({
            "date_ini": current.strftime("%Y-%m-%d %H:%M:%S"),
            "date_fin": next_date.strftime("%Y-%m-%d %H:%M:%S")
        })
        current = next_date

    dbutils.jobs.taskValues.set(key="range_dates", value=json.dumps(ranges, indent=2))
    print(json.dumps(ranges, indent=2))
except Exception as ex:
    log.error(f"ERROR IN CHECKING MODE FOR {DST_CATALOG}.{DST_SCHEMA}.{TABLE_NAME_CHECKPOINT} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###TRUNCATE TABLE

# COMMAND ----------

try: 

    table_has_values = spark.sql(f"SHOW TABLES IN {DST_CATALOG}.{DST_SCHEMA} LIKE '{DST_TABLE}'").count()

    if  table_has_values == 1:
        MODE = 'Full'
        spark.sql(f"TRUNCATE TABLE {DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}")

except Exception as ex:
    log.error(f"ERROR TRUNCATING TABLE -->{ex}")    
    raise ex 

# COMMAND ----------

log.close()
