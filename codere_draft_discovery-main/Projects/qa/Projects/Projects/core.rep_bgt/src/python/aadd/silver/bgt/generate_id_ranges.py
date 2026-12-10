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

# MAGIC %run  ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/bgt/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

try:
    log.info(f"GET Widgets")

    SRC_CATALOG = f"{CATALOG_PREFIX}"+dbutils.widgets.get("SRC_CATALOG")
    SRC_SCHEMA= dbutils.widgets.get("SRC_SCHEMA") 
    SRC_TABLE= dbutils.widgets.get("SRC_TABLE") 
    SRC_FULL_TABLE_NAME =  f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"
    PRIMARY_KEY = dbutils.widgets.get("PRIMARY_KEY")

except Exception as ex:
    log.error(f"ERROR GETTING WIDGETS -->{ex}")     
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Blocks

# COMMAND ----------

#At this point, the process will generate blocks of ID that will be used for an iterative and massive load
try: 
    ranges = []

    log.info(f"MODE FULL")

    rows_objetive_per_block = 5000000

    # Read statistics from the table and bring the minimum, maximum and count date values
    query=f"select min({PRIMARY_KEY}) as min_id, max({PRIMARY_KEY}) as max_id from {SRC_FULL_TABLE_NAME}"
    df= spark.sql(query).first()
    min_id = df["min_id"]
    max_id = df["max_id"]

    log.info(f"min_id: {min_id}")
    log.info(f"max_id: {max_id}")

    # Scale factor for large volumes
    factor_escala = 1
    if max_id >= 100000000 and max_id <500000000:
        factor_escala = 2
    elif max_id >= 500000000 and max_id <1000000000:
        factor_escala = 4
    elif max_id >= 1000000000:
        factor_escala = 8
    log.info(f"factor escala: {factor_escala}") 
    
    salto_con_escala = int(rows_objetive_per_block * factor_escala)
    log.info(f"salto_con_escala: {salto_con_escala}")
    current = min_id
    while current < max_id:
        next_id = current +salto_con_escala
        if next_id > max_id:
            next_id = max_id + 1   
        ranges.append({
            "id_ini": current,
            "id_fin": next_id
        })
        current = next_id

    dbutils.jobs.taskValues.set(key="range_id", value=json.dumps(ranges, indent=2))

except Exception as ex:
    log.error(f"ERROR CREATING RANGES -->{ex}")    
    raise ex


# COMMAND ----------

log.close()
