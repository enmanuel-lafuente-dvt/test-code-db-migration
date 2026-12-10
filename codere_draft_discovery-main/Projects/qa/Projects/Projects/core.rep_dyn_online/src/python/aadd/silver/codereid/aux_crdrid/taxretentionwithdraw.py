# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run  ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen de los datos (fuente)
SRC_CATALOG= f"{CATALOG_PREFIX}lhf_codereid_aux_cdrid"  # Catálogo de origen en Unity Catalog (posiblemente en entorno LHF)
SRC_SCHEMA="dbo" # Esquema de origen
SRC_TABLE= "taxretentionwithdraw"# Tabla fuente a cargar
SRC_FULL_TABLE_NAME= f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_dynamics"  # Catálogo de destino
DST_SCHEMA="codereid_aux_cdrid" # Esquema de destino
DST_TABLE = "taxretentionwithdraw"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

#Config Checkpoint
SCHEMA_CHECKPOINT= "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"

# Lista de llaves de la tabla destino para merge
LST_KEY = ["Id","NodeId"]

# primary key tabla destino para max id en tabla config
PRIMARY_KEY = "Id"

# Columna usada para la carga incremental
INCREMENTAL_FIELD = "PeriodTo"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver/aadd/codere/aux_cdrid/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get Widgets

# COMMAND ----------

# Creating widgets for leveraging parameters, and printing the parameters
dbutils.widgets.text("DATE_INI",'',"DATE_INI")
dbutils.widgets.text("DATE_FIN",'',"DATE_FIN")
dbutils.widgets.dropdown("MODE", "Incremental", ["Incremental", "Full", "ByDate"])
#dbutils.widgets.removeAll()

# COMMAND ----------

### Get Widgets MODE
try:    
    MODE = dbutils.widgets.get("MODE")
    log.info(f"PROCESS DATA MODE: {MODE}") 
except Exception as ex:     
    log.error(f"GET WIDGETS MODE --> {ex}")  
    raise ex

# COMMAND ----------

### Get Widgets DATE_INI and DATE_FIN
try:    
        # Inicializar fechas
        date_ini_str = dbutils.widgets.get("DATE_INI")
        date_fin_str = dbutils.widgets.get("DATE_FIN")

        # Check and set default time if not present in DATE_INI
        if date_ini_str and len(date_ini_str) == 10:
            date_ini_str += " 00:00:00"

        # Check and set default time if not present in DATE_FIN
        if date_fin_str and len(date_fin_str) == 10:
            date_fin_str += " 23:59:59"

        # Inicializar fechas
        date_ini = None
        date_fin = None 
        if date_ini_str != 'null' and date_ini_str != '' and date_fin_str != 'null' and date_fin_str != '': 
            date_ini = datetime.strptime(date_ini_str, "%Y-%m-%d %H:%M:%S")
            date_fin = datetime.strptime(date_fin_str, "%Y-%m-%d %H:%M:%S")   
            if date_ini > date_fin:
                raise ValueError("The starting date may not be later than the end date.")
            log.info(f"PROCESS DATA {DST_TABLE} FROM {date_ini} TO {date_fin}")
        elif (date_ini_str == 'null' or date_ini_str == '') and (date_fin_str == 'null' or date_fin_str == ''):
            log.info(f"PROCESS DATA {DST_TABLE} WITHOUT SPECIFIC DATES") 
        else:
            raise ValueError("ERROR IN DATE VALUES")
except Exception as ex:     
    log.error(f"GET WIDGETS DATE_INI AND DATE_FIN --> {ex}")  
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ###**Execute Main Notebook**

# COMMAND ----------

main_notebook = "main_standard_process"   
try:
    log.info(f"Starting notebook {main_notebook}")
    # Run the each notebook with the parameter
    dbutils.notebook.run(f"../../{main_notebook}", timeout_seconds=0, arguments={ "MODE": MODE, "SRC_CATALOG": SRC_CATALOG, "SRC_SCHEMA": SRC_SCHEMA, "SRC_TABLE": SRC_TABLE, "SRC_FULL_TABLE_NAME": SRC_FULL_TABLE_NAME, "DST_CATALOG": DST_CATALOG, "DST_SCHEMA": DST_SCHEMA, "DST_TABLE": DST_TABLE, "DST_FULL_TABLE_NAME": DST_FULL_TABLE_NAME, "SCHEMA_CHECKPOINT": SCHEMA_CHECKPOINT, "TABLE_NAME_CHECKPOINT": TABLE_NAME_CHECKPOINT, "LST_KEY": json.dumps(LST_KEY), "PRIMARY_KEY": PRIMARY_KEY, "INCREMENTAL_FIELD": INCREMENTAL_FIELD, "DATE_INI": date_ini, "DATE_FIN": date_fin, "LOG_FILENAME": LogFileName,"LOG_PATH": ROOT_PATH})
    log.info(f"Job completed for notebook {main_notebook}")    
except Exception as ex:
    log.error(f"FAILED TO RUN NOTEBOOK {main_notebook}  -->{ex} ")
    log.merge_logs()
    raise ex 

# COMMAND ----------

from pyspark.sql.functions import max as col_max, current_timestamp

# ════════════════════════════════════════════════════════════════════════
# POST-PROCESAMIENTO: captura registros perdidos por watermark PeriodTo
# ════════════════════════════════════════════════════════════════════════
# El main_standard_process usa WHERE PeriodTo > watermark, lo que pierde
# registros nuevos cuyo PeriodTo ya quedó detrás del watermark.
# Este paso complementario hace un anti-join acotado a Ids recientes
# para detectar y mergear esos registros faltantes.
# El MERGE ON Id es idempotente: si el registro ya existe, se actualiza.
#
# NOTA: NO usar max() de Python porque 'from pyspark.sql.functions import *'
# en el notebook padre lo sobreescribe. Usar col_max para .agg() y
# condicional explícito para lower_bound.
# ════════════════════════════════════════════════════════════════════════
try:
    if MODE == 'Incremental':
        log.info("START POST-PROCESS: anti-join catch-up for late-arriving records")
        
        # Buffer de Ids hacia atrás para buscar faltantes
        # 5000 es conservador — los faltantes típicos están dentro de ~3000 Ids del máximo
        ID_LOOKBACK_BUFFER = 5000
        
        # Obtener MAX(Id) actual de Silver como referencia
        max_id_silver = spark.table(DST_FULL_TABLE_NAME).agg(col_max(PRIMARY_KEY)).first()[0]
        
        # Calcular lower_bound sin usar max() built-in (sobreescrito por PySpark)
        lower_bound = max_id_silver - ID_LOOKBACK_BUFFER
        if lower_bound < 0:
            lower_bound = 0
        
        # Anti-join acotado: registros en origen que NO están en Silver
        # Filtramos ambos lados por Id >= lower_bound para rendimiento
        df_source_recent = spark.sql(
            f"SELECT * FROM {SRC_FULL_TABLE_NAME} WHERE {PRIMARY_KEY} >= {lower_bound}"
        )
        df_silver_ids = spark.sql(
            f"SELECT {PRIMARY_KEY} FROM {DST_FULL_TABLE_NAME} WHERE {PRIMARY_KEY} >= {lower_bound}"
        )
        
        df_missing = (
            df_source_recent
            .join(df_silver_ids, PRIMARY_KEY, "left_anti")
            .withColumn('process_date', current_timestamp())
        )
        
        missing_count = df_missing.count()
        log.info(f"POST-PROCESS: {missing_count} late-arriving records found (Id >= {lower_bound})")
        
        if missing_count > 0:
            # Merge usando la misma función que main_standard_process
            functions_delta.merge_data_uc_schema_evolution_by_key(
                spark, DST_FULL_TABLE_NAME, df_missing, LST_KEY
            )
            log.info(f"POST-PROCESS: {missing_count} records merged into {DST_FULL_TABLE_NAME}")
            
            # Actualizar checkpoint con nuevos máximos de la tabla Silver
            df_table = spark.table(DST_FULL_TABLE_NAME)
            agg_row = df_table.agg(
                col_max(INCREMENTAL_FIELD).alias("max_modifiedon"),
                col_max(PRIMARY_KEY).alias("max_id")
            ).first()
            
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=SRC_FULL_TABLE_NAME,
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id=agg_row["max_id"],
                last_data_date=agg_row["max_modifiedon"],
                column_name_data_date=INCREMENTAL_FIELD,
                load_type=MODE,
                type_key=f"Por columna {INCREMENTAL_FIELD}"
            )
            log.info("POST-PROCESS: checkpoint updated")
        
        log.info("FINISH POST-PROCESS: anti-join catch-up")
except Exception as ex:
    log.error(f"POST-PROCESS FAILED --> {ex}")
    raise ex

# COMMAND ----------

log.close()
log.merge_logs()
