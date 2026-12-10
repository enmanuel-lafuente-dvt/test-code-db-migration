# Databricks notebook source
import json

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %run ../../constants_mapping_genbet

# COMMAND ----------

# Widgets de control (opcionales desde el bundle)
dbutils.widgets.text("MODE", "Incremental")
dbutils.widgets.text("DATE_INI", "")
dbutils.widgets.text("DATE_FIN", "")

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")


# COMMAND ----------

# MAGIC %md
# MAGIC # Ingesta: BetPlacedSummaryRpt
# MAGIC Configuración para la carga de apuestas realizadas (Placed Bets).

# COMMAND ----------

# ==========================================
# CONFIGURACIÓN DEL REPORTE
# ==========================================

# 1. Definición Básica
API_ENDPOINT = "BetPlacedSummaryRpt"
DST_TABLE = "placed_bets"
DST_SCHEMA = "genbet_api"
DST_CATALOG = f"{CATALOG_PREFIX}bronze_playtech"

PERIOD_TYPE = "hourly" 

# 2. Configuración de Parámetros de la API
# Parametros constantes (Payload)
api_params = {
    "casino_identifier": "",
    "is_test_cust": "",
    "format": "csv",
    "show_date_sec": "Y",
    "date_op": "between" 
}

# Mapeo de Nombres de Parametros (API vs Ingestion)
# La API espera dates como "date_d1" y "date_d2"
PARAM_NAME_DATE_START = "date_d1"
PARAM_NAME_DATE_END = "date_d2"
# No especificado en legacy para hourly, asumimos default o no aplica
PARAM_NAME_TIME_START = "date_t1" # Default
PARAM_NAME_TIME_END = "date_t2"   # Default

# 3. Configuración de Escritura
INCREMENTAL_FIELD = "placed_at"
LST_KEY = ["betslip_id", "bet_id", "leg_no", "part_no"]

# Schema tipado para la tabla bronze (reutilizado del mapping de silver)
BRONZE_SCHEMA = BET_PLACED_SUMMARY_MAPPING

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejecución

# COMMAND ----------

# ==========================================
# EJECUCIÓN
# ==========================================

arguments = {
    "API_ENDPOINT": API_ENDPOINT,
    "API_PARAMS_JSON": json.dumps(api_params),
    "DST_CATALOG": DST_CATALOG,
    "DST_SCHEMA": DST_SCHEMA,
    "DST_TABLE": DST_TABLE,
    "SCHEMA_CHECKPOINT": "config", 
    "PERIOD_TYPE": PERIOD_TYPE,
    "MODE": MODE,
    "DATE_INI": DATE_INI,
    "DATE_FIN": DATE_FIN,

    "PARAM_NAME_DATE_START": PARAM_NAME_DATE_START,
    "PARAM_NAME_DATE_END": PARAM_NAME_DATE_END,
    "PARAM_NAME_TIME_START": PARAM_NAME_TIME_START,
    "PARAM_NAME_TIME_END": PARAM_NAME_TIME_END,
    "INCREMENTAL_FIELD": INCREMENTAL_FIELD,
    "LST_KEY": json.dumps(LST_KEY),
    # Schema tipado para bronze
    "APPLY_SCHEMA": "true",
    "BRONZE_SCHEMA_JSON": json.dumps([(b, t) for b, s, t in BRONZE_SCHEMA]),
    # Credenciales de la API
    "API_URL": URL,
    "API_USERNAME": USR,
    "API_PASSWORD": PSW
}

print(f"Lanzando ingesta para: {API_ENDPOINT}")
dbutils.notebook.run("../main_api_ingestion", 0, arguments)
print("Fin")

# COMMAND ----------


