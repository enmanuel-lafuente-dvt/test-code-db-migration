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
# MAGIC # Ingesta: SearchBonuses (Started)
# MAGIC Configuración para la carga de bonos iniciados.

# COMMAND ----------

# ==========================================
# CONFIGURACIÓN DEL REPORTE
# ==========================================

API_ENDPOINT = "SearchBonuses"
DST_TABLE = "bonus" # Shared table
DST_SCHEMA = "genbet_api"
DST_CATALOG = f"{CATALOG_PREFIX}bronze_playtech"

PERIOD_TYPE = "daily"

api_params = {
    "is_test_cust": "",
    "ccy_displayed": "C",
    "format": "csv",
    "date_op_started_triggers": "between"
}

# Parametros específicos de este "sabor" de Bonus
PARAM_NAME_DATE_START = "date_d1_started_triggers"
PARAM_NAME_DATE_END = "date_d2_started_triggers"

INCREMENTAL_FIELD = "date_started"
LST_KEY = ["bonus_id"]

# Schema tipado para la tabla bronze (reutilizado del mapping de silver)
BRONZE_SCHEMA = BONUS_STARTED_MAPPING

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

print(f"Lanzando ingesta para: {API_ENDPOINT} (Started)")
dbutils.notebook.run("../main_api_ingestion", 0, arguments)
print("Fin")

# COMMAND ----------


