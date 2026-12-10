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
# MAGIC # Ingesta: CustRateChange
# MAGIC Configuración para la carga de cambios de tasa de cliente.

# COMMAND ----------

# ==========================================
# CONFIGURACIÓN DEL REPORTE
# ==========================================

API_ENDPOINT = "CustRateChange"
DST_TABLE = "custratechange"
DST_SCHEMA = "genbet_api"
DST_CATALOG = f"{CATALOG_PREFIX}bronze_playtech"

PERIOD_TYPE = "daily"

api_params = {
    "cust_id": "",
    "casino_name": "",
    "cust_segment_id": "",
    "cust_group_id": "",
    "date_op": "between"
}

PARAM_NAME_DATE_START = "date_d1"
PARAM_NAME_DATE_END = "date_d2"

INCREMENTAL_FIELD = "last_updated"
LST_KEY = ["username", "rating_type", "cust_segment_name"]

# Schema tipado para la tabla bronze (reutilizado del mapping de silver)
BRONZE_SCHEMA = CUST_RATE_CHANGE_MAPPING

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

print(f"Lanzando ingesta para: {API_ENDPOINT}")
dbutils.notebook.run("../main_api_ingestion", 0, arguments)
print("Fin")

# COMMAND ----------


