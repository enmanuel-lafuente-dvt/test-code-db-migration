# Databricks notebook source
# MAGIC %md
# MAGIC # Siebel — Silver (genérico)
# MAGIC
# MAGIC Wrapper único para la carga Silver de **todas las tablas Siebel**.
# MAGIC Delega la lógica ETL en `silver_generic_etl`.
# MAGIC
# MAGIC La fuente siempre es la tabla equivalente en Bronze.
# MAGIC El prefijo del catálogo Bronze se resuelve automáticamente desde la variable de entorno `ENV` del cluster.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parámetros

# COMMAND ----------

TABLES = [
    "cx_asset_audit",
    "maestroSalas01",
    "s_asset",
    "s_asset_audit",
    "s_asset_x",
    "s_org_ext",
    "s_org_ext_x",
    "s_prod_int",
    "s_prod_int_x",
    "s_srv_req",
]

dbutils.widgets.text("job_id", "manual")
dbutils.widgets.text("job_run_id", "manual")
dbutils.widgets.text("task_run_id", "manual")
dbutils.widgets.dropdown("TABLE_NAME", "s_asset", TABLES)
dbutils.widgets.dropdown("PAIS", "PAN", ["PAN", "ESP", "ARG"])
dbutils.widgets.dropdown("WRITE_MODE", "incremental", ["incremental", "full", "reprocess"])
dbutils.widgets.text("REPROCESS_CONDITION", "")

job_id              = dbutils.widgets.get("job_id")
job_run_id          = dbutils.widgets.get("job_run_id")
task_run_id         = dbutils.widgets.get("task_run_id")
TABLE_NAME          = dbutils.widgets.get("TABLE_NAME")
PAIS                = dbutils.widgets.get("PAIS").upper()
WRITE_MODE          = dbutils.widgets.get("WRITE_MODE")
REPROCESS_CONDITION = dbutils.widgets.get("REPROCESS_CONDITION")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuración de tablas

# COMMAND ----------

import os
import json

# Prefijo de entorno del cluster → prefijo del catálogo
_ENV_PREFIX = {"dev": "dv", "qa": "qa", "prod": "pr"}
env_prefix = _ENV_PREFIX.get(os.getenv("ENV", "dev"), "dv")

# Schema por país (mismo en Bronze y Silver)
SCHEMA_BY_PAIS = {
    "PAN": "framework_pan",
    "ESP": "psieapesp",
    "ARG": "psieaparg",
}

# Configuración por tabla.
# Convención: PK = ROW_ID, checkpoint = LAST_UPD timestamp.
# Solo se declaran las excepciones.
TABLE_CONFIGS = {
    "maestroSalas01": {
        "primary_keys":    None,
        "checkpoint_key":  None,
        "checkpoint_type": None,
    },
}

DEFAULT_CONFIG = {
    "primary_keys":    "ROW_ID",
    "checkpoint_key":  "LAST_UPD",
    "checkpoint_type": "timestamp",
}

table_cfg       = {**DEFAULT_CONFIG, **TABLE_CONFIGS.get(TABLE_NAME, {})}
primary_keys    = table_cfg.get("primary_keys")
checkpoint_key  = table_cfg.get("checkpoint_key")
checkpoint_type = table_cfg.get("checkpoint_type")

schema = SCHEMA_BY_PAIS[PAIS]

# Fuente: tabla Bronze con prefijo de entorno resuelto desde el cluster
source = {
    "source": {
        "type":         "catalog",
        "catalog_name": f"{env_prefix}_bronze_siebel",
        "schema_name":  schema,
        "table_name":   TABLE_NAME,
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Construcción de parámetros

# COMMAND ----------

params = {
    "job_id":                   job_id,
    "job_run_id":               job_run_id,
    "task_run_id":              task_run_id,
    "layer":                    "silver",
    "write_mode":               WRITE_MODE,
    "source":                   json.dumps(source),
    "base_target_catalog_name": "silver_siebel",
    "target_schema_name":       schema,
    "target_table_name":        TABLE_NAME,
    "primary_keys":             primary_keys or "",
}

if checkpoint_key:
    params["checkpoint_key"]  = checkpoint_key
    params["checkpoint_type"] = checkpoint_type

if REPROCESS_CONDITION:
    params["reprocess_condition"] = REPROCESS_CONDITION

print(f"Tabla:    {TABLE_NAME}")
print(f"País:     {PAIS}")
print(f"Modo:     {WRITE_MODE}")
print(f"Origen:   {env_prefix}_bronze_siebel.{schema}.{TABLE_NAME}")
print(f"Destino:  silver_siebel.{schema}.{TABLE_NAME}  →  resuelto como {env_prefix}_silver_siebel")
print(f"PK:       {primary_keys}")
print(f"Checkpoint: {checkpoint_key} ({checkpoint_type})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejecución

# COMMAND ----------

dbutils.notebook.run("../../../silver_generic_etl", timeout_seconds=3600, arguments=params)
