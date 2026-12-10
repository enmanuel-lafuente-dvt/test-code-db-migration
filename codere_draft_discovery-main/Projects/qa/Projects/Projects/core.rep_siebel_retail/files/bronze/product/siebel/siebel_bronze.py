# Databricks notebook source
# MAGIC %md
# MAGIC # Siebel — Bronze (genérico)
# MAGIC
# MAGIC Wrapper único para la carga Bronze de **todas las tablas Siebel**.
# MAGIC Delega la lógica ETL en `bronze_generic_etl`.
# MAGIC
# MAGIC Configura la tabla en el widget `TABLE_NAME` y este notebook
# MAGIC construye automáticamente los parámetros correctos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parámetros

# COMMAND ----------

TABLES = [
    "cx_asset_audit",
    "maestroSalas01",
    "s_addr_per",
    "s_asset",
    "s_asset_audit",
    "s_asset_x",
    "s_contact",
    "s_contact_x",
    "s_lst_of_val",
    "s_org_ext",
    "s_org_ext_x",
    "s_prod_int",
    "s_prod_int_x",
    "s_srv_req",
    "s_user",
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
# MAGIC
# MAGIC Patrón por defecto Siebel: `ROW_ID` como PK, `LAST_UPD` como checkpoint timestamp.
# MAGIC Las excepciones se declaran explícitamente en `TABLE_CONFIGS`.

# COMMAND ----------

import json

# Configuración por país
SOURCE_CATALOG = {
    "PAN": "dv_lhf_siebel_pan_psieappan",
    "ESP": "pr_lhf_siebel_esp",
    "ARG": "pr_lhf_siebel_arg",
}

TARGET_SCHEMA = {
    "PAN": "framework_pan",
    "ESP": "psieapesp",
    "ARG": "psieaparg",
}

# Configuración por tabla.
# Convención por defecto: source_table = TABLE_NAME.upper(), PK = ROW_ID, checkpoint = LAST_UPD timestamp
# Solo se declaran las excepciones.
TABLE_CONFIGS = {
    "cx_asset_audit": {
        "source_table": "CX_ASSET_AUDIT",
    },
    "s_asset_audit": {
        "source_table": "CX_ASSET_AUDIT",
    },
    "maestroSalas01": {
        "source_table":   "MaestroSalas01",
        "primary_keys":   None,
        "checkpoint_key": None,
        "checkpoint_type": None,
    },
}

DEFAULT_CONFIG = {
    "primary_keys":    "ROW_ID",
    "checkpoint_key":  "LAST_UPD",
    "checkpoint_type": "timestamp",
}

# Resolver configuración final de la tabla seleccionada
table_cfg = {**DEFAULT_CONFIG, **TABLE_CONFIGS.get(TABLE_NAME, {})}
source_table    = table_cfg.get("source_table", TABLE_NAME.upper())
primary_keys    = table_cfg.get("primary_keys")
checkpoint_key  = table_cfg.get("checkpoint_key")
checkpoint_type = table_cfg.get("checkpoint_type")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Construcción de parámetros

# COMMAND ----------

source = {
    "source": {
        "type":         "catalog",
        "catalog_name": SOURCE_CATALOG[PAIS],
        "schema_name":  "dbo",
        "table_name":   source_table,
    }
}

params = {
    "job_id":                   job_id,
    "job_run_id":               job_run_id,
    "task_run_id":              task_run_id,
    "layer":                    "bronze",
    "write_mode":               WRITE_MODE,
    "source":                   json.dumps(source),
    "base_target_catalog_name": "bronze_siebel",
    "target_schema_name":       TARGET_SCHEMA[PAIS],
    "target_table_name":        TABLE_NAME,
    "primary_keys":             primary_keys or "",
}

if checkpoint_key:
    params["checkpoint_key"]  = checkpoint_key
    params["checkpoint_type"] = checkpoint_type

if REPROCESS_CONDITION:
    params["reprocess_condition"] = REPROCESS_CONDITION

print(f"Tabla:   {TABLE_NAME}")
print(f"País:    {PAIS}")
print(f"Modo:    {WRITE_MODE}")
print(f"Origen:  {SOURCE_CATALOG[PAIS]}.dbo.{source_table}")
print(f"Destino: bronze_siebel.{TARGET_SCHEMA[PAIS]}.{TABLE_NAME}")
print(f"PK:      {primary_keys}")
print(f"Checkpoint: {checkpoint_key} ({checkpoint_type})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejecución

# COMMAND ----------

dbutils.notebook.run("../../../bronze_generic_etl", timeout_seconds=3600, arguments=params)
