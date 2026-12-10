# Databricks notebook source
# MAGIC %md
# MAGIC ## Orquestador de Migraciones ONE-TIME
# MAGIC
# MAGIC Ejecuta secuencialmente todos los notebooks de migracion LHF -> Databricks.
# MAGIC Si un notebook falla, captura el error y continua con el siguiente.
# MAGIC
# MAGIC **Parametros:**
# MAGIC - `SKIP_NOTEBOOKS`: Lista de numeros de orden a saltar (ej: "1,2,3" o "1-5" o "1,3-5")
# MAGIC - `TIMEOUT_MINUTES`: Timeout por notebook en minutos (default: 60)
# MAGIC - `RUN_ONLY`: Si se especifica, solo ejecuta estos ordenes (ej: "1,2,3" o "1-5" o vacio = todos)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

import time
from datetime import datetime
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

dbutils.widgets.text("SKIP_NOTEBOOKS", "", "Notebooks to skip (comma-separated)")
dbutils.widgets.text("TIMEOUT_MINUTES", "60", "Timeout in minutes")
dbutils.widgets.text("RUN_ONLY", "", "Only run these notebooks (comma-separated)")

# COMMAND ----------

SKIP_NOTEBOOKS = dbutils.widgets.get("SKIP_NOTEBOOKS") or ""
TIMEOUT_MINUTES = int(dbutils.widgets.get("TIMEOUT_MINUTES") or "60")
RUN_ONLY = dbutils.widgets.get("RUN_ONLY") or ""

TIMEOUT_SECONDS = TIMEOUT_MINUTES * 60

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/migration"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START ORCHESTRATOR ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lista de notebooks de migracion (orden de ejecucion)
# MAGIC
# MAGIC **Nota:** `migration_11_withdraw_method.py` NO se incluye porque ya existe (es el notebook de referencia).

# COMMAND ----------

MIGRATION_NOTEBOOKS = [
    {"order": 1,  "path": "migration_01_geography",              "src": "dimensiones.geografia",            "dst": "dim_geography",              "schema": "sportbook"},
    {"order": 2,  "path": "migration_02_license",                "src": "dimensiones.partner",              "dst": "dim_license",                "schema": "sportbook"},
    {"order": 3,  "path": "migration_03_hall",                   "src": "dimensiones.sala",                 "dst": "dim_hall",                   "schema": "sportbook"},
    {"order": 4,  "path": "migration_04_systems",                "src": "dimensiones.sistema",              "dst": "dim_systems",                "schema": "sportbook"},
    {"order": 5,  "path": "migration_05_terminals",              "src": "dimensiones.terminal",             "dst": "dim_terminals",              "schema": "sportbook"},
    {"order": 6,  "path": "migration_06_customer",               "src": "dimensiones.Contacto",             "dst": "dim_customer",               "schema": "online"},
    {"order": 7,  "path": "migration_09_managers_online",        "src": "dimensiones.gestoronline",           "dst": "dim_managers_online",        "schema": "online"},
    {"order": 9,  "path": "migration_10_casino_games",           "src": "dimensiones.juegosslots",          "dst": "dim_casino_games",           "schema": "online"},
    {"order": 10, "path": "migration_12_deposit_method",         "src": "dimensiones.MedioDeposito",        "dst": "dim_deposit_method",         "schema": "online"},
    {"order": 11, "path": "migration_13_bet_feed",               "src": "dimensiones.Producto",             "dst": "dim_bet_feed",               "schema": "online"},
    {"order": 12, "path": "migration_14_payment_provider",       "src": "dimensiones.ProveedorDinero",      "dst": "dim_payment_provider",       "schema": "online"},
    {"order": 13, "path": "migration_15_casino_game_providers",  "src": "dimensiones.ProveedorSlots",       "dst": "dim_casino_game_providers",  "schema": "online"},
    {"order": 14, "path": "migration_16_partnership",            "src": "dimensiones.sociedad",             "dst": "dim_partnership",            "schema": "sportbook"},
    {"order": 15, "path": "migration_17_thirdparties",           "src": "dimensiones.socio",                "dst": "dim_thirdparties",           "schema": "sportbook"},
    {"order": 16, "path": "migration_18_nodes",                  "src": "dimensiones.nodos",                "dst": "dim_nodes",                  "schema": "sportbook"},
    {"order": 17, "path": "migration_19_transaction_status",     "src": "dimensiones.estadocobrodeposito",  "dst": "dim_transaction_status",     "schema": "statics"},
    {"order": 18, "path": "migration_20_online_device",          "src": "dimensiones.dispositivoonline",    "dst": "dim_online_device",          "schema": "statics"},
    {"order": 20, "path": "migration_22_promotion",              "src": "dimensiones.promocion",            "dst": "dim_promotion",              "schema": "sportbook"},
    {"order": 21, "path": "migration_24_customercard",           "src": "dimensiones.tarjeta",              "dst": "dim_customercard",           "schema": "sportbook"},
    {"order": 22, "path": "migration_26_segment_traders_hall",   "src": "stg.segmentostraderssalas",        "dst": "segment_traders_hall",       "schema": "sportbook"},
    {"order": 25, "path": "migration_27_games",                  "src": "dimensiones.games",                "dst": "dim_games",                  "schema": "sportbook"},
    {"order": 26, "path": "migration_28_group_market",           "src": "dimensiones.grupomercado",         "dst": "dim_group_market",           "schema": "sportbook"},
    {"order": 27, "path": "migration_29_results",                "src": "dimensiones.resultados",           "dst": "dim_results",                "schema": "sportbook"},
    {"order": 28, "path": "migration_30_league",                 "src": "dimensiones.ligas",                "dst": "dim_league",                 "schema": "sportbook"},
    {"order": 29, "path": "migration_31_sports",                 "src": "dimensiones.deportes",             "dst": "dim_sports",                 "schema": "sportbook"},
    {"order": 30, "path": "migration_32_sports_event",           "src": "dimensiones.deportes_eventos",     "dst": "dim_sports_event",           "schema": "sportbook"},
    {"order": 31, "path": "migration_33_events_results",         "src": "dimensiones.eventos_resultados",   "dst": "dim_events_results",         "schema": "sportbook"},
    {"order": 32, "path": "migration_34_events",                 "src": "dimensiones.eventos",              "dst": "dim_events",                 "schema": "sportbook"},
    {"order": 33, "path": "migration_35_country",                "src": "dimensiones.paises",               "dst": "dim_country",                "schema": "sportbook"},
    {"order": 34, "path": "migration_37_group_country",          "src": "dimensiones.grupospais",           "dst": "dim_group_country",          "schema": "sportbook"},
]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parsear SKIP_NOTEBOOKS y RUN_ONLY

# COMMAND ----------

def parse_range(param_str):
    """
    Parsea una cadena como '1,2,3' o '1-5' o '1,3-5' a un set de enteros.
    Ejemplos:
      '1,2,3'    -> {1, 2, 3}
      '1-5'      -> {1, 2, 3, 4, 5}
      '1,3-5,8'  -> {1, 3, 4, 5, 8}
    """
    result = set()
    if not param_str or not param_str.strip():
        return result
    for part in param_str.split(","):
        part = part.strip()
        if "-" in part:
            start, end = part.split("-", 1)
            result.update(range(int(start), int(end) + 1))
        else:
            result.add(int(part))
    return result

skip_orders = parse_range(SKIP_NOTEBOOKS)
run_only_orders = parse_range(RUN_ONLY)

# Filtrar notebooks
notebooks_to_run = []
for nb in MIGRATION_NOTEBOOKS:
    if run_only_orders and nb["order"] not in run_only_orders:
        continue
    if nb["order"] in skip_orders:
        log.info(f"SKIPPED: [{nb['order']}] {nb['path']} (en SKIP_NOTEBOOKS)")
        continue
    notebooks_to_run.append(nb)

log.info(f"Notebooks a ejecutar: {len(notebooks_to_run)} de {len(MIGRATION_NOTEBOOKS)}")
log.info(f"SKIP_NOTEBOOKS: {sorted(skip_orders) if skip_orders else 'ninguno'}")
log.info(f"RUN_ONLY: {sorted(run_only_orders) if run_only_orders else 'todos'}")
log.info(f"TIMEOUT por notebook: {TIMEOUT_MINUTES} minutos ({TIMEOUT_SECONDS} segundos)")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ejecutar migraciones secuencialmente

# COMMAND ----------

results = []
overall_start_time = time.time()
overall_start_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

log.info(f"\n{'='*70}")
log.info(f"ORCHESTRATOR START - {overall_start_str}")
log.info(f"Total notebooks to run: {len(notebooks_to_run)}")
log.info(f"{'='*70}\n")

for i, nb in enumerate(notebooks_to_run, 1):
    log.info(f"[{i}/{len(notebooks_to_run)}] ORDER {nb['order']}: {nb['src']} -> {nb['dst']} ({nb['schema']})")
    log.info(f"  Notebook: {nb['path']}")
    
    start_time = time.time()
    start_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    try:
        result = dbutils.notebook.run(
            # f"dim_migration/{nb['path']}",
            f"{nb['path']}",
            timeout_seconds=TIMEOUT_SECONDS,
            arguments={}
        )
        
        duration = time.time() - start_time
        end_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        results.append({
            "order": nb["order"],
            "notebook": nb["path"],
            "src": nb["src"],
            "dst": nb["dst"],
            "schema": nb["schema"],
            "status": "SUCCESS",
            "start_time": start_str,
            "end_time": end_str,
            "duration_seconds": round(duration, 1),
            "error_message": None
        })
        
        log.info(f"  Status: SUCCESS ({duration:.1f}s)\n")
        
    except Exception as e:
        duration = time.time() - start_time
        end_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        error_msg = str(e)
        
        results.append({
            "order": nb["order"],
            "notebook": nb["path"],
            "src": nb["src"],
            "dst": nb["dst"],
            "schema": nb["schema"],
            "status": "FAILED",
            "start_time": start_str,
            "end_time": end_str,
            "duration_seconds": round(duration, 1),
            "error_message": error_msg
        })
        
        log.warning(f"  Status: FAILED ({duration:.1f}s)")
        log.warning(f"  Error: {error_msg[:500]}")
        log.info(f"  Continuando con el siguiente notebook...\n")

overall_duration = time.time() - overall_start_time
overall_end_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

log.info(f"{'='*70}")
log.info(f"ORCHESTRATOR END - {overall_end_str}")
log.info(f"Total duration: {overall_duration:.1f}s ({overall_duration/60:.1f} min)")
log.info(f"{'='*70}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reporte Resumen

# COMMAND ----------

success_count = sum(1 for r in results if r["status"] == "SUCCESS")
failed_count = sum(1 for r in results if r["status"] == "FAILED")
skipped_count = len(MIGRATION_NOTEBOOKS) - len(notebooks_to_run)

log.info(f"\n{'='*70}")
log.info("MIGRATION ORCHESTRATOR - SUMMARY REPORT")
log.info(f"{'='*70}")
log.info(f"Date:               {overall_start_str}")
log.info(f"Total notebooks:    {len(MIGRATION_NOTEBOOKS)}")
log.info(f"Executed:           {len(notebooks_to_run)}")
log.info(f"Skipped:            {skipped_count}")
log.info(f"SUCCESS:            {success_count}")
log.info(f"FAILED:             {failed_count}")
log.info(f"Total duration:     {overall_duration:.1f}s ({overall_duration/60:.1f} min)")
log.info(f"{'='*70}")

log.info(f"\nRESULTS BY NOTEBOOK:")
log.info(f"{'-'*70}")
for r in results:
    status_icon = "OK " if r["status"] == "SUCCESS" else "FAIL"
    log.info(f"  [{status_icon}] {r['order']:2d}. {r['notebook']:<45s} {r['duration_seconds']:7.1f}s  {r['schema']}")
log.info(f"{'-'*70}")

log.info(f"\nNOTE: migration_11_withdraw_method.py was NOT executed (already exists as reference).")

if skip_orders:
    log.info(f"\nSKIPPED ORDERS: {sorted(skip_orders)}")
if run_only_orders:
    log.info(f"\nRUN_ONLY ORDERS: {sorted(run_only_orders)}")

if failed_count > 0:
    log.info(f"\n{'='*70}")
    log.info("FAILED NOTEBOOKS - DETAIL")
    log.info(f"{'='*70}")
    for r in results:
        if r["status"] == "FAILED":
            log.info(f"\n  Order:    {r['order']}")
            log.info(f"  Notebook: {r['notebook']}")
            log.info(f"  Source:   {r['src']}")
            log.info(f"  Target:   {r['dst']}.{r['schema']}")
            log.info(f"  Error:    {r['error_message'][:300]}")
    log.info(f"{'='*70}")

log.info(f"\n## ORCHESTRATION COMPLETED ##")
log.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista de resultados

# COMMAND ----------

display(spark.createDataFrame(results))
