# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIGURACIÓN — Suite ALL (SQL Server vs Silver QA∪PR) ────────
# Salidas bajo el workspace QA - BGT (CSV + checkpoint).

dbutils.widgets.text(    "dominio",        "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text(    "delay_segundos", "300",      "Delay entre queries (segundos)")
dbutils.widgets.dropdown("reset",          "No",       ["No", "Si"], "Empezar desde cero")

DOMINIO    = dbutils.widgets.get("dominio").lower().strip()
END_DATE   = "2026-04-01"
DELAY_SEG  = int(dbutils.widgets.get("delay_segundos"))
RESET      = dbutils.widgets.get("reset") == "Si"
BASE_PATH  = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"

# COMMAND ----------
# ─── CELDA 2 — SHARED ────────────────────────────────────────────────────────
# MAGIC %run ./00_all_shared

import os, json, time
import pandas as pd

os.makedirs(BASE_PATH, exist_ok=True)

OUTPUT_PATH     = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_volumetria.csv"
CHECKPOINT_PATH = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_checkpoint.json"

if RESET:
    for p in [OUTPUT_PATH, CHECKPOINT_PATH]:
        if os.path.exists(p):
            os.remove(p)
            print(f"  [RESET] Eliminado: {p}")
    completadas = set()
else:
    completadas = set(json.load(open(CHECKPOINT_PATH))) if os.path.exists(CHECKPOINT_PATH) else set()
    if completadas:
        print(f"  [RESUME] {len(completadas)} tabla(s) ya completadas → se saltarán.")

def _save_ckp():
    with open(CHECKPOINT_PATH, "w") as f:
        json.dump(list(completadas), f, indent=2)

TABLE_QUERIES = build_sql_volumetria_queries(DOMINIO, END_DATE)

print(f"{'='*60}")
print(f"  Suite ALL — SQL Server volumetría")
print(f"  Dominio    : {DOMINIO.upper()}")
print(f"  Fecha corte: < {END_DATE}")
print(f"  Tablas     : {len(TABLE_QUERIES)}")
print(f"  Completadas: {len(completadas)}")
print(f"  Delay      : {DELAY_SEG}s")
print(f"  Ruta       : {BASE_PATH}")
print(f"{'='*60}")

# COMMAND ----------
# ─── CELDA 3 — EJECUCIÓN ────────────────────────────────────────────────────

total   = len(TABLE_QUERIES)
hechas  = 0
errores = 0

for idx, (cat_key, servicio, tabla, sql) in enumerate(TABLE_QUERIES, start=1):

    if cat_key in completadas:
        print(f"  [{idx:02d}/{total}] [SKIP] {cat_key}")
        continue

    print(f"  [{idx:02d}/{total}] Consultando {cat_key} ...", end=" ", flush=True)
    try:
        df = query_jdbc(DOMINIO, servicio, sql)
        df.insert(0, "dominio",  DOMINIO)
        df.insert(1, "servicio", servicio)

        for col in ["año", "mes", "dia"]:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

        write_header = not os.path.exists(OUTPUT_PATH)
        df.to_csv(OUTPUT_PATH, mode="a", header=write_header, index=False, encoding="utf-8-sig")

        completadas.add(cat_key)
        _save_ckp()

        hechas += 1
        print(f"OK  ({len(df)} filas)")

    except Exception as e:
        errores += 1
        print(f"ERROR → {e}")

    finally:
        if idx < total and DELAY_SEG > 0:
            print(f"         Esperando {DELAY_SEG}s ...", flush=True)
            time.sleep(DELAY_SEG)

print(f"{'='*60}")
print(f"  Completadas esta ejecución : {hechas}")
print(f"  Errores                    : {errores}")
print(f"  Pendientes                 : {total - len(completadas)}")
print(f"  CSV  : {OUTPUT_PATH}")
print(f"  CKP  : {CHECKPOINT_PATH}")
print(f"{'='*60}")

if os.path.exists(OUTPUT_PATH):
    display(pd.read_csv(OUTPUT_PATH, encoding="utf-8-sig"))
