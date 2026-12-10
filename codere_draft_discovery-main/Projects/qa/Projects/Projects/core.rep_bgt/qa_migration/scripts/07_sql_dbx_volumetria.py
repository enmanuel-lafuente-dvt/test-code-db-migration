# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — SQL Server + Silver QA∪PR por tabla (foto cercana en el tiempo)
#
# Por cada tabla (mismo orden que build_sql_volumetria_queries):
#   1) Volumetría SQL Server → append {dominio}_all_sqlserver_volumetria.csv
#   2) Volumetría Silver unificado → append {dominio}_all_silver_volumetria.csv
#   3) Delay (sin pausa entre 1 y 2)
#
# Mismos CSV que 01 y 02 para reutilizar 03_html_report.py.
# Checkpoint propio: {dominio}_all_07_checkpoint.json — estados por cat_key:
#   · (ausente)     = pendiente
#   · "sql_done"    = SQL ya escrito; falta DBX (reanudar aquí)
#   · "done"        = par completo
#
# No mezclar sin reset con una corrida a medias de 01: vacía el checkpoint 07
# pero el CSV SQL podría duplicarse. Usar reset=Si al cambiar de flujo.

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("delay_segundos", "300", "Delay tras par SQL+DBX (segundos)")
dbutils.widgets.dropdown("reset", "No", ["No", "Si"], "Borrar ambos CSV + checkpoint 07")

DOMINIO    = dbutils.widgets.get("dominio").lower().strip()
END_DATE   = "2026-04-01"
DELAY_SEG  = int(dbutils.widgets.get("delay_segundos"))
RESET      = dbutils.widgets.get("reset") == "Si"
BASE_PATH  = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"

OUTPUT_SQL    = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_volumetria.csv"
OUTPUT_SILVER = f"{BASE_PATH}/{DOMINIO}_all_silver_volumetria.csv"
CHECKPOINT_07 = f"{BASE_PATH}/{DOMINIO}_all_07_checkpoint.json"

# COMMAND ----------
# MAGIC %run ./00_all_shared

import json
import os
import time

import pandas as pd

os.makedirs(BASE_PATH, exist_ok=True)

if RESET:
    for p in [OUTPUT_SQL, OUTPUT_SILVER, CHECKPOINT_07]:
        if os.path.exists(p):
            os.remove(p)
            print(f"  [RESET] Eliminado: {p}")
    states = {}
else:
    if os.path.exists(CHECKPOINT_07):
        raw = json.load(open(CHECKPOINT_07, encoding="utf-8"))
        states = raw.get("states", raw) if isinstance(raw, dict) else {}
        if not isinstance(states, dict):
            states = {}
    else:
        states = {}

    if states:
        n_done = sum(1 for v in states.values() if v == "done")
        n_sql = sum(1 for v in states.values() if v == "sql_done")
        print(f"  [RESUME] checkpoint 07: {n_done} done, {n_sql} sql_done (pendiente DBX)")

TABLE_SQL    = build_sql_volumetria_queries(DOMINIO, END_DATE)
TABLE_SILVER = build_silver_unified_volumetria_queries(DOMINIO, END_DATE)
silver_by_key = {ck: sql for ck, _svc, _tbl, sql in TABLE_SILVER}

missing = [ck for ck, _, _, _ in TABLE_SQL if ck not in silver_by_key]
if missing:
    raise RuntimeError(f"Catálogo desalineado: sin query Silver para {missing[:5]}...")

extra = set(silver_by_key) - {ck for ck, _, _, _ in TABLE_SQL}
if extra:
    raise RuntimeError(f"Catálogo desalineado: sobran claves Silver {list(extra)[:5]}...")


def _save_ckp():
    with open(CHECKPOINT_07, "w", encoding="utf-8") as f:
        json.dump({"version": 1, "states": states}, f, indent=2)


def _append_csv(path: str, df: pd.DataFrame) -> None:
    write_header = not os.path.exists(path)
    df.to_csv(path, mode="a", header=write_header, index=False, encoding="utf-8-sig")


def _normalize_ymd(df: pd.DataFrame) -> None:
    for col in ["año", "mes", "dia"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")


total = len(TABLE_SQL)
print(f"{'='*60}")
print(f"  Suite ALL — 07 SQL + DBX intercalado por tabla")
print(f"  Dominio     : {DOMINIO.upper()}")
print(f"  Fecha corte : < {END_DATE}")
print(f"  Tablas      : {total}")
print(f"  Delay       : {DELAY_SEG}s tras cada par (SQL+DBX)")
print(f"  CSV SQL     : {OUTPUT_SQL}")
print(f"  CSV Silver  : {OUTPUT_SILVER}")
print(f"  Checkpoint  : {CHECKPOINT_07}")
print(f"{'='*60}")

hechas = 0
errores = 0
skipped = 0

for idx, (cat_key, servicio, tabla, sql_jdbc) in enumerate(TABLE_SQL, start=1):
    st = states.get(cat_key)

    if st == "done":
        print(f"  [{idx:02d}/{total}] [SKIP] {cat_key} (done)")
        skipped += 1
        continue

    # ─── SQL Server ─────────────────────────────────────────────────────
    if st != "sql_done":
        print(f"  [{idx:02d}/{total}] [SQL] {cat_key} ...", end=" ", flush=True)
        try:
            df_sql = query_jdbc(DOMINIO, servicio, sql_jdbc)
            df_sql.insert(0, "dominio", DOMINIO)
            df_sql.insert(1, "servicio", servicio)
            _normalize_ymd(df_sql)
            _append_csv(OUTPUT_SQL, df_sql)
            states[cat_key] = "sql_done"
            _save_ckp()
            print(f"OK ({len(df_sql)} filas)")
        except Exception as e:
            errores += 1
            print(f"ERROR → {e}")
            if idx < total and DELAY_SEG > 0:
                print(f"         Esperando {DELAY_SEG}s ...", flush=True)
                time.sleep(DELAY_SEG)
            continue

    # ─── Databricks (sin delay respecto al SQL) ──────────────────────────
    sql_spark = silver_by_key[cat_key]
    print(f"         [DBX] {cat_key} ...", end=" ", flush=True)
    try:
        df_s = spark.sql(sql_spark.strip()).toPandas()
        df_s.insert(0, "dominio", DOMINIO)
        df_s.insert(1, "servicio", servicio)
        _normalize_ymd(df_s)
        _append_csv(OUTPUT_SILVER, df_s)
        states[cat_key] = "done"
        _save_ckp()
        print(f"OK ({len(df_s)} filas)")
        hechas += 1
    except Exception as e:
        errores += 1
        print(f"ERROR → {e}")
        # queda sql_done para reanudar solo DBX

    if idx < total and DELAY_SEG > 0:
        print(f"         Esperando {DELAY_SEG}s ...", flush=True)
        time.sleep(DELAY_SEG)

n_done = sum(1 for v in states.values() if v == "done")
print(f"{'='*60}")
print(f"  Pares completados (done) : {n_done}/{total}")
print(f"  Completados esta corrida : {hechas}")
print(f"  Saltados (ya done)       : {skipped}")
print(f"  Errores                  : {errores}")
print(f"  CSV SQL                  : {OUTPUT_SQL}")
print(f"  CSV Silver               : {OUTPUT_SILVER}")
print(f"{'='*60}")

if not os.path.exists(OUTPUT_SQL):
    print("  [AVISO] Aún no existe CSV SQL (ninguna tabla SQL completada).")
if not os.path.exists(OUTPUT_SILVER):
    print("  [AVISO] Aún no existe CSV Silver — 03_html_report necesita ambos cuando termines.")

if os.path.exists(OUTPUT_SQL):
    display(pd.read_csv(OUTPUT_SQL, encoding="utf-8-sig"))
if os.path.exists(OUTPUT_SILVER):
    display(pd.read_csv(OUTPUT_SILVER, encoding="utf-8-sig"))
