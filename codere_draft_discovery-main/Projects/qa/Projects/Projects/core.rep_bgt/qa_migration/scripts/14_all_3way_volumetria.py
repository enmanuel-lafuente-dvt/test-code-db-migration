# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Volumetría 3-way (SQL Server + Silver QA + Silver PRD)
#
# Para cada tabla del catálogo ALL, lanza en foto cercana en el tiempo:
#   1) Volumetría SQL Server     → append {dominio}_3way_sqlserver_volumetria.csv
#   2) Volumetría Silver QA      → append {dominio}_3way_qa_silver_volumetria.csv
#   3) Volumetría Silver PRD     → append {dominio}_3way_prd_silver_volumetria.csv
#   4) Delay tras el trío (para no saturar SQL Server origen)
#
# A diferencia de la suite ALL estándar (Silver unificado QA∪PRD), aquí los tres
# conteos son INDEPENDIENTES. Esto permite comparar visualmente QA vs PRD vs
# Origen en el informe HTML 15_all_3way_html_report.py.
#
# Ventana temporal: [fecha_inicio, fecha_fin) — semicerrada, igual que la suite.
# Tablas sin fecha → escaneo completo (un conteo total).
#
# Checkpoint: {dominio}_3way_checkpoint.json. Estados por cat_key:
#   · (ausente)   = pendiente
#   · "sql_done"  = SQL escrito; faltan QA y PRD
#   · "qa_done"   = SQL + QA escritos; falta PRD
#   · "done"      = trío completo
#
# Reanudable: si cae a mitad (Madrid ~12h), relanzar con reset=No.

dbutils.widgets.text("dominio", "madrid", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("fecha_inicio", "2026-01-01", "Fecha inicio (inclusive, YYYY-MM-DD)")
dbutils.widgets.text("fecha_fin",    "2026-04-01", "Fecha fin (exclusive, YYYY-MM-DD)")
dbutils.widgets.text("delay_segundos", "300", "Delay tras trío SQL+QA+PRD (segundos)")
dbutils.widgets.dropdown("reset", "No", ["No", "Si"], "Borrar CSVs + checkpoint 3-way")
dbutils.widgets.text("base_path", "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT", "Ruta base de salida (Workspace)")

DOMINIO      = dbutils.widgets.get("dominio").lower().strip()
FECHA_INI    = dbutils.widgets.get("fecha_inicio").strip()
FECHA_FIN    = dbutils.widgets.get("fecha_fin").strip()
DELAY_SEG    = int(dbutils.widgets.get("delay_segundos"))
RESET        = dbutils.widgets.get("reset") == "Si"
BASE_PATH    = dbutils.widgets.get("base_path").strip()

if not (FECHA_INI and FECHA_FIN):
    raise ValueError("fecha_inicio y fecha_fin son obligatorias (formato YYYY-MM-DD).")
if FECHA_INI >= FECHA_FIN:
    raise ValueError(f"fecha_inicio ({FECHA_INI}) debe ser anterior a fecha_fin ({FECHA_FIN}).")

OUTPUT_SQL    = f"{BASE_PATH}/{DOMINIO}_3way_sqlserver_volumetria.csv"
OUTPUT_QA     = f"{BASE_PATH}/{DOMINIO}_3way_qa_silver_volumetria.csv"
OUTPUT_PRD    = f"{BASE_PATH}/{DOMINIO}_3way_prd_silver_volumetria.csv"
CHECKPOINT_3W = f"{BASE_PATH}/{DOMINIO}_3way_checkpoint.json"

# COMMAND ----------
# MAGIC %run ./00_all_shared

# COMMAND ----------

import json
import os
import time

import pandas as pd

os.makedirs(BASE_PATH, exist_ok=True)

if RESET:
    for p in [OUTPUT_SQL, OUTPUT_QA, OUTPUT_PRD, CHECKPOINT_3W]:
        if os.path.exists(p):
            os.remove(p)
            print(f"  [RESET] Eliminado: {p}")
    states = {}
else:
    if os.path.exists(CHECKPOINT_3W):
        raw = json.load(open(CHECKPOINT_3W, encoding="utf-8"))
        states = raw.get("states", raw) if isinstance(raw, dict) else {}
        if not isinstance(states, dict):
            states = {}
    else:
        states = {}

    if states:
        n_done    = sum(1 for v in states.values() if v == "done")
        n_qa      = sum(1 for v in states.values() if v == "qa_done")
        n_sql     = sum(1 for v in states.values() if v == "sql_done")
        print(f"  [RESUME] checkpoint 3-way: {n_done} done | {n_qa} qa_done | {n_sql} sql_done")

# COMMAND ----------
# ─── CELDA 2 — BUILDERS (rango [fecha_ini, fecha_fin)) ──────────────────────

def build_sql_3way_queries(dominio: str, fecha_ini: str, fecha_fin: str) -> list:
    catalog = get_catalog(dominio)
    out = []
    for cat_key, cfg in catalog.items():
        servicio, tabla = cat_key.split(".", 1)
        PA, PK = cfg["pk_alias"], cfg["pk"]
        if cfg["has_date"]:
            DA, DF = cfg["date_alias"], cfg["date_field"]
            q = f"""
                SELECT '{tabla}'               AS tabla,
                       YEAR({DA}.{DF})         AS año,
                       MONTH({DA}.{DF})        AS mes,
                       DAY({DA}.{DF})          AS dia,
                       COUNT_BIG({PA}.{PK})    AS NumeroRegistro
                FROM {cfg['sql_from']}
                WHERE {DA}.{DF} >= '{fecha_ini}' AND {DA}.{DF} < '{fecha_fin}'
                GROUP BY YEAR({DA}.{DF}), MONTH({DA}.{DF}), DAY({DA}.{DF})
            """
        else:
            extra_where = cfg.get("override_where", "")
            where_clause = f"WHERE {extra_where}" if extra_where else ""
            q = f"""
                SELECT '{tabla}'      AS tabla,
                       NULL           AS año,
                       NULL           AS mes,
                       NULL           AS dia,
                       COUNT_BIG(1)   AS NumeroRegistro
                FROM {cfg['sql_from']}
                {where_clause}
            """
        out.append((cat_key, servicio, tabla, q))
    return out


def build_silver_single_queries(dominio: str, fecha_ini: str, fecha_fin: str, env: str) -> list:
    """
    Volumetría Silver de UN SOLO entorno (env = 'qa' | 'prd') — sin UNION ni dedup.
    Las queries usan directamente qa_silver_bgt_* o pr_silver_bgt_*.
    """
    if env not in ("qa", "prd"):
        raise ValueError(f"env debe ser 'qa' o 'prd', no '{env}'")
    catalog = get_catalog(dominio)
    out = []
    for cat_key, cfg in catalog.items():
        servicio, tabla = cat_key.split(".", 1)
        PA, PK = cfg["pk_alias"], cfg["pk"]
        silver_from = cfg["silver_from"] if env == "qa" else silver_from_pr(dominio, cfg["silver_from"])
        if cfg["has_date"]:
            DA, DF = cfg["date_alias"], cfg["date_field"]
            q = f"""
                SELECT '{tabla}'           AS tabla,
                       YEAR({DA}.{DF})     AS `año`,
                       MONTH({DA}.{DF})    AS mes,
                       DAY({DA}.{DF})      AS dia,
                       COUNT({PA}.{PK})    AS NumeroRegistro
                FROM {silver_from}
                WHERE {DA}.{DF} >= '{fecha_ini}' AND {DA}.{DF} < '{fecha_fin}'
                GROUP BY YEAR({DA}.{DF}), MONTH({DA}.{DF}), DAY({DA}.{DF})
            """
        else:
            extra_where = cfg.get("override_where", "")
            where_clause = f"WHERE {extra_where}" if extra_where else ""
            q = f"""
                SELECT '{tabla}' AS tabla,
                       NULL      AS `año`,
                       NULL      AS mes,
                       NULL      AS dia,
                       COUNT(1)  AS NumeroRegistro
                FROM {silver_from}
                {where_clause}
            """
        out.append((cat_key, servicio, tabla, q))
    return out


TABLE_SQL = build_sql_3way_queries(DOMINIO, FECHA_INI, FECHA_FIN)
TABLE_QA  = build_silver_single_queries(DOMINIO, FECHA_INI, FECHA_FIN, env="qa")
TABLE_PRD = build_silver_single_queries(DOMINIO, FECHA_INI, FECHA_FIN, env="prd")

qa_by_key  = {ck: sql for ck, _s, _t, sql in TABLE_QA}
prd_by_key = {ck: sql for ck, _s, _t, sql in TABLE_PRD}

missing_qa  = [ck for ck, _, _, _ in TABLE_SQL if ck not in qa_by_key]
missing_prd = [ck for ck, _, _, _ in TABLE_SQL if ck not in prd_by_key]
if missing_qa or missing_prd:
    raise RuntimeError(
        f"Catálogo desalineado. missing_qa={missing_qa[:5]} missing_prd={missing_prd[:5]}"
    )

# COMMAND ----------
# ─── CELDA 3 — HELPERS (CSV append + checkpoint) ────────────────────────────

def _save_ckp():
    with open(CHECKPOINT_3W, "w", encoding="utf-8") as f:
        json.dump({"version": 1, "states": states}, f, indent=2)


def _append_csv(path: str, df: pd.DataFrame) -> None:
    write_header = not os.path.exists(path)
    df.to_csv(path, mode="a", header=write_header, index=False, encoding="utf-8-sig")


def _normalize_ymd(df: pd.DataFrame) -> None:
    for col in ["año", "mes", "dia"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")


# COMMAND ----------
# ─── CELDA 4 — EJECUCIÓN PRINCIPAL ──────────────────────────────────────────

total = len(TABLE_SQL)
print(f"{'='*64}")
print(f"  Suite ALL — 14 Volumetría 3-way (SQL + QA Silver + PRD Silver)")
print(f"  Dominio     : {DOMINIO.upper()}")
print(f"  Ventana     : [{FECHA_INI}, {FECHA_FIN})")
print(f"  Tablas      : {total}")
print(f"  Delay       : {DELAY_SEG}s tras cada trío")
print(f"  CSV SQL     : {OUTPUT_SQL}")
print(f"  CSV QA      : {OUTPUT_QA}")
print(f"  CSV PRD     : {OUTPUT_PRD}")
print(f"  Checkpoint  : {CHECKPOINT_3W}")
print(f"{'='*64}")

hechas   = 0
errores  = 0
skipped  = 0

for idx, (cat_key, servicio, tabla, sql_jdbc) in enumerate(TABLE_SQL, start=1):
    st = states.get(cat_key)

    if st == "done":
        print(f"  [{idx:02d}/{total}] [SKIP] {cat_key} (done)")
        skipped += 1
        continue

    # ─── 1) SQL Server ─────────────────────────────────────────────────
    if st not in ("sql_done", "qa_done"):
        print(f"  [{idx:02d}/{total}] [SQL] {cat_key} ...", end=" ", flush=True)
        try:
            df_sql = query_jdbc(DOMINIO, servicio, sql_jdbc)
            df_sql.insert(0, "dominio", DOMINIO)
            df_sql.insert(1, "servicio", servicio)
            _normalize_ymd(df_sql)
            if df_sql.empty:
                # Tabla sin datos en el rango → placeholder para que aparezca en el HTML
                df_sql = pd.DataFrame({
                    "dominio":        [DOMINIO],
                    "servicio":       [servicio],
                    "tabla":          [tabla],
                    "año":            pd.array([pd.NA], dtype="Int64"),
                    "mes":            pd.array([pd.NA], dtype="Int64"),
                    "dia":            pd.array([pd.NA], dtype="Int64"),
                    "NumeroRegistro": [0],
                })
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

    # ─── 2) Silver QA (sin delay tras SQL) ─────────────────────────────
    if states.get(cat_key) != "qa_done":
        sql_qa = qa_by_key[cat_key]
        print(f"         [QA ] {cat_key} ...", end=" ", flush=True)
        try:
            df_qa = spark.sql(sql_qa.strip()).toPandas()
            df_qa.insert(0, "dominio", DOMINIO)
            df_qa.insert(1, "servicio", servicio)
            _normalize_ymd(df_qa)
            _append_csv(OUTPUT_QA, df_qa)
            states[cat_key] = "qa_done"
            _save_ckp()
            print(f"OK ({len(df_qa)} filas)")
        except Exception as e:
            errores += 1
            print(f"ERROR → {e}")
            if idx < total and DELAY_SEG > 0:
                print(f"         Esperando {DELAY_SEG}s ...", flush=True)
                time.sleep(DELAY_SEG)
            continue

    # ─── 3) Silver PRD (sin delay tras QA) ─────────────────────────────
    sql_prd = prd_by_key[cat_key]
    print(f"         [PRD] {cat_key} ...", end=" ", flush=True)
    try:
        df_prd = spark.sql(sql_prd.strip()).toPandas()
        df_prd.insert(0, "dominio", DOMINIO)
        df_prd.insert(1, "servicio", servicio)
        _normalize_ymd(df_prd)
        _append_csv(OUTPUT_PRD, df_prd)
        states[cat_key] = "done"
        _save_ckp()
        print(f"OK ({len(df_prd)} filas)")
        hechas += 1
    except Exception as e:
        errores += 1
        print(f"ERROR → {e}")
        # se queda en qa_done → reanudará solo PRD

    if idx < total and DELAY_SEG > 0:
        print(f"         Esperando {DELAY_SEG}s ...", flush=True)
        time.sleep(DELAY_SEG)

n_done = sum(1 for v in states.values() if v == "done")
print(f"{'='*64}")
print(f"  Tríos completados (done)  : {n_done}/{total}")
print(f"  Completados esta corrida  : {hechas}")
print(f"  Saltados (ya done)        : {skipped}")
print(f"  Errores                   : {errores}")
print(f"{'='*64}")

for p, label in [(OUTPUT_SQL, "SQL"), (OUTPUT_QA, "QA Silver"), (OUTPUT_PRD, "PRD Silver")]:
    if os.path.exists(p):
        print(f"  [OK ] CSV {label:11s} → {p}")
    else:
        print(f"  [!!!] CSV {label:11s} no existe aún: {p}")

if os.path.exists(OUTPUT_SQL):
    display(pd.read_csv(OUTPUT_SQL, encoding="utf-8-sig"))
if os.path.exists(OUTPUT_QA):
    display(pd.read_csv(OUTPUT_QA, encoding="utf-8-sig"))
if os.path.exists(OUTPUT_PRD):
    display(pd.read_csv(OUTPUT_PRD, encoding="utf-8-sig"))
