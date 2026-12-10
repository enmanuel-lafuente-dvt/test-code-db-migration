# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Suite ALL: hash fila a fila SQL Server vs Silver QA∪PR ─
#
# Origen: JDBC Spark (por defecto) o Lakehouse Federation solo si sql_from no tiene JOIN
# (tabla física única → catálogo federado `fed_catalog`.`{dominio}_{servicio}`.`{tabla}`).
#
# Salidas bajo RUN_DIR: manifest.json, CHECKPOINT.json, summary.csv, column_diffs.csv,
# examples.jsonl, README.md

from __future__ import annotations

import json
import os
import time
import traceback
from datetime import datetime, timezone

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("run_id", "auto", "ID carpeta (auto = timestamp) o mismo ID para reanudar")
dbutils.widgets.dropdown("reset", "No", ["No", "Si"], "Borrar checkpoint de esta corrida")
dbutils.widgets.text("volumetrics_csv", "", "Ruta CSV volumetría ALL SQL (vacío = default bajo BASE_PATH)")
dbutils.widgets.text("threshold_rows", "10000000", "Umbral: por encima ventana LARGE")
dbutils.widgets.text("win_small_lo", "2025-01-01", "Ventana SMALL: inicio inclusive (fecha)")
dbutils.widgets.text("win_small_hi", "2026-01-01", "Ventana SMALL: fin EXclusivo")
dbutils.widgets.text("win_large_lo", "2026-01-01", "Ventana LARGE: inicio inclusive")
dbutils.widgets.text("win_large_hi", "2026-02-01", "Ventana LARGE: fin EXclusivo")
dbutils.widgets.text("seed", "42", "Seed xxhash64 para sample_fraction opcional")
dbutils.widgets.text("sample_fraction", "1.0", "1.0 = sin muestreo; 0.05 = ~5% tras ventana")
dbutils.widgets.text("excluded_cols", "process_date", "Columnas excluidas del hash (coma)")
dbutils.widgets.text("output_base", "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT", "Carpeta base")
dbutils.widgets.dropdown("verbosity", "normal", ["quiet", "normal", "verbose"], "Detalle de prints")
dbutils.widgets.text("delay_segundos", "60", "Pausa entre tablas (SQL Server)")
dbutils.widgets.dropdown("use_federation", "No", ["No", "Si"], "Origen vía federación si no hay JOIN")
dbutils.widgets.text("fed_catalog", "", "Catálogo UC federado (ej. sqlserver_bgt_victoria)")

DOMINIO = dbutils.widgets.get("dominio").lower().strip()
RUN_ID_IN = dbutils.widgets.get("run_id").strip()
RESET = dbutils.widgets.get("reset") == "Si"
VOL_CSV = dbutils.widgets.get("volumetrics_csv").strip()
THRESHOLD = int(dbutils.widgets.get("threshold_rows").replace("_", "").replace(",", ""))
WIN_SMALL_LO = dbutils.widgets.get("win_small_lo").strip()
WIN_SMALL_HI = dbutils.widgets.get("win_small_hi").strip()
WIN_LARGE_LO = dbutils.widgets.get("win_large_lo").strip()
WIN_LARGE_HI = dbutils.widgets.get("win_large_hi").strip()
SEED = int(dbutils.widgets.get("seed"))
SAMPLE_FRAC = float(dbutils.widgets.get("sample_fraction").replace(",", "."))
EXCLUDED_RAW = dbutils.widgets.get("excluded_cols").strip()
BASE_PATH = dbutils.widgets.get("output_base").strip()
VERBOSITY = dbutils.widgets.get("verbosity").strip()
DELAY_SEG = int(dbutils.widgets.get("delay_segundos"))
USE_FED = dbutils.widgets.get("use_federation") == "Si"
FED_CATALOG = dbutils.widgets.get("fed_catalog").strip()

if SAMPLE_FRAC <= 0 or SAMPLE_FRAC > 1.0:
    raise ValueError("sample_fraction debe estar en (0, 1]")

# COMMAND ----------
# MAGIC %run ./00_all_shared

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# ─── logging ────────────────────────────────────────────────────────────────


def _vlevel(verb: str) -> int:
    return {"quiet": 0, "normal": 1, "verbose": 2}.get(verb, 1)


def log(verb: str, need: str, msg: str) -> None:
    if _vlevel(verb) >= _vlevel(need):
        print(msg, flush=True)


# ─── paths ───────────────────────────────────────────────────────────────────

os.makedirs(BASE_PATH, exist_ok=True)

if RUN_ID_IN.lower() == "auto" or not RUN_ID_IN:
    RUN_ID = f"{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{DOMINIO}"
else:
    RUN_ID = RUN_ID_IN

RUN_DIR = os.path.join(BASE_PATH, "hash_compare_runs", RUN_ID)
os.makedirs(RUN_DIR, exist_ok=True)

MANIFEST_PATH = os.path.join(RUN_DIR, "manifest.json")
CKP_PATH = os.path.join(RUN_DIR, "CHECKPOINT.json")
SUMMARY_CSV = os.path.join(RUN_DIR, "summary.csv")
COL_DIFF_CSV = os.path.join(RUN_DIR, "column_diffs.csv")
EXAMPLES_JSONL = os.path.join(RUN_DIR, "examples.jsonl")
README_PATH = os.path.join(RUN_DIR, "README.md")

if not VOL_CSV:
    VOL_CSV = os.path.join(BASE_PATH, f"{DOMINIO}_all_sqlserver_volumetria.csv")

EXCLUDED_LOWER = {
    x.strip().lower()
    for x in EXCLUDED_RAW.split(",")
    if x.strip()
} | {"_prio", "_rn"}

# ─── volumetría → total por tabla ─────────────────────────────────────────────

if not os.path.isfile(VOL_CSV):
    raise FileNotFoundError(
        f"No existe volumetrics_csv: {VOL_CSV}\n"
        f"Genera antes all/01_sqlserver_volumetria.py o indica ruta explícita."
    )

_vol_df = pd.read_csv(VOL_CSV, encoding="utf-8-sig")
_vol_df["servicio"] = _vol_df["servicio"].astype(str).str.lower()
_vol_df["tabla"] = _vol_df["tabla"].astype(str)
_totals = (
    _vol_df.groupby(["servicio", "tabla"], as_index=False)["NumeroRegistro"]
    .sum()
    .rename(columns={"NumeroRegistro": "total_rows"})
)


def lookup_total_rows(servicio: str, tabla: str) -> int:
    hit = _totals[
        (_totals["servicio"] == servicio.lower())
        & (_totals["tabla"].str.lower() == tabla.lower())
    ]
    if hit.empty:
        return 0
    return int(hit["total_rows"].iloc[0])


# ─── checkpoint ───────────────────────────────────────────────────────────────

if RESET and os.path.isfile(CKP_PATH):
    os.remove(CKP_PATH)
    log(VERBOSITY, "normal", f"[RUN] [RESET] Eliminado checkpoint: {CKP_PATH}")

_done: set[str] = set()
if os.path.isfile(CKP_PATH):
    _done = set(json.load(open(CKP_PATH, encoding="utf-8")))
    log(VERBOSITY, "normal", f"[RUN] [RESUME] {len(_done)} tabla(s) en checkpoint → se saltarán.")


def save_ckp():
    with open(CKP_PATH, "w", encoding="utf-8") as f:
        json.dump(sorted(_done), f, indent=2)


# ─── helpers DataFrame ────────────────────────────────────────────────────────


def df_lower_columns(df: DataFrame) -> DataFrame:
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower())
    return df


def resolve_pk_column(cols: list[str], pk_sql_name: str) -> str:
    pk_l = pk_sql_name.lower()
    for c in cols:
        if c.lower() == pk_l:
            return c.lower()
    for c in cols:
        if c.lower().split(".")[-1] == pk_l.split(".")[-1]:
            return c.lower()
    raise ValueError(f"No se encontró columna PK '{pk_sql_name}' en {cols[:25]}...")


def read_sql_server_rows(
    dominio: str,
    servicio: str,
    tabla: str,
    cfg: dict,
    win_lo: str | None,
    win_hi: str | None,
) -> DataFrame:
    if USE_FED and FED_CATALOG:
        if sql_from_has_join(cfg):
            raise RuntimeError(
                f"{servicio}.{tabla}: sql_from tiene JOIN → no usar federación de tabla única. "
                "use_federation=No o crea una vista en SQL Server."
            )
        fq = f"`{FED_CATALOG}`.`{dominio}_{servicio}`.`{tabla.lower()}`"
        parts = []
        if cfg["has_date"]:
            colf = cfg["date_field"]
            if win_lo:
                parts.append(f"`{colf}` >= '{win_lo}'")
            if win_hi:
                parts.append(f"`{colf}` < '{win_hi}'")
        wsql = (" WHERE " + " AND ".join(parts)) if parts else ""
        q = f"SELECT * FROM {fq}{wsql}"
        log(VERBOSITY, "verbose", f"[FED] SQL:\n{q[:1200]}{'...' if len(q)>1200 else ''}")
        return spark.sql(q)
    sql_jdbc = build_sql_full_row_jdbc_query(cfg, win_lo, win_hi)
    log(VERBOSITY, "verbose", f"[JDBC] SQL (recorte):\n{sql_jdbc[:1200]}{'...' if len(sql_jdbc)>1200 else ''}")
    return query_jdbc_spark(dominio, servicio, sql_jdbc)


def apply_sample(df: DataFrame, pk_col: str, seed: int, frac: float) -> DataFrame:
    if frac >= 1.0:
        return df
    mod = 1_000_000
    thr = max(1, min(mod - 1, int(frac * mod)))
    h = F.xxhash64(F.col(pk_col).cast(StringType()), F.lit(seed))
    return df.filter((h % F.lit(mod)) < F.lit(thr))


def hash_cols_expr(sorted_cols: list[str]):
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in sorted_cols]
    return F.sha2(F.concat_ws("|", *parts), 256)


def pick_window(cfg: dict, servicio: str, tabla: str) -> tuple[str | None, str | None, str]:
    """Devuelve (lo, hi_exclusive, etiqueta descriptiva)."""
    t = lookup_total_rows(servicio, tabla)
    if cfg["has_date"]:
        if t <= THRESHOLD:
            return WIN_SMALL_LO, WIN_SMALL_HI, f"SMALL(total={t}<={THRESHOLD}):[{WIN_SMALL_LO},{WIN_SMALL_HI})"
        return WIN_LARGE_LO, WIN_LARGE_HI, f"LARGE(total={t}>{THRESHOLD}):[{WIN_LARGE_LO},{WIN_LARGE_HI})"
    if t <= THRESHOLD:
        return None, None, f"NO_DATE_SMALL(total={t}<={THRESHOLD}):sin filtro fecha"
    return None, None, f"NO_DATE_LARGE(total={t}>{THRESHOLD}):sin filtro fecha (scan completo)"


def write_manifest_start():
    m = {
        "run_id": RUN_ID,
        "dominio": DOMINIO,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "volumetrics_csv": VOL_CSV,
        "threshold_rows": THRESHOLD,
        "windows": {
            "small": [WIN_SMALL_LO, WIN_SMALL_HI],
            "large": [WIN_LARGE_LO, WIN_LARGE_HI],
        },
        "seed": SEED,
        "sample_fraction": SAMPLE_FRAC,
        "excluded_cols": sorted(EXCLUDED_LOWER),
        "verbosity": VERBOSITY,
        "use_federation": USE_FED,
        "fed_catalog": FED_CATALOG or None,
        "delay_segundos": DELAY_SEG,
    }
    with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
        json.dump(m, f, indent=2, ensure_ascii=False)
    log(VERBOSITY, "normal", f"[RUN] Manifest inicial → {MANIFEST_PATH}")


def append_summary_row(row: dict):
    df = pd.DataFrame([row])
    h = not os.path.isfile(SUMMARY_CSV)
    df.to_csv(SUMMARY_CSV, mode="a", header=h, index=False, encoding="utf-8-sig")


def append_col_diff_rows(rows: list[dict]):
    if not rows:
        return
    df = pd.DataFrame(rows)
    h = not os.path.isfile(COL_DIFF_CSV)
    df.to_csv(COL_DIFF_CSV, mode="a", header=h, index=False, encoding="utf-8-sig")


def append_examples(lines: list[dict]):
    if not lines:
        return
    with open(EXAMPLES_JSONL, "a", encoding="utf-8") as f:
        for o in lines:
            f.write(json.dumps(o, ensure_ascii=False, default=str) + "\n")


def column_diff_and_examples(
    mism: DataFrame,
    pk_col: str,
    hash_cols: list[str],
    cat_key: str,
    max_examples: int,
    approx: bool,
    n_mismatch_known: int,
) -> tuple[list[dict], list[dict]]:
    """Devuelve (filas para column_diffs.csv, objetos para jsonl)."""
    diff_rows: list[dict] = []
    ex_objs: list[dict] = []

    if n_mismatch_known == 0:
        return diff_rows, ex_objs

    # Muestra pequeña en driver para ejemplos y conteo por columna aproximado si hace falta
    sample_n = 300 if approx else min(5000, max(200, max_examples * 30))
    rows = mism.limit(sample_n).collect()
    if not rows:
        return diff_rows, ex_objs

    from collections import Counter

    col_hits = Counter()
    for r in rows:
        rd = r.asDict(recursive=True)
        spk = rd.get(pk_col)
        for c in hash_cols:
            sv, dv = rd.get(f"s_{c}"), rd.get(f"d_{c}")
            if sv != dv:
                col_hits[c] += 1

    n_m = n_mismatch_known

    for c, cnt_sample in col_hits.most_common():
        ex_s, ex_d, ex_pk = None, None, None
        for r in rows:
            rd = r.asDict(recursive=True)
            if rd.get(f"s_{c}") != rd.get(f"d_{c}"):
                ex_pk = rd.get(pk_col)
                ex_s, ex_d = rd.get(f"s_{c}"), rd.get(f"d_{c}")
                break
        diff_rows.append(
            {
                "cat_key": cat_key,
                "columna": c,
                "filas_muestra_con_diff": cnt_sample,
                "muestra_size": len(rows),
                "approx_stats": approx,
                "n_mismatch_total": n_m if n_m is not None else "",
                "ejemplo_pk": ex_pk,
                "ejemplo_sql": str(ex_s)[:500] if ex_s is not None else "",
                "ejemplo_silver": str(ex_d)[:500] if ex_d is not None else "",
            }
        )

    # JSONL ejemplos fila completas (subset columnas que difieren)
    for r in rows[:max_examples]:
        rd = r.asDict(recursive=True)
        dif_cols = [
            c
            for c in hash_cols
            if rd.get(f"s_{c}") != rd.get(f"d_{c}")
        ]
        if not dif_cols:
            continue
        ex_objs.append(
            {
                "cat_key": cat_key,
                "pk": rd.get(pk_col),
                "columnas_distintas": dif_cols,
                "valores": {
                    c: {"sql": str(rd.get(f"s_{c}"))[:400], "silver": str(rd.get(f"d_{c}"))[:400]}
                    for c in dif_cols[:20]
                },
            }
        )

    return diff_rows, ex_objs


def finalize_readme():
    lines = [
        f"# Hash compare run `{RUN_ID}`",
        "",
        f"- **Dominio:** {DOMINIO}",
        f"- **CSV volumetría:** `{VOL_CSV}`",
        f"- **Umbral LARGE/SMALL:** {THRESHOLD}",
        f"- **Ventana SMALL:** [{WIN_SMALL_LO}, {WIN_SMALL_HI})",
        f"- **Ventana LARGE:** [{WIN_LARGE_LO}, {WIN_LARGE_HI})",
        f"- **sample_fraction / seed:** {SAMPLE_FRAC} / {SEED}",
        f"- **Origen:** {'Federación ' + FED_CATALOG if USE_FED and FED_CATALOG else 'JDBC Spark'}",
        "",
        "## Ficheros",
        "",
        "| Fichero | Contenido |",
        "|---------|-----------|",
        "| `manifest.json` | Parámetros y metadatos |",
        "| `CHECKPOINT.json` | Tablas completadas |",
        "| `summary.csv` | Una fila por tabla: estado, conteos, ventana |",
        "| `column_diffs.csv` | Diferencias por columna (sobre muestra si approx) |",
        "| `examples.jsonl` | Ejemplos de filas con columnas distintas |",
        "",
        "## Estados",
        "",
        "- **OK** — 0 filas con hash distinto (tras muestreo opcional).",
        "- **NO_OK** — al menos una fila con hash distinto.",
        "- **ERROR** — excepción al leer o comparar.",
        "- **SKIP** — ya en checkpoint.",
        "",
        "## Resumen rápido (summary.csv)",
        "",
    ]
    if os.path.isfile(SUMMARY_CSV):
        sdf = pd.read_csv(SUMMARY_CSV, encoding="utf-8-sig")
        lines.append("```")
        lines.append(sdf.to_string(index=False))
        lines.append("```")
    else:
        lines.append("_Sin filas aún._")

    with open(README_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print(f"[RUN] README → {README_PATH}", flush=True)


# ─── inicio ───────────────────────────────────────────────────────────────────

write_manifest_start()

CATALOG = get_catalog(DOMINIO)
TABLE_LIST = list(CATALOG.items())
total_tables = len(TABLE_LIST)

log(
    VERBOSITY,
    "normal",
    f"\n{'='*72}\n"
    f"  ALL — row hash compare | dominio={DOMINIO.upper()} | run={RUN_ID}\n"
    f"  RUN_DIR={RUN_DIR}\n"
    f"  Tablas catálogo: {total_tables} | threshold={THRESHOLD} | sample={SAMPLE_FRAC}\n"
    f"{'='*72}\n",
)

# COMMAND ----------
# ─── CELDA 2 — BUCLE PRINCIPAL ────────────────────────────────────────────────

_idx = 0
_errors = 0
_ok = 0
_no_ok = 0

for cat_key, cfg in TABLE_LIST:
    _idx += 1
    servicio, tabla = cat_key.split(".", 1)

    if cat_key in _done:
        log(VERBOSITY, "normal", f"[TABLE] [{_idx:02d}/{total_tables}] [SKIP] {cat_key} (checkpoint)")
        continue

    win_lo, win_hi, win_label = pick_window(cfg, servicio, tabla)
    t0 = time.perf_counter()

    log(
        VERBOSITY,
        "normal",
        f"\n{'─'*72}\n[TABLE] === {cat_key} ({_idx}/{total_tables}) ===\n"
        f"[TABLE] Clasificación ventana: {win_label}",
    )

    summary_row = {
        "cat_key": cat_key,
        "servicio": servicio,
        "tabla": tabla,
        "ventana": win_label,
        "estado": "ERROR",
        "n_src": "",
        "n_silver": "",
        "n_inner": "",
        "n_mismatch_hash": "",
        "n_only_src": "",
        "n_only_silver": "",
        "duracion_s": "",
        "error": "",
    }

    try:
        # --- lectura origen ---
        log(VERBOSITY, "normal", f"[FED/JDBC] Leyendo SQL Server / federación…")
        df_s = read_sql_server_rows(DOMINIO, servicio, tabla, cfg, win_lo, win_hi)
        df_s = df_lower_columns(df_s)

        # --- lectura Silver unificado ---
        slv_sql = build_silver_unified_full_rows_sql(DOMINIO, cfg, win_lo, win_hi)
        log(VERBOSITY, "verbose", f"[SILV] SQL (recorte):\n{slv_sql[:1600]}{'...' if len(slv_sql)>1600 else ''}")
        df_d = spark.sql(slv_sql)
        df_d = df_lower_columns(df_d)

        # quitar metadatos dedup en destino
        for drop_c in ("_prio", "_rn"):
            if drop_c in df_d.columns:
                df_d = df_d.drop(drop_c)

        pk = resolve_pk_column(df_s.columns, cfg["pk"])
        if pk not in df_d.columns:
            # Silver puede exponer el mismo nombre sin calificar
            pk = resolve_pk_column(df_d.columns, cfg["pk"])

        n_src = df_s.count()
        n_slv = df_d.count()
        log(VERBOSITY, "normal", f"[COUNT] Filas origen={n_src} | Silver(dedup)={n_slv}")

        df_s = apply_sample(df_s, pk, SEED, SAMPLE_FRAC)
        df_d = apply_sample(df_d, pk, SEED, SAMPLE_FRAC)
        if SAMPLE_FRAC < 1.0:
            n_src_s = df_s.count()
            n_slv_s = df_d.count()
            log(VERBOSITY, "normal", f"[COUNT] Tras sample_fraction={SAMPLE_FRAC}: origen={n_src_s} silver={n_slv_s}")

        common = sorted(
            set(df_s.columns) & set(df_d.columns) - EXCLUDED_LOWER - {pk}
        )
        hash_cols = [c for c in common if c not in ("_prio", "_rn")]
        log(
            VERBOSITY,
            "normal",
            f"[HASH] Columnas en intersección (excl. PK/audit): {len(hash_cols)} → {hash_cols[:12]}{'…' if len(hash_cols)>12 else ''}",
        )
        if not hash_cols:
            raise RuntimeError("No hay columnas comunes para hashear tras exclusiones.")

        if VERBOSITY == "verbose":
            only_s = set(df_s.columns) - set(df_d.columns)
            only_d = set(df_d.columns) - set(df_s.columns)
            if only_s:
                log(VERBOSITY, "verbose", f"[HASH] Solo en origen: {sorted(only_s)[:30]}")
            if only_d:
                log(VERBOSITY, "verbose", f"[HASH] Solo en Silver: {sorted(only_d)[:30]}")

        h_expr = hash_cols_expr(hash_cols)
        df_s = df_s.withColumn("_h_src", h_expr)
        df_d = df_d.withColumn("_h_dst", h_expr)

        # prefijos para join sin colisiones (después del hash)
        for c in list(df_s.columns):
            if c in (pk, "_h_src"):
                continue
            df_s = df_s.withColumnRenamed(c, f"s_{c}")
        for c in list(df_d.columns):
            if c in (pk, "_h_dst"):
                continue
            df_d = df_d.withColumnRenamed(c, f"d_{c}")

        full = df_s.join(df_d, pk, "outer")
        only_src = full.filter(F.col("_h_dst").isNull() & F.col("_h_src").isNotNull())
        only_dst = full.filter(F.col("_h_src").isNull() & F.col("_h_dst").isNotNull())
        matched = full.filter(F.col("_h_src").isNotNull() & F.col("_h_dst").isNotNull())

        n_only_s = only_src.count()
        n_only_d = only_dst.count()
        n_inner = matched.count()
        log(
            VERBOSITY,
            "normal",
            f"[COUNT] PK solo origen={n_only_s} | solo Silver={n_only_d} | emparejadas={n_inner}",
        )

        mism = matched.filter(
            (F.col("_h_src") != F.col("_h_dst"))
            | F.col("_h_src").isNull()
            | F.col("_h_dst").isNull()
        )
        n_mismatch = mism.count()
        log(VERBOSITY, "normal", f"[DIFF] Filas emparejadas con hash distinto: {n_mismatch}")

        if n_mismatch > 0 and VERBOSITY != "quiet":
            peek = mism.select(pk, "_h_src", "_h_dst").limit(3).collect()
            for i, row in enumerate(peek, 1):
                log(
                    VERBOSITY,
                    "normal",
                    f"[EX] mismatch #{i} pk={row[pk]} | h_src={row['_h_src']!s} | h_dst={row['_h_dst']!s}",
                )

        approx = n_mismatch > 50_000
        if approx:
            log(
                VERBOSITY,
                "normal",
                f"[DIFF] n_mismatch>50k → estadísticas por columna sobre MUESTRA (approx_stats=true).",
            )

        cd_rows, ex_rows = column_diff_and_examples(
            mism,
            pk,
            hash_cols,
            cat_key,
            max_examples=8,
            approx=approx,
            n_mismatch_known=n_mismatch,
        )
        append_col_diff_rows(cd_rows)
        append_examples(ex_rows)

        if n_mismatch == 0 and n_only_s == 0 and n_only_d == 0:
            estado = "OK"
            _ok += 1
        elif n_mismatch == 0 and (n_only_s > 0 or n_only_d > 0):
            estado = "NO_OK"
            _no_ok += 1
        elif n_mismatch > 0:
            estado = "NO_OK"
            _no_ok += 1
        else:
            estado = "OK"
            _ok += 1

        summary_row.update(
            {
                "estado": estado,
                "n_src": n_src,
                "n_silver": n_slv,
                "n_inner": n_inner,
                "n_mismatch_hash": n_mismatch,
                "n_only_src": n_only_s,
                "n_only_silver": n_only_d,
                "duracion_s": round(time.perf_counter() - t0, 2),
                "error": "",
            }
        )
        log(VERBOSITY, "normal", f"[TABLE] → **{estado}** en {summary_row['duracion_s']}s")

    except Exception as e:
        _errors += 1
        summary_row["error"] = str(e)[:2000]
        summary_row["duracion_s"] = round(time.perf_counter() - t0, 2)
        log(VERBOSITY, "normal", f"[ERR] {cat_key} → {e}")
        log(VERBOSITY, "verbose", traceback.format_exc())

    append_summary_row(summary_row)
    if summary_row["estado"] != "ERROR":
        _done.add(cat_key)
    save_ckp()

    if _idx < total_tables and DELAY_SEG > 0:
        log(VERBOSITY, "verbose", f"[RUN] Esperando {DELAY_SEG}s…")
        time.sleep(DELAY_SEG)

# ─── manifest final + README ─────────────────────────────────────────────────

_manifest = json.load(open(MANIFEST_PATH, encoding="utf-8"))
_manifest["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
_manifest["counts"] = {"ok": _ok, "no_ok": _no_ok, "errors": _errors, "tables": total_tables}
with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
    json.dump(_manifest, f, indent=2, ensure_ascii=False)

finalize_readme()

print(
    f"\n{'='*72}\n"
    f"  FIN — OK={_ok} NO_OK={_no_ok} ERRORS={_errors}\n"
    f"  RUN_DIR={RUN_DIR}\n"
    f"{'='*72}"
)

if os.path.isfile(SUMMARY_CSV):
    display(pd.read_csv(SUMMARY_CSV, encoding="utf-8-sig"))
