# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Informe HTML: muestras de PK en discrepancias (por día)
#
# Lee los mismos CSV que 03_html_report, aplica el mismo merge y exclusión del
# último día calendario por tabla. Para cada fila (servicio, tabla, año, mes, día)
# con discrepancia (PARCIAL/FALLO), ejecuta anti-joins en Spark:
#   · hasta N IDs en SQL y no en Silver QA∪PR (dedup)
#   · hasta N IDs en Silver y no en SQL
#
# Tablas sin fecha: un bloque global si hay discrepancia en la fila "sin día".

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("max_ids", "10", "Máx. ejemplos por lado y por día (origen / destino)")
dbutils.widgets.text("delay_segundos", "2", "Pausa entre cada análisis PK (SQL Server)")

DOMINIO    = dbutils.widgets.get("dominio").lower().strip()
BASE_PATH  = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
END_DATE   = "2026-04-01"
END_DATE_LABEL = "2026-04-01"
MAX_IDS    = max(1, int(dbutils.widgets.get("max_ids")))
DELAY_SEC  = max(0, int(dbutils.widgets.get("delay_segundos")))

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import os
import time
from datetime import datetime

import pandas as pd
from pyspark.sql import functions as F

sql_path    = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_volumetria.csv"
silver_path = f"{BASE_PATH}/{DOMINIO}_all_silver_volumetria.csv"

df_sql    = pd.read_csv(sql_path, encoding="utf-8-sig")
df_silver = pd.read_csv(silver_path, encoding="utf-8-sig")

for df in [df_sql, df_silver]:
    df["año"] = pd.to_numeric(df["año"], errors="coerce").astype("Int64")
    df["mes"] = pd.to_numeric(df["mes"], errors="coerce").astype("Int64")
    df["dia"] = pd.to_numeric(df["dia"], errors="coerce").astype("Int64")

merge_keys = ["dominio", "servicio", "tabla", "año", "mes", "dia"]
df_merged = pd.merge(
    df_sql.rename(columns={"NumeroRegistro": "sql_count"}),
    df_silver.rename(columns={"NumeroRegistro": "silver_unified_count"}),
    on=merge_keys,
    how="outer",
).fillna({"sql_count": 0, "silver_unified_count": 0})

df_merged["sql_count"] = df_merged["sql_count"].astype(int)
df_merged["silver_unified_count"] = df_merged["silver_unified_count"].astype(int)
df_merged["diferencia"] = df_merged["sql_count"] - df_merged["silver_unified_count"]
df_merged["abs_diff"] = df_merged["diferencia"].abs()
max_count = df_merged[["sql_count", "silver_unified_count"]].max(axis=1).replace(0, 1)
df_merged["pct_diff"] = df_merged["abs_diff"] / max_count


def exclude_last_calendar_day_per_table(df: pd.DataFrame) -> pd.DataFrame:
    mask_d = df["año"].notna()
    with_date = df[mask_d].copy()
    no_date = df[~mask_d].copy()
    if with_date.empty:
        return df
    with_date["_ord"] = (
        with_date["año"].astype(int) * 10000
        + with_date["mes"].astype(int) * 100
        + with_date["dia"].astype(int)
    )
    max_ord = with_date.groupby(["servicio", "tabla"])["_ord"].transform("max")
    with_date = with_date.loc[with_date["_ord"] < max_ord].drop(columns="_ord")
    return pd.concat([with_date, no_date], ignore_index=True)


_n_before = len(df_merged)
df_merged = exclude_last_calendar_day_per_table(df_merged)
_n_after = len(df_merged)
print(f"  [PK-GAP] Filas tras excluir último día por tabla: {_n_after} (quitadas {_n_before - _n_after})")


def semaforo(row):
    if row["abs_diff"] == 0:
        return "OK"
    if row["pct_diff"] < 0.01:
        return "PARCIAL"
    return "FALLO"


df_merged["estado"] = df_merged.apply(semaforo, axis=1)

CATALOG = get_catalog(DOMINIO)

# ─── Resultados por trabajo: lista de dicts para HTML ─────────────────────
results = []


def _jdbc_id_col(df_j):
    for c in df_j.columns:
        if c.lower() == "id":
            return c
    raise RuntimeError(f"JDBC sin columna id: {df_j.columns}")


def analyze_day(servicio: str, tabla: str, y: int, m: int, d: int) -> dict:
    """Anti-joins Spark: JDBC ids del día vs Silver deduped del día."""
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    DA, DF, PA, PK = cfg["date_alias"], cfg["date_field"], cfg["pk_alias"], cfg["pk"]

    jdbc_sql = f"""
        SELECT {PA}.{PK} AS id
        FROM {cfg["sql_from"]}
        WHERE {DA}.{DF} < '{END_DATE}'
          AND YEAR({DA}.{DF}) = {y}
          AND MONTH({DA}.{DF}) = {m}
          AND DAY({DA}.{DF}) = {d}
    """.strip()

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
        WHERE year(_dt) = {y}
          AND month(_dt) = {m}
          AND dayofmonth(_dt) = {d}
    """.strip()

    df_j = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    df_s = spark.sql(silver_sql)

    icol = _jdbc_id_col(df_j)
    df_j2 = df_j.select(F.col(icol).cast("string").alias("id")).dropDuplicates()
    df_s2 = df_s.select(F.col("id").cast("string").alias("id"))

    solo_sql = [
        r["id"]
        for r in df_j2.join(df_s2, "id", "left_anti").limit(MAX_IDS).collect()
    ]
    solo_slv = [
        r["id"]
        for r in df_s2.join(df_j2, "id", "left_anti").limit(MAX_IDS).collect()
    ]
    return {
        "solo_sql": solo_sql,
        "solo_silver": solo_slv,
        "error": None,
    }


def analyze_no_date(servicio: str, tabla: str) -> dict:
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    PA, PK = cfg["pk_alias"], cfg["pk"]

    jdbc_sql = f"""
        SELECT {PA}.{PK} AS id
        FROM {cfg["sql_from"]}
    """.strip()

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
    """.strip()

    df_j = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    df_s = spark.sql(silver_sql)

    icol = _jdbc_id_col(df_j)
    df_j2 = df_j.select(F.col(icol).cast("string").alias("id")).dropDuplicates()
    df_s2 = df_s.select(F.col("id").cast("string").alias("id"))

    solo_sql = [
        r["id"]
        for r in df_j2.join(df_s2, "id", "left_anti").limit(MAX_IDS).collect()
    ]
    solo_slv = [
        r["id"]
        for r in df_s2.join(df_j2, "id", "left_anti").limit(MAX_IDS).collect()
    ]
    return {"solo_sql": solo_sql, "solo_silver": solo_slv, "error": None}


# Filas con discrepancia (mismo criterio que informe principal por fila diaria)
has_date_mask = df_merged["año"].notna()
df_bad_days = df_merged[has_date_mask & (df_merged["estado"] != "OK")].copy()
df_bad_nd = df_merged[~has_date_mask & (df_merged["estado"] != "OK")].copy()

print(f"  [PK-GAP] Días a analizar (con fecha): {len(df_bad_days)}")
print(f"  [PK-GAP] Tablas sin fecha con discrepancia: {len(df_bad_nd)}")

job_n = 0
total_jobs = len(df_bad_days) + len(df_bad_nd)

for _, row in df_bad_days.sort_values(["servicio", "tabla", "año", "mes", "dia"]).iterrows():
    job_n += 1
    servicio = str(row["servicio"]).lower()
    tabla = str(row["tabla"])
    y, m, d = int(row["año"]), int(row["mes"]), int(row["dia"])
    periodo = f"{y}-{m:02d}-{d:02d}"
    print(f"  [{job_n}/{total_jobs}] {servicio}.{tabla} @ {periodo} ...", flush=True)

    rec = {
        "servicio": servicio,
        "tabla": tabla,
        "periodo": periodo,
        "kind": "day",
        "sql_count": int(row["sql_count"]),
        "silver_count": int(row["silver_unified_count"]),
        "diferencia": int(row["diferencia"]),
        "estado": row["estado"],
        "solo_sql": [],
        "solo_silver": [],
        "error": None,
        "note": None,
    }

    key = f"{servicio}.{tabla}"
    if key not in CATALOG:
        rec["error"] = f"Catálogo sin clave {key}"
        results.append(rec)
        continue
    if not CATALOG[key]["has_date"]:
        rec["error"] = "Inconsistencia: fila con fecha pero catálogo sin has_date"
        results.append(rec)
        continue

    try:
        gap = analyze_day(servicio, tabla, y, m, d)
        rec["solo_sql"] = gap["solo_sql"]
        rec["solo_silver"] = gap["solo_silver"]
        if not gap["solo_sql"] and not gap["solo_silver"] and row["diferencia"] != 0:
            rec["note"] = (
                "Conteos difieren pero no hay PKs huérfanas en este día; "
                "posible desfase de agrupación por fecha/hora (timezone) o duplicados de negocio."
            )
    except Exception as e:
        rec["error"] = str(e)

    results.append(rec)
    if job_n < total_jobs and DELAY_SEC > 0:
        time.sleep(DELAY_SEC)

for _, row in df_bad_nd.sort_values(["servicio", "tabla"]).iterrows():
    job_n += 1
    servicio = str(row["servicio"]).lower()
    tabla = str(row["tabla"])
    print(f"  [{job_n}/{total_jobs}] {servicio}.{tabla} (sin fecha) ...", flush=True)

    rec = {
        "servicio": servicio,
        "tabla": tabla,
        "periodo": "— (sin fecha)",
        "kind": "no_date",
        "sql_count": int(row["sql_count"]),
        "silver_count": int(row["silver_unified_count"]),
        "diferencia": int(row["diferencia"]),
        "estado": row["estado"],
        "solo_sql": [],
        "solo_silver": [],
        "error": None,
        "note": "Tabla catálogo: anti-join sobre el conjunto completo (puede ser costoso).",
    }
    key = f"{servicio}.{tabla}"
    if key not in CATALOG:
        rec["error"] = f"Catálogo sin clave {key}"
        results.append(rec)
        continue
    if CATALOG[key]["has_date"]:
        rec["error"] = "Inconsistencia: fila sin fecha pero catálogo con has_date"
        results.append(rec)
        continue

    try:
        gap = analyze_no_date(servicio, tabla)
        rec["solo_sql"] = gap["solo_sql"]
        rec["solo_silver"] = gap["solo_silver"]
    except Exception as e:
        rec["error"] = str(e)

    results.append(rec)
    if job_n < total_jobs and DELAY_SEC > 0:
        time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── CELDA 3 — HTML ─────────────────────────────────────────────────────────

gen_date = datetime.now().strftime("%d/%m/%Y %H:%M")

BADGE = {
    "OK": ('<span class="badge ok">OK</span>', "#d4edda", "#155724"),
    "PARCIAL": ('<span class="badge parcial">PARCIAL</span>', "#fff3cd", "#856404"),
    "FALLO": ('<span class="badge fallo">FALLO</span>', "#f8d7da", "#721c24"),
}


def fmt(n):
    return f"{int(n):,}".replace(",", ".")


def id_list_html(ids: list, pk_name: str) -> str:
    if not ids:
        return '<p class="muted">Ninguno en la muestra (hasta {} por lado).</p>'.format(MAX_IDS)
    items = "".join(
        f"<li><code>{html_lib.escape(str(x), quote=True)}</code></li>" for x in ids
    )
    return f'<p class="pk-lbl"><strong>{html_lib.escape(pk_name)}</strong> (muestra)</p><ul class="pk-list">{items}</ul>'


blocks = []
for r in results:
    st = r["estado"]
    badge, bg, fg = BADGE[st]
    key = f"{r['servicio']}.{r['tabla']}"
    pk_name = CATALOG.get(key, {}).get("pk", "PK")

    err_html = ""
    if r["error"]:
        err_html = f'<div class="err-box"><strong>Error</strong><pre>{html_lib.escape(r["error"], quote=True)}</pre></div>'

    note_html = ""
    if r.get("note"):
        note_html = f'<p class="note">{html_lib.escape(r["note"], quote=True)}</p>'

    solo_sql_h = id_list_html(r["solo_sql"], f"En SQL Server, no en Silver — {pk_name}")
    solo_slv_h = id_list_html(r["solo_silver"], f"En Silver QA∪PR, no en SQL — {pk_name}")

    blocks.append(
        f"""
<div class="card" style="border-left:4px solid {fg if st=='FALLO' else '#6c757d'}">
  <div class="card-hdr" style="background:{bg};color:{fg}">
    <strong>{html_lib.escape(r['servicio'], quote=True)}</strong> ·
    <strong>{html_lib.escape(r['tabla'], quote=True)}</strong> ·
    <span class="period">{html_lib.escape(r['periodo'], quote=True)}</span>
    {badge}
  </div>
  <div class="card-body">
    <table class="mini">
      <tr><td>SQL Server</td><td class="num">{fmt(r['sql_count'])}</td></tr>
      <tr><td>Silver QA∪PR</td><td class="num">{fmt(r['silver_count'])}</td></tr>
      <tr><td>Diferencia</td><td class="num">{fmt(r['diferencia'])}</td></tr>
    </table>
    {note_html}
    {err_html}
    <div class="cols">
      <div class="col">{solo_sql_h}</div>
      <div class="col">{solo_slv_h}</div>
    </div>
  </div>
</div>"""
    )

if not blocks:
    blocks.append(
        '<p class="ok-big">No hay discrepancias (PARCIAL/FALLO) en los CSV tras el mismo filtro que el informe principal '
        "(exclusión último día por tabla).</p>"
    )

body_cards = "\n".join(blocks)

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>PK gaps ALL — {DOMINIO.upper()}</title>
<style>
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#f0f2f5;color:#212529;margin:0;padding:0}}
  .header{{background:linear-gradient(135deg,#4a148c,#6a1b9a);color:#fff;padding:24px 32px}}
  .header h1{{font-size:1.5rem;margin:0}}
  .header p{{margin:8px 0 0;opacity:.9;font-size:.9rem}}
  .content{{padding:24px 32px 40px;max-width:1200px;margin:0 auto}}
  .card{{background:#fff;border-radius:8px;margin-bottom:16px;box-shadow:0 1px 4px rgba(0,0,0,.08);overflow:hidden}}
  .card-hdr{{padding:10px 16px;font-size:.95rem;display:flex;align-items:center;gap:10px;flex-wrap:wrap}}
  .period{{font-family:monospace}}
  .card-body{{padding:16px}}
  .mini{{border-collapse:collapse;margin-bottom:12px}}
  .mini td{{padding:4px 12px 4px 0}}
  .mini .num{{text-align:right;font-variant-numeric:tabular-nums}}
  .cols{{display:grid;grid-template-columns:1fr 1fr;gap:20px}}
  @media(max-width:800px){{.cols{{grid-template-columns:1fr}}}}
  .pk-lbl{{font-size:.85rem;margin:8px 0 4px;color:#37474f}}
  .pk-list{{margin:0;padding-left:20px}}
  .muted{{color:#6c757d;font-size:.9rem}}
  .note{{font-size:.85rem;color:#856404;background:#fff8e1;padding:8px 12px;border-radius:6px;margin-bottom:10px}}
  .err-box{{background:#ffebee;padding:10px;border-radius:6px;margin-bottom:10px;font-size:.85rem}}
  .err-box pre{{white-space:pre-wrap;margin:6px 0 0}}
  .badge{{padding:2px 8px;border-radius:12px;font-size:.72rem;font-weight:700;margin-left:auto}}
  .badge.ok{{background:#d4edda;color:#155724}}
  .badge.parcial{{background:#fff3cd;color:#856404}}
  .badge.fallo{{background:#f8d7da;color:#721c24}}
  .ok-big{{background:#d4edda;padding:20px;border-radius:8px;color:#155724}}
  .footer{{text-align:center;padding:16px;font-size:.8rem;color:#6c757d}}
</style>
</head>
<body>
<div class="header">
  <h1>Muestras de PK — discrepancias por día (suite ALL)</h1>
  <p>Dominio <strong>{DOMINIO.upper()}</strong> · Corte volumetría <strong>&lt; {END_DATE_LABEL}</strong> ·
  Máx. <strong>{MAX_IDS}</strong> IDs por lado y por día · Generado <strong>{gen_date}</strong></p>
  <p style="margin-top:10px;font-size:.85rem">Mismo merge CSV y exclusión del último día calendario que <code>03_html_report</code>.
  Anti-joins acotados por día en SQL Server y Silver QA∪PR (dedup).</p>
</div>
<div class="content">
{body_cards}
</div>
<div class="footer">Suite ALL · PK gap report · {DOMINIO.upper()}</div>
</body>
</html>"""

# COMMAND ----------
# ─── CELDA 4 — GUARDAR ────────────────────────────────────────────────────────

report_path = f"{BASE_PATH}/{DOMINIO}_all_pk_gap_report.html"
os.makedirs(BASE_PATH, exist_ok=True)
with open(report_path, "w", encoding="utf-8") as f:
    f.write(html)

n_analyzed = len(results)
n_err = sum(1 for r in results if r.get("error"))
print(f"{'='*60}")
print(f"  HTML guardado : {report_path}")
print(f"  Bloques       : {n_analyzed} (errores en {n_err})")
print(f"{'='*60}")

displayHTML(html)
