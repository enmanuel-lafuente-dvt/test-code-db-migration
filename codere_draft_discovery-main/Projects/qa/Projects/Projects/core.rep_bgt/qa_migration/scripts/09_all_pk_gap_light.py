# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Informe HTML ligero: muestras PK (máx. 2 JDBC / tabla)
#
# Mismo merge CSV y exclusión último día que 03/08. Por tabla afectada:
#   · Si hay días con SQL > Silver: elige UN día al azar entre esos → 1× JDBC + anti-join (día acotado en ambos lados).
#   · Si hay días con Silver > SQL: elige UN día al azar entre esos → hasta otra JDBC.
#   · Como máximo 2 peticiones SQL Server por tabla (si existen ambos perfiles).
#   · Hasta max_ids PK "solo en SQL" y max_ids "solo en Silver" por muestra.
#
# Tablas sin fecha: una sola pasada JDBC + anti-join global (si discrepancia).

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("max_ids", "10", "Máx. ejemplos por lado y por muestra")
dbutils.widgets.text("delay_segundos", "2", "Pausa tras cada JDBC")
dbutils.widgets.text("random_seed", "", "Semilla entera (ej. 42); vacía = día aleatorio distinto cada corrida")

DOMINIO    = dbutils.widgets.get("dominio").lower().strip()
BASE_PATH  = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
END_DATE   = "2026-04-01"
END_DATE_LABEL = "2026-04-01"
MAX_IDS    = max(1, int(dbutils.widgets.get("max_ids")))
DELAY_SEC  = max(0, int(dbutils.widgets.get("delay_segundos")))
_seed_raw  = dbutils.widgets.get("random_seed").strip()

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import os
import random
import time
from datetime import datetime

import pandas as pd
from pyspark.sql import functions as F

if _seed_raw:
    random.seed(int(_seed_raw))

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


df_merged = exclude_last_calendar_day_per_table(df_merged)


def semaforo(row):
    if row["abs_diff"] == 0:
        return "OK"
    if row["pct_diff"] < 0.01:
        return "PARCIAL"
    return "FALLO"


df_merged["estado"] = df_merged.apply(semaforo, axis=1)
CATALOG = get_catalog(DOMINIO)

print(f"  [PK-LIGHT] Filas merge tras exclusión último día: {len(df_merged)}")

# ─── Anti-join por día (SQL y Silver acotados al mismo día) ─────────────────


def _jdbc_id_col(df_j):
    for c in df_j.columns:
        if c.lower() == "id":
            return c
    raise RuntimeError(f"JDBC sin columna id: {df_j.columns}")


def analyze_day(servicio: str, tabla: str, y: int, m: int, d: int) -> dict:
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    DA, DFld, PA, PK = cfg["date_alias"], cfg["date_field"], cfg["pk_alias"], cfg["pk"]

    jdbc_sql = f"""
        SELECT DISTINCT {PA}.{PK} AS id
        FROM {cfg["sql_from"]}
        WHERE {DA}.{DFld} < '{END_DATE}'
          AND YEAR({DA}.{DFld}) = {y}
          AND MONTH({DA}.{DFld}) = {m}
          AND DAY({DA}.{DFld}) = {d}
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
    icol = _jdbc_id_col(df_j)
    df_j = df_j.select(F.col(icol).cast("string").alias("id")).dropDuplicates()
    df_s = spark.sql(silver_sql).select(F.col("id").cast("string").alias("id")).dropDuplicates()

    solo_sql = [r["id"] for r in df_j.join(df_s, "id", "left_anti").limit(MAX_IDS).collect()]
    solo_slv = [r["id"] for r in df_s.join(df_j, "id", "left_anti").limit(MAX_IDS).collect()]
    return {"solo_sql": solo_sql, "solo_silver": solo_slv}


def analyze_no_date(servicio: str, tabla: str) -> dict:
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    PA, PK = cfg["pk_alias"], cfg["pk"]

    jdbc_sql = f"""
        SELECT DISTINCT {PA}.{PK} AS id
        FROM {cfg["sql_from"]}
    """.strip()

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
    """.strip()

    df_j = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    icol = _jdbc_id_col(df_j)
    df_j = df_j.select(F.col(icol).cast("string").alias("id")).dropDuplicates()
    df_s = spark.sql(silver_sql).select(F.col("id").cast("string").alias("id")).dropDuplicates()

    solo_sql = [r["id"] for r in df_j.join(df_s, "id", "left_anti").limit(MAX_IDS).collect()]
    solo_slv = [r["id"] for r in df_s.join(df_j, "id", "left_anti").limit(MAX_IDS).collect()]
    return {"solo_sql": solo_sql, "solo_silver": solo_slv}


def pick_random_day_row(subdf: pd.DataFrame):
    """subdf: filas del merge con (año,mes,dia). Devuelve una fila al azar."""
    if subdf.empty:
        return None
    idx = random.randrange(len(subdf))
    return subdf.iloc[idx]


has_date_mask = df_merged["año"].notna()
df_bad_days = df_merged[has_date_mask & (df_merged["estado"] != "OK")].copy()
df_bad_nd = df_merged[~has_date_mask & (df_merged["estado"] != "OK")].copy()

# ─── results: lista de {servicio, tabla, samples: [ {...}, ... ]} ──────────
table_blocks = []
jdbc_calls = 0  # global al notebook (contador de lecturas JDBC)


# Tablas con fecha: agrupar
for (servicio, tabla), g in df_bad_days.groupby(["servicio", "tabla"], sort=True):
    servicio = str(servicio).lower()
    tabla = str(tabla)
    key = f"{servicio}.{tabla}"
    samples = []

    if key not in CATALOG:
        table_blocks.append(
            {
                "servicio": servicio,
                "tabla": tabla,
                "has_date": True,
                "error": f"Sin catálogo: {key}",
                "samples": [],
            }
        )
        continue
    if not CATALOG[key]["has_date"]:
        table_blocks.append(
            {
                "servicio": servicio,
                "tabla": tabla,
                "has_date": True,
                "error": "Inconsistencia: filas con fecha vs catálogo sin fecha",
                "samples": [],
            }
        )
        continue

    sql_gt = g[g["sql_count"] > g["silver_unified_count"]]
    slv_gt = g[g["silver_unified_count"] > g["sql_count"]]

    def add_sample(subdf, scenario: str, desc_html: str):
        global jdbc_calls
        row = pick_random_day_row(subdf)
        if row is None:
            return
        y, m, d = int(row["año"]), int(row["mes"]), int(row["dia"])
        periodo = f"{y}-{m:02d}-{d:02d}"
        print(
            f"  [JDBC #{jdbc_calls + 1}] {servicio}.{tabla} | {scenario} | día {periodo}",
            flush=True,
        )
        rec = {
            "scenario": scenario,
            "desc": desc_html,
            "periodo": periodo,
            "sql_count": int(row["sql_count"]),
            "silver_count": int(row["silver_unified_count"]),
            "diferencia": int(row["diferencia"]),
            "estado": row["estado"],
            "solo_sql": [],
            "solo_silver": [],
            "error": None,
            "note": None,
        }
        try:
            jdbc_calls += 1
            gap = analyze_day(servicio, tabla, y, m, d)
            rec["solo_sql"] = gap["solo_sql"]
            rec["solo_silver"] = gap["solo_silver"]
            if (
                not gap["solo_sql"]
                and not gap["solo_silver"]
                and int(row["diferencia"]) != 0
            ):
                rec["note"] = (
                    "Conteos difieren pero no hay PK huérfanas este día; posible desfase "
                    "de agrupación fecha/hora entre sistemas."
                )
        except Exception as e:
            rec["error"] = str(e)
        samples.append(rec)
        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    if not sql_gt.empty:
        add_sample(
            sql_gt,
            "origen_mayor",
            "Día elegido al azar entre los que tienen <strong>más registros en SQL Server que en Silver</strong> "
            "(posibles faltantes en destino).",
        )
    if not slv_gt.empty:
        add_sample(
            slv_gt,
            "destino_mayor",
            "Día elegido al azar entre los que tienen <strong>más registros en Silver que en SQL Server</strong> "
            "(posibles sobrantes en lake / ya no en origen).",
        )

    if samples:
        table_blocks.append(
            {"servicio": servicio, "tabla": tabla, "has_date": True, "error": None, "samples": samples}
        )

# Sin fecha
for _, row in df_bad_nd.sort_values(["servicio", "tabla"]).iterrows():
    servicio = str(row["servicio"]).lower()
    tabla = str(row["tabla"])
    key = f"{servicio}.{tabla}"
    print(f"  [JDBC #{jdbc_calls + 1}] {servicio}.{tabla} | sin fecha", flush=True)
    rec = {
        "servicio": servicio,
        "tabla": tabla,
        "has_date": False,
        "error": None,
        "samples": [
            {
                "scenario": "no_date",
                "desc": "Tabla catálogo (sin campo fecha): anti-join sobre el conjunto completo.",
                "periodo": "—",
                "sql_count": int(row["sql_count"]),
                "silver_count": int(row["silver_unified_count"]),
                "diferencia": int(row["diferencia"]),
                "estado": row["estado"],
                "solo_sql": [],
                "solo_silver": [],
                "error": None,
                "note": None,
            }
        ],
    }
    if key not in CATALOG:
        rec["error"] = f"Sin catálogo: {key}"
        rec["samples"] = []
    elif CATALOG[key]["has_date"]:
        rec["error"] = "Inconsistencia: fila sin fecha vs catálogo con fecha"
        rec["samples"] = []
    else:
        try:
            jdbc_calls += 1
            gap = analyze_no_date(servicio, tabla)
            rec["samples"][0]["solo_sql"] = gap["solo_sql"]
            rec["samples"][0]["solo_silver"] = gap["solo_silver"]
        except Exception as e:
            rec["samples"][0]["error"] = str(e)
    table_blocks.append(rec)
    if DELAY_SEC > 0:
        time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── HTML ───────────────────────────────────────────────────────────────────

gen_date = datetime.now().strftime("%d/%m/%Y %H:%M")


def id_list_html(ids: list, title: str) -> str:
    if not ids:
        return f'<p class="muted">Ninguno en la muestra (máx. {MAX_IDS}).</p>'
    items = "".join(f"<li><code>{html_lib.escape(str(x), quote=True)}</code></li>" for x in ids)
    return f'<p class="pk-lbl">{title}</p><ul class="pk-list">{items}</ul>'


def sample_card(s: dict, pk_name: str) -> str:
    err = ""
    if s.get("error"):
        err = f'<div class="err-box"><pre>{html_lib.escape(s["error"], quote=True)}</pre></div>'
    note = ""
    if s.get("note"):
        note = f'<p class="note">{html_lib.escape(s["note"], quote=True)}</p>'
    st = s["estado"]
    badge = {"OK": "ok", "PARCIAL": "parcial", "FALLO": "fallo"}.get(st, "fallo")
    solo_sql_h = id_list_html(
        s["solo_sql"],
        f"<strong>Solo en SQL Server</strong> (no en Silver ese día) — {html_lib.escape(pk_name, quote=True)}",
    )
    solo_slv_h = id_list_html(
        s["solo_silver"],
        f"<strong>Solo en Silver QA∪PR</strong> (no en SQL ese día) — {html_lib.escape(pk_name, quote=True)}",
    )
    return f"""
<div class="sample">
  <div class="sample-hdr"><span class="badge {badge}">{html_lib.escape(st, quote=True)}</span>
    <span class="per">{html_lib.escape(s['periodo'], quote=True)}</span></div>
  <p class="scen-desc">{s['desc']}</p>
  <table class="mini"><tbody>
    <tr><td>SQL (ese día)</td><td class="num">{s['sql_count']:,}</td></tr>
    <tr><td>Silver (ese día)</td><td class="num">{s['silver_count']:,}</td></tr>
    <tr><td>Δ</td><td class="num">{s['diferencia']:,}</td></tr>
  </tbody></table>
  {note}{err}
  <div class="cols"><div class="col">{solo_sql_h}</div><div class="col">{solo_slv_h}</div></div>
</div>"""


def table_section(block: dict) -> str:
    s0, t0 = block["servicio"], block["tabla"]
    key = f"{s0}.{t0}"
    pk_name = CATALOG.get(key, {}).get("pk", "PK")

    if block.get("error") and not block.get("samples"):
        return f"""
<section class="tbl-sec">
  <h2><code>{html_lib.escape(s0, quote=True)}</code> · {html_lib.escape(t0, quote=True)}</h2>
  <div class="err-box">{html_lib.escape(block['error'], quote=True)}</div>
</section>"""

    parts = [
        f'<section class="tbl-sec"><h2><code>{html_lib.escape(s0, quote=True)}</code> · '
        f"<strong>{html_lib.escape(t0, quote=True)}</strong></h2>"
    ]
    if block.get("error"):
        parts.append(f'<p class="err-inline">{html_lib.escape(block["error"], quote=True)}</p>')
    for s in block.get("samples", []):
        parts.append(sample_card(s, pk_name))
    parts.append("</section>")
    return "\n".join(parts)


if not table_blocks:
    body = '<p class="ok-big">Sin discrepancias PARCIAL/FALLO en los CSV (tras exclusión último día).</p>'
else:
    body = "\n".join(table_section(b) for b in table_blocks)

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>PK light ALL — {DOMINIO.upper()}</title>
<style>
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#eef2f5;color:#222;margin:0}}
  .header{{background:linear-gradient(135deg,#00695c,#00897b);color:#fff;padding:22px 28px}}
  .header h1{{font-size:1.35rem;margin:0}}
  .header p{{margin:8px 0 0;font-size:.88rem;opacity:.95}}
  .content{{padding:20px 28px 36px;max-width:1100px;margin:0 auto}}
  .tbl-sec{{background:#fff;border-radius:10px;padding:16px 18px;margin-bottom:20px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .tbl-sec h2{{font-size:1.05rem;margin:0 0 12px;color:#004d40}}
  .sample{{border:1px solid #e0e0e0;border-radius:8px;padding:12px 14px;margin-top:12px;background:#fafafa}}
  .sample-hdr{{display:flex;align-items:center;gap:10px;margin-bottom:8px;flex-wrap:wrap}}
  .per{{font-family:monospace;font-size:.9rem}}
  .scen-desc{{font-size:.85rem;color:#37474f;margin-bottom:8px;line-height:1.4}}
  .mini{{border-collapse:collapse;font-size:.85rem;margin-bottom:8px}}
  .mini td{{padding:2px 10px 2px 0}}
  .mini .num{{text-align:right}}
  .cols{{display:grid;grid-template-columns:1fr 1fr;gap:16px}}
  @media(max-width:800px){{.cols{{grid-template-columns:1fr}}}}
  .pk-lbl{{font-size:.82rem;margin:6px 0 4px}}
  .pk-list{{margin:0;padding-left:18px;font-size:.85rem}}
  .muted{{color:#757575;font-size:.85rem}}
  .note{{background:#fff8e1;padding:8px 10px;border-radius:6px;font-size:.82rem;color:#6d4c41;margin:8px 0}}
  .err-box,.err-inline{{background:#ffebee;padding:10px;border-radius:6px;font-size:.82rem}}
  .err-inline{{display:inline-block;margin-bottom:8px}}
  .badge{{font-size:.72rem;padding:2px 8px;border-radius:10px;font-weight:700}}
  .badge.ok{{background:#c8e6c9;color:#1b5e20}}
  .badge.parcial{{background:#ffe082;color:#5d4037}}
  .badge.fallo{{background:#ffcdd2;color:#b71c1c}}
  .ok-big{{background:#c8e6c9;padding:18px;border-radius:8px;color:#1b5e20}}
  .footer{{text-align:center;padding:14px;font-size:.78rem;color:#757575}}
</style>
</head>
<body>
<div class="header">
  <h1>Muestras PK (ligero) — suite ALL</h1>
  <p><strong>{DOMINIO.upper()}</strong> · corte &lt; {END_DATE_LABEL} · máx. <strong>{MAX_IDS}</strong> IDs/lado/muestra ·
  máx. <strong>2</strong> lecturas SQL Server por tabla (si hay días “más en origen” y “más en destino”) ·
  Silver acotado al <strong>mismo día</strong> que SQL · Generado {gen_date}</p>
</div>
<div class="content">{body}</div>
<div class="footer">09_all_pk_gap_light · JDBC totales en esta corrida: {jdbc_calls}</div>
</body>
</html>"""

# COMMAND ----------
# ─── Guardar ────────────────────────────────────────────────────────────────

os.makedirs(BASE_PATH, exist_ok=True)
report_path = f"{BASE_PATH}/{DOMINIO}_all_pk_gap_light_report.html"
with open(report_path, "w", encoding="utf-8") as f:
    f.write(html)

print(f"{'='*60}")
print(f"  HTML : {report_path}")
print(f"  JDBC : {jdbc_calls} lectura(s) a SQL Server")
print(f"{'='*60}")

displayHTML(html)
