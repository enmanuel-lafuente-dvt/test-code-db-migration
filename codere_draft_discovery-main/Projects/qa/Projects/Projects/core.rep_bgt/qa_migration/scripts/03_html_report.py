# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIGURACIÓN — Informe HTML suite ALL ────────────────────────

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
DOMINIO   = dbutils.widgets.get("dominio").lower().strip()
BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
END_DATE_LABEL = "2026-04-01"

# COMMAND ----------
# ─── CELDA 2 — SHARED + MERGE ────────────────────────────────────────────────
# MAGIC %run ./00_all_shared

import html as html_lib
import json
from datetime import datetime

import pandas as pd

sql_path    = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_volumetria.csv"
silver_path = f"{BASE_PATH}/{DOMINIO}_all_silver_volumetria.csv"

df_sql    = pd.read_csv(sql_path,    encoding="utf-8-sig")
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
    how="outer"
).fillna({"sql_count": 0, "silver_unified_count": 0})

df_merged["sql_count"]    = df_merged["sql_count"].astype(int)
df_merged["silver_unified_count"] = df_merged["silver_unified_count"].astype(int)
df_merged["diferencia"]   = df_merged["sql_count"] - df_merged["silver_unified_count"]
df_merged["abs_diff"]     = df_merged["diferencia"].abs()


def exclude_last_calendar_day_per_table(df: pd.DataFrame) -> pd.DataFrame:
    """
    Excluye el último día calendario (máx. año-mes-día) por (servicio, tabla) en filas con fecha.
    Evita ruido del día en curso / carga parcial entre SQL Server y Databricks.
    Las tablas sin fecha (conteos globales) no se alteran.
    """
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
print(f"  [HTML] Filas tras excluir último día por tabla (con fecha): {_n_after} (quitadas {_n_before - _n_after})")

max_count = df_merged[["sql_count", "silver_unified_count"]].max(axis=1).replace(0, 1)
df_merged["pct_diff"] = df_merged["abs_diff"] / max_count

def semaforo(row):
    if row["abs_diff"] == 0:      return "OK"
    elif row["pct_diff"] < 0.01:  return "PARCIAL"
    else:                          return "FALLO"


def estado_from_totals(sql_c: int, silver_c: int) -> str:
    """Semáforo sobre totales agregados (resumen global y nodos año/mes del árbol)."""
    abs_diff = abs(sql_c - silver_c)
    max_c = max(sql_c, silver_c)
    if max_c == 0:
        max_c = 1
    pct_diff = abs_diff / max_c
    if abs_diff == 0:
        return "OK"
    if pct_diff < 0.01:
        return "PARCIAL"
    return "FALLO"


df_merged["estado"] = df_merged.apply(semaforo, axis=1)

has_date = df_merged["año"].notna()

df_month = (
    df_merged[has_date]
    .groupby(["servicio", "tabla", "año", "mes"], as_index=False)
    .agg(sql_count=("sql_count", "sum"), silver_count=("silver_unified_count", "sum"))
)
df_month["diferencia"] = df_month["sql_count"] - df_month["silver_count"]
df_month["abs_diff"]   = df_month["diferencia"].abs()
max_m = df_month[["sql_count", "silver_count"]].max(axis=1).replace(0, 1)
df_month["pct_diff"] = df_month["abs_diff"] / max_m
df_month["estado"]   = df_month.apply(semaforo, axis=1)
df_month["periodo"]  = df_month.apply(lambda r: f"{int(r['año'])}-{int(r['mes']):02d}", axis=1)

df_nodates = df_merged[~has_date].copy()

summary_rows = []
for (servicio, tabla), g in df_merged.groupby(["servicio", "tabla"]):
    sql_total = int(g["sql_count"].sum())
    silver_total = int(g["silver_unified_count"].sum())
    summary_rows.append({
        "servicio":     servicio,
        "tabla":        tabla,
        "sql_total":    sql_total,
        "silver_total": silver_total,
        "diferencia":   sql_total - silver_total,
        "estado":       estado_from_totals(sql_total, silver_total),
    })
df_summary = pd.DataFrame(summary_rows).sort_values(["servicio", "tabla"])

total_ok      = (df_summary["estado"] == "OK").sum()
total_parcial = (df_summary["estado"] == "PARCIAL").sum()
total_fallo   = (df_summary["estado"] == "FALLO").sum()

print(f"Tablas OK: {total_ok}  |  PARCIAL: {total_parcial}  |  FALLO: {total_fallo}")

# COMMAND ----------
# ─── CELDA 3 — GENERACIÓN DEL HTML ──────────────────────────────────────────

BADGE = {
    "OK":      ('<span class="badge ok">OK</span>',           "#d4edda", "#155724"),
    "PARCIAL": ('<span class="badge parcial">PARCIAL</span>', "#fff3cd", "#856404"),
    "FALLO":   ('<span class="badge fallo">FALLO</span>',     "#f8d7da", "#721c24"),
}

def fmt(n):
    return f"{int(n):,}".replace(",", ".")


def diff_cell_html(d: int) -> str:
    s = fmt(int(d))
    if int(d) != 0:
        s = f'<span style="color:#c0392b;font-weight:600">{s}</span>'
    return s


def build_drill_tree(g: pd.DataFrame) -> str:
    """Árbol interactivo año → mes → tabla de días. Semáforo por nodo (agregado)."""
    parts = [
        '<p class="drill-hint">Desplegar con la flecha: <strong>año</strong> → <strong>mes</strong> → <strong>días</strong>. '
        "Cada nivel tiene su semáforo; el resumen global de arriba usa el total de la tabla.</p>",
        '<div class="drill-tree" role="tree">',
    ]
    for y in sorted(g["año"].dropna().unique()):
        y = int(y)
        gy = g[g["año"] == y]
        sql_y = int(gy["sql_count"].sum())
        sil_y = int(gy["silver_unified_count"].sum())
        diff_y = sql_y - sil_y
        st_y = estado_from_totals(sql_y, sil_y)
        badge_y = BADGE[st_y][0]
        bg_y, fg_y = BADGE[st_y][1], BADGE[st_y][2]
        parts.append(
            f'<details class="drill-node drill-year"><summary class="drill-summary" style="background:{bg_y};color:{fg_y}">'
            f'<span class="drill-arrow">▶</span><span class="drill-label"><strong>Año {y}</strong></span>'
            f'<span class="drill-num hdr" title="SQL Server">SQL {fmt(sql_y)}</span>'
            f'<span class="drill-num hdr" title="Silver QA∪PR">Silv {fmt(sil_y)}</span>'
            f'<span class="drill-num hdr" title="Diferencia">Δ {diff_cell_html(diff_y)}</span>'
            f'<span class="drill-badge-wrap">{badge_y}</span>'
            f"</summary><div class='drill-body'>"
        )
        for m in sorted(gy["mes"].dropna().unique()):
            m = int(m)
            gm = gy[gy["mes"] == m]
            sql_m = int(gm["sql_count"].sum())
            sil_m = int(gm["silver_unified_count"].sum())
            diff_m = sql_m - sil_m
            st_m = estado_from_totals(sql_m, sil_m)
            badge_m = BADGE[st_m][0]
            bg_m, fg_m = BADGE[st_m][1], BADGE[st_m][2]
            periodo_m = f"{y}-{m:02d}"
            parts.append(
                f'<details class="drill-node drill-month"><summary class="drill-summary" style="background:{bg_m};color:{fg_m}">'
                f'<span class="drill-arrow">▶</span><span class="drill-label"><strong>{html_lib.escape(periodo_m)}</strong></span>'
                f'<span class="drill-num hdr">SQL {fmt(sql_m)}</span>'
                f'<span class="drill-num hdr">Silv {fmt(sil_m)}</span>'
                f'<span class="drill-num hdr">Δ {diff_cell_html(diff_m)}</span>'
                f'<span class="drill-badge-wrap">{badge_m}</span>'
                f"</summary><div class='drill-body'>"
                '<table class="detail-table drill-day-table"><thead><tr>'
                "<th>Periodo</th><th>SQL Server</th><th>Silver QA∪PR</th><th>Diferencia</th><th>Estado</th>"
                "</tr></thead><tbody>"
            )
            for _, dr in gm.sort_values(["dia"]).iterrows():
                dday = int(dr["dia"])
                periodo_d = f"{y}-{m:02d}-{dday:02d}"
                st_d = dr["estado"]
                _, bg_d, fg_d = BADGE[st_d]
                ddiff = int(dr["diferencia"])
                parts.append(
                    f'<tr style="background:{bg_d};color:{fg_d}">'
                    f'<td class="ctr">{html_lib.escape(periodo_d)}</td>'
                    f'<td class="num">{fmt(int(dr["sql_count"]))}</td>'
                    f'<td class="num">{fmt(int(dr["silver_unified_count"]))}</td>'
                    f'<td class="num">{diff_cell_html(ddiff)}</td>'
                    f'<td class="ctr">{BADGE[st_d][0]}</td></tr>'
                )
            parts.append("</tbody></table></div></details>")
        parts.append("</div></details>")
    parts.append("</div>")
    return "".join(parts)


def build_summary_table():
    rows = ""
    for _, r in df_summary.iterrows():
        badge, bg, _ = BADGE[r["estado"]]
        diff_str = fmt(r["diferencia"])
        if r["diferencia"] != 0:
            diff_str = f'<span style="color:#c0392b;font-weight:600">{diff_str}</span>'
        rows += f"""
        <tr style="background:{bg}">
          <td><code>{html_lib.escape(str(r['servicio']), quote=True)}</code></td>
          <td><strong>{html_lib.escape(str(r['tabla']), quote=True)}</strong></td>
          <td class="num">{fmt(r['sql_total'])}</td>
          <td class="num">{fmt(r['silver_total'])}</td>
          <td class="num">{diff_str}</td>
          <td class="ctr">{badge}</td>
        </tr>"""
    return f"""
    <table class="main-table">
      <thead><tr>
        <th>Servicio</th><th>Tabla</th>
        <th>SQL Server</th><th>Silver QA∪PR</th><th>Diferencia</th><th>Estado</th>
      </tr></thead>
      <tbody>{rows}</tbody>
    </table>"""

def build_detail_sections():
    sections = ""
    chart_id  = 0
    all_tables = df_merged[["servicio", "tabla"]].drop_duplicates().sort_values(["servicio", "tabla"])
    current_service = None

    for _, row in all_tables.iterrows():
        servicio = row["servicio"]
        tabla    = row["tabla"]

        if servicio != current_service:
            if current_service is not None:
                sections += "</div>"
            sections += f'<div class="service-group"><h3 class="service-title">{html_lib.escape(servicio.upper(), quote=True)}</h3>'
            current_service = servicio

        estado_tabla = df_summary.loc[
            (df_summary["servicio"] == servicio) & (df_summary["tabla"] == tabla), "estado"
        ].values[0]
        badge_html, _, _ = BADGE[estado_tabla]

        sub_month = df_month[(df_month["servicio"] == servicio) & (df_month["tabla"] == tabla)]
        sub_nodt  = df_nodates[(df_nodates["servicio"] == servicio) & (df_nodates["tabla"] == tabla)]
        g_dates = df_merged[
            (df_merged["servicio"] == servicio)
            & (df_merged["tabla"] == tabla)
            & df_merged["año"].notna()
        ]

        detail_block = ""
        has_chart    = False

        if not g_dates.empty:
            has_chart = True
            detail_block = build_drill_tree(g_dates)
        elif not sub_nodt.empty:
            detail_rows = ""
            for _, nr in sub_nodt.iterrows():
                _, bg_row, fg_row = BADGE[nr["estado"]]
                d = int(nr["diferencia"])
                d_str = fmt(d) if d == 0 else f'<span style="color:#c0392b;font-weight:600">{fmt(d)}</span>'
                detail_rows += f"""
                <tr style="background:{bg_row};color:{fg_row}">
                  <td class="ctr"><em>Total (sin fecha)</em></td>
                  <td class="num">{fmt(nr['sql_count'])}</td>
                  <td class="num">{fmt(nr['silver_unified_count'])}</td>
                  <td class="num">{d_str}</td>
                  <td class="ctr">{BADGE[nr['estado']][0]}</td>
                </tr>"""
            detail_block = f"""
        <table class="detail-table">
          <thead><tr><th>Periodo</th><th>SQL Server</th><th>Silver QA∪PR</th><th>Diferencia</th><th>Estado</th></tr></thead>
          <tbody>{detail_rows}</tbody>
        </table>"""

        chart_block = ""
        if has_chart:
            cid        = f"chart_{chart_id}"
            chart_id  += 1
            labels     = json.dumps(sub_month.sort_values(["año","mes"])["periodo"].tolist())
            data_sql   = json.dumps(sub_month.sort_values(["año","mes"])["sql_count"].tolist())
            data_silver = json.dumps(sub_month.sort_values(["año","mes"])["silver_count"].tolist())
            chart_block = f"""
            <div class="chart-wrapper"><canvas id="{cid}" height="90"></canvas></div>
            <script>
            (function(){{
              var ctx = document.getElementById('{cid}').getContext('2d');
              new Chart(ctx, {{
                type: 'bar',
                data: {{
                  labels: {labels},
                  datasets: [
                    {{ label:'SQL Server', data:{data_sql},   backgroundColor:'rgba(66,133,244,0.75)', borderColor:'rgba(66,133,244,1)', borderWidth:1 }},
                    {{ label:'Silver QA∪PR', data:{data_silver}, backgroundColor:'rgba(52,168,83,0.75)',  borderColor:'rgba(52,168,83,1)',  borderWidth:1 }}
                  ]
                }},
                options: {{
                  responsive:true,
                  plugins: {{
                    legend:{{ position:'top' }},
                    tooltip:{{ callbacks:{{ label:function(ctx){{ return ctx.dataset.label+': '+ctx.parsed.y.toLocaleString('es-ES'); }} }} }}
                  }},
                  scales:{{ y:{{ beginAtZero:true, ticks:{{ callback:function(v){{ return v.toLocaleString('es-ES'); }} }} }} }}
                }}
              }});
            }})();
            </script>"""

        sections += f"""
        <details class="table-detail">
          <summary><span class="tbl-name">{html_lib.escape(str(tabla), quote=True)}</span>{badge_html}</summary>
          <div class="detail-body">{detail_block}{chart_block}</div>
        </details>"""

    if current_service:
        sections += "</div>"
    return sections

gen_date     = datetime.now().strftime("%d/%m/%Y %H:%M")
summary_html = build_summary_table()
details_html = build_detail_sections()

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Certificación ALL — {DOMINIO.upper()}</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.2/dist/chart.umd.min.js"></script>
<style>
  *,*::before,*::after{{box-sizing:border-box;margin:0;padding:0}}
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#f0f2f5;color:#212529}}
  .header{{background:linear-gradient(135deg,#1a237e,#283593);color:#fff;padding:28px 40px}}
  .header h1{{font-size:1.8rem;font-weight:700;letter-spacing:.5px}}
  .header p{{margin-top:6px;opacity:.85;font-size:.95rem}}
  .kpi-strip{{display:flex;gap:16px;padding:20px 40px;flex-wrap:wrap}}
  .kpi-card{{background:#fff;border-radius:10px;padding:16px 24px;flex:1;min-width:140px;box-shadow:0 1px 4px rgba(0,0,0,.1);text-align:center}}
  .kpi-card .kpi-val{{font-size:2rem;font-weight:700}}
  .kpi-card .kpi-lbl{{font-size:.8rem;text-transform:uppercase;color:#6c757d;margin-top:4px}}
  .kpi-card.ok .kpi-val{{color:#1e7e34}}.kpi-card.parcial .kpi-val{{color:#856404}}.kpi-card.fallo .kpi-val{{color:#c0392b}}.kpi-card.total .kpi-val{{color:#1a237e}}
  .content{{padding:0 40px 40px}}
  h2{{font-size:1.2rem;font-weight:700;margin:28px 0 12px;color:#1a237e;border-bottom:2px solid #1a237e;padding-bottom:6px}}
  .main-table,.detail-table{{width:100%;border-collapse:collapse;background:#fff;border-radius:8px;overflow:hidden;box-shadow:0 1px 4px rgba(0,0,0,.08);margin-bottom:16px}}
  .main-table th,.detail-table th{{background:#1a237e;color:#fff;padding:10px 14px;text-align:left;font-size:.85rem;text-transform:uppercase;letter-spacing:.4px}}
  .main-table td,.detail-table td{{padding:9px 14px;border-bottom:1px solid #e9ecef;font-size:.9rem}}
  .main-table tr:last-child td,.detail-table tr:last-child td{{border-bottom:none}}
  .num{{text-align:right;font-variant-numeric:tabular-nums}}.ctr{{text-align:center}}
  .badge{{padding:3px 10px;border-radius:20px;font-size:.78rem;font-weight:700}}
  .badge.ok{{background:#d4edda;color:#155724}}.badge.parcial{{background:#fff3cd;color:#856404}}.badge.fallo{{background:#f8d7da;color:#721c24}}
  .service-group{{margin-bottom:24px}}
  .service-title{{font-size:1rem;font-weight:700;color:#fff;background:#37474f;padding:8px 16px;border-radius:6px 6px 0 0;margin:0}}
  .table-detail{{border:1px solid #dee2e6;border-top:none;background:#fff}}
  .table-detail summary{{display:flex;align-items:center;gap:12px;padding:10px 16px;cursor:pointer;user-select:none;background:#fafafa;border-bottom:1px solid #dee2e6;list-style:none}}
  .table-detail summary::-webkit-details-marker{{display:none}}
  .table-detail summary::before{{content:"▶";font-size:.7rem;color:#6c757d;transition:transform .2s}}
  .table-detail[open] summary::before{{transform:rotate(90deg)}}
  .tbl-name{{font-weight:600;font-size:.95rem;flex:1}}
  .detail-body{{padding:16px;background:#fdfdfd}}
  .chart-wrapper{{margin-top:16px;max-height:300px}}
  .drill-hint{{font-size:.8rem;color:#6c757d;margin-bottom:10px;line-height:1.45}}
  .drill-tree{{width:100%}}
  .drill-node{{border:1px solid #dee2e6;border-radius:6px;margin-bottom:6px;background:#fff}}
  .drill-node .drill-body{{padding:4px 8px 8px}}
  .drill-month{{margin-left:10px;border-left:3px solid #90caf9}}
  .drill-year{{margin-bottom:8px}}
  .drill-summary{{display:flex;align-items:center;flex-wrap:wrap;gap:6px 12px;padding:8px 12px;cursor:pointer;user-select:none;list-style:none;font-size:.88rem;border-radius:4px}}
  .drill-summary::-webkit-details-marker{{display:none}}
  .drill-arrow{{font-size:.65rem;color:rgba(0,0,0,.45);transition:transform .2s;min-width:1em;display:inline-block}}
  .drill-node[open]>.drill-summary .drill-arrow{{transform:rotate(90deg)}}
  .drill-label{{flex:0 0 auto;min-width:6.5em}}
  .drill-num.hdr{{font-variant-numeric:tabular-nums;font-size:.85rem;white-space:nowrap}}
  .drill-badge-wrap{{flex:0 0 auto}}
  .drill-day-table{{margin-top:4px;margin-bottom:8px}}
  .footer{{text-align:center;padding:20px;font-size:.8rem;color:#6c757d}}
</style>
</head>
<body>
<div class="header">
  <h1>Certificación ALL — SQL vs Silver QA ∪ PR</h1>
  <p>Dominio: <strong>{DOMINIO.upper()}</strong> &nbsp;|&nbsp; Datos hasta: <strong>&lt; {END_DATE_LABEL}</strong> &nbsp;|&nbsp; Silver: <strong>qa_silver_bgt ∪ pr_silver_bgt</strong> (dedup PK, PR prioridad) &nbsp;|&nbsp; Generado: <strong>{gen_date}</strong></p>
  <p style="margin-top:10px;font-size:.88rem;opacity:.92">Informe sin el <strong>último día calendario</strong> por tabla (fecha más reciente en los CSV), para comparar sin el día parcial en carga.</p>
</div>
<div class="kpi-strip">
  <div class="kpi-card total"><div class="kpi-val">{len(df_summary)}</div><div class="kpi-lbl">Tablas validadas</div></div>
  <div class="kpi-card ok"><div class="kpi-val">{total_ok}</div><div class="kpi-lbl">OK</div></div>
  <div class="kpi-card parcial"><div class="kpi-val">{total_parcial}</div><div class="kpi-lbl">Parcial (&lt;1%)</div></div>
  <div class="kpi-card fallo"><div class="kpi-val">{total_fallo}</div><div class="kpi-lbl">Fallo</div></div>
</div>
<div class="content">
  <h2>Resumen Global</h2>{summary_html}
  <h2>Detalle por Tabla</h2>{details_html}
</div>
<div class="footer">Suite ALL · Workspace QA - BGT · {DOMINIO.upper()}</div>
</body>
</html>"""

# COMMAND ----------
# ─── CELDA 4 — GUARDAR Y MOSTRAR ────────────────────────────────────────────

report_path = f"{BASE_PATH}/{DOMINIO}_all_qa_report.html"
with open(report_path, "w", encoding="utf-8") as f:
    f.write(html)

print(f"HTML guardado  : {report_path}")
print(f"Resumen        : OK={total_ok}  PARCIAL={total_parcial}  FALLO={total_fallo}")

displayHTML(html)
