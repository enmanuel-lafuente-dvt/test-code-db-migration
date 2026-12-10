# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG ─────────────────────────────────────────────────────────
# 12_all_sync_prd_to_qa.py
#
# Objetivo: Sincronizar QA Silver ← PRD Silver (dirección inversa al merge 11)
#
# Lógica:
#   - PRD = fuente (datos más recientes del incremental)
#   - QA  = destino (se reemplaza con los datos de PRD)
#   - Resultado: QA queda con los mismos datos que PRD
#                Tablas backup_qa_* y backup_pr_* NO se tocan
#                (no están en el catálogo de 33 tablas)
#
# Fases:
#   1. ANÁLISIS     — Siempre corre. Count PRD y QA por tabla, delta de filas.
#                     Sin ninguna escritura.
#   2. SYNC         — CREATE OR REPLACE TABLE qa_ref DEEP CLONE pr_ref
#                     para cada una de las 33 tablas del catálogo.
#   2b. CHECKPOINT  — qa_silver.config.load_checkpoint  ← pr_silver.config.load_checkpoint
#                     bronze_bgt.config.load_checkpoint ← pr_bronze_bgt.config.load_checkpoint
#   3. VALIDACIÓN   — count_qa_post == count_pr por tabla
#   4. INFORME HTML — Resumen ejecutivo
#
# Fases 2-4 solo corren si confirmar="Si".

dbutils.widgets.text("dominio",        "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.dropdown("confirmar",  "No", ["No", "Si"], "Ejecutar sync PRD → QA")
dbutils.widgets.text("delay_segundos", "3",  "Pausa entre tablas (s)")

DOMINIO   = dbutils.widgets.get("dominio").lower().strip()
CONFIRMAR = dbutils.widgets.get("confirmar") == "Si"
DELAY_SEC = max(0, int(dbutils.widgets.get("delay_segundos")))

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import os
import time
from datetime import datetime

from pyspark.sql import functions as F

# COMMAND ----------
# ─── CELDA 3 — Constantes y helpers ──────────────────────────────────────────

RUN_ID    = datetime.now().strftime("%Y%m%d_%H%M%S")
RUN_TS    = datetime.now().isoformat(timespec="seconds")
BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
HTML_PATH = f"{BASE_PATH}/{DOMINIO}_sync_report.html"

QA_CAT = f"qa_silver_bgt_{DOMINIO}"
PR_CAT = f"pr_silver_bgt_{DOMINIO}"
CATALOG = get_catalog(DOMINIO)

QA_CKPT        = f"{QA_CAT}.config.load_checkpoint"
PR_CKPT        = f"{PR_CAT}.config.load_checkpoint"
QA_CKPT_BRONZE = f"bronze_bgt_{DOMINIO}.config.load_checkpoint"
PR_CKPT_BRONZE = f"pr_bronze_bgt_{DOMINIO}.config.load_checkpoint"


def _qa(svc, tbl): return f"{QA_CAT}.{DOMINIO}_{svc}.{tbl}"
def _pr(svc, tbl): return f"{PR_CAT}.{DOMINIO}_{svc}.{tbl}"


def _log(msg):
    print(f"  [SYNC {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _tbl_parts(cat_key):
    svc, tbl = cat_key.split(".", 1)
    return svc, tbl.lower()


def _exists(full_tbl):
    try:
        spark.table(full_tbl).limit(0).count()
        return True
    except Exception:
        return False


def _count(full_tbl, pk_col):
    return spark.table(full_tbl).select(pk_col).count()


print(f"[SYNC] run_id={RUN_ID} | dominio={DOMINIO} | confirmar={CONFIRMAR}")
print(f"[SYNC] Catálogo: {len(CATALOG)} tablas | {QA_CAT} ← {PR_CAT}")

# COMMAND ----------
# ─── CELDA 4 — FASE 1: ANÁLISIS ──────────────────────────────────────────────

analysis_rows   = []
total_pr_rows   = 0
total_qa_rows   = 0
errors_analysis = []

print("=" * 60)
print("  FASE 1 — ANÁLISIS PRE-SYNC")
print("=" * 60)

for cat_key, cfg in CATALOG.items():
    svc, tbl = _tbl_parts(cat_key)
    pk       = cfg["pk"]
    qa_ref   = _qa(svc, tbl)
    pr_ref   = _pr(svc, tbl)

    rec = {
        "cat_key": cat_key, "servicio": svc, "tabla": tbl, "pk": pk,
        "qa_ref": qa_ref, "pr_ref": pr_ref,
        "qa_exists": False, "pr_exists": False,
        "count_qa": 0, "count_pr": 0, "delta": 0,
        "error": None,
    }

    _log(f"Analizando {cat_key}...")
    try:
        rec["pr_exists"] = _exists(pr_ref)
        rec["qa_exists"] = _exists(qa_ref)

        if not rec["pr_exists"]:
            raise RuntimeError(f"Tabla PRD no encontrada: {pr_ref}")

        rec["count_pr"] = _count(pr_ref, pk)
        if rec["qa_exists"]:
            rec["count_qa"] = _count(qa_ref, pk)

        rec["delta"] = rec["count_pr"] - rec["count_qa"]

    except Exception as e:
        rec["error"] = str(e)
        _log(f"  ERROR en análisis de {cat_key}: {e}")

    analysis_rows.append(rec)
    _log(
        f"  PRD={rec['count_pr']:,} | QA={rec['count_qa']:,} | delta={rec['delta']:+,}"
        + (f" | ERR: {rec['error']}" if rec["error"] else "")
    )
    if DELAY_SEC > 0:
        time.sleep(DELAY_SEC)

ckpt_pr_exists = _exists(PR_CKPT)
ckpt_qa_exists = _exists(QA_CKPT)
ckpt_pr_count  = spark.table(PR_CKPT).count() if ckpt_pr_exists else 0
ckpt_qa_count  = spark.table(QA_CKPT).count() if ckpt_qa_exists else 0

ckpt_bronze_pr_exists = _exists(PR_CKPT_BRONZE)
ckpt_bronze_qa_exists = _exists(QA_CKPT_BRONZE)
ckpt_bronze_pr_count  = spark.table(PR_CKPT_BRONZE).count() if ckpt_bronze_pr_exists else 0
ckpt_bronze_qa_count  = spark.table(QA_CKPT_BRONZE).count() if ckpt_bronze_qa_exists else 0

total_pr_rows   = sum(r["count_pr"] for r in analysis_rows)
total_qa_rows   = sum(r["count_qa"] for r in analysis_rows)
errors_analysis = [r for r in analysis_rows if r["error"]]

print(f"\n  ── Resumen análisis ──")
print(f"  Filas totales en PRD              : {total_pr_rows:>12,}")
print(f"  Filas totales en QA (antes)       : {total_qa_rows:>12,}")
print(f"  Delta total (PRD − QA)            : {total_pr_rows - total_qa_rows:>+12,}")
print(f"  Tablas con error                  : {len(errors_analysis):>12}")
print(f"  Checkpoint Silver PRD             : {'existe' if ckpt_pr_exists else 'NO EXISTE'} ({ckpt_pr_count} filas)")
print(f"  Checkpoint Silver QA              : {'existe' if ckpt_qa_exists else 'no existe'} ({ckpt_qa_count} filas)")
print(f"  Checkpoint Bronze PRD             : {'existe' if ckpt_bronze_pr_exists else 'NO EXISTE'} ({ckpt_bronze_pr_count} filas)")
print(f"  Checkpoint Bronze QA              : {'existe' if ckpt_bronze_qa_exists else 'no existe'} ({ckpt_bronze_qa_count} filas)")
print(f"\n  {'CONFIRMAR=Si — procediendo al sync.' if CONFIRMAR else 'CONFIRMAR=No — solo análisis. Re-ejecuta con confirmar=Si para hacer el sync.'}")

if not CONFIRMAR:
    print("  Análisis completado sin escrituras.")

# COMMAND ----------
# ─── CELDA 5 — FASES 2+2b+3: SYNC + CHECKPOINT + VALIDACIÓN ─────────────────

sync_results         = []
ckpt_sync_ok         = None
ckpt_sync_err        = None
ckpt_bronze_sync_ok  = None
ckpt_bronze_sync_err = None

if CONFIRMAR:
    print("=" * 60)
    print("  FASE 2 — SYNC: CREATE OR REPLACE TABLE qa ← DEEP CLONE pr")
    print("=" * 60)

    for rec in analysis_rows:
        svc, tbl = rec["servicio"], rec["tabla"]
        qa_ref   = rec["qa_ref"]
        pr_ref   = rec["pr_ref"]

        sres = {
            "cat_key": rec["cat_key"], "servicio": svc, "tabla": tbl,
            "count_pr": rec["count_pr"], "count_qa_pre": rec["count_qa"],
            "count_qa_post": 0, "valid_count": None,
            "sync_ok": False, "error": None,
        }

        if rec["error"]:
            sres["error"] = f"Skipped (error análisis): {rec['error']}"
            sync_results.append(sres)
            continue

        _log(f"  DEEP CLONE {pr_ref} → {qa_ref}")
        try:
            spark.sql(f"CREATE OR REPLACE TABLE {qa_ref} DEEP CLONE {pr_ref}")
            sres["sync_ok"] = True
            _log(f"  OK")
        except Exception as e:
            sres["error"] = str(e)
            _log(f"  ERROR sync {rec['cat_key']}: {e}")

        sync_results.append(sres)
        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    print("=" * 60)
    print("  FASE 2b — SYNC CHECKPOINTS Silver + Bronze")
    print("=" * 60)

    if not ckpt_pr_exists:
        ckpt_sync_ok = None
        _log(f"  SKIP Silver — checkpoint PRD no encontrado: {PR_CKPT}")
    else:
        _log(f"  DEEP CLONE {PR_CKPT} → {QA_CKPT}")
        try:
            spark.sql(f"CREATE OR REPLACE TABLE {QA_CKPT} DEEP CLONE {PR_CKPT}")
            ckpt_sync_ok = True
            _log("  Checkpoint Silver sincronizado OK")
        except Exception as e:
            ckpt_sync_ok = False
            ckpt_sync_err = str(e)
            _log(f"  ERROR checkpoint Silver: {e}")

    if not ckpt_bronze_pr_exists:
        ckpt_bronze_sync_ok = None
        _log(f"  SKIP Bronze — checkpoint PRD no encontrado: {PR_CKPT_BRONZE}")
    else:
        _log(f"  DEEP CLONE {PR_CKPT_BRONZE} → {QA_CKPT_BRONZE}")
        try:
            spark.sql(f"CREATE OR REPLACE TABLE {QA_CKPT_BRONZE} DEEP CLONE {PR_CKPT_BRONZE}")
            ckpt_bronze_sync_ok = True
            _log("  Checkpoint Bronze sincronizado OK")
        except Exception as e:
            ckpt_bronze_sync_ok = False
            ckpt_bronze_sync_err = str(e)
            _log(f"  ERROR checkpoint Bronze: {e}")

    print("=" * 60)
    print("  FASE 3 — VALIDACIÓN POST-SYNC")
    print("=" * 60)

    for sres in sync_results:
        if sres.get("error") or not sres["sync_ok"]:
            _log(f"  SKIP validación {sres['cat_key']} (error en sync)")
            continue

        svc, tbl = sres["servicio"], sres["tabla"]
        pk       = CATALOG[sres["cat_key"]]["pk"]
        qa_ref   = _qa(svc, tbl)

        _log(f"  Validando {sres['cat_key']}...")
        try:
            count_qa_post        = _count(qa_ref, pk)
            sres["count_qa_post"] = count_qa_post
            sres["valid_count"]   = (count_qa_post == sres["count_pr"])
            _log(
                f"  QA post={count_qa_post:,} | PRD={sres['count_pr']:,} | "
                f"match={'✓' if sres['valid_count'] else '✗'}"
            )
        except Exception as e:
            sres["error"] = str(e)
            _log(f"  ERROR validación {sres['cat_key']}: {e}")

        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── CELDA 6 — INFORME HTML ───────────────────────────────────────────────────

gen_date = datetime.now().strftime("%d/%m/%Y %H:%M")


def _badge(ok):
    if ok is True:  return '<span class="badge ok">OK</span>'
    if ok is False: return '<span class="badge fail">FALLO</span>'
    return '<span class="badge na">N/A</span>'


def _num(v):
    try:    return f"{int(v):,}"
    except: return str(v)


def _delta_cell(delta):
    cls  = "pos" if delta > 0 else ("neg" if delta < 0 else "zero")
    sign = "+" if delta > 0 else ""
    return f'<td class="num delta {cls}">{sign}{delta:,}</td>'


def _analysis_rows_html():
    rows = []
    for r in analysis_rows:
        if r["error"]:
            rows.append(
                f"<tr><td><code>{r['servicio']}</code></td>"
                f"<td><strong>{r['tabla']}</strong></td>"
                f"<td colspan='3' class='err'>{html_lib.escape(r['error'])}</td></tr>"
            )
        else:
            rows.append(
                f"<tr>"
                f"<td><code>{r['servicio']}</code></td>"
                f"<td><strong>{r['tabla']}</strong></td>"
                f"<td class='num'>{_num(r['count_qa'])}</td>"
                f"<td class='num hi'>{_num(r['count_pr'])}</td>"
                f"{_delta_cell(r['delta'])}"
                f"</tr>"
            )
    return "\n".join(rows)


def _sync_rows_html():
    if not sync_results:
        return "<tr><td colspan='6' class='muted'>No ejecutado (confirmar=No).</td></tr>"
    rows = []
    for s in sync_results:
        err = s.get("error") or ""
        if err:
            rows.append(
                f"<tr><td><code>{s['servicio']}</code></td>"
                f"<td><strong>{s['tabla']}</strong></td>"
                f"<td colspan='4' class='err'>{html_lib.escape(err)}</td></tr>"
            )
            continue
        rows.append(
            f"<tr>"
            f"<td><code>{s['servicio']}</code></td>"
            f"<td><strong>{s['tabla']}</strong></td>"
            f"<td class='num'>{_num(s['count_qa_pre'])}</td>"
            f"<td class='num hi'>{_num(s['count_pr'])}</td>"
            f"<td class='num'>{_num(s['count_qa_post'])}</td>"
            f"<td class='ctr'>{_badge(s['valid_count'])}</td>"
            f"</tr>"
        )
    return "\n".join(rows)


def _kpi(label, value, cls=""):
    return f'<div class="kpi {cls}"><div class="kpi-val">{value}</div><div class="kpi-lbl">{label}</div></div>'


def _overview_kpis():
    n_ok  = sum(1 for r in analysis_rows if not r["error"])
    n_err = len(errors_analysis)
    valid_all = all(
        s.get("valid_count")
        for s in sync_results
        if not s.get("error") and s.get("sync_ok")
    ) if sync_results else None
    estado   = "✓ Completado" if (sync_results and valid_all) else ("✗ Con errores" if (sync_results and valid_all is False) else "Análisis")
    cls_est  = "kpi-ok" if (sync_results and valid_all) else ("kpi-fail" if (sync_results and valid_all is False) else "kpi-neutral")
    def _ckpt_lbl(ok, pr_exists):
        if ok is True:  return "✓ Sincronizado"
        if ok is False: return "✗ Error"
        return "SKIP (no existe)" if (CONFIRMAR and not pr_exists) else "—"
    def _ckpt_cls(ok):
        return "kpi-ok" if ok is True else ("kpi-fail" if ok is False else "kpi-neutral")
    return "".join([
        _kpi("Tablas analizadas",  str(n_ok),                             "kpi-neutral"),
        _kpi("Errores",            str(n_err),                            "kpi-ok" if n_err == 0 else "kpi-fail"),
        _kpi("Filas PRD (fuente)", f"{total_pr_rows:,}",                  "kpi-neutral"),
        _kpi("Delta total",        f"{total_pr_rows - total_qa_rows:+,}", "kpi-neutral"),
        _kpi("Ckpt Silver",        _ckpt_lbl(ckpt_sync_ok, ckpt_pr_exists),               _ckpt_cls(ckpt_sync_ok)),
        _kpi("Ckpt Bronze",        _ckpt_lbl(ckpt_bronze_sync_ok, ckpt_bronze_pr_exists), _ckpt_cls(ckpt_bronze_sync_ok)),
        _kpi("Estado",             estado,                                cls_est),
    ])


sync_section_title = "SYNC + VALIDACIÓN EJECUTADOS" if sync_results else "SYNC NO EJECUTADO (confirmar=No)"

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sync PRD→QA — {DOMINIO.upper()}</title>
<style>
  *{{box-sizing:border-box}}
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#eef2f5;color:#222;margin:0}}
  .header{{background:linear-gradient(135deg,#1b5e20,#2e7d32);color:#fff;padding:22px 28px}}
  .header h1{{font-size:1.35rem;margin:0 0 6px}}
  .header p{{margin:0;font-size:.87rem;opacity:.9}}
  .content{{padding:20px 28px 40px;max-width:1200px;margin:0 auto}}
  .kpis{{display:flex;flex-wrap:wrap;gap:12px;margin-bottom:24px}}
  .kpi{{background:#fff;border-radius:8px;padding:12px 18px;min-width:140px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .kpi-val{{font-size:1.5rem;font-weight:700}}
  .kpi-lbl{{font-size:.75rem;color:#607d8b;margin-top:2px}}
  .kpi-ok .kpi-val{{color:#2e7d32}}
  .kpi-fail .kpi-val{{color:#c62828}}
  .kpi-neutral .kpi-val{{color:#1565c0}}
  .section{{background:#fff;border-radius:10px;padding:16px 18px;margin-bottom:22px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .section h2{{font-size:1rem;margin:0 0 12px;color:#1b5e20;border-bottom:1px solid #e3e8f0;padding-bottom:8px}}
  table{{border-collapse:collapse;width:100%;font-size:.84rem}}
  th{{background:#f5f7fa;padding:7px 10px;text-align:left;border-bottom:2px solid #e0e0e0;white-space:nowrap}}
  td{{padding:6px 10px;border-bottom:1px solid #f0f0f0;vertical-align:middle}}
  tr:hover td{{background:#f9fbff}}
  .num{{text-align:right;font-variant-numeric:tabular-nums}}
  .hi{{font-weight:700;color:#1565c0}}
  .ctr{{text-align:center}}
  .muted{{color:#9e9e9e;font-style:italic}}
  .err{{color:#c62828;font-size:.82rem}}
  .delta.pos{{color:#2e7d32;font-weight:700}}
  .delta.neg{{color:#c62828;font-weight:700}}
  .delta.zero{{color:#9e9e9e}}
  .badge{{font-size:.72rem;padding:2px 8px;border-radius:10px;font-weight:700;white-space:nowrap}}
  .badge.ok{{background:#c8e6c9;color:#1b5e20}}
  .badge.fail{{background:#ffcdd2;color:#b71c1c}}
  .badge.na{{background:#eceff1;color:#607d8b}}
  .note{{background:#e8f5e9;padding:10px 14px;border-radius:6px;font-size:.83rem;margin-top:12px;color:#2e7d32;border-left:4px solid #4caf50}}
  .warn-box{{background:#fff8e1;padding:10px 14px;border-radius:6px;font-size:.83rem;margin-top:12px;color:#5d4037;border-left:4px solid #ffc107}}
  .footer{{text-align:center;padding:14px;font-size:.78rem;color:#9e9e9e}}
</style>
</head>
<body>
<div class="header">
  <h1>Sync PRD → QA — {DOMINIO.upper()}</h1>
  <p>
    Fuente PRD: <strong>{PR_CAT}</strong> &nbsp;|&nbsp;
    Destino QA: <strong>{QA_CAT}</strong> &nbsp;|&nbsp;
    run_id: <strong>{RUN_ID}</strong> &nbsp;|&nbsp;
    Generado: {gen_date}
  </p>
  <p style="margin-top:6px;font-size:.82rem">
    Estrategia: <code>CREATE OR REPLACE TABLE qa_ref DEEP CLONE pr_ref</code>
    para cada una de las {len(CATALOG)} tablas del catálogo.
    Las tablas <code>backup_qa_*</code> y <code>backup_pr_*</code> no se tocan (no están en el catálogo).
  </p>
</div>
<div class="content">

  <div class="kpis">{_overview_kpis()}</div>

  <div class="section">
    <h2>Análisis pre-sync — detalle por tabla</h2>
    <table>
      <thead>
        <tr>
          <th>Servicio</th><th>Tabla</th>
          <th>QA filas (antes)</th><th>PRD filas (fuente)</th><th>Delta ↑</th>
        </tr>
      </thead>
      <tbody>{_analysis_rows_html()}</tbody>
    </table>
    <p class="note">Delta = PRD − QA antes del sync. Positivo: QA recibirá filas nuevas. Negativo: QA tenía más filas que PRD (se sobreescribe igualmente).</p>
  </div>

  <div class="section">
    <h2>{sync_section_title}</h2>
    {"" if sync_results else '<p class="muted">Re-ejecuta con confirmar=Si para lanzar el sync.</p>'}
    {"" if not sync_results else f"""
    <table>
      <thead>
        <tr>
          <th>Servicio</th><th>Tabla</th>
          <th>QA pre</th><th>PRD (fuente)</th><th>QA post</th><th>Count OK</th>
        </tr>
      </thead>
      <tbody>{_sync_rows_html()}</tbody>
    </table>
    """}
    {"" if not sync_results else
     ('<p class="note">Todas las validaciones superadas. QA Silver está sincronizado con PRD Silver.</p>'
      if all(s.get("valid_count") for s in sync_results if not s.get("error") and s.get("sync_ok"))
      else '<p class="warn-box">Algunas validaciones fallaron. Revisa los errores antes de continuar.</p>')}
  </div>

  <div class="section">
    <h2>Checkpoints Silver + Bronze</h2>
    <table>
      <thead><tr><th>Capa</th><th>Operación</th><th>Filas PRD</th><th>Estado</th></tr></thead>
      <tbody>
        <tr>
          <td><strong>Silver</strong></td>
          <td><code>{PR_CKPT}</code> → <code>{QA_CKPT}</code></td>
          <td class="num">{_num(ckpt_pr_count)}</td>
          <td class="ctr">
            {"" if CONFIRMAR else '<span class="badge na">No ejecutado</span>'}
            {"" if not CONFIRMAR else _badge(ckpt_sync_ok)}
          </td>
        </tr>
        <tr>
          <td><strong>Bronze</strong></td>
          <td><code>{PR_CKPT_BRONZE}</code> → <code>{QA_CKPT_BRONZE}</code></td>
          <td class="num">{_num(ckpt_bronze_pr_count)}</td>
          <td class="ctr">
            {"" if CONFIRMAR else '<span class="badge na">No ejecutado</span>'}
            {"" if not CONFIRMAR else _badge(ckpt_bronze_sync_ok)}
          </td>
        </tr>
      </tbody>
    </table>
    {"" if not (CONFIRMAR and ckpt_sync_ok is False) else
     f'<p class="warn-box">Error checkpoint Silver: {html_lib.escape(ckpt_sync_err or "")}</p>'}
    {"" if not (CONFIRMAR and ckpt_sync_ok is None and not ckpt_pr_exists) else
     '<p class="warn-box">Checkpoint Silver PRD no existe. Verifica que el catálogo PR tiene el schema <code>config</code>.</p>'}
    {"" if not (CONFIRMAR and ckpt_bronze_sync_ok is False) else
     f'<p class="warn-box">Error checkpoint Bronze: {html_lib.escape(ckpt_bronze_sync_err or "")}</p>'}
    {"" if not (CONFIRMAR and ckpt_bronze_sync_ok is None and not ckpt_bronze_pr_exists) else
     f'<p class="warn-box">Checkpoint Bronze PRD no existe. Verifica que el catálogo <code>{PR_CKPT_BRONZE}</code> tiene el schema <code>config</code>.</p>'}
  </div>

</div>
<div class="footer">
  12_all_sync_prd_to_qa · run_id={RUN_ID} · dominio={DOMINIO} · {gen_date}
</div>
</body>
</html>"""

os.makedirs(BASE_PATH, exist_ok=True)
with open(HTML_PATH, "w", encoding="utf-8") as f:
    f.write(html)

print(f"{'=' * 60}")
print(f"  HTML : {HTML_PATH}")
print(f"{'=' * 60}")

displayHTML(html)
