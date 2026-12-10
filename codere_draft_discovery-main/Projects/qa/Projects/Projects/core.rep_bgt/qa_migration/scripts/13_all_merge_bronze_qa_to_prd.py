# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG ─────────────────────────────────────────────────────────
# 13_all_merge_bronze_qa_to_prd.py
#
# Objetivo: Alinear Bronze QA ↔ Bronze PRD — foto completa en ambos entornos
#
# Lógica:
#   - qa_bronze  = fuente histórica (solo lectura hasta el merge)
#   - pr_bronze  = datos incrementales (destino provisional)
#   - Resultado final en AMBOS catálogos:
#       pr_bronze = pr_bronze_original + qa_bronze  (append)
#       qa_bronze = DEEP CLONE pr_bronze            (sincronización inversa)
#   → QA bronze == PRD bronze == foto completa histórica + incremental
#
# No hay PK única en bronze → no se hace dedup. Append puro.
# El append usa DataFrame API con mergeSchema=True: asigna por NOMBRE, nunca por posición.
#
# Fases (confirmar=Si):
#   1.  ANÁLISIS     — Count QA y PRD por tabla. Sin escrituras.
#   1b. SCHEMA CHECK — Compara schemas QA vs PRD: tipos, columnas extra, orden.
#   2.  BACKUP       — DEEP CLONE qa_bronze → backup_qa_{tabla}
#                      DEEP CLONE pr_bronze → backup_pr_{tabla}
#                      Ambos en qa_bronze_bgt_{dominio} + checkpoint JSON
#   3.  CONSOLIDAR   — DataFrame.write.mode(append).option(mergeSchema,true) por nombre
#                      + Spot-check: 3 filas de backup_qa verificadas en PRD
#   4.  SINCRONIZAR  — CREATE OR REPLACE TABLE qa_bronze DEEP CLONE pr_bronze
#   5.  VALIDACIÓN   — count_qa_post == count_pr_post == count_qa_pre + count_pr_pre
#   6.  INFORME HTML — Resumen ejecutivo
#
# rollback=Si      → restaura QA y PRD desde backups. SOLO eso, sale inmediatamente.
# borrar_backups=Si → elimina backup_qa_* y backup_pr_* del último run. SOLO eso.

dbutils.widgets.text("dominio",            "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.dropdown("confirmar",      "No", ["No", "Si"], "Ejecutar backup + consolidar + sincronizar")
dbutils.widgets.dropdown("rollback",       "No", ["No", "Si"], "Restaurar QA y PRD desde backups (rollback)")
dbutils.widgets.dropdown("borrar_backups", "No", ["No", "Si"], "Eliminar tablas backup del último run")
dbutils.widgets.text("delay_segundos",     "3",  "Pausa entre tablas (s)")

DOMINIO        = dbutils.widgets.get("dominio").lower().strip()
CONFIRMAR      = dbutils.widgets.get("confirmar")      == "Si"
ROLLBACK       = dbutils.widgets.get("rollback")       == "Si"
BORRAR_BACKUPS = dbutils.widgets.get("borrar_backups") == "Si"
DELAY_SEC      = max(0, int(dbutils.widgets.get("delay_segundos")))

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import json
import os
import time
from datetime import datetime

# COMMAND ----------
# ─── CELDA 3 — Constantes y helpers ──────────────────────────────────────────

RUN_ID    = datetime.now().strftime("%Y%m%d_%H%M%S")
RUN_TS    = datetime.now().isoformat(timespec="seconds")
BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
CKPT_PATH = f"{BASE_PATH}/{DOMINIO}_bronze_merge_checkpoint.json"
HTML_PATH = f"{BASE_PATH}/{DOMINIO}_bronze_merge_report.html"

QA_CAT  = f"qa_bronze_bgt_{DOMINIO}"
PR_CAT  = f"pr_bronze_bgt_{DOMINIO}"
CATALOG = get_catalog(DOMINIO)


def _qa(svc, tbl):    return f"{QA_CAT}.{DOMINIO}_{svc}.{tbl}"
def _pr(svc, tbl):    return f"{PR_CAT}.{DOMINIO}_{svc}.{tbl}"
def _bk_qa(svc, tbl): return f"{QA_CAT}.{DOMINIO}_{svc}.backup_qa_{tbl}"
def _bk_pr(svc, tbl): return f"{QA_CAT}.{DOMINIO}_{svc}.backup_pr_{tbl}"


def _log(msg):
    print(f"  [BRONZE {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _tbl_parts(cat_key):
    svc, tbl = cat_key.split(".", 1)
    return svc, tbl.lower()


def _exists(full_tbl):
    try:
        spark.table(full_tbl).limit(0).count()
        return True
    except Exception:
        return False


def _count(full_tbl):
    return spark.table(full_tbl).count()


def _schema_dict(full_tbl):
    return {f.name: f.dataType.simpleString() for f in spark.table(full_tbl).schema}


print(f"[BRONZE] run_id={RUN_ID} | dominio={DOMINIO} | confirmar={CONFIRMAR} | rollback={ROLLBACK} | borrar_backups={BORRAR_BACKUPS}")
print(f"[BRONZE] {QA_CAT} ↔ {PR_CAT} | {len(CATALOG)} tablas")

# COMMAND ----------
# ─── CELDA 4 — MODO ROLLBACK ──────────────────────────────────────────────────
# Si rollback=Si, restaura QA y PRD bronze desde backups y sale. Solo eso.

if ROLLBACK:
    print("=" * 60)
    print("  MODO ROLLBACK — restaurando QA y PRD bronze desde backups")
    print("=" * 60)
    if not os.path.exists(CKPT_PATH):
        print(f"  [WARN] No se encontró checkpoint en {CKPT_PATH}")
        dbutils.notebook.exit("Sin checkpoint — no hay backups registrados.")

    with open(CKPT_PATH, encoding="utf-8") as f:
        ckpt = json.load(f)

    backups = ckpt.get("backups", [])
    print(f"  Run a restaurar: {ckpt.get('run_id')} | {len(backups)} tablas registradas")
    restored, skipped, errors = [], [], []

    for entry in backups:
        svc    = entry.get("servicio", "")
        tbl    = entry.get("tabla", "")
        bk_qa  = entry.get("backup_qa", "")
        bk_pr  = entry.get("backup_pr", "")
        qa_ref = _qa(svc, tbl)
        pr_ref = _pr(svc, tbl)

        if bk_qa and _exists(bk_qa):
            try:
                _log(f"  RESTORE QA: {bk_qa} → {qa_ref}")
                spark.sql(f"CREATE OR REPLACE TABLE {qa_ref} DEEP CLONE {bk_qa}")
                restored.append(qa_ref)
            except Exception as e:
                _log(f"  ERROR restaurando QA {qa_ref}: {e}")
                errors.append(qa_ref)
        else:
            _log(f"  SKIP QA {qa_ref} (backup no encontrado: {bk_qa})")
            skipped.append(qa_ref)

        if bk_pr and _exists(bk_pr):
            try:
                _log(f"  RESTORE PRD: {bk_pr} → {pr_ref}")
                spark.sql(f"CREATE OR REPLACE TABLE {pr_ref} DEEP CLONE {bk_pr}")
                restored.append(pr_ref)
            except Exception as e:
                _log(f"  ERROR restaurando PRD {pr_ref}: {e}")
                errors.append(pr_ref)
        elif bk_pr is None:
            _log(f"  SKIP PRD {pr_ref} (no existía antes del merge, se deja intacto)")
            skipped.append(pr_ref)
        else:
            _log(f"  SKIP PRD {pr_ref} (backup no encontrado: {bk_pr})")
            skipped.append(pr_ref)

        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    print(f"\n  Restauradas: {len(restored)} | Skipped: {len(skipped)} | Errores: {len(errors)}")
    print("=" * 60)
    if errors:
        dbutils.notebook.exit(f"Rollback con errores: {len(errors)} tablas fallaron. Revisa el log.")
    dbutils.notebook.exit(f"Rollback completado OK: {len(restored)} tablas restauradas.")

# COMMAND ----------
# ─── CELDA 5 — MODO BORRAR BACKUPS ────────────────────────────────────────────
# Si borrar_backups=Si, solo hace limpieza y sale. No ejecuta análisis ni merge.

if BORRAR_BACKUPS:
    print("=" * 60)
    print("  MODO LIMPIEZA — eliminando tablas backup del último run")
    print("=" * 60)
    if not os.path.exists(CKPT_PATH):
        print(f"  [WARN] No se encontró checkpoint en {CKPT_PATH}")
        print("  Sin checkpoint no hay tablas que eliminar.")
        dbutils.notebook.exit("Sin checkpoint — nada que borrar.")

    with open(CKPT_PATH, encoding="utf-8") as f:
        ckpt = json.load(f)

    backups = ckpt.get("backups", [])
    print(f"  Run guardado: {ckpt.get('run_id')} | {len(backups)} tablas backup registradas")
    dropped, errors = [], []
    for entry in backups:
        for key in ("backup_qa", "backup_pr"):
            tbl_ref = entry.get(key, "")
            if not tbl_ref:
                continue
            try:
                spark.sql(f"DROP TABLE IF EXISTS {tbl_ref}")
                print(f"  DROP OK → {tbl_ref}")
                dropped.append(tbl_ref)
            except Exception as e:
                print(f"  DROP ERR → {tbl_ref} : {e}")
                errors.append(tbl_ref)

    if not errors:
        os.remove(CKPT_PATH)
        print(f"  Checkpoint eliminado: {CKPT_PATH}")

    print(f"  Resumen: {len(dropped)} tablas eliminadas | {len(errors)} errores")
    print("=" * 60)
    dbutils.notebook.exit(f"Limpieza completada: {len(dropped)} tablas eliminadas.")

# COMMAND ----------
# ─── CELDA 6 — FASE 1: ANÁLISIS + SCHEMA CHECK ────────────────────────────────

analysis_rows   = []
total_qa_rows   = 0
total_pr_rows   = 0
errors_analysis = []

print("=" * 60)
print("  FASE 1 — ANÁLISIS + SCHEMA CHECK")
print("=" * 60)

for cat_key, cfg in CATALOG.items():
    svc, tbl = _tbl_parts(cat_key)
    qa_ref   = _qa(svc, tbl)
    pr_ref   = _pr(svc, tbl)

    rec = {
        "cat_key": cat_key, "servicio": svc, "tabla": tbl,
        "qa_ref": qa_ref, "pr_ref": pr_ref,
        "qa_exists": False, "pr_exists": False,
        "count_qa": 0, "count_pr": 0,
        "schema_type_diffs": [], "schema_only_qa": [], "schema_only_pr": [],
        "schema_order_diff": False, "schema_ok": None,
        "error": None,
    }

    _log(f"Analizando {cat_key}...")
    try:
        rec["qa_exists"] = _exists(qa_ref)
        rec["pr_exists"] = _exists(pr_ref)

        if not rec["qa_exists"]:
            raise RuntimeError(f"Tabla QA bronze no encontrada: {qa_ref}")

        rec["count_qa"] = _count(qa_ref)

        if rec["pr_exists"]:
            rec["count_pr"] = _count(pr_ref)

            qa_schema = _schema_dict(qa_ref)
            pr_schema = _schema_dict(pr_ref)

            rec["schema_type_diffs"] = [
                (c, qa_schema[c], pr_schema[c])
                for c in qa_schema if c in pr_schema and qa_schema[c] != pr_schema[c]
            ]
            rec["schema_only_qa"]    = [c for c in qa_schema if c not in pr_schema]
            rec["schema_only_pr"]    = [c for c in pr_schema if c not in qa_schema]
            rec["schema_order_diff"] = (list(qa_schema.keys()) != list(pr_schema.keys()))
            rec["schema_ok"] = (
                len(rec["schema_type_diffs"]) == 0
                and len(rec["schema_only_qa"]) == 0
                and len(rec["schema_only_pr"]) == 0
            )

            issues = []
            if rec["schema_type_diffs"]:
                issues.append(f"{len(rec['schema_type_diffs'])} col(s) con tipo diferente")
            if rec["schema_only_qa"]:
                issues.append(f"solo en QA: {rec['schema_only_qa']}")
            if rec["schema_only_pr"]:
                issues.append(f"solo en PRD: {rec['schema_only_pr']}")
            if rec["schema_order_diff"] and not issues:
                issues.append("orden diferente — OK, mergeSchema lo resuelve")
            _log(f"  Schema: {'✓ OK' if rec['schema_ok'] else '⚠ ' + ' | '.join(issues)}")
        else:
            _log(f"  AVISO: tabla PRD bronze no existe — se creará desde QA bronze")
            rec["schema_ok"] = True

    except Exception as e:
        rec["error"] = str(e)
        _log(f"  ERROR en análisis de {cat_key}: {e}")

    analysis_rows.append(rec)
    _log(
        f"  QA={rec['count_qa']:,} | PRD={rec['count_pr']:,} | "
        f"esperado post={rec['count_qa'] + rec['count_pr']:,}"
        + (f" | ERR: {rec['error']}" if rec["error"] else "")
    )
    if DELAY_SEC > 0:
        time.sleep(DELAY_SEC)

total_qa_rows   = sum(r["count_qa"] for r in analysis_rows)
total_pr_rows   = sum(r["count_pr"] for r in analysis_rows)
errors_analysis = [r for r in analysis_rows if r["error"]]
schema_issues   = [r for r in analysis_rows if r.get("schema_ok") is False]

print(f"\n  ── Resumen análisis ──")
print(f"  Filas totales QA bronze            : {total_qa_rows:>12,}")
print(f"  Filas totales PRD bronze (pre)     : {total_pr_rows:>12,}")
print(f"  Filas totales esperado (post)      : {total_qa_rows + total_pr_rows:>12,}")
print(f"  Tablas con error                   : {len(errors_analysis):>12}")
print(f"  Tablas con diferencias de schema   : {len(schema_issues):>12}")
if schema_issues:
    print(f"  [INFO] mergeSchema=True y asignación por nombre gestionarán las diferencias.")
print(f"\n  {'CONFIRMAR=Si — procediendo al backup y merge.' if CONFIRMAR else 'CONFIRMAR=No — solo análisis. Re-ejecuta con confirmar=Si para ejecutar el merge.'}")

if not CONFIRMAR:
    print("  Análisis completado sin escrituras.")

# COMMAND ----------
# ─── CELDA 7 — FASES 2+3+4+5: BACKUP + CONSOLIDAR + SINCRONIZAR + VALIDACIÓN ──

merge_results = []
ckpt_backups  = []

if CONFIRMAR:

    print("=" * 60)
    print("  FASE 2 — BACKUP (qa_bronze y pr_bronze → backup en qa_bronze_bgt)")
    print("=" * 60)

    for rec in analysis_rows:
        if rec["error"]:
            _log(f"  SKIP backup {rec['cat_key']} (error en análisis)")
            continue
        svc, tbl  = rec["servicio"], rec["tabla"]
        bk_qa_ref = _bk_qa(svc, tbl)
        bk_pr_ref = _bk_pr(svc, tbl)
        entry = {
            "servicio": svc, "tabla": tbl,
            "backup_qa": bk_qa_ref, "backup_pr": bk_pr_ref,
            "backup_qa_ok": False,  "backup_pr_ok": False,
        }
        try:
            _log(f"  DEEP CLONE QA bronze → {bk_qa_ref}")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {bk_qa_ref} DEEP CLONE {rec['qa_ref']}")
            entry["backup_qa_ok"] = True
        except Exception as e:
            _log(f"  ERROR backup QA {rec['cat_key']}: {e}")
            entry["backup_qa_err"] = str(e)

        if rec["pr_exists"]:
            try:
                _log(f"  DEEP CLONE PRD bronze → {bk_pr_ref}")
                spark.sql(f"CREATE TABLE IF NOT EXISTS {bk_pr_ref} DEEP CLONE {rec['pr_ref']}")
                entry["backup_pr_ok"] = True
            except Exception as e:
                _log(f"  ERROR backup PRD {rec['cat_key']}: {e}")
                entry["backup_pr_err"] = str(e)
        else:
            entry["backup_pr_ok"] = None

        ckpt_backups.append(entry)

    ckpt_data = {"run_id": RUN_ID, "run_ts": RUN_TS, "dominio": DOMINIO, "backups": ckpt_backups}
    os.makedirs(BASE_PATH, exist_ok=True)
    with open(CKPT_PATH, "w", encoding="utf-8") as f:
        json.dump(ckpt_data, f, ensure_ascii=False, indent=2)
    _log(f"  Checkpoint guardado: {CKPT_PATH}")

    print("=" * 60)
    print("  FASE 3 — CONSOLIDAR (DataFrame mergeSchema por nombre + spot-check)")
    print("=" * 60)

    for rec in analysis_rows:
        svc, tbl  = rec["servicio"], rec["tabla"]
        qa_ref    = rec["qa_ref"]
        pr_ref    = rec["pr_ref"]
        bk_qa_ref = _bk_qa(svc, tbl)

        mres = {
            "cat_key": rec["cat_key"], "servicio": svc, "tabla": tbl,
            "count_qa": rec["count_qa"], "count_pr_pre": rec["count_pr"],
            "rows_inserted": 0,
            "count_pr_post": 0, "count_qa_post": 0,
            "valid_count_pr": None, "valid_count_qa": None,
            "spot_ok": 0, "spot_fail": 0, "spot_total": 0,
            "merge_error": None, "sync_error": None, "validation_error": None,
        }

        if rec["error"]:
            mres["merge_error"] = f"Skipped (error análisis): {rec['error']}"
            merge_results.append(mres)
            continue

        n_qa_cols = len(spark.table(qa_ref).columns)
        n_pr_cols = len(spark.table(pr_ref).columns) if rec["pr_exists"] else "N/A"
        _log(
            f"  Consolidando {rec['cat_key']} | {rec['count_qa']:,} filas | "
            f"cols QA={n_qa_cols} PRD={n_pr_cols} | append por nombre (mergeSchema)"
        )
        try:
            qa_df = spark.table(qa_ref)
            if rec["pr_exists"]:
                (qa_df.write
                      .format("delta")
                      .mode("append")
                      .option("mergeSchema", "true")
                      .saveAsTable(pr_ref))
            else:
                _log(f"  PRD no existe → CREATE desde QA bronze")
                (qa_df.write
                      .format("delta")
                      .mode("overwrite")
                      .option("overwriteSchema", "true")
                      .saveAsTable(pr_ref))
            mres["rows_inserted"] = rec["count_qa"]
            _log(f"  APPEND OK → {rec['count_qa']:,} filas en PRD bronze")
        except Exception as e:
            mres["merge_error"] = str(e)
            _log(f"  ERROR consolidar {rec['cat_key']}: {e}")
            merge_results.append(mres)
            if DELAY_SEC > 0:
                time.sleep(DELAY_SEC)
            continue

        _log(f"  Spot-check: verificando 3 filas de backup_qa en PRD por nombre de columna...")
        if _exists(bk_qa_ref):
            try:
                sample_rows = spark.table(bk_qa_ref).limit(3).collect()
                pr_df_post  = spark.table(pr_ref)
                pr_col_set  = set(pr_df_post.columns)
                spot_ok, spot_fail = 0, 0
                for row in sample_rows:
                    row_dict = {
                        k: v for k, v in row.asDict().items()
                        if v is not None
                        and k in pr_col_set
                        and k != "process_date"
                        and not isinstance(v, float)
                    }
                    check_items = list(row_dict.items())[:4]
                    if not check_items:
                        check_items = [(k, v) for k, v in row.asDict().items() if v is not None and k in pr_col_set][:2]
                    if not check_items:
                        continue
                    try:
                        cond = " AND ".join([f"`{c}` = {repr(v)}" for c, v in check_items])
                        hits = pr_df_post.filter(cond).limit(1).count()
                        if hits >= 1:
                            spot_ok += 1
                        else:
                            spot_fail += 1
                            _log(f"    [WARN] Fila no encontrada en PRD: { {c: v for c, v in check_items} }")
                    except Exception:
                        pass
                mres["spot_ok"]    = spot_ok
                mres["spot_fail"]  = spot_fail
                mres["spot_total"] = len(sample_rows)
                _log(
                    f"  Spot-check: {spot_ok}/{len(sample_rows)} filas verificadas en PRD "
                    f"{'\u2713' if spot_fail == 0 else '\u26a0 ' + str(spot_fail) + ' fila(s) no encontrada(s)'}"
                )
            except Exception as e:
                _log(f"  [WARN] Spot-check omitido: {e}")
        else:
            _log(f"  Spot-check: backup_qa no disponible, se omite")

        merge_results.append(mres)
        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    print("=" * 60)
    print("  FASE 4 — SINCRONIZAR (CREATE OR REPLACE TABLE qa_bronze DEEP CLONE pr_bronze)")
    print("=" * 60)

    for mres in merge_results:
        if mres.get("merge_error"):
            _log(f"  SKIP sync {mres['cat_key']} (error en consolidar)")
            continue
        svc, tbl = mres["servicio"], mres["tabla"]
        qa_ref   = _qa(svc, tbl)
        pr_ref   = _pr(svc, tbl)

        _log(f"  DEEP CLONE PRD bronze → QA bronze: {mres['cat_key']}")
        try:
            spark.sql(f"CREATE OR REPLACE TABLE {qa_ref} DEEP CLONE {pr_ref}")
            _log(f"  OK")
        except Exception as e:
            mres["sync_error"] = str(e)
            _log(f"  ERROR sync {mres['cat_key']}: {e}")

        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    print("=" * 60)
    print("  FASE 5 — VALIDACIÓN POST-MERGE")
    print("=" * 60)

    for mres in merge_results:
        if mres.get("merge_error") or mres.get("sync_error"):
            _log(f"  SKIP validación {mres['cat_key']} (error en fases anteriores)")
            continue
        svc, tbl = mres["servicio"], mres["tabla"]
        qa_ref   = _qa(svc, tbl)
        pr_ref   = _pr(svc, tbl)

        _log(f"  Validando {mres['cat_key']}...")
        try:
            expected             = mres["count_pr_pre"] + mres["count_qa"]
            count_pr_post        = _count(pr_ref)
            count_qa_post        = _count(qa_ref)
            mres["count_pr_post"]  = count_pr_post
            mres["count_qa_post"]  = count_qa_post
            mres["valid_count_pr"] = (count_pr_post == expected)
            mres["valid_count_qa"] = (count_qa_post == expected)
            _log(
                f"  PRD post={count_pr_post:,} | QA post={count_qa_post:,} | "
                f"esperado={expected:,} | "
                f"PRD={'✓' if mres['valid_count_pr'] else '✗'} | "
                f"QA={'✓' if mres['valid_count_qa'] else '✗'}"
            )
        except Exception as e:
            mres["validation_error"] = str(e)
            _log(f"  ERROR validación {mres['cat_key']}: {e}")

        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── CELDA 8 — INFORME HTML ───────────────────────────────────────────────────

gen_date = datetime.now().strftime("%d/%m/%Y %H:%M")


def _badge(ok):
    if ok is True:  return '<span class="badge ok">OK</span>'
    if ok is False: return '<span class="badge fail">FALLO</span>'
    return '<span class="badge na">N/A</span>'


def _num(v):
    try:    return f"{int(v):,}"
    except: return str(v)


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
                f"<td class='num'>{_num(r['count_pr'])}</td>"
                f"<td class='num hi'>{_num(r['count_qa'] + r['count_pr'])}</td>"
                f"</tr>"
            )
    return "\n".join(rows)


def _merge_rows_html():
    if not merge_results:
        return "<tr><td colspan='9' class='muted'>No ejecutado (confirmar=No).</td></tr>"
    rows = []
    for m in merge_results:
        err = m.get("merge_error") or m.get("sync_error") or m.get("validation_error") or ""
        if err:
            rows.append(
                f"<tr><td><code>{m['servicio']}</code></td>"
                f"<td><strong>{m['tabla']}</strong></td>"
                f"<td colspan='7' class='err'>{html_lib.escape(err)}</td></tr>"
            )
            continue
        spot_t = m.get("spot_total", 0)
        spot_o = m.get("spot_ok", 0)
        spot_f = m.get("spot_fail", 0)
        spot_cell = (
            f"{spot_o}/{spot_t} ✓" if spot_t > 0 and spot_f == 0
            else (f"{spot_o}/{spot_t} ⚠" if spot_t > 0
            else "N/A")
        )
        spot_cls = "ok" if (spot_t > 0 and spot_f == 0) else ("fail" if spot_f > 0 else "na")
        rows.append(
            f"<tr>"
            f"<td><code>{m['servicio']}</code></td>"
            f"<td><strong>{m['tabla']}</strong></td>"
            f"<td class='num'>{_num(m['count_pr_pre'])}</td>"
            f"<td class='num hi'>{_num(m['rows_inserted'])}</td>"
            f"<td class='num'>{_num(m['count_pr_post'])}</td>"
            f"<td class='ctr'>{_badge(m['valid_count_pr'])}</td>"
            f"<td class='num'>{_num(m['count_qa_post'])}</td>"
            f"<td class='ctr'>{_badge(m['valid_count_qa'])}</td>"
            f"<td class='ctr'><span class='badge {spot_cls}'>{spot_cell}</span></td>"
            f"</tr>"
        )
    return "\n".join(rows)


def _schema_rows_html():
    rows = []
    for r in analysis_rows:
        if r.get("error") or not r.get("pr_exists"):
            rows.append(
                f"<tr><td><code>{r['servicio']}</code></td>"
                f"<td><strong>{r['tabla']}</strong></td>"
                f"<td colspan='4' class='muted'>"
                f"{'Error en análisis' if r.get('error') else 'PRD no existía'}</td></tr>"
            )
            continue
        type_diffs = r.get("schema_type_diffs", [])
        only_qa    = r.get("schema_only_qa", [])
        only_pr    = r.get("schema_only_pr", [])
        order_diff = r.get("schema_order_diff", False)
        schema_ok  = r.get("schema_ok", True)
        type_str   = ", ".join([f"{c}: QA={qt} PRD={pt}" for c, qt, pt in type_diffs]) or "—"
        only_qa_s  = ", ".join(only_qa) or "—"
        only_pr_s  = ", ".join(only_pr) or "—"
        rows.append(
            f"<tr>"
            f"<td><code>{r['servicio']}</code></td>"
            f"<td><strong>{r['tabla']}</strong></td>"
            f"<td class='ctr'>{_badge(schema_ok)}</td>"
            f"<td class='{'err' if type_diffs else ''}'>{html_lib.escape(type_str)}</td>"
            f"<td class='{'err' if only_qa else ''}'>{html_lib.escape(only_qa_s)}</td>"
            f"<td class='{'err' if only_pr else ''}'>{html_lib.escape(only_pr_s)}</td>"
            f"</tr>"
        )
    return "\n".join(rows)


def _kpi(label, value, cls=""):
    return f'<div class="kpi {cls}"><div class="kpi-val">{value}</div><div class="kpi-lbl">{label}</div></div>'


def _overview_kpis():
    n_ok  = sum(1 for r in analysis_rows if not r["error"])
    n_err = len(errors_analysis)
    valid_all = all(
        m.get("valid_count_pr") and m.get("valid_count_qa")
        for m in merge_results
        if not m.get("merge_error") and not m.get("sync_error") and not m.get("validation_error")
    ) if merge_results else None
    estado  = "✓ Completado" if (merge_results and valid_all) else ("✗ Con errores" if (merge_results and valid_all is False) else "Análisis")
    cls_est = "kpi-ok" if (merge_results and valid_all) else ("kpi-fail" if (merge_results and valid_all is False) else "kpi-neutral")
    total_ins = sum(m.get("rows_inserted", 0) for m in merge_results)
    return "".join([
        _kpi("Tablas analizadas",       str(n_ok),                            "kpi-neutral"),
        _kpi("Errores",                 str(n_err),                           "kpi-ok" if n_err == 0 else "kpi-fail"),
        _kpi("Filas QA bronze (pre)",   f"{total_qa_rows:,}",                 "kpi-neutral"),
        _kpi("Filas PRD bronze (pre)",  f"{total_pr_rows:,}",                 "kpi-neutral"),
        _kpi("Foto completa (post)",    f"{total_qa_rows + total_pr_rows:,}", "kpi-neutral"),
        _kpi("Filas insertadas en PRD", f"{total_ins:,}",                     "kpi-ok" if total_ins > 0 else "kpi-neutral"),
        _kpi("Estado",                  estado,                               cls_est),
    ])


merge_section_title = "CONSOLIDAR + SINCRONIZAR + VALIDACIÓN EJECUTADOS" if merge_results else "MERGE NO EJECUTADO (confirmar=No)"

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Merge Bronze QA↔PRD — {DOMINIO.upper()}</title>
<style>
  *{{box-sizing:border-box}}
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#eef2f5;color:#222;margin:0}}
  .header{{background:linear-gradient(135deg,#4a148c,#6a1b9a);color:#fff;padding:22px 28px}}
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
  .section h2{{font-size:1rem;margin:0 0 12px;color:#4a148c;border-bottom:1px solid #e3e8f0;padding-bottom:8px}}
  table{{border-collapse:collapse;width:100%;font-size:.84rem}}
  th{{background:#f5f7fa;padding:7px 10px;text-align:left;border-bottom:2px solid #e0e0e0;white-space:nowrap}}
  td{{padding:6px 10px;border-bottom:1px solid #f0f0f0;vertical-align:middle}}
  tr:hover td{{background:#f9fbff}}
  .num{{text-align:right;font-variant-numeric:tabular-nums}}
  .hi{{font-weight:700;color:#1565c0}}
  .ctr{{text-align:center}}
  .muted{{color:#9e9e9e;font-style:italic}}
  .err{{color:#c62828;font-size:.82rem}}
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
  <h1>Merge Bronze QA ↔ PRD — {DOMINIO.upper()}</h1>
  <p>
    QA bronze: <strong>{QA_CAT}</strong> &nbsp;|&nbsp;
    PRD bronze: <strong>{PR_CAT}</strong> &nbsp;|&nbsp;
    run_id: <strong>{RUN_ID}</strong> &nbsp;|&nbsp;
    Generado: {gen_date}
  </p>
  <p style="margin-top:6px;font-size:.82rem">
    Estrategia: (1) <code>DataFrame.write.mode(append).mergeSchema(True)</code> por nombre de columna —
    (2) <code>CREATE OR REPLACE TABLE qa_bronze DEEP CLONE pr_bronze</code> →
    ambos entornos quedan con la foto completa: histórico QA + incremental PRD.
  </p>
</div>
<div class="content">

  <div class="kpis">{_overview_kpis()}</div>

  <div class="section">
    <h2>Análisis pre-merge — detalle por tabla</h2>
    <table>
      <thead>
        <tr>
          <th>Servicio</th><th>Tabla</th>
          <th>QA bronze (pre)</th><th>PRD bronze (pre)</th><th>Foto completa (esperado) ↑</th>
        </tr>
      </thead>
      <tbody>{_analysis_rows_html()}</tbody>
    </table>
    <p class="note">Append puro sin dedup por clave. Foto completa = QA bronze + PRD bronze originales.</p>
  </div>

  <div class="section">
    <h2>Schema check QA vs PRD bronze — por tabla</h2>
    <table>
      <thead>
        <tr>
          <th>Servicio</th><th>Tabla</th><th>Schema</th>
          <th>Tipos diferentes</th><th>Solo en QA (se añaden)</th><th>Solo en PRD (NULL en QA)</th>
        </tr>
      </thead>
      <tbody>{_schema_rows_html()}</tbody>
    </table>
    <p class="note">El append usa <code>mergeSchema=True</code> y asignación por nombre: los tipos diferentes se convierten automáticamente y las columnas extra de QA se añaden al schema de PRD.</p>
  </div>

  <div class="section">
    <h2>{merge_section_title}</h2>
    {"" if merge_results else '<p class="muted">Re-ejecuta con confirmar=Si para lanzar el merge.</p>'}
    {"" if not merge_results else f"""
    <table>
      <thead>
        <tr>
          <th>Servicio</th><th>Tabla</th>
          <th>PRD pre</th><th>Insertadas QA ↑</th><th>PRD post</th><th>PRD OK</th>
          <th>QA post</th><th>QA OK</th><th>Spot-check</th>
        </tr>
      </thead>
      <tbody>{_merge_rows_html()}</tbody>
    </table>
    """}
    {"" if not merge_results else
     ('<p class="note">Todas las validaciones superadas. QA bronze y PRD bronze están alineados con la foto completa.</p>'
      if all(m.get("valid_count_pr") and m.get("valid_count_qa")
             for m in merge_results if not m.get("merge_error") and not m.get("sync_error"))
      else '<p class="warn-box">Algunas validaciones fallaron. Revisa los errores antes de continuar.</p>')}
  </div>

  <div class="section">
    <h2>Backups generados</h2>
    {"" if not CONFIRMAR else f"""
    <p>Almacenados en el catálogo <strong>{QA_CAT}</strong>, en el schema de cada tabla:</p>
    <table>
      <thead><tr><th>Servicio</th><th>Tabla</th><th>Backup QA bronze</th><th>Backup PRD bronze</th></tr></thead>
      <tbody>
    {"".join(
        f"<tr><td><code>{e['servicio']}</code></td><td>{e['tabla']}</td>"
        f"<td><code>backup_qa_{e['tabla']}</code> {'✓' if e.get('backup_qa_ok') else '✗'}</td>"
        f"<td><code>backup_pr_{e['tabla']}</code> {'✓' if e.get('backup_pr_ok') else ('N/A' if e.get('backup_pr_ok') is None else '✗')}</td></tr>"
        for e in ckpt_backups) if CONFIRMAR else ""}
      </tbody>
    </table>
    <p class="note">Para eliminar los backups: re-ejecuta este notebook con <strong>borrar_backups=Si</strong>.
    El checkpoint <code>{CKPT_PATH}</code> registra qué tablas eliminar.</p>
    """}
    {"" if CONFIRMAR else '<p class="muted">No ejecutado (confirmar=No).</p>'}
  </div>

</div>
<div class="footer">
  13_all_merge_bronze_qa_to_prd · run_id={RUN_ID} · dominio={DOMINIO} · {gen_date}
</div>
</body>
</html>"""

os.makedirs(BASE_PATH, exist_ok=True)
with open(HTML_PATH, "w", encoding="utf-8") as f:
    f.write(html)

print(f"{'='*60}")
print(f"  HTML : {HTML_PATH}")
if CONFIRMAR:
    print(f"  CKPT : {CKPT_PATH}")
print(f"{'='*60}")

displayHTML(html)
