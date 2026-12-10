# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG ─────────────────────────────────────────────────────────
# 11_all_merge_qa_prd.py
#
# Objetivo: Merge QA (base histórica) + PRD (incremental) → PRD
#
# Lógica:
#   - QA  = fuente histórica completa (solo lectura)
#   - PRD = datos más recientes del incremental (solo lectura hasta el merge)
#   - Resultado: PRD recibe los PKs que solo existen en QA
#                PRD gana en los PKs que existen en ambos (no se modifican)
#
# Fases:
#   1. ANÁLISIS     — Siempre corre. Cuenta PK-solo-QA, PK-solo-PRD, overlap
#                     y overlap con valores distintos. Sin ninguna escritura.
#   2. BACKUP       — DEEP CLONE QA  → backup_qa_{tabla}  en qa_silver catalog
#                     DEEP CLONE PRD → backup_pr_{tabla}  en qa_silver catalog
#   3. MERGE        — INSERT en PRD los PKs que solo existen en QA
#   4. VALIDACIÓN   — Counts, unicidad PK, anti-joins antes/después
#   5. INFORME HTML — Resumen ejecutivo para cliente
#
# Fases 2-5 solo corren si confirmar="Si".
# borrar_backups="Si" elimina las tablas backup del run anotado en el checkpoint.
# Si borrar_backups="Si" el script SOLO hace la limpieza (no análisis ni merge).

dbutils.widgets.text("dominio",        "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.dropdown("confirmar",      "No", ["No", "Si"], "Ejecutar backup + merge + validación")
dbutils.widgets.dropdown("modo",           "Completo", ["Completo", "Solo Merge (retomar checkpoint)"], "Modo de ejecución")
dbutils.widgets.dropdown("guardar_csv",    "Si", ["Si", "No"], "Guardar CSV diffs de overlap")
dbutils.widgets.dropdown("borrar_backups", "No", ["No", "Si"], "Eliminar tablas backup del último run")
dbutils.widgets.text("delay_segundos",     "3",  "Pausa entre tablas (s)")
dbutils.widgets.text("excluded_cols",      "process_date",
                     "Cols a excluir del hash de overlap (separadas por coma)")

DOMINIO        = dbutils.widgets.get("dominio").lower().strip()
CONFIRMAR      = dbutils.widgets.get("confirmar")      == "Si"
MODO_RETOMAR   = dbutils.widgets.get("modo") == "Solo Merge (retomar checkpoint)"
GUARDAR_CSV    = dbutils.widgets.get("guardar_csv")    == "Si"
BORRAR_BACKUPS = dbutils.widgets.get("borrar_backups") == "Si"
DELAY_SEC      = max(0, int(dbutils.widgets.get("delay_segundos")))
EXCL_COLS      = {c.strip() for c in dbutils.widgets.get("excluded_cols").split(",") if c.strip()}

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import json
import os
import time
from datetime import datetime

import pandas as pd
from pyspark.sql import functions as F

# COMMAND ----------
# ─── CELDA 3 — Constantes y helpers ──────────────────────────────────────────

RUN_ID    = datetime.now().strftime("%Y%m%d_%H%M%S")
RUN_TS    = datetime.now().isoformat(timespec="seconds")
BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
CKPT_PATH = f"{BASE_PATH}/{DOMINIO}_merge_checkpoint.json"
CSV_PATH  = f"{BASE_PATH}/{DOMINIO}_merge_overlap_diffs.csv"
HTML_PATH = f"{BASE_PATH}/{DOMINIO}_merge_report.html"

QA_CAT  = f"qa_silver_bgt_{DOMINIO}"
PR_CAT  = f"pr_silver_bgt_{DOMINIO}"
CATALOG = get_catalog(DOMINIO)

MAX_DIFF_PKS = 200


def _qa(svc, tbl):    return f"{QA_CAT}.{DOMINIO}_{svc}.{tbl}"
def _pr(svc, tbl):    return f"{PR_CAT}.{DOMINIO}_{svc}.{tbl}"
def _bk_qa(svc, tbl): return f"{QA_CAT}.{DOMINIO}_{svc}.backup_qa_{tbl}"
def _bk_pr(svc, tbl): return f"{QA_CAT}.{DOMINIO}_{svc}.backup_pr_{tbl}"


def _log(msg):
    print(f"  [MERGE {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _tbl_parts(cat_key):
    """('bettingservice', 'bettickets') desde 'bettingservice.BetTickets'."""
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


def _hash_cols(df, pk_col):
    """Devuelve DataFrame con columnas (pk_col, _row_hash) excluyendo EXCL_COLS."""
    cols = [c for c in df.columns if c not in EXCL_COLS and c != "_prio" and c != "_rn"]
    hash_expr = F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in sorted(cols)]), 256)
    return df.select(F.col(pk_col).cast("string").alias("_pk"), hash_expr.alias("_hash"))


print(f"[MERGE] run_id={RUN_ID} | dominio={DOMINIO} | confirmar={CONFIRMAR} | modo={'RETOMAR' if MODO_RETOMAR else 'COMPLETO'} | borrar_backups={BORRAR_BACKUPS}")
print(f"[MERGE] Catálogo: {len(CATALOG)} tablas | EXCL_COLS hash: {EXCL_COLS or '(ninguna)'}")
if MODO_RETOMAR and not os.path.exists(CKPT_PATH):
    raise FileNotFoundError(f"MODO RETOMAR requiere checkpoint en: {CKPT_PATH}\nEjecuta primero con modo=Completo.")

# COMMAND ----------
# ─── CELDA 4 — BORRAR BACKUPS (modo limpieza) ─────────────────────────────────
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
# ─── CELDA 5 — FASE 1: ANÁLISIS o RECONSTRUCCIÓN DESDE CHECKPOINT ─────────────

analysis_rows   = []
total_only_qa   = 0
total_only_pr   = 0
total_overlap   = 0
total_diff_ovlp = 0
errors_analysis = []

if MODO_RETOMAR:
    print("=" * 60)
    print("  MODO RETOMAR — reconstruyendo tablas desde checkpoint")
    print("  Fase 1 (análisis) omitida.")
    print("=" * 60)
    with open(CKPT_PATH, encoding="utf-8") as _f:
        _ckpt_existing = json.load(_f)
    for _entry in _ckpt_existing.get("backups", []):
        _svc = _entry["servicio"]
        _tbl = _entry["tabla"]
        _cat_key = next(
            (k for k in CATALOG if k.split(".", 1)[1].lower() == _tbl and k.split(".", 1)[0] == _svc),
            None,
        )
        if _cat_key is None:
            print(f"  [WARN] No se encontró cat_key para {_svc}.{_tbl} — se omite")
            continue
        analysis_rows.append({
            "cat_key": _cat_key, "servicio": _svc, "tabla": _tbl,
            "pk":      CATALOG[_cat_key]["pk"],
            "qa_ref":  _qa(_svc, _tbl), "pr_ref": _pr(_svc, _tbl),
            "qa_exists": True, "pr_exists": True,
            "count_qa": 0, "count_pr": 0,
            "count_only_qa": -1, "count_only_pr": -1, "count_overlap": 0,
            "count_diff_overlap": 0, "diff_pks": [],
            "error": None,
        })
    print(f"  {len(analysis_rows)} tablas cargadas desde checkpoint {_ckpt_existing.get('run_id')}")
else:
    print("=" * 60)
    print("  FASE 1 — ANÁLISIS PRE-MERGE")
    print("=" * 60)

if not MODO_RETOMAR:
    for cat_key, cfg in CATALOG.items():
        svc, tbl = _tbl_parts(cat_key)
        pk       = cfg["pk"]
        qa_ref   = _qa(svc, tbl)
        pr_ref   = _pr(svc, tbl)

        rec = {
            "cat_key": cat_key, "servicio": svc, "tabla": tbl, "pk": pk,
            "qa_ref": qa_ref, "pr_ref": pr_ref,
            "qa_exists": False, "pr_exists": False,
            "count_qa": 0, "count_pr": 0,
            "count_only_qa": 0, "count_only_pr": 0, "count_overlap": 0,
            "count_diff_overlap": 0, "diff_pks": [],
            "error": None,
        }

        _log(f"Analizando {cat_key}...")
        try:
            rec["qa_exists"] = _exists(qa_ref)
            rec["pr_exists"] = _exists(pr_ref)

            if not rec["qa_exists"]:
                raise RuntimeError(f"Tabla QA no encontrada: {qa_ref}")

            df_qa = spark.table(qa_ref)
            rec["count_qa"] = df_qa.select(pk).count()

            if rec["pr_exists"]:
                df_pr = spark.table(pr_ref)
                rec["count_pr"] = df_pr.select(pk).count()

                df_qa_pk = df_qa.select(F.col(pk).cast("string").alias("_pk"))
                df_pr_pk = df_pr.select(F.col(pk).cast("string").alias("_pk"))

                rec["count_only_qa"] = df_qa_pk.join(df_pr_pk, "_pk", "left_anti").count()
                rec["count_only_pr"] = df_pr_pk.join(df_qa_pk, "_pk", "left_anti").count()
                rec["count_overlap"] = rec["count_qa"] - rec["count_only_qa"]

                if rec["count_overlap"] > 0:
                    df_qa_h2 = _hash_cols(df_qa, pk).toDF("_pk", "_hash_qa")
                    df_pr_h2 = _hash_cols(df_pr, pk).toDF("_pk", "_hash_pr")
                    df_merged_hash = df_qa_h2.join(df_pr_h2, "_pk", "inner")
                    df_diffs = df_merged_hash.filter(F.col("_hash_qa") != F.col("_hash_pr"))
                    rec["count_diff_overlap"] = df_diffs.count()
                    if rec["count_diff_overlap"] > 0:
                        rec["diff_pks"] = [
                            r["_pk"] for r in df_diffs.select("_pk").limit(MAX_DIFF_PKS).collect()
                        ]
            else:
                rec["count_only_qa"] = rec["count_qa"]
                rec["count_only_pr"] = 0
                rec["count_overlap"]  = 0
                _log(f"  AVISO: tabla PRD no existe → todos los {rec['count_qa']} PKs son solo-QA")

        except Exception as e:
            rec["error"] = str(e)
            _log(f"  ERROR en análisis de {cat_key}: {e}")

        analysis_rows.append(rec)
        pct_overlap = (rec["count_overlap"] / rec["count_qa"] * 100) if rec["count_qa"] else 0
        _log(
            f"  QA={rec['count_qa']:,} | PRD={rec['count_pr']:,} | "
            f"solo-QA={rec['count_only_qa']:,} | solo-PRD={rec['count_only_pr']:,} | "
            f"overlap={rec['count_overlap']:,} ({pct_overlap:.1f}%) | "
            f"diffs={rec['count_diff_overlap']:,}"
            + (f" | ERR: {rec['error']}" if rec['error'] else "")
        )
        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    total_only_qa   = sum(r["count_only_qa"]   for r in analysis_rows)
    total_only_pr   = sum(r["count_only_pr"]   for r in analysis_rows)
    total_overlap   = sum(r["count_overlap"]   for r in analysis_rows)
    total_diff_ovlp = sum(r["count_diff_overlap"] for r in analysis_rows)
    errors_analysis = [r for r in analysis_rows if r["error"]]

    print(f"\n  ── Resumen análisis ──")
    print(f"  PKs solo en QA (a insertar en PRD) : {total_only_qa:>12,}")
    print(f"  PKs solo en PRD (intactos)          : {total_only_pr:>12,}")
    print(f"  PKs en ambos (overlap)              : {total_overlap:>12,}")
    print(f"  Overlap con valores distintos       : {total_diff_ovlp:>12,}")
    print(f"  Tablas con error                    : {len(errors_analysis):>12}")
    print(f"\n  {'CONFIRMAR=Si' if CONFIRMAR else 'CONFIRMAR=No — fase análisis completada. Revisa y re-ejecuta con confirmar=Si para hacer el merge.'}")

    if not CONFIRMAR:
        print("  Análisis completado sin escrituras.")

# COMMAND ----------
# ─── CELDA 6 — FASES 2+3+4: BACKUP + MERGE + VALIDACIÓN ─────────────────────

merge_results  = []
ckpt_backups   = []

if CONFIRMAR:

    if MODO_RETOMAR:
        print("=" * 60)
        print("  FASE 2 — BACKUP OMITIDA (modo retomar: backups ya existentes)")
        print("=" * 60)
        with open(CKPT_PATH, encoding="utf-8") as _f2:
            _ckpt2 = json.load(_f2)
        ckpt_backups = _ckpt2.get("backups", [])
        _log(f"  Cargados {len(ckpt_backups)} backups desde checkpoint {_ckpt2.get('run_id')}")
    else:
        print("=" * 60)
        print("  FASE 2 — BACKUP")
        print("=" * 60)

        for rec in analysis_rows:
            if rec["error"]:
                _log(f"  SKIP backup {rec['cat_key']} (error en análisis)")
                continue
            svc, tbl = rec["servicio"], rec["tabla"]
            bk_qa_ref = _bk_qa(svc, tbl)
            bk_pr_ref = _bk_pr(svc, tbl)
            entry = {
                "servicio": svc, "tabla": tbl,
                "backup_qa": bk_qa_ref, "backup_pr": bk_pr_ref,
                "backup_qa_ok": False, "backup_pr_ok": False,
            }
            try:
                _log(f"  DEEP CLONE QA → {bk_qa_ref}")
                spark.sql(f"CREATE TABLE IF NOT EXISTS {bk_qa_ref} DEEP CLONE {rec['qa_ref']}")
                entry["backup_qa_ok"] = True
            except Exception as e:
                _log(f"  ERROR backup QA {rec['cat_key']}: {e}")
                entry["backup_qa_err"] = str(e)

            if rec["pr_exists"]:
                try:
                    _log(f"  DEEP CLONE PRD → {bk_pr_ref}")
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
    print("  FASE 3 — MERGE (INSERT PKs solo-QA en PRD)")
    print("=" * 60)

    for rec in analysis_rows:
        svc, tbl = rec["servicio"], rec["tabla"]
        pk       = rec["pk"]
        qa_ref   = rec["qa_ref"]
        pr_ref   = rec["pr_ref"]

        mres = {
            "cat_key": rec["cat_key"], "servicio": svc, "tabla": tbl,
            "count_qa_pre": rec["count_qa"], "count_pr_pre": rec["count_pr"],
            "count_only_qa": rec["count_only_qa"],
            "rows_inserted": 0,
            "count_pr_post": 0,
            "valid_count": None, "valid_pk_unique": None,
            "valid_qa_covered": None, "valid_pr_preserved": None,
            "merge_error": None, "validation_error": None,
        }

        if rec["error"]:
            mres["merge_error"] = f"Skipped (error análisis): {rec['error']}"
            merge_results.append(mres)
            continue

        if rec["count_only_qa"] == 0:
            _log(f"  SKIP merge {rec['cat_key']} — no hay PKs solo-QA que insertar")
            mres["rows_inserted"] = 0
            merge_results.append(mres)
            continue

        _n_insert = "desconocido (modo retomar)" if rec["count_only_qa"] < 0 else f"{rec['count_only_qa']:,}"
        _log(f"  Merging {rec['cat_key']} | a insertar: {_n_insert} PKs...")
        try:
            df_qa   = spark.table(qa_ref)
            view_nm = f"_qa_only_{svc}_{tbl}"

            if rec["pr_exists"]:
                df_pr_pk = spark.table(pr_ref).select(F.col(pk).cast("string").alias("_pk_pr"))
                df_qa_only = (
                    df_qa
                    .join(df_pr_pk, df_qa[pk].cast("string") == F.col("_pk_pr"), "left_anti")
                    .drop("_pk_pr")
                )
                df_qa_only.createOrReplaceTempView(view_nm)
                spark.sql(f"""
                    MERGE INTO {pr_ref} AS target
                    USING {view_nm} AS source
                    ON CAST(target.{pk} AS STRING) = CAST(source.{pk} AS STRING)
                    WHEN NOT MATCHED THEN INSERT *
                """)
                mres["rows_inserted"] = rec["count_only_qa"]
            else:
                _log(f"  PRD no existe → CREATE TABLE {pr_ref} desde QA")
                spark.sql(f"CREATE TABLE {pr_ref} AS SELECT * FROM {qa_ref}")
                mres["rows_inserted"] = rec["count_qa"]

        except Exception as e:
            mres["merge_error"] = str(e)
            _log(f"  ERROR merge {rec['cat_key']}: {e}")

        merge_results.append(mres)
        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

    print("=" * 60)
    print("  FASE 4 — VALIDACIÓN POST-MERGE")
    print("=" * 60)

    for mres in merge_results:
        svc, tbl = mres["servicio"], mres["tabla"]
        pk       = CATALOG[mres["cat_key"]]["pk"]
        qa_ref   = _qa(svc, tbl)
        pr_ref   = _pr(svc, tbl)

        if mres.get("merge_error"):
            _log(f"  SKIP validación {mres['cat_key']} (error en merge)")
            continue

        _log(f"  Validando {mres['cat_key']}...")
        try:
            count_pr_post = spark.table(pr_ref).select(pk).count()
            mres["count_pr_post"] = count_pr_post

            if MODO_RETOMAR and mres["count_pr_pre"] == 0:
                bk_pr_chk = _bk_pr(svc, tbl)
                if _exists(bk_pr_chk):
                    mres["count_pr_pre"] = spark.table(bk_pr_chk).select(pk).count()
            if mres["count_only_qa"] < 0:
                mres["count_only_qa"] = count_pr_post - mres["count_pr_pre"]
            expected = mres["count_pr_pre"] + mres["count_only_qa"]
            mres["valid_count"] = (count_pr_post == expected)

            count_distinct_pk = spark.table(pr_ref).select(pk).distinct().count()
            mres["valid_pk_unique"] = (count_distinct_pk == count_pr_post)

            df_qa_pk   = spark.table(qa_ref).select(F.col(pk).cast("string").alias("_pk"))
            df_pr_post = spark.table(pr_ref).select(F.col(pk).cast("string").alias("_pk"))

            qa_not_in_pr = df_qa_pk.join(df_pr_post, "_pk", "left_anti").count()
            mres["valid_qa_covered"] = (qa_not_in_pr == 0)

            if mres["count_pr_pre"] > 0:
                bk_pr_ref = _bk_pr(svc, tbl)
                if _exists(bk_pr_ref):
                    df_bk_pr_pk = spark.table(bk_pr_ref).select(F.col(pk).cast("string").alias("_pk"))
                    pr_lost = df_bk_pr_pk.join(df_pr_post, "_pk", "left_anti").count()
                    mres["valid_pr_preserved"] = (pr_lost == 0)
                else:
                    mres["valid_pr_preserved"] = None

            _log(
                f"  count_ok={mres['valid_count']} | pk_unique={mres['valid_pk_unique']} | "
                f"qa_covered={mres['valid_qa_covered']} | pr_preserved={mres['valid_pr_preserved']} | "
                f"PRD post={count_pr_post:,}"
            )

        except Exception as e:
            mres["validation_error"] = str(e)
            _log(f"  ERROR validación {mres['cat_key']}: {e}")

        if DELAY_SEC > 0:
            time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── CELDA 7 — GUARDAR CSV DIFFS + INFORME HTML ───────────────────────────────

if GUARDAR_CSV and any(r["diff_pks"] for r in analysis_rows):
    diff_rows = []
    for r in analysis_rows:
        for pk_val in r["diff_pks"]:
            diff_rows.append({
                "dominio": DOMINIO, "run_id": RUN_ID,
                "servicio": r["servicio"], "tabla": r["tabla"],
                "pk_col": r["pk"], "pk_value": pk_val,
            })
    df_csv = pd.DataFrame(diff_rows)
    os.makedirs(BASE_PATH, exist_ok=True)
    df_csv.to_csv(CSV_PATH, index=False, encoding="utf-8-sig")
    print(f"  CSV diffs overlap guardado: {CSV_PATH} ({len(diff_rows)} filas)")

gen_date = datetime.now().strftime("%d/%m/%Y %H:%M")


def _badge(ok):
    if ok is True:    return '<span class="badge ok">OK</span>'
    if ok is False:   return '<span class="badge fail">FALLO</span>'
    return '<span class="badge na">N/A</span>'


def _num(v):
    try:    return f"{int(v):,}"
    except: return str(v)


def _analysis_rows_html():
    rows = []
    for r in analysis_rows:
        err_cell = f'<td class="err" colspan="7">{html_lib.escape(r["error"])}</td>' if r["error"] else ""
        pct_overlap = f"{r['count_overlap'] / r['count_qa'] * 100:.1f}%" if r["count_qa"] else "—"
        diff_badge = (
            f'<span class="badge warn">{_num(r["count_diff_overlap"])}</span>'
            if r["count_diff_overlap"] > 0
            else f'<span class="badge ok">0</span>'
        )
        if err_cell:
            rows.append(
                f"<tr><td><code>{r['servicio']}</code></td>"
                f"<td><strong>{r['tabla']}</strong></td>"
                f"{err_cell}</tr>"
            )
        else:
            rows.append(
                f"<tr>"
                f"<td><code>{r['servicio']}</code></td>"
                f"<td><strong>{r['tabla']}</strong></td>"
                f"<td class='num'>{_num(r['count_qa'])}</td>"
                f"<td class='num'>{_num(r['count_pr'])}</td>"
                f"<td class='num hi'>{_num(r['count_only_qa'])}</td>"
                f"<td class='num'>{_num(r['count_only_pr'])}</td>"
                f"<td class='num'>{_num(r['count_overlap'])} <small>({pct_overlap})</small></td>"
                f"<td class='num'>{diff_badge}</td>"
                f"</tr>"
            )
    return "\n".join(rows)


def _merge_rows_html():
    if not merge_results:
        return "<tr><td colspan='9' class='muted'>No ejecutado (confirmar=No).</td></tr>"
    rows = []
    for m in merge_results:
        err = m.get("merge_error") or m.get("validation_error") or ""
        if err:
            rows.append(
                f"<tr><td><code>{m['servicio']}</code></td>"
                f"<td><strong>{m['tabla']}</strong></td>"
                f"<td colspan='7' class='err'>{html_lib.escape(err)}</td></tr>"
            )
            continue
        rows.append(
            f"<tr>"
            f"<td><code>{m['servicio']}</code></td>"
            f"<td><strong>{m['tabla']}</strong></td>"
            f"<td class='num'>{_num(m['count_pr_pre'])}</td>"
            f"<td class='num hi'>{_num(m['rows_inserted'])}</td>"
            f"<td class='num'>{_num(m['count_pr_post'])}</td>"
            f"<td class='ctr'>{_badge(m['valid_count'])}</td>"
            f"<td class='ctr'>{_badge(m['valid_pk_unique'])}</td>"
            f"<td class='ctr'>{_badge(m['valid_qa_covered'])}</td>"
            f"<td class='ctr'>{_badge(m['valid_pr_preserved'])}</td>"
            f"</tr>"
        )
    return "\n".join(rows)


def _kpi(label, value, cls=""):
    return f'<div class="kpi {cls}"><div class="kpi-val">{value}</div><div class="kpi-lbl">{label}</div></div>'


def _overview_kpis():
    n_ok   = sum(1 for r in analysis_rows if not r["error"])
    n_err  = len(errors_analysis)
    valid_all = all(
        m.get("valid_count") and m.get("valid_pk_unique") and m.get("valid_qa_covered")
        for m in merge_results
        if not m.get("merge_error") and not m.get("validation_error")
    ) if merge_results else None
    estado = "✓ Completado" if (merge_results and valid_all) else ("✗ Con errores" if (merge_results and valid_all is False) else "Análisis")
    cls_est = "kpi-ok" if (merge_results and valid_all) else ("kpi-fail" if (merge_results and valid_all is False) else "kpi-neutral")
    total_ins = sum(m.get("rows_inserted", 0) for m in merge_results)
    return "".join([
        _kpi("Tablas analizadas",     str(n_ok),            "kpi-neutral"),
        _kpi("Errores",               str(n_err),           "kpi-ok" if n_err == 0 else "kpi-fail"),
        _kpi("PKs solo-QA (a insertar)", f"{total_only_qa:,}",  "kpi-neutral"),
        _kpi("PKs overlap",           f"{total_overlap:,}",      "kpi-neutral"),
        _kpi("Overlap con diffs",     f"{total_diff_ovlp:,}",    "kpi-ok" if total_diff_ovlp == 0 else "kpi-warn"),
        _kpi("Filas insertadas",      f"{total_ins:,}",          "kpi-ok" if total_ins > 0 else "kpi-neutral"),
        _kpi("Estado",                estado,                    cls_est),
    ])


merge_section_title = "MERGE + VALIDACIÓN EJECUTADOS" if merge_results else "MERGE NO EJECUTADO (confirmar=No)"

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Merge QA→PRD — {DOMINIO.upper()}</title>
<style>
  *{{box-sizing:border-box}}
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#eef2f5;color:#222;margin:0}}
  .header{{background:linear-gradient(135deg,#1a237e,#283593);color:#fff;padding:22px 28px}}
  .header h1{{font-size:1.35rem;margin:0 0 6px}}
  .header p{{margin:0;font-size:.87rem;opacity:.9}}
  .content{{padding:20px 28px 40px;max-width:1200px;margin:0 auto}}
  .kpis{{display:flex;flex-wrap:wrap;gap:12px;margin-bottom:24px}}
  .kpi{{background:#fff;border-radius:8px;padding:12px 18px;min-width:140px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .kpi-val{{font-size:1.5rem;font-weight:700}}
  .kpi-lbl{{font-size:.75rem;color:#607d8b;margin-top:2px}}
  .kpi-ok .kpi-val{{color:#2e7d32}}
  .kpi-fail .kpi-val{{color:#c62828}}
  .kpi-warn .kpi-val{{color:#e65100}}
  .kpi-neutral .kpi-val{{color:#1565c0}}
  .section{{background:#fff;border-radius:10px;padding:16px 18px;margin-bottom:22px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .section h2{{font-size:1rem;margin:0 0 12px;color:#1a237e;border-bottom:1px solid #e3e8f0;padding-bottom:8px}}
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
  .badge.warn{{background:#ffe082;color:#5d4037}}
  .badge.na{{background:#eceff1;color:#607d8b}}
  .note{{background:#e8f5e9;padding:10px 14px;border-radius:6px;font-size:.83rem;margin-top:12px;color:#2e7d32;border-left:4px solid #4caf50}}
  .warn-box{{background:#fff8e1;padding:10px 14px;border-radius:6px;font-size:.83rem;margin-top:12px;color:#5d4037;border-left:4px solid #ffc107}}
  .footer{{text-align:center;padding:14px;font-size:.78rem;color:#9e9e9e}}
</style>
</head>
<body>
<div class="header">
  <h1>Merge QA → PRD — {DOMINIO.upper()}</h1>
  <p>
    QA base: <strong>{QA_CAT}</strong> &nbsp;|&nbsp;
    PRD destino: <strong>{PR_CAT}</strong> &nbsp;|&nbsp;
    run_id: <strong>{RUN_ID}</strong> &nbsp;|&nbsp;
    Generado: {gen_date}
  </p>
  <p style="margin-top:6px;font-size:.82rem">
    Estrategia: QA = base histórica + PRD = datos nuevos → PRD gana en PKs coincidentes →
    se insertan en PRD únicamente los PKs presentes en QA y ausentes en PRD.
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
          <th>QA filas</th><th>PRD filas</th>
          <th>Solo QA ↑</th><th>Solo PRD</th>
          <th>Overlap</th><th>Overlap con diffs</th>
        </tr>
      </thead>
      <tbody>{_analysis_rows_html()}</tbody>
    </table>
    {"" if not EXCL_COLS else
     f'<p class="note">Columnas excluidas del hash de overlap: <code>{", ".join(sorted(EXCL_COLS))}</code>. '
     f'El recuento de diffs no incluye diferencias en esas columnas.</p>'}
    {"" if total_diff_ovlp == 0 else
     f'<p class="warn-box"><strong>{total_diff_ovlp:,} PKs</strong> en overlap tienen valores distintos entre QA y PRD '
     f'(excluyendo cols de metadata indicadas). Estos registros <strong>permanecen con los valores de PRD</strong> '
     f'ya que PRD es el dato más reciente. '
     f'{"CSV con PKs guardado en: " + CSV_PATH if GUARDAR_CSV else "Activa guardar_csv=Si para exportar la lista de PKs."}</p>'}
  </div>

  <div class="section">
    <h2>{merge_section_title}</h2>
    {"" if merge_results else '<p class="muted">Re-ejecuta con confirmar=Si para lanzar el merge.</p>'}
    {"" if not merge_results else f"""
    <table>
      <thead>
        <tr>
          <th>Servicio</th><th>Tabla</th>
          <th>PRD pre</th><th>Insertadas ↑</th><th>PRD post</th>
          <th>Count OK</th><th>PK únicos</th><th>QA cubierta</th><th>PRD preservado</th>
        </tr>
      </thead>
      <tbody>{_merge_rows_html()}</tbody>
    </table>
    """}
    {"" if not merge_results else
     ('<p class="note">Todas las validaciones superadas. La tabla PRD contiene la unión completa de QA + PRD con los datos de PRD en los PKs coincidentes.</p>'
      if all(m.get("valid_count") and m.get("valid_pk_unique") and m.get("valid_qa_covered")
             for m in merge_results if not m.get("merge_error"))
      else '<p class="warn-box">Algunas validaciones fallaron. Revisa los errores antes de reanudar el ETL incremental.</p>')}
  </div>

  <div class="section">
    <h2>Backups generados</h2>
    {"" if not CONFIRMAR else f"""
    <p>Almacenados en el catálogo <strong>{QA_CAT}</strong>, en el schema de cada tabla:</p>
    <table>
      <thead><tr><th>Servicio</th><th>Tabla</th><th>Backup QA</th><th>Backup PRD</th></tr></thead>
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
  11_all_merge_qa_prd · run_id={RUN_ID} · dominio={DOMINIO} · {gen_date}
</div>
</body>
</html>"""

os.makedirs(BASE_PATH, exist_ok=True)
with open(HTML_PATH, "w", encoding="utf-8") as f:
    f.write(html)

print(f"{'='*60}")
print(f"  HTML : {HTML_PATH}")
if GUARDAR_CSV and any(r['diff_pks'] for r in analysis_rows):
    print(f"  CSV  : {CSV_PATH}")
if CONFIRMAR:
    print(f"  CKPT : {CKPT_PATH}")
print(f"{'='*60}")

displayHTML(html)
