# Databricks notebook source
# MAGIC %md
# MAGIC # 05_genbet_historico_qa — V1 Genbet: LHF genbet_stg vs Silver QA
# MAGIC
# MAGIC **Validación:** `qa_lhf_playtechcodereonlinemx_stg.genbet_stg.*` vs `qa_silver_playtech.genbet.*`
# MAGIC
# MAGIC Compara el conteo del histórico LHF Genbet contra el Silver QA con
# MAGIC granularidad **diaria** (`DATE(date_field)`), acotado por `date_field < hist_end_date`.
# MAGIC
# MAGIC **Autosave**: cada tabla calculada se vuelca al CSV correspondiente
# MAGIC (summary/daily/drilldown) con flush+fsync ANTES de marcar el checkpoint.
# MAGIC Si el job se cae, los CSV contienen lo procesado y reanudando con
# MAGIC `RESET=No` se continúa desde la siguiente tabla sin pérdida.
# MAGIC
# MAGIC **Drill-down**: máximo `5 missing_in_dst + 5 missing_in_src` PKs por tabla
# MAGIC (tope global, no por día). Anti-join con comparación de rango sobre la
# MAGIC columna fecha → file pruning de Delta activo, días procesados rápido.
# MAGIC
# MAGIC **Tablas omitidas** (`skip_lhf=True` o `skip_qa=True`):
# MAGIC - `cust_rate_change_segments` — computada desde Silver custratechange + CRM contacts
# MAGIC
# MAGIC **Salidas (run_ts del checkpoint):**
# MAGIC - `{ARTIFACTS_PATH}/der_V1genbet_summary_<RUN_TS>.csv`
# MAGIC - `{ARTIFACTS_PATH}/der_V1genbet_daily_<RUN_TS>.csv`
# MAGIC - `{ARTIFACTS_PATH}/drilldown/drilldown_V1genbet_<RUN_TS>.csv`
# MAGIC - `{ARTIFACTS_PATH}/der_volumetria_report_V1genbet_<TS>.html`

# COMMAND ----------

# MAGIC %run ./00_shared

# COMMAND ----------

import os
import time
from datetime import datetime

# COMMAND ----------



# COMMAND ----------

dbutils.widgets.text(    "hist_end_date",     "2026-05-07", "Fecha corte histórico (exclusivo, YYYY-MM-DD)")
dbutils.widgets.text(    "hist_start_date",   "2026-05-04",           "Fecha inicio histórico (inclusivo, YYYY-MM-DD). Vacío = sin límite inferior")
dbutils.widgets.text(    "delay_segundos",    "2",          "Pausa entre tablas (seg)")
dbutils.widgets.dropdown("drilldown_enabled", "Si", ["Si", "No"], "Activar drill-down de PKs")
dbutils.widgets.dropdown("reset",             "Si", ["No", "Si"], "Borrar checkpoint (nuevo run_ts y CSVs)")

# COMMAND ----------

# import time
# time.sleep(3600)

# COMMAND ----------

FLOW              = "V1genbet"
HIST_END_DATE     = dbutils.widgets.get("hist_end_date").strip()
HIST_START_DATE   = dbutils.widgets.get("hist_start_date").strip() or None
DELAY             = int(dbutils.widgets.get("delay_segundos"))
DRILLDOWN_ENABLED = dbutils.widgets.get("drilldown_enabled") == "Si"
RESET             = dbutils.widgets.get("reset") == "Si"

CKPT_FILE = os.path.join(ARTIFACTS_PATH, "genbet_v1_checkpoint.json")
os.makedirs(ARTIFACTS_PATH, exist_ok=True)

# Reanudación: cargar checkpoint y resolver RUN_TS estable
ckpt = {} if RESET else load_checkpoint(CKPT_FILE)
if not RESET and ckpt:
    ckpt_start = ckpt.get("hist_start_date")
    ckpt_end   = ckpt.get("hist_end_date")
    if (ckpt_start != HIST_START_DATE) or (ckpt_end != HIST_END_DATE):
        print(f"⚠ Checkpoint con fechas distintas (start={ckpt_start}, end={ckpt_end}). Forzando reset.")
        ckpt = {}
        completed = set()
        if os.path.exists(CKPT_FILE):
            os.remove(CKPT_FILE)

if RESET and os.path.exists(CKPT_FILE):
    os.remove(CKPT_FILE)
    print("RESET: checkpoint eliminado.")

RUN_TS    = ckpt.get("run_ts") or datetime.now().strftime("%Y%m%d_%H%M%S")
completed = set(ckpt.get("completed", []))

tablas_activas = [c for c in GENBET_CATALOG if not c["skip_lhf"] and not c.get("skip_qa")]
tablas_skip    = [c for c in GENBET_CATALOG if c["skip_lhf"] or c.get("skip_qa")]

range_label = f"[{HIST_START_DATE}, {HIST_END_DATE})" if HIST_START_DATE else f"< {HIST_END_DATE}"
print(f"V1 Genbet Histórico QA | rango: {range_label} | drilldown={DRILLDOWN_ENABLED}")
print(f"  RUN_TS={RUN_TS}  (reanudado={'sí' if ckpt else 'no'})")
print(f"  Tablas activas: {len(tablas_activas)} | omitidas: {len(tablas_skip)}")
print(f"  Tablas ya completadas en checkpoint: {len(completed)}")
if tablas_skip:
    print(f"  Omitidas: {', '.join(c['table'] for c in tablas_skip)}")

# COMMAND ----------

# Schema del summary V1 Genbet
SUMMARY_FIELDS = [
    "table", "has_date", "date_field", "lst_key",
    "src_cnt", "dst_cnt", "diff", "status",
    "end_date", "run_ts", "error",
]

summary_w   = open_summary_appender(FLOW, RUN_TS, SUMMARY_FIELDS)
daily_w     = open_daily_appender(FLOW, RUN_TS)
drilldown_w = open_drilldown_appender(FLOW, RUN_TS)

csv_paths = {
    "summary":   summary_w.filepath,
    "daily":     daily_w.filepath,
    "drilldown": drilldown_w.filepath,
}
print(f"  CSV summary:   {csv_paths['summary']}")
print(f"  CSV daily:     {csv_paths['daily']}")
print(f"  CSV drilldown: {csv_paths['drilldown']}")

# Persistir csv_paths en checkpoint desde ya
save_checkpoint(CKPT_FILE, RUN_TS, completed, csv_paths,
                date_ini=HIST_START_DATE, date_fin=HIST_END_DATE)

# COMMAND ----------

try:
    for cfg in tablas_activas:
        table = cfg["table"]

        if table in completed:
            print(f"  [SKIP] {table}")
            continue

        try:
            local_daily = []
            discrepant  = []  # [(day, day_diff), ...]

            if cfg["has_date"]:
                # ── Modo daily ──
                sql_src = build_count_lhf_genbet_daily(table, "qa", cfg, date_ini=HIST_START_DATE, date_fin=HIST_END_DATE)
                sql_dst = build_count_genbet_silver_daily(table, "qa", cfg, date_ini=HIST_START_DATE, date_fin=HIST_END_DATE)
                src_daily = run_daily_counts(sql_src)
                dst_daily = run_daily_counts(sql_dst)

                all_days = sorted(set(src_daily) | set(dst_daily))
                tot_src = sum(src_daily.values())
                tot_dst = sum(dst_daily.values())
                diff = tot_src - tot_dst
                status = "OK" if diff == 0 else "MISMATCH"

                for day in all_days:
                    s = src_daily.get(day, 0)
                    d = dst_daily.get(day, 0)
                    day_diff = s - d
                    day_status = "OK" if day_diff == 0 else "MISMATCH"
                    local_daily.append({
                        "table":   table,
                        "day":     day,
                        "src_cnt": s,
                        "dst_cnt": d,
                        "diff":    day_diff,
                        "status":  day_status,
                        "run_ts":  RUN_TS,
                    })
                    if day_diff != 0:
                        discrepant.append((day, day_diff))
            else:
                # ── COUNT(*) plano ──
                sql_src = build_count_lhf_genbet(cfg.get("lhf_name") or table, "qa", cfg, date_ini=HIST_START_DATE, date_fin=HIST_END_DATE)
                sql_dst = build_count_genbet_silver(table, "qa", cfg, date_ini=HIST_START_DATE, date_fin=HIST_END_DATE)
                tot_src = run_count(sql_src)
                tot_dst = run_count(sql_dst)
                diff = tot_src - tot_dst
                status = "OK" if diff == 0 else "MISMATCH"

            # ── Persistir daily al disco ──
            daily_w.append(local_daily)

            # ── Drill-down con tope global por tabla (5 + 5) ──
            if DRILLDOWN_ENABLED and discrepant and cfg.get("lst_key"):
                src_ref = _lhf_genbet_ref_from_cfg(cfg, "qa")
                dst_ref = genbet_silver_ref(table, "qa")
                gf = cfg["date_field"]
                pks = run_drilldown_for_table(
                    src_ref, dst_ref,
                    cfg["lst_key"],
                    group_field_src=gf,
                    group_field_dst=gf,
                    discrepant_days=discrepant,
                    max_per_side=5,
                )
                drilldown_w.append([
                    {"table": table, "day": p["day"], "side": p["side"],
                     "pk_value": p["pk_value"], "pk_fields": p.get("pk_fields", ""), "run_ts": RUN_TS}
                    for p in pks
                ])

            # ── Verificación date_moved (Opción B): diff < 0 ──
            if diff < 0 and cfg.get("lst_key"):
                dm_pks = run_date_moved_verification(
                    src_ref, dst_ref,
                    cfg["lst_key"],
                    group_field_src=gf,
                    group_field_dst=gf,
                    discrepant_days=discrepant,
                )
                if dm_pks:
                    drilldown_w.append([
                        {"table": table, "day": p["day"], "side": p["side"],
                         "pk_value": p["pk_value"], "pk_fields": p.get("pk_fields", ""), "run_ts": RUN_TS}
                        for p in dm_pks
                    ])

            # ── Persistir summary al disco ──
            summary_w.append([{
                "table":      table,
                "has_date":   cfg["has_date"],
                "date_field": cfg.get("date_field") or "",
                "lst_key":    str(cfg.get("lst_key", [])),
                "src_cnt":    tot_src,
                "dst_cnt":    tot_dst,
                "diff":       diff,
                "status":     status,
                "end_date":   HIST_END_DATE,
                "run_ts":     RUN_TS,
                "error":      "",
            }])

            # ── Checkpoint AL FINAL: solo si todo lo anterior se persistió ──
            completed.add(table)
            save_checkpoint(CKPT_FILE, RUN_TS, completed, csv_paths,
                            date_ini=HIST_START_DATE, date_fin=HIST_END_DATE)

            flag = "OK" if status == "OK" else "!!"
            print(f"  [{flag}] {table:<42}  src={tot_src:>12,}  dst={tot_dst:>12,}  diff={diff:>+,}")

        except Exception as ex:
            err_msg = str(ex)
            err_status = "MISSING_TABLE" if "TABLE_OR_VIEW_NOT_FOUND" in err_msg else "ERROR"
            print(f"  [ERR/{err_status}] {table}: {err_msg[:200]}")
            summary_w.append([{
                "table":      table,
                "has_date":   cfg["has_date"],
                "date_field": cfg.get("date_field") or "",
                "lst_key":    str(cfg.get("lst_key", [])),
                "src_cnt":    -1,
                "dst_cnt":    -1,
                "diff":       "",
                "status":     err_status,
                "end_date":   HIST_END_DATE,
                "run_ts":     RUN_TS,
                "error":      err_msg[:300],
            }])
            # NO se marca completed → al reanudar se reintenta

        time.sleep(DELAY)
finally:
    summary_w.close()
    daily_w.close()
    drilldown_w.close()

# COMMAND ----------

# HTML report leyendo los CSV finales (no listas en memoria)
html_path = write_html_report_from_csv(
    flow=FLOW,
    csv_paths=csv_paths,
    params={
        "hist_end_date":     HIST_END_DATE,
        "drilldown_enabled": DRILLDOWN_ENABLED,
        "run_ts":            RUN_TS,
        "tables_completed":  len(completed),
    },
)

print(f"\nCSV summary:    {csv_paths['summary']}")
print(f"CSV daily:      {csv_paths['daily']}")
print(f"CSV drilldown:  {csv_paths['drilldown']}")
print(f"HTML:           {html_path}")
print(f"\n{'='*65}")
print(f"V1 Genbet Histórico QA — FIN  (rango: {range_label})")
print(f"  Tablas completadas: {len(completed)} / {len(tablas_activas)}")
print(f"  Tablas omitidas:    {len(tablas_skip)}")
print(f"{'='*65}")
