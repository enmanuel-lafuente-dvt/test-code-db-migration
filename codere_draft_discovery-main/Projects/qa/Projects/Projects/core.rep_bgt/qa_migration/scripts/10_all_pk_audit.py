# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Auditoria PK ALL (version optimizada para muestras) ───
#
# Objetivo:
# - Por cada tabla con discrepancias:
#   * 1 muestra para "origen_mayor" (si existe esa casuistica)
#   * 1 muestra para "destino_mayor" (si existe esa casuistica)
# - El dia elegido por casuistica es el de mayor abs_diff.
# - Por muestra: maximo N IDs (widget max_ids) en cada lado.
# - Tablas sin fecha: 1 muestra global por tabla.

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("max_ids", "10", "Max. IDs de ejemplo por lado y muestra")
dbutils.widgets.text("delay_segundos", "2", "Pausa tras cada JDBC")
dbutils.widgets.dropdown("guardar_csv", "Si", ["Si", "No"], "Guardar CSVs de salida")
dbutils.widgets.dropdown("verbose", "Si", ["Si", "No"], "Logs detallados")

DOMINIO = dbutils.widgets.get("dominio").lower().strip()
BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
END_DATE = "2026-04-01"
END_DATE_LABEL = "2026-04-01"
MAX_IDS = max(1, int(dbutils.widgets.get("max_ids")))
DELAY_SEC = max(0, int(dbutils.widgets.get("delay_segundos")))
GUARDAR_CSV = dbutils.widgets.get("guardar_csv") == "Si"
VERBOSE = dbutils.widgets.get("verbose") == "Si"

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import json
import os
import time
from datetime import datetime, timedelta

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import functions as F


def _p(msg: str) -> None:
    if VERBOSE:
        ts = datetime.now().strftime("%H:%M:%S")
        print(f"  [10-AUDIT {ts}] {msg}", flush=True)


def _print_sql_block(title: str, sql_text: str) -> None:
    print("", flush=True)
    print("  " + "=" * 78, flush=True)
    print(f"  {title}", flush=True)
    print("  " + "=" * 78, flush=True)
    for line in sql_text.strip().splitlines():
        print(f"  {line}", flush=True)
    print("  " + "=" * 78, flush=True)
    print("", flush=True)


RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
RUN_TS = datetime.now().isoformat(timespec="seconds")

REPORT_HTML = f"{BASE_PATH}/{DOMINIO}_all_pk_audit_report.html"
TRACE_CSV = f"{BASE_PATH}/{DOMINIO}_all_pk_audit_trazabilidad.csv"
SOLO_SQL_CSV = f"{BASE_PATH}/{DOMINIO}_all_pk_audit_solo_sql.csv"
SOLO_SILVER_CSV = f"{BASE_PATH}/{DOMINIO}_all_pk_audit_solo_silver.csv"

trace_rows = []
solo_sql_rows = []
solo_silver_rows = []

sql_path = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_volumetria.csv"
silver_path = f"{BASE_PATH}/{DOMINIO}_all_silver_volumetria.csv"

_p(f"Inicio run_id={RUN_ID} dominio={DOMINIO} max_ids={MAX_IDS} end_date={END_DATE}")
_p(f"Leyendo CSV SQL: {sql_path}")
t0 = time.perf_counter()
df_sql = pd.read_csv(sql_path, encoding="utf-8-sig")
_p(f"  -> {len(df_sql)} filas en {time.perf_counter() - t0:.2f}s")

_p(f"Leyendo CSV Silver: {silver_path}")
t0 = time.perf_counter()
df_silver = pd.read_csv(silver_path, encoding="utf-8-sig")
_p(f"  -> {len(df_silver)} filas en {time.perf_counter() - t0:.2f}s")

for df in [df_sql, df_silver]:
    df["año"] = pd.to_numeric(df["año"], errors="coerce").astype("Int64")
    df["mes"] = pd.to_numeric(df["mes"], errors="coerce").astype("Int64")
    df["dia"] = pd.to_numeric(df["dia"], errors="coerce").astype("Int64")

merge_keys = ["dominio", "servicio", "tabla", "año", "mes", "dia"]
_p("Merge volumetrias SQL vs Silver unificado...")
t0 = time.perf_counter()
df_merged = pd.merge(
    df_sql.rename(columns={"NumeroRegistro": "sql_count"}),
    df_silver.rename(columns={"NumeroRegistro": "silver_unified_count"}),
    on=merge_keys,
    how="outer",
).fillna({"sql_count": 0, "silver_unified_count": 0})
_p(f"  -> {len(df_merged)} filas merge en {time.perf_counter() - t0:.2f}s")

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


def semaforo(row: pd.Series) -> str:
    if row["abs_diff"] == 0:
        return "OK"
    if row["pct_diff"] < 0.01:
        return "PARCIAL"
    return "FALLO"


_p("Excluyendo ultimo dia por tabla (solo tablas con fecha)...")
t0 = time.perf_counter()
df_merged = exclude_last_calendar_day_per_table(df_merged)
_p(f"  -> {len(df_merged)} filas tras filtro en {time.perf_counter() - t0:.2f}s")

df_merged["estado"] = df_merged.apply(semaforo, axis=1)
CATALOG = get_catalog(DOMINIO)

print(f"  [PK-AUDIT] Filas tras merge+filtro ultimo dia: {len(df_merged)}")
print(f"  [PK-AUDIT] Tablas en catalogo: {len(CATALOG)}")


def _jdbc_id_col(df_j) -> str:
    for c in df_j.columns:
        if c.lower() == "id":
            return c
    raise RuntimeError(f"JDBC sin columna id: {df_j.columns}")


def _day_bounds(y: int, m: int, d: int) -> tuple[str, str]:
    day0 = datetime(y, m, d)
    day1 = day0 + timedelta(days=1)
    return day0.strftime("%Y-%m-%d"), day1.strftime("%Y-%m-%d")


def _pick_max_abs_day(subdf: pd.DataFrame):
    if subdf.empty:
        return None
    tmp = subdf.copy()
    tmp = tmp.sort_values(
        by=["abs_diff", "año", "mes", "dia"],
        ascending=[False, False, False, False],
    )
    return tmp.iloc[0]


def analyze_day(servicio: str, tabla: str, y: int, m: int, d: int) -> dict:
    """
    Flujo deseado:
    1) SQL Server (dia concreto) -> IDs
    2) Silver dedup (mismo dia) -> IDs
    3) Comparacion anti-join y muestra maxima MAX_IDS por lado
    """
    t_all = time.perf_counter()
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    da, dfield, pa, pk = cfg["date_alias"], cfg["date_field"], cfg["pk_alias"], cfg["pk"]
    day_lo, day_hi = _day_bounds(y, m, d)

    _p(f"------ analyze_day INICIO {key} {day_lo} ------")

    jdbc_sql = f"""
        SELECT {pa}.{pk} AS id
        FROM {cfg["sql_from"]}
        WHERE {da}.{dfield} >= '{day_lo}'
          AND {da}.{dfield} < '{day_hi}'
          AND {da}.{dfield} < '{END_DATE}'
    """.strip()
    _print_sql_block("QUERY SQL Server exacta (JDBC)", jdbc_sql)

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
        WHERE _dt >= TIMESTAMP('{day_lo}')
          AND _dt <  TIMESTAMP('{day_hi}')
    """.strip()
    _p(
        f"Spark SQL Silver chars={len(silver_sql)} preview:\n"
        f"{silver_sql[:2000]}{'\\n-- ... truncado ...' if len(silver_sql) > 2000 else ''}"
    )

    t0 = time.perf_counter()
    df_j_raw = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    icol = _jdbc_id_col(df_j_raw)
    df_j = (
        df_j_raw.select(F.col(icol).cast("string").alias("id"))
        .dropDuplicates()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _p(f"DF JDBC preparado+persist (lazy) en {time.perf_counter() - t0:.2f}s")

    t0 = time.perf_counter()
    df_s = (
        spark.sql(silver_sql)
        .select(F.col("id").cast("string").alias("id"))
        .dropDuplicates()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _p(f"DF Silver preparado+persist (lazy) en {time.perf_counter() - t0:.2f}s")

    try:
        t0 = time.perf_counter()
        solo_sql = [r["id"] for r in df_j.join(df_s, "id", "left_anti").limit(MAX_IDS).collect()]
        _p(f"ANTI-JOIN solo_sql -> {len(solo_sql)} muestras en {time.perf_counter() - t0:.1f}s")

        t0 = time.perf_counter()
        solo_silver = [r["id"] for r in df_s.join(df_j, "id", "left_anti").limit(MAX_IDS).collect()]
        _p(f"ANTI-JOIN solo_silver -> {len(solo_silver)} muestras en {time.perf_counter() - t0:.1f}s")
    finally:
        df_j.unpersist()
        df_s.unpersist()

    _p(f"------ analyze_day FIN {key} total {time.perf_counter() - t_all:.1f}s ------")
    return {
        "solo_sql": solo_sql,
        "solo_silver": solo_silver,
        "day_lo": day_lo,
        "day_hi": day_hi,
    }


def analyze_no_date(servicio: str, tabla: str) -> dict:
    t_all = time.perf_counter()
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    pa, pk = cfg["pk_alias"], cfg["pk"]

    _p(f"------ analyze_no_date INICIO {key} ------")

    jdbc_sql = f"""
        SELECT {pa}.{pk} AS id
        FROM {cfg["sql_from"]}
    """.strip()
    _print_sql_block("QUERY SQL Server exacta (sin fecha)", jdbc_sql)

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
    """.strip()
    _p(
        f"Spark SQL Silver (no_date) chars={len(silver_sql)} preview:\n"
        f"{silver_sql[:2000]}{'\\n-- ... truncado ...' if len(silver_sql) > 2000 else ''}"
    )

    t0 = time.perf_counter()
    df_j_raw = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    icol = _jdbc_id_col(df_j_raw)
    df_j = (
        df_j_raw.select(F.col(icol).cast("string").alias("id"))
        .dropDuplicates()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _p(f"DF JDBC no_date preparado+persist (lazy) en {time.perf_counter() - t0:.2f}s")

    t0 = time.perf_counter()
    df_s = (
        spark.sql(silver_sql)
        .select(F.col("id").cast("string").alias("id"))
        .dropDuplicates()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    _p(f"DF Silver no_date preparado+persist (lazy) en {time.perf_counter() - t0:.2f}s")

    try:
        t0 = time.perf_counter()
        solo_sql = [r["id"] for r in df_j.join(df_s, "id", "left_anti").limit(MAX_IDS).collect()]
        _p(f"ANTI-JOIN no_date solo_sql -> {len(solo_sql)} muestras en {time.perf_counter() - t0:.1f}s")

        t0 = time.perf_counter()
        solo_silver = [r["id"] for r in df_s.join(df_j, "id", "left_anti").limit(MAX_IDS).collect()]
        _p(
            f"ANTI-JOIN no_date solo_silver -> {len(solo_silver)} muestras en "
            f"{time.perf_counter() - t0:.1f}s"
        )
    finally:
        df_j.unpersist()
        df_s.unpersist()

    _p(f"------ analyze_no_date FIN {key} total {time.perf_counter() - t_all:.1f}s ------")
    return {"solo_sql": solo_sql, "solo_silver": solo_silver}


def append_trace_row(**kwargs):
    trace_rows.append({"run_id": RUN_ID, "run_ts": RUN_TS, "dominio": DOMINIO, **kwargs})


def append_id_rows(servicio: str, tabla: str, scenario: str, periodo: str, ids_sql: list, ids_silver: list):
    for idx, idv in enumerate(ids_sql, start=1):
        solo_sql_rows.append(
            {
                "run_id": RUN_ID,
                "run_ts": RUN_TS,
                "dominio": DOMINIO,
                "servicio": servicio,
                "tabla": tabla,
                "scenario": scenario,
                "periodo": periodo,
                "sample_pos": idx,
                "id": str(idv),
            }
        )
    for idx, idv in enumerate(ids_silver, start=1):
        solo_silver_rows.append(
            {
                "run_id": RUN_ID,
                "run_ts": RUN_TS,
                "dominio": DOMINIO,
                "servicio": servicio,
                "tabla": tabla,
                "scenario": scenario,
                "periodo": periodo,
                "sample_pos": idx,
                "id": str(idv),
            }
        )


has_date_mask = df_merged["año"].notna()
df_bad_days = df_merged[has_date_mask & (df_merged["estado"] != "OK")].copy()
df_bad_nd = df_merged[~has_date_mask & (df_merged["estado"] != "OK")].copy()

_p(
    f"Filas NO-OK -> con fecha={len(df_bad_days)} | sin fecha={len(df_bad_nd)} | "
    f"tablas con fecha={df_bad_days.groupby(['servicio','tabla']).ngroups if not df_bad_days.empty else 0}"
)

table_blocks = []
jdbc_calls = 0


def _mk_sample(
    scenario: str,
    desc: str,
    periodo: str,
    sql_count: int,
    silver_count: int,
    diferencia: int,
    estado: str,
    solo_sql: list,
    solo_silver: list,
    error: str | None = None,
):
    return {
        "scenario": scenario,
        "desc": desc,
        "periodo": periodo,
        "sql_count": int(sql_count),
        "silver_count": int(silver_count),
        "diferencia": int(diferencia),
        "estado": estado,
        "solo_sql": solo_sql,
        "solo_silver": solo_silver,
        "error": error,
    }


for (servicio, tabla), g in df_bad_days.groupby(["servicio", "tabla"], sort=True):
    servicio = str(servicio).lower()
    tabla = str(tabla)
    key = f"{servicio}.{tabla}"
    _p(f">>> Tabla con fecha: {key} discrepancias={len(g)}")

    samples = []
    table_error = None

    if key not in CATALOG:
        table_error = f"Sin catalogo: {key}"
    elif not CATALOG[key]["has_date"]:
        table_error = "Inconsistencia: merge con fecha pero catalogo sin fecha"

    if table_error:
        table_blocks.append(
            {
                "servicio": servicio,
                "tabla": tabla,
                "has_date": True,
                "error": table_error,
                "samples": [],
            }
        )
        append_trace_row(
            servicio=servicio,
            tabla=tabla,
            scenario="error_catalogo",
            dia_analizado="",
            sql_vol="",
            silver_vol="",
            diff="",
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error=table_error,
        )
        continue

    # Casuistica 1: origen > destino (elige 1 dia de mayor abs_diff)
    sql_gt = g[g["sql_count"] > g["silver_unified_count"]]
    if not sql_gt.empty:
        row = _pick_max_abs_day(sql_gt)
        y, m, d = int(row["año"]), int(row["mes"]), int(row["dia"])
        periodo = f"{y}-{m:02d}-{d:02d}"
        print(f"  [JDBC #{jdbc_calls + 1}] {key} | origen_mayor | dia={periodo}", flush=True)

        err_txt = ""
        ids_sql = []
        ids_silver = []
        try:
            jdbc_calls += 1
            gap = analyze_day(servicio, tabla, y, m, d)
            ids_sql = gap["solo_sql"]
            ids_silver = gap["solo_silver"]
        except Exception as e:
            err_txt = str(e)
            _p(f"ERROR analyze_day({key}, origen_mayor, {periodo}): {err_txt}")

        rec = _mk_sample(
            scenario="origen_mayor",
            desc=(
                "<strong>Tipo A — Origen &gt; Destino:</strong> se toma el dia con mayor "
                "diferencia absoluta para esta casuistica."
            ),
            periodo=periodo,
            sql_count=int(row["sql_count"]),
            silver_count=int(row["silver_unified_count"]),
            diferencia=int(row["diferencia"]),
            estado=row["estado"],
            solo_sql=ids_sql,
            solo_silver=ids_silver,
            error=err_txt or None,
        )
        samples.append(rec)
        append_trace_row(
            servicio=servicio,
            tabla=tabla,
            scenario="origen_mayor",
            dia_analizado=periodo,
            sql_vol=int(row["sql_count"]),
            silver_vol=int(row["silver_unified_count"]),
            diff=int(row["diferencia"]),
            ids_solo_sql=json.dumps(ids_sql, ensure_ascii=False),
            ids_solo_silver=json.dumps(ids_silver, ensure_ascii=False),
            error=err_txt,
        )
        append_id_rows(servicio, tabla, "origen_mayor", periodo, ids_sql, ids_silver)
        if DELAY_SEC > 0:
            _p(f"sleep({DELAY_SEC}s) tras JDBC...")
            time.sleep(DELAY_SEC)

    # Casuistica 2: destino > origen (elige 1 dia de mayor abs_diff)
    slv_gt = g[g["silver_unified_count"] > g["sql_count"]]
    if not slv_gt.empty:
        row = _pick_max_abs_day(slv_gt)
        y, m, d = int(row["año"]), int(row["mes"]), int(row["dia"])
        periodo = f"{y}-{m:02d}-{d:02d}"
        print(f"  [JDBC #{jdbc_calls + 1}] {key} | destino_mayor | dia={periodo}", flush=True)

        err_txt = ""
        ids_sql = []
        ids_silver = []
        try:
            jdbc_calls += 1
            gap = analyze_day(servicio, tabla, y, m, d)
            ids_sql = gap["solo_sql"]
            ids_silver = gap["solo_silver"]
        except Exception as e:
            err_txt = str(e)
            _p(f"ERROR analyze_day({key}, destino_mayor, {periodo}): {err_txt}")

        rec = _mk_sample(
            scenario="destino_mayor",
            desc=(
                "<strong>Tipo B — Destino &gt; Origen:</strong> se toma el dia con mayor "
                "diferencia absoluta para esta casuistica."
            ),
            periodo=periodo,
            sql_count=int(row["sql_count"]),
            silver_count=int(row["silver_unified_count"]),
            diferencia=int(row["diferencia"]),
            estado=row["estado"],
            solo_sql=ids_sql,
            solo_silver=ids_silver,
            error=err_txt or None,
        )
        samples.append(rec)
        append_trace_row(
            servicio=servicio,
            tabla=tabla,
            scenario="destino_mayor",
            dia_analizado=periodo,
            sql_vol=int(row["sql_count"]),
            silver_vol=int(row["silver_unified_count"]),
            diff=int(row["diferencia"]),
            ids_solo_sql=json.dumps(ids_sql, ensure_ascii=False),
            ids_solo_silver=json.dumps(ids_silver, ensure_ascii=False),
            error=err_txt,
        )
        append_id_rows(servicio, tabla, "destino_mayor", periodo, ids_sql, ids_silver)
        if DELAY_SEC > 0:
            _p(f"sleep({DELAY_SEC}s) tras JDBC...")
            time.sleep(DELAY_SEC)

    if samples:
        table_blocks.append(
            {"servicio": servicio, "tabla": tabla, "has_date": True, "error": None, "samples": samples}
        )


# Tablas sin fecha: 1 muestra global por tabla
for _, row in df_bad_nd.sort_values(["servicio", "tabla"]).iterrows():
    servicio = str(row["servicio"]).lower()
    tabla = str(row["tabla"])
    key = f"{servicio}.{tabla}"
    _p(f">>> Tabla sin fecha: {key}")

    rec_block = {
        "servicio": servicio,
        "tabla": tabla,
        "has_date": False,
        "error": None,
        "samples": [],
    }

    if key not in CATALOG:
        rec_block["error"] = f"Sin catalogo: {key}"
        append_trace_row(
            servicio=servicio,
            tabla=tabla,
            scenario="no_date",
            dia_analizado="—",
            sql_vol=int(row["sql_count"]),
            silver_vol=int(row["silver_unified_count"]),
            diff=int(row["diferencia"]),
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error=rec_block["error"],
        )
        table_blocks.append(rec_block)
        continue

    if CATALOG[key]["has_date"]:
        rec_block["error"] = "Inconsistencia: fila sin fecha vs catalogo con fecha"
        append_trace_row(
            servicio=servicio,
            tabla=tabla,
            scenario="no_date",
            dia_analizado="—",
            sql_vol=int(row["sql_count"]),
            silver_vol=int(row["silver_unified_count"]),
            diff=int(row["diferencia"]),
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error=rec_block["error"],
        )
        table_blocks.append(rec_block)
        continue

    print(f"  [JDBC #{jdbc_calls + 1}] {key} | no_date_global", flush=True)
    err_txt = ""
    ids_sql = []
    ids_silver = []
    try:
        jdbc_calls += 1
        gap = analyze_no_date(servicio, tabla)
        ids_sql = gap["solo_sql"]
        ids_silver = gap["solo_silver"]
    except Exception as e:
        err_txt = str(e)
        _p(f"ERROR analyze_no_date({key}): {err_txt}")

    sample = _mk_sample(
        scenario="no_date",
        desc=(
            "<strong>Sin fecha:</strong> una muestra global por tabla (conjunto completo), "
            "maximo N IDs por lado."
        ),
        periodo="—",
        sql_count=int(row["sql_count"]),
        silver_count=int(row["silver_unified_count"]),
        diferencia=int(row["diferencia"]),
        estado=row["estado"],
        solo_sql=ids_sql,
        solo_silver=ids_silver,
        error=err_txt or None,
    )
    rec_block["samples"] = [sample]
    table_blocks.append(rec_block)

    append_trace_row(
        servicio=servicio,
        tabla=tabla,
        scenario="no_date",
        dia_analizado="—",
        sql_vol=int(row["sql_count"]),
        silver_vol=int(row["silver_unified_count"]),
        diff=int(row["diferencia"]),
        ids_solo_sql=json.dumps(ids_sql, ensure_ascii=False),
        ids_solo_silver=json.dumps(ids_silver, ensure_ascii=False),
        error=err_txt,
    )
    append_id_rows(servicio, tabla, "no_date", "—", ids_sql, ids_silver)

    if DELAY_SEC > 0:
        _p(f"sleep({DELAY_SEC}s) tras JDBC...")
        time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── HTML ───────────────────────────────────────────────────────────────────────

_p(f"Construyendo HTML: bloques={len(table_blocks)} jdbc_calls={jdbc_calls}")
gen_date = datetime.now().strftime("%d/%m/%Y %H:%M")


def id_list_html(ids: list, title: str) -> str:
    if not ids:
        return f'<p class="muted">Sin IDs de muestra (max {MAX_IDS}).</p>'
    items = "".join(f"<li><code>{html_lib.escape(str(x), quote=True)}</code></li>" for x in ids)
    return f'<p class="pk-lbl">{title}</p><ul class="pk-list">{items}</ul>'


def sample_card(s: dict, pk_name: str) -> str:
    err = ""
    if s.get("error"):
        err = f'<div class="err-box"><pre>{html_lib.escape(s["error"], quote=True)}</pre></div>'

    badge = {"OK": "ok", "PARCIAL": "parcial", "FALLO": "fallo"}.get(s["estado"], "fallo")
    solo_sql_h = id_list_html(
        s["solo_sql"],
        f"<strong>Solo en SQL Server</strong> — {html_lib.escape(pk_name, quote=True)}",
    )
    solo_slv_h = id_list_html(
        s["solo_silver"],
        f"<strong>Solo en Silver QA∪PR</strong> — {html_lib.escape(pk_name, quote=True)}",
    )

    return f"""
<div class="sample">
  <div class="sample-hdr"><span class="badge {badge}">{html_lib.escape(s["estado"], quote=True)}</span></div>
  <p class="dia-analizado"><strong>Dia analizado:</strong> <span class="per">{html_lib.escape(s["periodo"], quote=True)}</span></p>
  <p class="scen-desc">{s["desc"]}</p>
  <table class="mini"><tbody>
    <tr><td>SQL (volumetria CSV)</td><td class="num">{s["sql_count"]:,}</td></tr>
    <tr><td>Silver (volumetria CSV)</td><td class="num">{s["silver_count"]:,}</td></tr>
    <tr><td>Delta</td><td class="num">{s["diferencia"]:,}</td></tr>
  </tbody></table>
  {err}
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
  <div class="err-box">{html_lib.escape(block["error"], quote=True)}</div>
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
    body = '<p class="ok-big">Sin discrepancias PARCIAL/FALLO en los CSV tras excluir ultimo dia.</p>'
else:
    body = "\n".join(table_section(b) for b in table_blocks)

csv_note = (
    f"CSV trazabilidad: <code>{html_lib.escape(TRACE_CSV, quote=True)}</code> · "
    f"solo_sql: <code>{html_lib.escape(SOLO_SQL_CSV, quote=True)}</code> · "
    f"solo_silver: <code>{html_lib.escape(SOLO_SILVER_CSV, quote=True)}</code> · "
    f"run_id={RUN_ID}"
    if GUARDAR_CSV
    else "Guardado CSV desactivado (guardar_csv=No)."
)

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Auditoria PK ALL — {DOMINIO.upper()}</title>
<style>
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#eef2f5;color:#222;margin:0}}
  .header{{background:linear-gradient(135deg,#1565c0,#1976d2);color:#fff;padding:22px 28px}}
  .header h1{{font-size:1.35rem;margin:0}}
  .header p{{margin:8px 0 0;font-size:.88rem;opacity:.95}}
  .content{{padding:20px 28px 36px;max-width:1100px;margin:0 auto}}
  .tbl-sec{{background:#fff;border-radius:10px;padding:16px 18px;margin-bottom:20px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .tbl-sec h2{{font-size:1.05rem;margin:0 0 12px;color:#0d47a1}}
  .sample{{border:1px solid #e0e0e0;border-radius:8px;padding:12px 14px;margin-top:12px;background:#fafafa}}
  .sample-hdr{{display:flex;align-items:center;gap:10px;margin-bottom:6px;flex-wrap:wrap}}
  .dia-analizado{{background:#e3f2fd;padding:8px 12px;border-radius:6px;font-size:.9rem;margin-bottom:8px;border-left:4px solid #1976d2}}
  .per{{font-family:monospace;font-weight:700}}
  .scen-desc{{font-size:.85rem;color:#37474f;margin-bottom:8px;line-height:1.45}}
  .mini{{border-collapse:collapse;font-size:.85rem;margin-bottom:8px}}
  .mini td{{padding:2px 10px 2px 0}}
  .mini .num{{text-align:right}}
  .cols{{display:grid;grid-template-columns:1fr 1fr;gap:16px}}
  @media(max-width:800px){{.cols{{grid-template-columns:1fr}}}}
  .pk-lbl{{font-size:.82rem;margin:6px 0 4px}}
  .pk-list{{margin:0;padding-left:18px;font-size:.85rem}}
  .muted{{color:#757575;font-size:.85rem}}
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
  <h1>Auditoria PK — suite ALL (muestras)</h1>
  <p><strong>{DOMINIO.upper()}</strong> · corte &lt; {END_DATE_LABEL} · max <strong>{MAX_IDS}</strong> IDs/lado/muestra ·
  1 dia por casuistica (max abs diff) · max 2 JDBC/tabla con fecha · generado {gen_date}</p>
  <p style="margin-top:10px;font-size:.82rem">{csv_note}</p>
</div>
<div class="content">{body}</div>
<div class="footer">10_all_pk_audit · run_id={RUN_ID} · JDBC corrida={jdbc_calls}</div>
</body>
</html>"""

# COMMAND ----------
# ─── Guardar salidas ────────────────────────────────────────────────────────────

os.makedirs(BASE_PATH, exist_ok=True)
with open(REPORT_HTML, "w", encoding="utf-8") as f:
    f.write(html)

if GUARDAR_CSV:
    if trace_rows:
        df_trace = pd.DataFrame(trace_rows)
        df_trace.to_csv(
            TRACE_CSV,
            mode="a",
            header=not os.path.exists(TRACE_CSV),
            index=False,
            encoding="utf-8-sig",
        )
    if solo_sql_rows:
        df_solo_sql = pd.DataFrame(solo_sql_rows)
        df_solo_sql.to_csv(
            SOLO_SQL_CSV,
            mode="a",
            header=not os.path.exists(SOLO_SQL_CSV),
            index=False,
            encoding="utf-8-sig",
        )
    if solo_silver_rows:
        df_solo_silver = pd.DataFrame(solo_silver_rows)
        df_solo_silver.to_csv(
            SOLO_SILVER_CSV,
            mode="a",
            header=not os.path.exists(SOLO_SILVER_CSV),
            index=False,
            encoding="utf-8-sig",
        )

print(f"{'=' * 70}")
print(f"  HTML         : {REPORT_HTML}")
print(f"  JDBC total   : {jdbc_calls}")
if GUARDAR_CSV:
    print(f"  TRACE CSV    : {TRACE_CSV} (+{len(trace_rows)} filas)")
    print(f"  SOLO SQL CSV : {SOLO_SQL_CSV} (+{len(solo_sql_rows)} filas)")
    print(f"  SOLO SLV CSV : {SOLO_SILVER_CSV} (+{len(solo_silver_rows)} filas)")
else:
    print("  CSVs         : desactivado por widget guardar_csv=No")
print(f"{'=' * 70}")

displayHTML(html)
# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Auditoría PK (suite ALL)
#
# · Mismo merge CSV + exclusión último día que 03.
# · Por tabla: si hay discrepancia PARCIAL/FALLO:
#     – Origen > Silver: 1 día al azar entre esos días → 1× JDBC.
#     – Silver > Origen: 1 día al azar entre esos → otra JDBC (máx. 2/tabla).
# · SQL Server: SELECT pk solamente (sin DISTINCT; si el JOIN duplica filas,
#   Spark hace dropDuplicates al leer — más barato que DISTINCT en el origen).
# · Silver: mismo día calendario; deduped ya es 1 fila/PK (sin DISTINCT extra).
# · Comparación: anti-join de conjuntos de PK (solo en SQL / solo en Silver).
# · HTML: muestra el día analizado por muestra. CSV opcional de trazabilidad.
# · Widget verbose=Si: trazas [10-AUDIT] + tiempos; la SQL JDBC se imprime siempre en bloque =...=.

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("max_ids", "10", "Máx. PK de ejemplo por lado y muestra")
dbutils.widgets.text("delay_segundos", "2", "Pausa tras cada JDBC")
dbutils.widgets.text("random_seed", "", "Semilla (ej. 42); vacía = días aleatorios")
dbutils.widgets.dropdown("guardar_csv", "Si", ["Si", "No"], "Append trazabilidad CSV")
dbutils.widgets.dropdown("verbose", "Si", ["Si", "No"], "Prints detallados + tiempos por paso")

DOMINIO     = dbutils.widgets.get("dominio").lower().strip()
BASE_PATH   = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"
END_DATE    = "2026-04-01"
END_DATE_LABEL = "2026-04-01"
MAX_IDS     = max(1, int(dbutils.widgets.get("max_ids")))
DELAY_SEC   = max(0, int(dbutils.widgets.get("delay_segundos")))
GUARDAR_CSV = dbutils.widgets.get("guardar_csv") == "Si"
VERBOSE     = dbutils.widgets.get("verbose") == "Si"
_seed_raw   = dbutils.widgets.get("random_seed").strip()

# COMMAND ----------
# MAGIC %run ./00_all_shared

import html as html_lib
import json
import os
import random
import time
from datetime import datetime

import pandas as pd
from pyspark.sql import functions as F

if _seed_raw:
    random.seed(int(_seed_raw))


def _p(msg: str) -> None:
    if VERBOSE:
        ts = datetime.now().strftime("%H:%M:%S")
        print(f"  [10-AUDIT {ts}] {msg}", flush=True)


def _print_jdbc_sql_always(jdbc_sql: str, title: str = "QUERY exacta enviada a SQL Server (JDBC)") -> None:
    """Siempre visible en el notebook (independiente de verbose)."""
    print("", flush=True)
    print("  " + "=" * 78, flush=True)
    print(f"  {title}", flush=True)
    print("  " + "=" * 78, flush=True)
    for line in jdbc_sql.strip().splitlines():
        print(f"  {line}", flush=True)
    print("  " + "=" * 78, flush=True)
    print("", flush=True)

RUN_ID  = datetime.now().strftime("%Y%m%d_%H%M%S")
RUN_TS  = datetime.now().isoformat(timespec="seconds")
LOG_CSV = f"{BASE_PATH}/{DOMINIO}_all_pk_audit_trazabilidad.csv"
log_rows: list[dict] = []

sql_path    = f"{BASE_PATH}/{DOMINIO}_all_sqlserver_volumetria.csv"
silver_path = f"{BASE_PATH}/{DOMINIO}_all_silver_volumetria.csv"

_p(f"Inicio run_id={RUN_ID} dominio={DOMINIO} verbose={VERBOSE}")
_p(f"Leyendo CSV SQL: {sql_path}")
t0 = time.perf_counter()
df_sql    = pd.read_csv(sql_path, encoding="utf-8-sig")
_p(f"  → {len(df_sql)} filas CSV SQL en {time.perf_counter() - t0:.2f}s")
_p(f"Leyendo CSV Silver: {silver_path}")
t0 = time.perf_counter()
df_silver = pd.read_csv(silver_path, encoding="utf-8-sig")
_p(f"  → {len(df_silver)} filas CSV Silver en {time.perf_counter() - t0:.2f}s")

for df in [df_sql, df_silver]:
    df["año"] = pd.to_numeric(df["año"], errors="coerce").astype("Int64")
    df["mes"] = pd.to_numeric(df["mes"], errors="coerce").astype("Int64")
    df["dia"] = pd.to_numeric(df["dia"], errors="coerce").astype("Int64")

merge_keys = ["dominio", "servicio", "tabla", "año", "mes", "dia"]
_p("Merge pandas outer sobre claves volumetría...")
t0 = time.perf_counter()
df_merged = pd.merge(
    df_sql.rename(columns={"NumeroRegistro": "sql_count"}),
    df_silver.rename(columns={"NumeroRegistro": "silver_unified_count"}),
    on=merge_keys,
    how="outer",
).fillna({"sql_count": 0, "silver_unified_count": 0})
_p(f"  → merge {len(df_merged)} filas en {time.perf_counter() - t0:.2f}s")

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


_p("Excluyendo último día calendario por tabla (con fecha)...")
t0 = time.perf_counter()
df_merged = exclude_last_calendar_day_per_table(df_merged)
_p(f"  → {len(df_merged)} filas tras filtro en {time.perf_counter() - t0:.2f}s")


def semaforo(row):
    if row["abs_diff"] == 0:
        return "OK"
    if row["pct_diff"] < 0.01:
        return "PARCIAL"
    return "FALLO"


_p("Calculando semáforo PARCIAL/FALLO por fila...")
t0 = time.perf_counter()
df_merged["estado"] = df_merged.apply(semaforo, axis=1)
_p(f"  → hecho en {time.perf_counter() - t0:.2f}s")
CATALOG = get_catalog(DOMINIO)
_p(f"Catálogo cargado: {len(CATALOG)} tablas")

print(f"  [PK-AUDIT] Merge tras exclusión último día: {len(df_merged)} filas")


def _jdbc_id_col(df_j):
    for c in df_j.columns:
        if c.lower() == "id":
            return c
    raise RuntimeError(f"JDBC sin columna id: {df_j.columns}")


def analyze_day(servicio: str, tabla: str, y: int, m: int, d: int) -> dict:
    """PK en SQL (sin DISTINCT en origen) vs PK en Silver dedup mismo día; anti-join Spark."""
    t_all = time.perf_counter()
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    DA, DFld, PA, PK = cfg["date_alias"], cfg["date_field"], cfg["pk_alias"], cfg["pk"]

    _p(f"──────── analyze_day INICIO {key} día={y}-{m:02d}-{d:02d} ────────")

    jdbc_sql = f"""
        SELECT {PA}.{PK} AS id
        FROM {cfg["sql_from"]}
        WHERE {DA}.{DFld} < '{END_DATE}'
          AND YEAR({DA}.{DFld}) = {y}
          AND MONTH({DA}.{DFld}) = {m}
          AND DAY({DA}.{DFld}) = {d}
    """.strip()

    _print_jdbc_sql_always(jdbc_sql, "QUERY exacta → SQL Server (JDBC / Spark read.jdbc)")

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
        WHERE year(_dt) = {y}
          AND month(_dt) = {m}
          AND dayofmonth(_dt) = {d}
    """.strip()

    slv_preview = silver_sql if len(silver_sql) <= 6000 else silver_sql[:6000] + "\n-- ... [TRUNCADO, total %d chars] ..." % len(silver_sql)
    _p(f"Spark SQL Silver (primeros ~6000 chars, total {len(silver_sql)} chars):\n{slv_preview}")

    t0 = time.perf_counter()
    _p("Llamando query_jdbc_spark(...) — el plan es lazy; la lectura real ocurre en la primera acción Spark.")
    df_j = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    _p(f"query_jdbc_spark retornó DataFrame en {time.perf_counter() - t0:.3f}s (aún sin leer SQL Server).")

    icol = _jdbc_id_col(df_j)
    _p(f"Columna id JDBC detectada: {icol!r} (columnas: {list(df_j.columns)})")

    t0 = time.perf_counter()
    df_j = df_j.select(F.col(icol).cast("string").alias("id")).dropDuplicates()
    _p("df_j: select+dropDuplicates (lazy). Primera acción pesada puede ser count implícito en join...")

    t0 = time.perf_counter()
    df_s = spark.sql(silver_sql).select(F.col("id").cast("string").alias("id"))
    _p(f"spark.sql(Silver) DataFrame creado en {time.perf_counter() - t0:.3f}s (lazy).")

    t0 = time.perf_counter()
    _p(f"ANTI-JOIN 1: df_j LEFT_ANTI df_s → collect hasta {MAX_IDS} (puede forzar lectura JDBC + Silver + shuffle)...")
    solo_sql = [r["id"] for r in df_j.join(df_s, "id", "left_anti").limit(MAX_IDS).collect()]
    _p(f"  → OK: {len(solo_sql)} PK solo-SQL en {time.perf_counter() - t0:.1f}s")

    t0 = time.perf_counter()
    _p(f"ANTI-JOIN 2: df_s LEFT_ANTI df_j → collect hasta {MAX_IDS}...")
    solo_slv = [r["id"] for r in df_s.join(df_j, "id", "left_anti").limit(MAX_IDS).collect()]
    _p(f"  → OK: {len(solo_slv)} PK solo-Silver en {time.perf_counter() - t0:.1f}s")

    _p(f"──────── analyze_day FIN {key} TOTAL {time.perf_counter() - t_all:.1f}s ────────")
    return {"solo_sql": solo_sql, "solo_silver": solo_slv}


def analyze_no_date(servicio: str, tabla: str) -> dict:
    t_all = time.perf_counter()
    key = f"{servicio}.{tabla}"
    cfg = CATALOG[key]
    PA, PK = cfg["pk_alias"], cfg["pk"]

    _p(f"──────── analyze_no_date INICIO {key} (sin fecha) ────────")

    jdbc_sql = f"""
        SELECT {PA}.{PK} AS id
        FROM {cfg["sql_from"]}
    """.strip()

    _print_jdbc_sql_always(jdbc_sql, "QUERY exacta → SQL Server (sin filtro día; catálogo no-date)")

    slv_with = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)
    silver_sql = f"""
        WITH {slv_with}
        SELECT CAST(_pk AS STRING) AS id
        FROM deduped
    """.strip()
    slv_preview = silver_sql if len(silver_sql) <= 6000 else silver_sql[:6000] + "\n-- ... [TRUNCADO] ..."
    _p(f"Spark SQL Silver:\n{slv_preview}")

    t0 = time.perf_counter()
    df_j = query_jdbc_spark(DOMINIO, servicio, jdbc_sql)
    _p(f"query_jdbc_spark retornó en {time.perf_counter() - t0:.3f}s (lazy).")
    icol = _jdbc_id_col(df_j)
    df_j = df_j.select(F.col(icol).cast("string").alias("id")).dropDuplicates()
    df_s = spark.sql(silver_sql).select(F.col("id").cast("string").alias("id"))

    t0 = time.perf_counter()
    _p("ANTI-JOIN 1 (no_date) collect...")
    solo_sql = [r["id"] for r in df_j.join(df_s, "id", "left_anti").limit(MAX_IDS).collect()]
    _p(f"  → {len(solo_sql)} ids en {time.perf_counter() - t0:.1f}s")
    t0 = time.perf_counter()
    _p("ANTI-JOIN 2 (no_date) collect...")
    solo_slv = [r["id"] for r in df_s.join(df_j, "id", "left_anti").limit(MAX_IDS).collect()]
    _p(f"  → {len(solo_slv)} ids en {time.perf_counter() - t0:.1f}s")
    _p(f"──────── analyze_no_date FIN {key} TOTAL {time.perf_counter() - t_all:.1f}s ────────")
    return {"solo_sql": solo_sql, "solo_silver": solo_slv}


def pick_random_day_row(subdf: pd.DataFrame):
    if subdf.empty:
        return None
    return subdf.iloc[random.randrange(len(subdf))]


def append_log_row(**kwargs):
    log_rows.append({"run_id": RUN_ID, "run_ts": RUN_TS, "dominio": DOMINIO, **kwargs})


has_date_mask = df_merged["año"].notna()
df_bad_days = df_merged[has_date_mask & (df_merged["estado"] != "OK")].copy()
df_bad_nd = df_merged[~has_date_mask & (df_merged["estado"] != "OK")].copy()

_p(
    f"Filas NO-OK: con fecha={len(df_bad_days)}, sin fecha={len(df_bad_nd)} | "
    f"tablas distintas (con fecha)={df_bad_days.groupby(['servicio','tabla']).ngroups if not df_bad_days.empty else 0}"
)

table_blocks = []
jdbc_calls = 0


def flush_log_csv():
    if not GUARDAR_CSV or not log_rows:
        return
    os.makedirs(BASE_PATH, exist_ok=True)
    df_log = pd.DataFrame(log_rows)
    write_header = not os.path.exists(LOG_CSV)
    df_log.to_csv(LOG_CSV, mode="a", header=write_header, index=False, encoding="utf-8-sig")


for (servicio, tabla), g in df_bad_days.groupby(["servicio", "tabla"], sort=True):
    servicio = str(servicio).lower()
    tabla = str(tabla)
    key = f"{servicio}.{tabla}"
    samples = []
    _p(f">>> Bucle tabla con fecha: {key} | filas discrepantes en merge={len(g)}")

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
        append_log_row(
            servicio=servicio,
            tabla=tabla,
            scenario="error_catalogo",
            dia_analizado="",
            sql_vol="",
            silver_vol="",
            diff="",
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error=f"Sin catálogo: {key}",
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
        append_log_row(
            servicio=servicio,
            tabla=tabla,
            scenario="error_schema",
            dia_analizado="",
            sql_vol="",
            silver_vol="",
            diff="",
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error="Inconsistencia catálogo",
        )
        continue

    sql_gt = g[g["sql_count"] > g["silver_unified_count"]]
    slv_gt = g[g["silver_unified_count"] > g["sql_count"]]
    _p(f"    días origen>Silver: {len(sql_gt)} | días Silver>origen: {len(slv_gt)}")

    def add_sample(subdf, scenario: str, desc_html: str):
        global jdbc_calls
        row = pick_random_day_row(subdf)
        if row is None:
            _p(f"    add_sample({scenario}): subdf vacío, skip")
            return
        y, m, d = int(row["año"]), int(row["mes"]), int(row["dia"])
        periodo = f"{y}-{m:02d}-{d:02d}"
        print(
            f"  [JDBC #{jdbc_calls + 1}] {servicio}.{tabla} | {scenario} | día analizado: {periodo}",
            flush=True,
        )
        _p(f"    add_sample → analyze_day({scenario}) día={periodo}")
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
        err_txt = ""
        try:
            jdbc_calls += 1
            _p(f"    (jdbc_calls ahora={jdbc_calls}) entrando analyze_day...")
            gap = analyze_day(servicio, tabla, y, m, d)
            _p(f"    analyze_day devolvió solo_sql={len(gap['solo_sql'])} solo_silver={len(gap['solo_silver'])}")
            rec["solo_sql"] = gap["solo_sql"]
            rec["solo_silver"] = gap["solo_silver"]
            if (
                not gap["solo_sql"]
                and not gap["solo_silver"]
                and int(row["diferencia"]) != 0
            ):
                rec["note"] = (
                    "Conteos difieren pero no hay PK huérfanas este día; posible desfase "
                    "de fecha/hora entre SQL y Silver al agrupar por día."
                )
        except Exception as e:
            err_txt = str(e)
            rec["error"] = err_txt
            _p(f"    ERROR en analyze_day: {err_txt}")

        append_log_row(
            servicio=servicio,
            tabla=tabla,
            scenario=scenario,
            dia_analizado=periodo,
            sql_vol=rec["sql_count"],
            silver_vol=rec["silver_count"],
            diff=rec["diferencia"],
            ids_solo_sql=json.dumps(rec["solo_sql"], ensure_ascii=False),
            ids_solo_silver=json.dumps(rec["solo_silver"], ensure_ascii=False),
            error=err_txt or "",
        )
        samples.append(rec)
        if DELAY_SEC > 0:
            _p(f"    sleep({DELAY_SEC}s) tras JDBC...")
            time.sleep(DELAY_SEC)

    if not sql_gt.empty:
        add_sample(
            sql_gt,
            "origen_mayor",
            "<strong>Tipo A — Origen &gt; destino:</strong> día elegido al azar entre los que tienen "
            "más registros en <strong>SQL Server</strong> que en <strong>Silver</strong> (posibles faltantes en DBX).",
        )
    if not slv_gt.empty:
        add_sample(
            slv_gt,
            "destino_mayor",
            "<strong>Tipo B — Destino &gt; origen:</strong> día elegido al azar entre los que tienen "
            "más en <strong>Silver</strong> que en <strong>SQL Server</strong> (posibles sobrantes en lake).",
        )

    if samples:
        table_blocks.append(
            {"servicio": servicio, "tabla": tabla, "has_date": True, "error": None, "samples": samples}
        )

for _, row in df_bad_nd.sort_values(["servicio", "tabla"]).iterrows():
    servicio = str(row["servicio"]).lower()
    tabla = str(row["tabla"])
    key = f"{servicio}.{tabla}"
    _p(f">>> Bucle sin fecha: {key}")
    print(f"  [JDBC #{jdbc_calls + 1}] {servicio}.{tabla} | sin fecha (catálogo)", flush=True)
    rec_block = {
        "servicio": servicio,
        "tabla": tabla,
        "has_date": False,
        "error": None,
        "samples": [
            {
                "scenario": "no_date",
                "desc": "<strong>Sin fecha:</strong> comparación PK sobre el conjunto completo (catálogo).",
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
    err_txt = ""
    if key not in CATALOG:
        rec_block["error"] = f"Sin catálogo: {key}"
        rec_block["samples"] = []
        append_log_row(
            servicio=servicio,
            tabla=tabla,
            scenario="no_date",
            dia_analizado="—",
            sql_vol=int(row["sql_count"]),
            silver_vol=int(row["silver_unified_count"]),
            diff=int(row["diferencia"]),
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error=rec_block["error"],
        )
    elif CATALOG[key]["has_date"]:
        rec_block["error"] = "Inconsistencia: fila sin fecha vs catálogo con fecha"
        rec_block["samples"] = []
        append_log_row(
            servicio=servicio,
            tabla=tabla,
            scenario="no_date",
            dia_analizado="—",
            sql_vol=int(row["sql_count"]),
            silver_vol=int(row["silver_unified_count"]),
            diff=int(row["diferencia"]),
            ids_solo_sql="[]",
            ids_solo_silver="[]",
            error=rec_block["error"],
        )
    else:
        try:
            jdbc_calls += 1
            _p(f"    analyze_no_date (jdbc_calls={jdbc_calls})...")
            gap = analyze_no_date(servicio, tabla)
            _p(f"    analyze_no_date OK solo_sql={len(gap['solo_sql'])} solo_silver={len(gap['solo_silver'])}")
            rec_block["samples"][0]["solo_sql"] = gap["solo_sql"]
            rec_block["samples"][0]["solo_silver"] = gap["solo_silver"]
        except Exception as e:
            err_txt = str(e)
            rec_block["samples"][0]["error"] = err_txt
            _p(f"    ERROR analyze_no_date: {err_txt}")
        append_log_row(
            servicio=servicio,
            tabla=tabla,
            scenario="no_date",
            dia_analizado="—",
            sql_vol=rec_block["samples"][0]["sql_count"],
            silver_vol=rec_block["samples"][0]["silver_count"],
            diff=rec_block["samples"][0]["diferencia"],
            ids_solo_sql=json.dumps(rec_block["samples"][0]["solo_sql"], ensure_ascii=False),
            ids_solo_silver=json.dumps(rec_block["samples"][0]["solo_silver"], ensure_ascii=False),
            error=err_txt or "",
        )

    table_blocks.append(rec_block)
    if DELAY_SEC > 0:
        time.sleep(DELAY_SEC)

# COMMAND ----------
# ─── HTML + guardar ─────────────────────────────────────────────────────────

_p(f"Bucles PK terminados: JDBC totales={jdbc_calls}, bloques tabla en informe={len(table_blocks)}")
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
    dia_box = (
        f'<p class="dia-analizado"><strong>Día analizado (muestra):</strong> '
        f'<span class="per">{html_lib.escape(s["periodo"], quote=True)}</span></p>'
    )
    solo_sql_h = id_list_html(
        s["solo_sql"],
        f"<strong>Solo en SQL Server</strong> (PK no en Silver ese día) — {html_lib.escape(pk_name, quote=True)}",
    )
    solo_slv_h = id_list_html(
        s["solo_silver"],
        f"<strong>Solo en Silver QA∪PR</strong> (PK no en SQL ese día) — {html_lib.escape(pk_name, quote=True)}",
    )
    return f"""
<div class="sample">
  <div class="sample-hdr"><span class="badge {badge}">{html_lib.escape(st, quote=True)}</span></div>
  {dia_box}
  <p class="scen-desc">{s['desc']}</p>
  <table class="mini"><tbody>
    <tr><td>SQL (volumetría CSV, ese día)</td><td class="num">{s['sql_count']:,}</td></tr>
    <tr><td>Silver (volumetría CSV, ese día)</td><td class="num">{s['silver_count']:,}</td></tr>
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

csv_note = (
    f"Trazabilidad CSV: <code>{html_lib.escape(LOG_CSV, quote=True)}</code> (run_id={RUN_ID})"
    if GUARDAR_CSV
    else "Trazabilidad CSV desactivada (widget guardar_csv=No)."
)

html = f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Auditoría PK ALL — {DOMINIO.upper()}</title>
<style>
  body{{font-family:'Segoe UI',Arial,sans-serif;font-size:14px;background:#eef2f5;color:#222;margin:0}}
  .header{{background:linear-gradient(135deg,#1565c0,#1976d2);color:#fff;padding:22px 28px}}
  .header h1{{font-size:1.35rem;margin:0}}
  .header p{{margin:8px 0 0;font-size:.88rem;opacity:.95}}
  .content{{padding:20px 28px 36px;max-width:1100px;margin:0 auto}}
  .tbl-sec{{background:#fff;border-radius:10px;padding:16px 18px;margin-bottom:20px;box-shadow:0 1px 3px rgba(0,0,0,.08)}}
  .tbl-sec h2{{font-size:1.05rem;margin:0 0 12px;color:#0d47a1}}
  .sample{{border:1px solid #e0e0e0;border-radius:8px;padding:12px 14px;margin-top:12px;background:#fafafa}}
  .sample-hdr{{display:flex;align-items:center;gap:10px;margin-bottom:6px;flex-wrap:wrap}}
  .dia-analizado{{background:#e3f2fd;padding:8px 12px;border-radius:6px;font-size:.9rem;margin-bottom:8px;border-left:4px solid #1976d2}}
  .per{{font-family:monospace;font-weight:700}}
  .scen-desc{{font-size:.85rem;color:#37474f;margin-bottom:8px;line-height:1.45}}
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
  <h1>Auditoría PK — suite ALL</h1>
  <p><strong>{DOMINIO.upper()}</strong> · corte &lt; {END_DATE_LABEL} · SQL: <strong>SELECT PK</strong> (sin DISTINCT en origen) ·
  máx. <strong>{MAX_IDS}</strong> ejemplos/lado · hasta <strong>2</strong> JDBC/tabla con fecha · Generado {gen_date}</p>
  <p style="margin-top:10px;font-size:.82rem">{csv_note}</p>
</div>
<div class="content">{body}</div>
<div class="footer">10_all_pk_audit · run_id={RUN_ID} · JDBC esta corrida: {jdbc_calls}</div>
</body>
</html>"""

os.makedirs(BASE_PATH, exist_ok=True)
report_path = f"{BASE_PATH}/{DOMINIO}_all_pk_audit_report.html"
with open(report_path, "w", encoding="utf-8") as f:
    f.write(html)

flush_log_csv()

print(f"{'='*60}")
print(f"  HTML : {report_path}")
if GUARDAR_CSV and log_rows:
    print(f"  CSV  : {LOG_CSV}  (+{len(log_rows)} filas, run_id={RUN_ID})")
elif GUARDAR_CSV:
    print("  CSV  : sin filas nuevas")
print(f"  JDBC : {jdbc_calls}")
print(f"{'='*60}")

displayHTML(html)
