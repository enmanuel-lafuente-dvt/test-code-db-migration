# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIG — Hash compare productivo por chunks (base vs base) ─────
# Objetivo:
#   - Comparar SQL Server base table vs Silver unificado QA∪PR base table
#   - FULL para tablas pequeñas/medias
#   - SAMPLED determinista por PK para tablas grandes
#   - Muy informativo: resumen por tabla, por chunk, difs por columna y ejemplos
#
# Requiere:
#   - all/01_sqlserver_volumetria.py
#   - all/02_silver_volumetria.py
#
# Diseño:
#   - Las tablas con fecha se planifican por día usando la unión de días presentes
#     en los CSV de volumetría SQL y Silver.
#   - Las tablas sin fecha generan un único chunk ALL.
#   - Para tablas grandes se empuja un muestreo determinista por PK:
#         ABS(CAST(PK AS BIGINT)) % sample_mod < sample_thr
#     tanto en SQL Server como en Spark, para que el subconjunto sea estable.
#   - El hash se calcula sobre TODAS las columnas comunes detectadas
#     automáticamente, excluyendo columnas técnicas como process_date.

from __future__ import annotations

import json
import os
import time
import traceback
from datetime import datetime, timezone

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")
dbutils.widgets.text("run_id", "auto", "ID de corrida (auto = timestamp)")
dbutils.widgets.dropdown("reset", "No", ["No", "Si"], "Reiniciar carpeta/checkpoint")
dbutils.widgets.text("end_date", "2026-04-01", "Corte global exclusivo (< end_date)")
dbutils.widgets.text("full_threshold_rows", "5000000", "Hasta este total: comparación FULL")
dbutils.widgets.text("sample_mod", "1000000", "Base del muestreo determinista")
dbutils.widgets.text("sample_thr_large", "50000", "Umbral muestreo tablas grandes (50000 = 5%)")
dbutils.widgets.text("excluded_cols", "process_date", "Columnas técnicas a excluir (coma)")
dbutils.widgets.text("output_base", "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT", "Carpeta base")
dbutils.widgets.text("vol_sql_csv", "", "CSV SQL volumetría ALL (vacío = default)")
dbutils.widgets.text("vol_silver_csv", "", "CSV Silver volumetría ALL (vacío = default)")
dbutils.widgets.text("max_example_rows", "8", "Ejemplos JSONL por chunk con difs")
dbutils.widgets.text("max_column_diff_sample", "2000", "Muestra driver para stats por columna")
dbutils.widgets.dropdown("verbosity", "normal", ["quiet", "normal", "verbose"], "Nivel de logging")
dbutils.widgets.text("delay_segundos", "10", "Pausa entre tablas")

DOMINIO = dbutils.widgets.get("dominio").lower().strip()
RUN_ID_IN = dbutils.widgets.get("run_id").strip()
RESET = dbutils.widgets.get("reset") == "Si"
END_DATE = dbutils.widgets.get("end_date").strip()
FULL_THRESHOLD = int(dbutils.widgets.get("full_threshold_rows").replace("_", "").replace(",", ""))
SAMPLE_MOD = int(dbutils.widgets.get("sample_mod").replace("_", "").replace(",", ""))
SAMPLE_THR_LARGE = int(dbutils.widgets.get("sample_thr_large").replace("_", "").replace(",", ""))
EXCLUDED_RAW = dbutils.widgets.get("excluded_cols").strip()
BASE_PATH = dbutils.widgets.get("output_base").strip()
VOL_SQL_CSV = dbutils.widgets.get("vol_sql_csv").strip()
VOL_SILVER_CSV = dbutils.widgets.get("vol_silver_csv").strip()
MAX_EXAMPLE_ROWS = int(dbutils.widgets.get("max_example_rows"))
MAX_COLUMN_DIFF_SAMPLE = int(dbutils.widgets.get("max_column_diff_sample"))
VERBOSITY = dbutils.widgets.get("verbosity").strip()
DELAY_SEG = int(dbutils.widgets.get("delay_segundos"))

if SAMPLE_MOD <= 0:
    raise ValueError("sample_mod debe ser > 0")
if SAMPLE_THR_LARGE < 0 or SAMPLE_THR_LARGE >= SAMPLE_MOD:
    raise ValueError("sample_thr_large debe estar en [0, sample_mod)")

# COMMAND ----------
# MAGIC %run ./00_all_shared

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# COMMAND ----------
# ─── logging ───────────────────────────────────────────────────────────────────


def _vlevel(verb: str) -> int:
    return {"quiet": 0, "normal": 1, "verbose": 2}.get(verb, 1)


def log(need: str, msg: str) -> None:
    if _vlevel(VERBOSITY) >= _vlevel(need):
        print(msg, flush=True)


# COMMAND ----------
# ─── paths / metadata ──────────────────────────────────────────────────────────

os.makedirs(BASE_PATH, exist_ok=True)

if RUN_ID_IN.lower() == "auto" or not RUN_ID_IN:
    RUN_ID = f"{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{DOMINIO}"
else:
    RUN_ID = RUN_ID_IN

RUN_DIR = os.path.join(BASE_PATH, "hash_compare_runs", RUN_ID)
os.makedirs(RUN_DIR, exist_ok=True)

MANIFEST_PATH = os.path.join(RUN_DIR, "manifest.json")
CKP_PATH = os.path.join(RUN_DIR, "CHECKPOINT.json")
TABLE_SUMMARY_CSV = os.path.join(RUN_DIR, "table_summary.csv")
CHUNK_SUMMARY_CSV = os.path.join(RUN_DIR, "chunk_summary.csv")
COL_DIFF_CSV = os.path.join(RUN_DIR, "column_diffs.csv")
EXAMPLES_JSONL = os.path.join(RUN_DIR, "examples.jsonl")
README_PATH = os.path.join(RUN_DIR, "README.md")

DEFAULT_VOL_SQL = os.path.join(BASE_PATH, f"{DOMINIO}_all_sqlserver_volumetria.csv")
DEFAULT_VOL_SILV = os.path.join(BASE_PATH, f"{DOMINIO}_all_silver_volumetria.csv")
VOL_SQL_CSV = VOL_SQL_CSV or DEFAULT_VOL_SQL
VOL_SILVER_CSV = VOL_SILVER_CSV or DEFAULT_VOL_SILV

EXCLUDED_LOWER = {
    x.strip().lower()
    for x in EXCLUDED_RAW.split(",")
    if x.strip()
} | {"_prio", "_rn", "_pk"}

if RESET and os.path.isfile(CKP_PATH):
    os.remove(CKP_PATH)
    log("normal", f"[RUN] [RESET] Eliminado checkpoint: {CKP_PATH}")

DONE_CHUNKS: set[str] = set()
if os.path.isfile(CKP_PATH):
    DONE_CHUNKS = set(json.load(open(CKP_PATH, encoding="utf-8")))
    log("normal", f"[RUN] [RESUME] {len(DONE_CHUNKS)} chunk(s) ya completados.")


def save_ckp() -> None:
    with open(CKP_PATH, "w", encoding="utf-8") as f:
        json.dump(sorted(DONE_CHUNKS), f, indent=2, ensure_ascii=False)


def write_manifest_start() -> None:
    manifest = {
        "run_id": RUN_ID,
        "dominio": DOMINIO,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "end_date": END_DATE,
        "full_threshold_rows": FULL_THRESHOLD,
        "sample_mod": SAMPLE_MOD,
        "sample_thr_large": SAMPLE_THR_LARGE,
        "excluded_cols": sorted(EXCLUDED_LOWER),
        "vol_sql_csv": VOL_SQL_CSV,
        "vol_silver_csv": VOL_SILVER_CSV,
        "max_example_rows": MAX_EXAMPLE_ROWS,
        "max_column_diff_sample": MAX_COLUMN_DIFF_SAMPLE,
        "verbosity": VERBOSITY,
        "delay_segundos": DELAY_SEG,
    }
    with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)


def append_csv(path: str, row: dict) -> None:
    pdf = pd.DataFrame([row])
    header = not os.path.isfile(path)
    pdf.to_csv(path, mode="a", header=header, index=False, encoding="utf-8-sig")


def append_examples(lines: list[dict]) -> None:
    if not lines:
        return
    with open(EXAMPLES_JSONL, "a", encoding="utf-8") as f:
        for line in lines:
            f.write(json.dumps(line, ensure_ascii=False, default=str) + "\n")


# COMMAND ----------
# ─── volumetría / planificación ────────────────────────────────────────────────

if not os.path.isfile(VOL_SQL_CSV):
    raise FileNotFoundError(f"No existe el CSV SQL: {VOL_SQL_CSV}")
if not os.path.isfile(VOL_SILVER_CSV):
    raise FileNotFoundError(f"No existe el CSV Silver: {VOL_SILVER_CSV}")

VOL_SQL = pd.read_csv(VOL_SQL_CSV, encoding="utf-8-sig")
VOL_SILV = pd.read_csv(VOL_SILVER_CSV, encoding="utf-8-sig")

for _df in [VOL_SQL, VOL_SILV]:
    _df["servicio"] = _df["servicio"].astype(str).str.lower()
    _df["tabla"] = _df["tabla"].astype(str)
    for _c in ["año", "mes", "dia"]:
        _df[_c] = pd.to_numeric(_df[_c], errors="coerce").astype("Int64")


def plan_table_days(servicio: str, tabla: str, has_date: bool) -> list[dict]:
    if not has_date:
        return [{"chunk_kind": "ALL", "y": None, "m": None, "d": None}]

    def _pick(df: pd.DataFrame) -> pd.DataFrame:
        out = df[
            (df["servicio"] == servicio.lower())
            & (df["tabla"].str.lower() == tabla.lower())
            & df["año"].notna()
        ][["año", "mes", "dia"]].drop_duplicates()
        return out

    days = pd.concat([_pick(VOL_SQL), _pick(VOL_SILV)], ignore_index=True).drop_duplicates()
    if days.empty:
        return []

    days = days.sort_values(["año", "mes", "dia"]).reset_index(drop=True)
    return [
        {"chunk_kind": "DAY", "y": int(r["año"]), "m": int(r["mes"]), "d": int(r["dia"])}
        for _, r in days.iterrows()
    ]


def table_totals(servicio: str, tabla: str) -> tuple[int, int, int]:
    def _sum(df: pd.DataFrame) -> int:
        picked = df[
            (df["servicio"] == servicio.lower())
            & (df["tabla"].str.lower() == tabla.lower())
        ]["NumeroRegistro"]
        if picked.empty:
            return 0
        return int(picked.fillna(0).sum())

    sql_total = _sum(VOL_SQL)
    silver_total = _sum(VOL_SILV)
    return sql_total, silver_total, max(sql_total, silver_total)


# COMMAND ----------
# ─── helpers SQL / Spark compare ───────────────────────────────────────────────


def source_pk_name(servicio: str, tabla: str, cfg: dict) -> str:
    if servicio.lower() == "userservice" and tabla == "UMNodes":
        return "n_Nodes_Id"
    return cfg["pk"]


def sql_base_table(table: str) -> str:
    return f"[dbo].[{table}]"


def sql_scope_day_query(servicio: str, tabla: str, cfg: dict, y: int, m: int, d: int, sampled: bool) -> str:
    src_pk = source_pk_name(servicio, tabla, cfg)
    PA = cfg["pk_alias"]
    DA = cfg["date_alias"]
    DF = cfg["date_field"]

    inner = f"""
        SELECT DISTINCT {PA}.{src_pk} AS _pk
        FROM {cfg['sql_from']}
        WHERE {DA}.{DF} < '{END_DATE}'
          AND YEAR({DA}.{DF}) = {y}
          AND MONTH({DA}.{DF}) = {m}
          AND DAY({DA}.{DF}) = {d}
    """.strip()

    if not sampled:
        return inner

    return f"""
        SELECT _pk
        FROM (
            {inner}
        ) s
        WHERE ABS(CAST(s._pk AS BIGINT)) % {SAMPLE_MOD} < {SAMPLE_THR_LARGE}
    """.strip()


def sql_payload_query(servicio: str, tabla: str, cfg: dict, chunk: dict, sampled: bool) -> str:
    src_pk = source_pk_name(servicio, tabla, cfg)
    base = sql_base_table(tabla)

    if chunk["chunk_kind"] == "ALL":
        q = f"""
            SELECT b.*, b.{src_pk} AS _pk
            FROM {base} b WITH(NOLOCK)
        """.strip()
        if sampled:
            q += f"""
            WHERE ABS(CAST(b.{src_pk} AS BIGINT)) % {SAMPLE_MOD} < {SAMPLE_THR_LARGE}
            """.rstrip()
        return q

    scope_q = sql_scope_day_query(
        servicio=servicio,
        tabla=tabla,
        cfg=cfg,
        y=chunk["y"],
        m=chunk["m"],
        d=chunk["d"],
        sampled=sampled,
    )
    return f"""
        SELECT b.*, b.{src_pk} AS _pk
        FROM {base} b WITH(NOLOCK)
        JOIN (
            {scope_q}
        ) scope_ids
            ON b.{src_pk} = scope_ids._pk
    """.strip()


def silver_scope_day_cte(dominio: str, servicio: str, tabla: str, cfg: dict) -> str:
    PA = cfg["pk_alias"]
    PK = cfg["pk"]
    DA = cfg["date_alias"]
    DF = cfg["date_field"]
    sqa = cfg["silver_from"]
    spr = silver_from_pr(dominio, sqa)

    return f"""
        qa_scope_raw AS (
            SELECT {PA}.{PK} AS _pk, {DA}.{DF} AS _dt
            FROM {sqa}
            WHERE {DA}.{DF} < '{END_DATE}'
        ),
        pr_scope_raw AS (
            SELECT {PA}.{PK} AS _pk, {DA}.{DF} AS _dt
            FROM {spr}
            WHERE {DA}.{DF} < '{END_DATE}'
        ),
        scope_unioned AS (
            SELECT _pk, _dt, 1 AS _prio FROM qa_scope_raw
            UNION ALL
            SELECT _pk, _dt, 0 AS _prio FROM pr_scope_raw
        ),
        scope_ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
            FROM scope_unioned
        ),
        scope_dedup AS (
            SELECT _pk, _dt
            FROM scope_ranked
            WHERE _rn = 1
        )
    """.strip()


_SILVER_PAYLOAD_COLS_CACHE: dict[tuple[str, str, str], list[str]] = {}


def quote_ident(name: str) -> str:
    return f"`{name}`"


def silver_base_table_qa(dominio: str, servicio: str, tabla: str) -> str:
    return f"`qa_silver_bgt_{dominio}`.`{dominio}_{servicio}`.`{tabla.lower()}`"


def silver_base_table_pr(dominio: str, servicio: str, tabla: str) -> str:
    return f"`pr_silver_bgt_{dominio}`.`{dominio}_{servicio}`.`{tabla.lower()}`"


def get_common_silver_payload_cols(dominio: str, servicio: str, tabla: str, pk_name: str) -> list[str]:
    cache_key = (dominio, servicio, tabla)
    if cache_key in _SILVER_PAYLOAD_COLS_CACHE:
        return _SILVER_PAYLOAD_COLS_CACHE[cache_key]

    qa_cols = spark.table(silver_base_table_qa(dominio, servicio, tabla)).columns
    pr_cols = spark.table(silver_base_table_pr(dominio, servicio, tabla)).columns

    qa_map = {c.lower(): c for c in qa_cols}
    pr_map = {c.lower(): c for c in pr_cols}
    common_lower = sorted(set(qa_map) & set(pr_map))

    payload_cols = [c for c in common_lower if c != pk_name.lower()]
    _SILVER_PAYLOAD_COLS_CACHE[cache_key] = payload_cols
    return payload_cols


def build_silver_payload_select(alias: str, payload_cols: list[str], pk_name: str, prio: int) -> str:
    projected = [
        f"{alias}.{quote_ident(c)} AS {quote_ident(c)}"
        for c in payload_cols
    ]
    projected.append(f"{alias}.{quote_ident(pk_name)} AS _pk")
    projected.append(f"{prio} AS _prio")
    return ",\n                ".join(projected)


def silver_payload_sql(dominio: str, servicio: str, tabla: str, cfg: dict, chunk: dict, sampled: bool) -> str:
    qa_base = f"{silver_base_table_qa(dominio, servicio, tabla)} b"
    pr_base = f"{silver_base_table_pr(dominio, servicio, tabla)} b"
    PK = cfg["pk"]
    payload_cols = get_common_silver_payload_cols(dominio, servicio, tabla, PK)

    if not payload_cols:
        raise RuntimeError(f"{servicio}.{tabla}: QA y PR no comparten columnas payload comparables.")

    qa_select = build_silver_payload_select("b", payload_cols, PK, 1)
    pr_select = build_silver_payload_select("b", payload_cols, PK, 0)

    if chunk["chunk_kind"] == "ALL":
        qa_pred = ""
        pr_pred = ""
        if sampled:
            qa_pred = f"WHERE pmod(abs(CAST(b.{PK} AS BIGINT)), {SAMPLE_MOD}) < {SAMPLE_THR_LARGE}"
            pr_pred = qa_pred

        base_dedup = f"""
            qa_payload_raw AS (
                SELECT
                {qa_select}
                FROM {qa_base}
                {qa_pred}
            ),
            pr_payload_raw AS (
                SELECT
                {pr_select}
                FROM {pr_base}
                {pr_pred}
            ),
            payload_unioned AS (
                SELECT * FROM qa_payload_raw
                UNION ALL
                SELECT * FROM pr_payload_raw
            ),
            payload_ranked AS (
                SELECT *,
                    ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
                FROM payload_unioned
            ),
            payload_dedup AS (
                SELECT *
                FROM payload_ranked
                WHERE _rn = 1
            )
        """.strip()

        if not sampled:
            return f"""
                WITH
                {base_dedup}
                SELECT *
                FROM payload_dedup
            """.strip()
        return f"""
            WITH
            {base_dedup}
            SELECT *
            FROM payload_dedup
        """.strip()

    y, m, d = chunk["y"], chunk["m"], chunk["d"]
    scope_cte = silver_scope_day_cte(dominio, servicio, tabla, cfg)
    sample_clause = ""
    if sampled:
        sample_clause = f"AND pmod(abs(CAST(_pk AS BIGINT)), {SAMPLE_MOD}) < {SAMPLE_THR_LARGE}"

    scoped_payload = f"""
        scope_filtered AS (
            SELECT _pk
            FROM scope_dedup
            WHERE YEAR(_dt) = {y}
              AND MONTH(_dt) = {m}
              AND DAY(_dt) = {d}
              {sample_clause}
        ),
        qa_payload_raw AS (
            SELECT
                {qa_select}
            FROM {qa_base}
            JOIN scope_filtered s
              ON b.{quote_ident(PK)} = s._pk
        ),
        pr_payload_raw AS (
            SELECT
                {pr_select}
            FROM {pr_base}
            JOIN scope_filtered s
              ON b.{quote_ident(PK)} = s._pk
        ),
        payload_unioned AS (
            SELECT * FROM qa_payload_raw
            UNION ALL
            SELECT * FROM pr_payload_raw
        ),
        payload_ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY _pk ORDER BY _prio ASC) AS _rn
            FROM payload_unioned
        ),
        payload_dedup AS (
            SELECT *
            FROM payload_ranked
            WHERE _rn = 1
        )
    """.strip()

    return f"""
        WITH
        {scope_cte},
        {scoped_payload}
        SELECT p.*
        FROM payload_dedup p
        JOIN scope_filtered s
            ON p._pk = s._pk
    """.strip()


def lower_columns(df: DataFrame) -> DataFrame:
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower())
    return df


def dtype_map(df: DataFrame) -> dict[str, str]:
    return {name: typ for name, typ in df.dtypes}


def canonical_expr(col_name: str, typ: str):
    c = F.col(col_name)
    t = typ.lower()
    if t == "date":
        return F.coalesce(F.date_format(c, "yyyy-MM-dd"), F.lit("__NULL__"))
    if t.startswith("timestamp"):
        return F.coalesce(F.date_format(c, "yyyy-MM-dd HH:mm:ss.SSSSSS"), F.lit("__NULL__"))
    return F.coalesce(c.cast("string"), F.lit("__NULL__"))


def normalize_df(df: DataFrame, common_cols: list[str], side_prefix: str) -> DataFrame:
    dtypes = dtype_map(df)
    exprs = [F.col("_pk")]
    for c in common_cols:
        exprs.append(canonical_expr(c, dtypes[c]).alias(f"{side_prefix}{c}"))
    out = df.select(*exprs)
    hash_cols = [f"{side_prefix}{c}" for c in common_cols]
    out = out.withColumn(
        f"{side_prefix}row_hash",
        F.sha2(F.concat_ws("|", *[F.col(c) for c in hash_cols]), 256),
    )
    return out


def detect_common_columns(df_src: DataFrame, df_dst: DataFrame, src_pk: str, dst_pk: str) -> tuple[list[str], list[str], list[str]]:
    src_cols = {c.lower() for c in df_src.columns}
    dst_cols = {c.lower() for c in df_dst.columns}

    excluded = set(EXCLUDED_LOWER) | {src_pk.lower(), dst_pk.lower()}
    common = sorted((src_cols & dst_cols) - excluded)
    only_src = sorted(src_cols - dst_cols - {src_pk.lower()})
    only_dst = sorted(dst_cols - src_cols - {dst_pk.lower()})
    return common, only_src, only_dst


def duplicate_pk_count(df: DataFrame) -> int:
    return int(df.groupBy("_pk").count().filter(F.col("count") > 1).count())


def chunk_id_for(cat_key: str, chunk: dict, mode: str) -> str:
    if chunk["chunk_kind"] == "ALL":
        return f"{cat_key}|{mode}|ALL"
    return f"{cat_key}|{mode}|{chunk['y']:04d}-{chunk['m']:02d}-{chunk['d']:02d}"


def chunk_label(chunk: dict) -> str:
    if chunk["chunk_kind"] == "ALL":
        return "ALL"
    return f"{chunk['y']:04d}-{chunk['m']:02d}-{chunk['d']:02d}"


def collect_column_diffs(mism: DataFrame, common_cols: list[str], cat_key: str, chunk_label_s: str) -> list[dict]:
    rows = mism.limit(MAX_COLUMN_DIFF_SAMPLE).collect()
    if not rows:
        return []

    from collections import Counter

    counts = Counter()
    examples = {}

    for r in rows:
        rd = r.asDict(recursive=True)
        for c in common_cols:
            sc = rd.get(f"s_{c}")
            dc = rd.get(f"d_{c}")
            if sc != dc:
                counts[c] += 1
                if c not in examples:
                    examples[c] = (rd.get("_pk"), sc, dc)

    out = []
    for c, hit in counts.most_common():
        pk, src_v, dst_v = examples[c]
        out.append(
            {
                "cat_key": cat_key,
                "chunk": chunk_label_s,
                "columna": c,
                "filas_muestra_con_diff": hit,
                "muestra_driver": len(rows),
                "ejemplo_pk": pk,
                "ejemplo_sql": str(src_v)[:500],
                "ejemplo_silver": str(dst_v)[:500],
            }
        )
    return out


def collect_examples(mism: DataFrame, common_cols: list[str], cat_key: str, chunk_label_s: str) -> list[dict]:
    rows = mism.limit(MAX_EXAMPLE_ROWS).collect()
    out = []
    for r in rows:
        rd = r.asDict(recursive=True)
        diff_cols = [
            c
            for c in common_cols
            if rd.get(f"s_{c}") != rd.get(f"d_{c}")
        ]
        out.append(
            {
                "cat_key": cat_key,
                "chunk": chunk_label_s,
                "pk": rd.get("_pk"),
                "hash_sql": rd.get("s_row_hash"),
                "hash_silver": rd.get("d_row_hash"),
                "columnas_distintas": diff_cols,
                "valores": {
                    c: {
                        "sql": str(rd.get(f"s_{c}"))[:400],
                        "silver": str(rd.get(f"d_{c}"))[:400],
                    }
                    for c in diff_cols[:20]
                },
            }
        )
    return out


def finalize_readme() -> None:
    lines = [
        f"# Hash compare chunked `{RUN_ID}`",
        "",
        f"- **Dominio:** {DOMINIO}",
        f"- **Corte global:** < {END_DATE}",
        f"- **Threshold FULL:** {FULL_THRESHOLD}",
        f"- **Muestreo tablas grandes:** ABS(PK) % {SAMPLE_MOD} < {SAMPLE_THR_LARGE}",
        f"- **Excluidas:** {', '.join(sorted(EXCLUDED_LOWER))}",
        "",
        "## Ficheros",
        "",
        "| Fichero | Contenido |",
        "|---------|-----------|",
        "| `manifest.json` | Parámetros de la corrida |",
        "| `CHECKPOINT.json` | Chunks completados |",
        "| `table_summary.csv` | Resumen por tabla |",
        "| `chunk_summary.csv` | Resumen detallado por chunk |",
        "| `column_diffs.csv` | Difs por columna y chunk |",
        "| `examples.jsonl` | Ejemplos de filas con diferencias |",
        "",
    ]

    if os.path.isfile(TABLE_SUMMARY_CSV):
        tdf = pd.read_csv(TABLE_SUMMARY_CSV, encoding="utf-8-sig")
        lines += ["## Resumen tablas", "", "```", tdf.to_string(index=False), "```", ""]

    if os.path.isfile(CHUNK_SUMMARY_CSV):
        cdf = pd.read_csv(CHUNK_SUMMARY_CSV, encoding="utf-8-sig")
        lines += ["## Resumen chunks", "", "```", cdf.to_string(index=False), "```"]

    with open(README_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))


# COMMAND ----------
# ─── CELDA 4 — RUN ─────────────────────────────────────────────────────────────

write_manifest_start()

CATALOG = get_catalog(DOMINIO)
TABLES = list(CATALOG.items())

log(
    "normal",
    f"\n{'=' * 72}\n"
    f"  06_02 row hash compare chunked | dominio={DOMINIO.upper()} | run={RUN_ID}\n"
    f"  RUN_DIR={RUN_DIR}\n"
    f"  END_DATE<{END_DATE} | FULL_THRESHOLD={FULL_THRESHOLD}\n"
    f"  SAMPLE=ABS(PK)%{SAMPLE_MOD}<{SAMPLE_THR_LARGE}\n"
    f"{'=' * 72}",
)

ok_tables = 0
no_ok_tables = 0
error_tables = 0

for idx, (cat_key, cfg) in enumerate(TABLES, start=1):
    servicio, tabla = cat_key.split(".", 1)
    sql_total, silver_total, plan_total = table_totals(servicio, tabla)
    mode = "FULL" if plan_total <= FULL_THRESHOLD else "SAMPLED"
    sampled = mode == "SAMPLED"
    chunks = plan_table_days(servicio, tabla, cfg["has_date"])

    table_row = {
        "cat_key": cat_key,
        "servicio": servicio,
        "tabla": tabla,
        "has_date": cfg["has_date"],
        "mode": mode,
        "sql_total_vol": sql_total,
        "silver_total_vol": silver_total,
        "plan_total_rows": plan_total,
        "n_chunks": len(chunks),
        "n_chunks_ok": 0,
        "n_chunks_no_ok": 0,
        "n_chunks_error": 0,
        "n_only_src": 0,
        "n_only_silver": 0,
        "n_mismatch_hash": 0,
        "estado": "OK",
        "error": "",
    }

    log(
        "normal",
        f"\n{'─' * 72}\n"
        f"[TABLE] [{idx:02d}/{len(TABLES)}] {cat_key} | mode={mode} | chunks={len(chunks)} | "
        f"vol_sql={sql_total} | vol_silver={silver_total}",
    )

    try:
        if not chunks:
            table_row["estado"] = "ERROR"
            table_row["error"] = "No hay chunks planificados desde los CSV de volumetría."
            append_csv(TABLE_SUMMARY_CSV, table_row)
            error_tables += 1
            continue

        for chunk in chunks:
            ch_id = chunk_id_for(cat_key, chunk, mode)
            ch_label = chunk_label(chunk)

            if ch_id in DONE_CHUNKS:
                log("normal", f"[CHUNK] [SKIP] {ch_id}")
                continue

            t0 = time.perf_counter()
            chunk_row = {
                "cat_key": cat_key,
                "servicio": servicio,
                "tabla": tabla,
                "chunk": ch_label,
                "mode": mode,
                "n_src": "",
                "n_silver": "",
                "n_dup_src": "",
                "n_dup_silver": "",
                "common_cols": "",
                "only_src_cols": "",
                "only_silver_cols": "",
                "n_only_src": "",
                "n_only_silver": "",
                "n_inner": "",
                "n_mismatch_hash": "",
                "estado": "ERROR",
                "duracion_s": "",
                "error": "",
            }

            try:
                log("normal", f"[CHUNK] {ch_label} → leyendo payload SQL base")
                sql_q = sql_payload_query(servicio, tabla, cfg, chunk, sampled)
                if VERBOSITY == "verbose":
                    log("verbose", f"[SQL] {sql_q[:1600]}{'...' if len(sql_q) > 1600 else ''}")
                df_src = lower_columns(query_jdbc_spark(DOMINIO, servicio, sql_q))

                log("normal", f"[CHUNK] {ch_label} → leyendo payload Silver unificado base")
                silver_q = silver_payload_sql(DOMINIO, servicio, tabla, cfg, chunk, sampled)
                if VERBOSITY == "verbose":
                    log("verbose", f"[SILV] {silver_q[:1800]}{'...' if len(silver_q) > 1800 else ''}")
                df_dst = lower_columns(spark.sql(silver_q))

                for drop_c in ("_prio", "_rn"):
                    if drop_c in df_dst.columns:
                        df_dst = df_dst.drop(drop_c)

                n_src = int(df_src.count())
                n_dst = int(df_dst.count())
                n_dup_src = duplicate_pk_count(df_src)
                n_dup_dst = duplicate_pk_count(df_dst)

                common_cols, only_src_cols, only_dst_cols = detect_common_columns(
                    df_src=df_src,
                    df_dst=df_dst,
                    src_pk=source_pk_name(servicio, tabla, cfg),
                    dst_pk=cfg["pk"],
                )

                if not common_cols:
                    raise RuntimeError("No hay columnas comunes para comparar tras exclusiones.")
                if n_dup_src > 0:
                    raise RuntimeError(f"SQL Server devuelve PK duplicadas en el chunk: {n_dup_src}")
                if n_dup_dst > 0:
                    raise RuntimeError(f"Silver unificado devuelve PK duplicadas en el chunk: {n_dup_dst}")

                norm_src = normalize_df(df_src, common_cols, "s_")
                norm_dst = normalize_df(df_dst, common_cols, "d_")

                joined = norm_src.join(norm_dst, "_pk", "outer")
                only_src = joined.filter(F.col("d_row_hash").isNull() & F.col("s_row_hash").isNotNull())
                only_dst = joined.filter(F.col("s_row_hash").isNull() & F.col("d_row_hash").isNotNull())
                inner = joined.filter(F.col("s_row_hash").isNotNull() & F.col("d_row_hash").isNotNull())
                mism = inner.filter(F.col("s_row_hash") != F.col("d_row_hash"))

                n_only_src = int(only_src.count())
                n_only_dst = int(only_dst.count())
                n_inner = int(inner.count())
                n_mism = int(mism.count())

                chunk_row.update(
                    {
                        "n_src": n_src,
                        "n_silver": n_dst,
                        "n_dup_src": n_dup_src,
                        "n_dup_silver": n_dup_dst,
                        "common_cols": len(common_cols),
                        "only_src_cols": len(only_src_cols),
                        "only_silver_cols": len(only_dst_cols),
                        "n_only_src": n_only_src,
                        "n_only_silver": n_only_dst,
                        "n_inner": n_inner,
                        "n_mismatch_hash": n_mism,
                        "duracion_s": round(time.perf_counter() - t0, 2),
                    }
                )

                col_diff_rows = collect_column_diffs(
                    mism=mism,
                    common_cols=common_cols,
                    cat_key=cat_key,
                    chunk_label_s=ch_label,
                )
                for row in col_diff_rows:
                    append_csv(COL_DIFF_CSV, row)

                example_rows = collect_examples(
                    mism=mism,
                    common_cols=common_cols,
                    cat_key=cat_key,
                    chunk_label_s=ch_label,
                )
                append_examples(example_rows)

                estado = "OK" if (n_only_src == 0 and n_only_dst == 0 and n_mism == 0) else "NO_OK"
                chunk_row["estado"] = estado

                if estado == "OK":
                    table_row["n_chunks_ok"] += 1
                else:
                    table_row["n_chunks_no_ok"] += 1

                table_row["n_only_src"] += n_only_src
                table_row["n_only_silver"] += n_only_dst
                table_row["n_mismatch_hash"] += n_mism

                log(
                    "normal",
                    f"[CHUNK] {ch_label} → {estado} | src={n_src} dst={n_dst} | "
                    f"only_src={n_only_src} only_silver={n_only_dst} mism={n_mism}",
                )

            except Exception as e:
                chunk_row["estado"] = "ERROR"
                chunk_row["error"] = str(e)[:2000]
                chunk_row["duracion_s"] = round(time.perf_counter() - t0, 2)
                table_row["n_chunks_error"] += 1
                log("normal", f"[ERR] {cat_key} | {ch_label} → {e}")
                if VERBOSITY == "verbose":
                    log("verbose", traceback.format_exc())

            append_csv(CHUNK_SUMMARY_CSV, chunk_row)

            if chunk_row["estado"] != "ERROR":
                DONE_CHUNKS.add(ch_id)
                save_ckp()

        if table_row["n_chunks_error"] > 0:
            table_row["estado"] = "ERROR"
            error_tables += 1
        elif table_row["n_chunks_no_ok"] > 0 or table_row["n_only_src"] > 0 or table_row["n_only_silver"] > 0 or table_row["n_mismatch_hash"] > 0:
            table_row["estado"] = "NO_OK"
            no_ok_tables += 1
        else:
            table_row["estado"] = "OK"
            ok_tables += 1

    except Exception as e:
        table_row["estado"] = "ERROR"
        table_row["error"] = str(e)[:2000]
        error_tables += 1
        log("normal", f"[ERR] {cat_key} → {e}")
        if VERBOSITY == "verbose":
            log("verbose", traceback.format_exc())

    append_csv(TABLE_SUMMARY_CSV, table_row)

    if idx < len(TABLES) and DELAY_SEG > 0:
        time.sleep(DELAY_SEG)

manifest_end = json.load(open(MANIFEST_PATH, encoding="utf-8"))
manifest_end["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
manifest_end["counts"] = {
    "ok_tables": ok_tables,
    "no_ok_tables": no_ok_tables,
    "error_tables": error_tables,
    "tables": len(TABLES),
}
with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
    json.dump(manifest_end, f, indent=2, ensure_ascii=False)

finalize_readme()

print(
    f"\n{'=' * 72}\n"
    f"FIN | OK={ok_tables} | NO_OK={no_ok_tables} | ERROR={error_tables}\n"
    f"RUN_DIR={RUN_DIR}\n"
    f"{'=' * 72}"
)

if os.path.isfile(TABLE_SUMMARY_CSV):
    display(pd.read_csv(TABLE_SUMMARY_CSV, encoding="utf-8-sig"))
