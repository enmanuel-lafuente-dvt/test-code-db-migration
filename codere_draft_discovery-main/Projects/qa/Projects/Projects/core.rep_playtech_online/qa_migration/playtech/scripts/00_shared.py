# Databricks notebook source
# MAGIC %md
# MAGIC # 00_shared — Librería base: Volumetría Playtech DER
# MAGIC > **No ejecutar directamente.** Cargar con `%run ./00_shared` desde los notebooks de validación.
# MAGIC
# MAGIC Contiene:
# MAGIC - Constantes de catálogos Unity Catalog (QA y PROD)
# MAGIC - Helpers de referencia a tablas (LHF hist, MySQL incr, Silver)
# MAGIC - Builders de queries COUNT para las 3 validaciones
# MAGIC - Catálogo DER completo (63 tablas)
# MAGIC - DRAFT Genbet (comentado, pendiente de activar)

# COMMAND ----------

import os
import json
import time
from datetime import datetime

# COMMAND ----------

# ==============================================================
# Catálogos y esquemas Unity Catalog
# ==============================================================

# --- QA: histórico (LHF der_stg → Silver QA) ---
QA_LHF_HIST_CATALOG = "qa_lhf_playtechcodereonlinemx_stg"
QA_LHF_HIST_SCHEMA  = "der_stg"
QA_SILVER_CATALOG   = "qa_silver_playtech"

# --- PROD: histórico LHF (mismo origen físico, prefijo pr_) ---
PR_LHF_HIST_CATALOG = "pr_lhf_playtechcodereonlinemx_stg"
PR_LHF_HIST_SCHEMA  = "der_stg"

# --- PROD: landing MySQL incremental ---
PR_MYSQL_CATALOG    = "pr_lhf_playtech"
PR_MYSQL_SCHEMA     = "coderemx"       # sin la 'e' final (así en Unity Catalog)

# --- PROD: Silver ---
PR_SILVER_CATALOG   = "pr_silver_playtech"

# Esquema Silver DER (tanto QA como PROD)
SILVER_SCHEMA = "coderemex"

# Ruta workspace donde se guardan CSVs y checkpoints
ARTIFACTS_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - Playtech"

# COMMAND ----------

# ==============================================================
# Helpers de referencia a tablas
# Devuelven la referencia completa con backticks para Spark SQL
# ==============================================================

def lhf_hist_ref(table: str, env: str = "qa") -> str:
    """Referencia a la tabla en el landing histórico LHF (der_stg)."""
    catalog = QA_LHF_HIST_CATALOG if env == "qa" else PR_LHF_HIST_CATALOG
    return f"`{catalog}`.`{QA_LHF_HIST_SCHEMA}`.`{table}`"

def mysql_incr_ref(table: str) -> str:
    """Referencia a la tabla en el landing MySQL incremental PROD (coderemx)."""
    return f"`{PR_MYSQL_CATALOG}`.`{PR_MYSQL_SCHEMA}`.`{table}`"

def silver_ref(table: str, env: str = "qa") -> str:
    """Referencia a la tabla Silver DER (coderemex)."""
    catalog = QA_SILVER_CATALOG if env == "qa" else PR_SILVER_CATALOG
    return f"`{catalog}`.`{SILVER_SCHEMA}`.`{table}`"


def _pk_distinct_expr(cfg: dict) -> str | None:
    """Expresión SQL para COUNT(DISTINCT ...) usando lst_key (compuesta si aplica).
    Si lst_key está vacío o no definido, devuelve None → COUNT(*)."""
    lst = cfg.get("lst_key") or []
    if not lst:
        return None
    if len(lst) == 1:
        return f"`{lst[0]}`"
    return "CONCAT_WS('||', " + ", ".join(f"`{c}`" for c in lst) + ")"


# COMMAND ----------

# ==============================================================
# Builders de queries COUNT
# Todos devuelven una cadena SQL lista para spark.sql()
# ==============================================================

def build_count_lhf_hist(table: str, env: str, cfg: dict,
                         date_ini: str = None, date_fin: str = None) -> str:
    """
    COUNT sobre el landing histórico LHF (der_stg).
    - date_ini+date_fin → WHERE date_field >= date_ini AND date_field < date_fin
    - solo date_fin     → WHERE date_field < date_fin
    - sin parámetros    → COUNT(DISTINCT lst_key) total
    """
    ref = lhf_hist_ref(table, env)
    df  = cfg.get("date_field")
    if df and date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    elif df and date_fin:
        where = f" WHERE `{df}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    if pk_expr:
        return f"SELECT COUNT(DISTINCT {pk_expr}) AS cnt FROM {ref}{where}"
    return f"SELECT COUNT(*) AS cnt FROM {ref}{where}"


def build_count_silver(table: str, env: str, cfg: dict,
                       date_ini: str = None, date_fin: str = None) -> str:
    """
    COUNT sobre Silver DER (coderemex).
    - Solo date_fin  → WHERE date_field < date_fin          (V1 histórico)
    - date_ini+fin   → WHERE date_field >= date_ini AND < date_fin  (V2 incremental)
    - Sin parámetros → COUNT(DISTINCT lst_key) total        (V3 PROD→LHF)
    """
    ref = silver_ref(table, env)
    df  = cfg.get("date_field")
    if df and date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    elif df and date_fin:
        where = f" WHERE `{df}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    if pk_expr:
        return f"SELECT COUNT(DISTINCT {pk_expr}) AS cnt FROM {ref}{where}"
    return f"SELECT COUNT(*) AS cnt FROM {ref}{where}"


def build_count_mysql_incr(table: str, cfg: dict,
                           date_ini: str = None, date_fin: str = None) -> str:
    """
    COUNT sobre el landing MySQL incremental (pr_lhf_playtech.coderemx).
    - date_ini+fin → WHERE date_field >= date_ini AND < date_fin
    - Sin parámetros → COUNT(*) total (MySQL ya tiene ventana de ~3 días)
    """
    ref = mysql_incr_ref(table)
    df  = cfg.get("date_field")
    if df and date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    else:
        where = ""
    return f"SELECT COUNT(*) AS cnt FROM {ref}{where}"


def run_count(sql: str) -> int:
    """Ejecuta una query COUNT y devuelve el entero resultante."""
    return spark.sql(sql).collect()[0]["cnt"]

# COMMAND ----------

# ==============================================================
# Catálogo DER / coderemex — 62 tablas
#
# Campos por entrada:
#   table            → nombre exacto en Silver (y en LHF der_stg)
#   primary_key      → campo PK principal (extraído de los wrappers)
#   lst_key          → clave compuesta usada en el MERGE de Silver
#   date_field       → campo de fecha de NEGOCIO para acotar volumetría V1/V2-business/V3
#                      (None → COUNT(*) sin filtro)
#   load_date_field  → campo usado por el MERGE de Silver (siempre 'der_update_time' para DER).
#                      V2-load lo usa para validar 1:1 lo que cargó el MERGE.
#   has_date         → True si existe campo de fecha de negocio
#   skip_incremental → True si la tabla NO existe en el landing MySQL (pr_lhf_playtech.coderemx).
#                      Aplica a: playerloginsessions_extrainfo
#   skip_qa          → True si la tabla se omite en TODOS los flujos QA (V1/V2/V3).
#                      Aplica a: ledgerentriesfacts (no tiene date_field utilizable),
#                                games, walletgameactionfacts
# ==============================================================

def _t(table, pk, lst_key, date_field, skip_incr=False, skip_qa=False, load_date_field="der_update_time"):
    return {
        "table":            table,
        "primary_key":      pk,
        "lst_key":          lst_key,
        "date_field":       date_field,
        "load_date_field":  load_date_field,
        "has_date":         date_field is not None,
        "skip_incremental": skip_incr,
        "skip_qa":          skip_qa,
    }

DER_CATALOG = [
    _t("accounttypes",                  "Code",       ["Code"],                                                                                                                                       "der_update_time"),
    _t("basebfhourlystats",             "playercode", ["playercode","casinocode","statsdate","currencycode","clientparametercode","gametype","networkcode","internalaccount","devicecontextcode"],      "statsdate"),
    _t("billingsettings",               "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("bin2bank",                      "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("bonusactions",                  "code",       ["code"],                                                                                                                                        "actiondate"),
    _t("bonushourlystats",              "statsdate",  ["statsdate","bonusinstancecode","bonustemplatecode","playercode","casinocode","currencycode","aggregationtype","clientparametercode","networkcode"], "statsdate"),
    _t("businesscontexts",              "Code",       ["Code"],                                                                                                                                        "createdate"),
    _t("casinoclientskins",             "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("casinos",                       "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("clientchannels",                "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("clientparameters",              "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("context",                       "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("countries",                     "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("currencies",                    "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("currencyrates",                 "Code",       ["code","currencycode","effectivedate"],                                                                                                          "der_update_time"),
    _t("depositgroups",                 "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("devicecontexts",                "devicecontextcode",       ["devicecontextcode"],                                                                                                                                        "createdate"),
    _t("devices",                       "Code",       ["Code"],                                                                                                                                        "createdate"),
    _t("faileddepositattempts",         "Code",       ["Code"],                                                                                                                                        "attemptdate"),
    _t("failedloginattempts",           "playercode", ["playercode","attempttime","category"],                                                                                                                     "attempttime"),
    _t("forgottenplayers",              "playercode", ["playercode","username","forgottendate"],                                                                                                        "der_update_time"),
    _t("gamelist",                      "type",       ["type"],                                                                                                                                         "der_update_time"),
    _t("games",                         "gamecode",   ["gamecode","sessionid","gameid"],                                                                                                                "gamedate", skip_qa=True),
    _t("gamingvenues",                  "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("languages",                     "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("ledgerentriesfacts",            "lwcode",     ["eventdate","lwcode"],                                                                                                                           None, skip_qa=True),
    _t("ledgerentrytypes",              "codename",   ["codename"],                                                                                                                                     "der_update_time"),
    _t("merchants",                     "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("networks",                      "Code",       ["Code","name","codename","registerednetworktype"],                                                                                               "der_update_time"),
    _t("paymentmethods",                "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("paymentrequests",               "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("player_account",                "Code",       ["Code"],                                                                                                                                        "syncdate"),
    _t("player_custom",                 "Code",       ["Code"],                                                                                                                                        "syncdate"),
    _t("player_decrypted",              "playercode", ["playercode","personalid","syncdate"],                                                                                                           "der_update_time"),
    _t("player_network",                "Code",       ["Code"],                                                                                                                                        "syncdate"),
    _t("player_personal",               "code",       ["code"],                                                                                                                                        "syncdate"),
    _t("player_signup",                 "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("player_tracking",               "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("player_verification",           "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("playeraccounts",                "playercode", ["playercode","lastactiondate","code","casinoname","accounttypecode"],                                                                             "lastactiondate"),
    _t("playerchanges",                 "code",       ["code","tablename","playercode","casinocode","syncdate"],                                                                                        "der_update_time"),
    _t("playercommunicationoptouts",    "playercode", ["code","playercode","optouttype","channeltype","casinoname","optedout","syncdate"],                                                                          "der_update_time"),
    _t("playercommunicationprefs",      "Code",       ["Code","playercode"],                                                                                                                            "der_update_time"),
    _t("playerloginsessions",           "code",       ["code","playercode"],                                                                                                                            "sessionstarttime"),
    _t("playerloginsessions_extrainfo", "code",       ["code","playercode","casinocode"],                                                                                                               "der_update_time"),
    _t("playerpaymentadjustments",      "Code",       ["Code","playercode"],                                                                                                                            "createdate"),
    _t("playerpayments",                "code",       ["code"],                                                                                                                                        "requestdate"),
    _t("playerpmaccounts",              "playercode", ["playercode","lastactivitydate","method","accountinfo"],                                                                                         "createdate"),
    _t("playerregulationstatuses",      "playercode", ["playercode","regulationstatuscode"],                                                                                                            "der_update_time"),
    _t("playerresponsiblegaminglimits", "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("playerriskprofiles",            "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("playerselfexclusions",          "Code",       ["Code","playercode"],                                                                                                                            "startdate"),
    _t("playerstc",                     "playercode", ["playercode","clienttype","clientplatform"],                                                                                                     "acceptdate"),
    _t("playertags",                    "playercode", ["playercode","tagcode","type"],                                                                                                                  "der_update_time"),
    _t("provinces",                     "code",       ["code"],                                                                                                                                        "der_update_time"),
    _t("regions",                       "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("sites",                         "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("walletactionfacts",             "code",       ["code"],                                                                                                                                        "eventdate"),
    _t("walletactiontypes",             "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("walletgameactionfacts",         "code",       ["code","wgat_code"],                                                                                                                             "remoteeventdate", skip_qa=True),
    _t("walletgameactiontypes",         "Code",       ["Code"],                                                                                                                                        "der_update_time"),
    _t("wallethourlystats",             "code",       ["code"],                                                                                                                                        "der_update_time"),
]

DER_CATALOG_MAP = {c["table"]: c for c in DER_CATALOG}

print(f"DER_CATALOG cargado: {len(DER_CATALOG)} tablas")
print(f"  con fecha negocio: {sum(1 for c in DER_CATALOG if c['has_date'])}")
print(f"  sin fecha (COUNT*): {sum(1 for c in DER_CATALOG if not c['has_date'])}")
print(f"  skip_incremental:  {sum(1 for c in DER_CATALOG if c['skip_incremental'])} ({', '.join(c['table'] for c in DER_CATALOG if c['skip_incremental'])})")
print(f"  skip_qa:           {sum(1 for c in DER_CATALOG if c['skip_qa'])} ({', '.join(c['table'] for c in DER_CATALOG if c['skip_qa'])})")

# COMMAND ----------

# ==============================================================
# Builders DAILY — granularidad año-mes-día
# ==============================================================

def _date_expr(field: str) -> str:
    """DATE(YYYY-MM-DD) tolerante a timestamp o string ISO."""
    return f"DATE(CAST(`{field}` AS TIMESTAMP))"


def build_count_lhf_hist_daily(table: str, env: str, cfg: dict,
                               date_ini: str = None, date_fin: str = None) -> str:
    """COUNT diario sobre LHF histórico (der_stg) agrupado por DATE(date_field)."""
    ref = lhf_hist_ref(table, env)
    df = cfg.get("date_field")
    if not df:
        raise ValueError(f"Tabla {table} sin date_field — no aplica daily")
    if date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    elif date_fin:
        where = f" WHERE `{df}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    count_expr = f"COUNT(DISTINCT {pk_expr})" if pk_expr else "COUNT(*)"
    return (f"SELECT {_date_expr(df)} AS day, {count_expr} AS cnt "
            f"FROM {ref}{where} GROUP BY {_date_expr(df)}")


def build_count_silver_daily(table: str, env: str, cfg: dict, *,
                             date_ini: str = None, date_fin: str = None,
                             group_field: str = None) -> str:
    """COUNT diario sobre Silver DER agrupado por DATE(group_field).

    Si group_field=None se usa cfg['date_field']. Para V2-load pasar
    group_field=cfg['load_date_field'].
    """
    ref = silver_ref(table, env)
    gf = group_field or cfg.get("date_field")
    if not gf:
        raise ValueError(f"Tabla {table} sin group_field — no aplica daily")
    if date_ini and date_fin:
        where = f" WHERE `{gf}` >= '{date_ini}' AND `{gf}` < '{date_fin}'"
    elif date_fin:
        where = f" WHERE `{gf}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    count_expr = f"COUNT(DISTINCT {pk_expr})" if pk_expr else "COUNT(*)"
    return (f"SELECT {_date_expr(gf)} AS day, {count_expr} AS cnt "
            f"FROM {ref}{where} GROUP BY {_date_expr(gf)}")


def build_count_mysql_incr_daily(table: str, cfg: dict,
                                 date_ini: str = None, date_fin: str = None,
                                 group_field: str = None) -> str:
    """COUNT diario sobre el landing MySQL incremental agrupado por DATE(group_field)."""
    ref = mysql_incr_ref(table)
    gf = group_field or cfg.get("date_field")
    if not gf:
        raise ValueError(f"Tabla {table} sin group_field — no aplica daily")
    if date_ini and date_fin:
        where = f" WHERE `{gf}` >= '{date_ini}' AND `{gf}` < '{date_fin}'"
    else:
        where = ""
    return (f"SELECT {_date_expr(gf)} AS day, COUNT(*) AS cnt "
            f"FROM {ref}{where} GROUP BY {_date_expr(gf)}")


def run_daily_counts(sql: str) -> dict:
    """Ejecuta una query daily y devuelve un dict {day_str: cnt}."""
    rows = spark.sql(sql).collect()
    out = {}
    for r in rows:
        day = r["day"]
        if day is None:
            continue
        out[str(day)] = int(r["cnt"])
    return out

# COMMAND ----------

# ==============================================================
# Drill-down — hasta 5 PKs por tabla y día con discrepancia
# ==============================================================

def build_missing_pks(src_ref: str, dst_ref: str, pk,
                      group_field_src: str, group_field_dst: str,
                      day: str, which_side: str, limit: int = 5) -> str:
    """LEFT ANTI JOIN por PK filtrando ambos lados al rango [day, day+1).

    pk: str (campo simple) o list (PK compuesta). Si es lista, el JOIN compara
    campo a campo y SELECT devuelve CONCAT_WS('||', ...).

    Usa comparación de rango sobre la columna fecha (sin DATE(CAST(...))) para
    permitir file/partition pruning de Delta. Los literales son strings ISO
    'YYYY-MM-DD HH:MM:SS' compatibles con columnas TIMESTAMP, DATE y STRING ISO.

    which_side:
      - 'missing_in_dst' → PKs presentes en src y NO en dst
      - 'missing_in_src' → PKs presentes en dst y NO en src
    limit:
      - Entero > 0 para LIMIT N.
      - None para omitir LIMIT (útil en extracción masiva de candidatos).
    """
    from datetime import datetime as _dt, timedelta as _td
    d0 = day
    d1 = (_dt.strptime(day, "%Y-%m-%d") + _td(days=1)).strftime("%Y-%m-%d")

    if which_side == "missing_in_dst":
        from_ref, anti_ref = src_ref, dst_ref
        from_gf, anti_gf = group_field_src, group_field_dst
    elif which_side == "missing_in_src":
        from_ref, anti_ref = dst_ref, src_ref
        from_gf, anti_gf = group_field_dst, group_field_src
    else:
        raise ValueError(f"which_side inválido: {which_side}")

    # Soporte PK compuesta
    pk_cols = pk if isinstance(pk, list) else [pk]
    if not pk_cols:
        return "SELECT '' AS pk_value WHERE 1=0"  # no-op seguro

    if len(pk_cols) == 1:
        select_expr = f"s.`{pk_cols[0]}` AS pk_value"
        join_expr = f"s.`{pk_cols[0]}` = t.`{pk_cols[0]}`"
    else:
        select_expr = "CONCAT_WS('||', " + ", ".join(f"s.`{c}`" for c in pk_cols) + ") AS pk_value"
        join_expr = " AND ".join(f"s.`{c}` = t.`{c}`" for c in pk_cols)

    query = (
        f"SELECT {select_expr} FROM {from_ref} s "
        f"LEFT ANTI JOIN {anti_ref} t "
        f"ON {join_expr} "
        f"AND t.`{anti_gf}` >= '{d0} 00:00:00' "
        f"AND t.`{anti_gf}` <  '{d1} 00:00:00' "
        f"WHERE s.`{from_gf}` >= '{d0} 00:00:00' "
        f"AND s.`{from_gf}` <  '{d1} 00:00:00'"
    )
    if limit is not None:
        query += f" LIMIT {limit}"
    return query


def run_drilldown_for_day(src_ref: str, dst_ref: str, pk: str,
                          group_field_src: str, group_field_dst: str,
                          day: str, max_total: int = 5) -> list:
    """Devuelve hasta max_total dicts {side, pk_value} mezclando ambos sentidos.

    Si la tabla no tiene PK definida (pk vacío), devuelve lista vacía.
    Errores de SQL se capturan y se reportan como filas con side='error_*'.
    """
    if not pk:
        return [{"side": "skipped_no_pk", "pk_value": ""}]
    rows = []
    # Sentido 1: src \ dst
    sql_a = build_missing_pks(src_ref, dst_ref, pk, group_field_src, group_field_dst,
                              day, "missing_in_dst", limit=max_total)
    try:
        for r in spark.sql(sql_a).collect():
            rows.append({"side": "missing_in_dst", "pk_value": r["pk_value"]})
            if len(rows) >= max_total:
                return rows
    except Exception as ex:
        rows.append({"side": "error_missing_in_dst", "pk_value": str(ex)[:200]})
    # Sentido 2: dst \ src (con el cupo restante)
    remaining = max_total - len(rows)
    if remaining > 0:
        sql_b = build_missing_pks(src_ref, dst_ref, pk, group_field_src, group_field_dst,
                                  day, "missing_in_src", limit=remaining)
        try:
            for r in spark.sql(sql_b).collect():
                rows.append({"side": "missing_in_src", "pk_value": r["pk_value"]})
                if len(rows) >= max_total:
                    return rows
        except Exception as ex:
            rows.append({"side": "error_missing_in_src", "pk_value": str(ex)[:200]})
    return rows

# COMMAND ----------

# ==============================================================
# Writers CSV / HTML — volumetría diaria + drill-down
# ==============================================================

import csv

def _ts_suffix() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M")


def _ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def _write_csv(rows: list, path: str, default_keys: list = None) -> str:
    if not rows:
        if default_keys:
            with open(path, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=default_keys)
                w.writeheader()
        return path
    keys = list(rows[0].keys())
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return path


def write_summary_csv(rows: list, flow: str, artifacts_path: str = None) -> str:
    """Resumen total por tabla. rows = [{table, has_date, src_cnt, dst_cnt, diff, status, run_ts, ...}]"""
    base = artifacts_path or ARTIFACTS_PATH
    _ensure_dir(base)
    path = f"{base}/der_{flow}_summary_{_ts_suffix()}.csv"
    return _write_csv(rows, path,
                      default_keys=["table", "has_date", "src_cnt", "dst_cnt",
                                    "diff", "status", "run_ts"])


def write_daily_csv(rows: list, flow: str, artifacts_path: str = None) -> str:
    """Detalle diario. rows = [{table, day, src_cnt, dst_cnt, diff, status, run_ts}]"""
    base = artifacts_path or ARTIFACTS_PATH
    _ensure_dir(base)
    path = f"{base}/der_{flow}_daily_{_ts_suffix()}.csv"
    return _write_csv(rows, path,
                      default_keys=["table", "day", "src_cnt", "dst_cnt",
                                    "diff", "status", "run_ts"])


def write_drilldown_csv(rows: list, flow: str, artifacts_path: str = None) -> str:
    """Drill-down. rows = [{table, day, side, pk_value, run_ts}]"""
    base = artifacts_path or ARTIFACTS_PATH
    folder = f"{base}/drilldown"
    _ensure_dir(folder)
    path = f"{folder}/drilldown_{flow}_{_ts_suffix()}.csv"
    return _write_csv(rows, path,
                      default_keys=["table", "day", "side", "pk_value", "run_ts"])


def _html_escape(s) -> str:
    return (str(s).replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def _html_table(rows: list, title: str) -> str:
    if not rows:
        return f"<h3>{_html_escape(title)}</h3><p><em>Sin datos.</em></p>"
    headers = list(rows[0].keys())
    th = "".join(f"<th>{_html_escape(h)}</th>" for h in headers)
    body = []
    for r in rows:
        bg = ""
        status = str(r.get("status", "")).upper()
        if status in ("MISMATCH", "DIFF"):
            bg = ' style="background:#f8d7da;"'
        elif status == "OK":
            bg = ' style="background:#d4edda;"'
        elif status == "ERROR":
            bg = ' style="background:#fff3cd;"'
        tds = "".join(f"<td>{_html_escape(r[h])}</td>" for h in headers)
        body.append(f"<tr{bg}>{tds}</tr>")
    return (f"<h3>{_html_escape(title)}</h3>"
            f"<table border=1 cellpadding=4 cellspacing=0 "
            f"style=\"border-collapse:collapse;font-family:monospace;font-size:0.88em;\">"
            f"<thead><tr>{th}</tr></thead><tbody>{''.join(body)}</tbody></table>")


def write_html_report(flow: str,
                      summary_rows: list,
                      daily_rows: list,
                      drilldown_rows: list,
                      params: dict = None,
                      artifacts_path: str = None) -> str:
    base = artifacts_path or ARTIFACTS_PATH
    _ensure_dir(base)
    path = f"{base}/der_volumetria_report_{flow}_{_ts_suffix()}.html"
    params = params or {}
    params_html = "".join(f"<li><strong>{_html_escape(k)}</strong>: {_html_escape(v)}</li>"
                          for k, v in params.items())
    html = (
        f"<html><head><meta charset='utf-8'>"
        f"<title>Volumetría {flow}</title>"
        f"<style>body{{font-family:Arial;margin:20px;}} h2{{color:#333;}} h3{{color:#555;margin-top:24px;}}</style>"
        f"</head><body>"
        f"<h2>Volumetría DER — {_html_escape(flow)}</h2>"
        f"<ul>{params_html}</ul>"
        + _html_table(summary_rows, "Resumen por tabla")
        + _html_table(daily_rows, "Detalle diario")
        + _html_table(drilldown_rows, "Drill-down (hasta 5 PKs por tabla con discrepancia)")
        + f"</body></html>"
    )
    with open(path, "w", encoding="utf-8") as f:
        f.write(html)
    return path

# COMMAND ----------

# ==============================================================
# Catálogo y helpers Genbet
#
# Flujos:
#   V1 Hist QA  : qa_lhf_playtechcodereonlinemx_stg.genbet_stg.*  → qa_silver_playtech.genbet.*
#   V2 Incr PROD: pr_bronze_playtech.genbet_api.*                  → pr_silver_playtech.genbet.*
#   V3 PROD→LHF : pr_silver_playtech.genbet.*                      → pr_lhf_playtechcodereonlinemx_stg.genbet_stg.*
#
# Flags por tabla:
#   skip_lhf         → True: NO tiene equivalente en LHF genbet_stg (tabla computada desde Silver)
#   skip_incremental → True: NO tiene fuente 1:1 en Bronze genbet_api (fan-in o computada)
#
# Tablas computadas (skip_lhf=True, skip_incr=True):
#   cust_rate_change_segments : pivoteo de Silver custratechange + join CRM contacts
#   split_resettled_bets      : explosión de array en Silver resettled_bets
#
# settled_bets_two_fields NO es una Silver table independiente: enriquece
#   settled_bets (OrderId/RefOrderId) y placed_bets/placed_bets_feed (modification_bets_date).
# ==============================================================

QA_LHF_GENBET_CATALOG        = "qa_lhf_playtechcodereonlinemx_stg"
PR_LHF_GENBET_CATALOG        = "pr_lhf_playtechcodereonlinemx_stg"
LHF_GENBET_SCHEMA            = "genbet_stg"

PR_BRONZE_GENBET_API_CATALOG = "pr_bronze_playtech"
BRONZE_GENBET_API_SCHEMA     = "genbet_api"

QA_GENBET_SILVER_CATALOG     = "qa_silver_playtech"
PR_GENBET_SILVER_CATALOG     = "pr_silver_playtech"
GENBET_SILVER_SCHEMA         = "genbet"

# COMMAND ----------

def lhf_genbet_ref(table: str, env: str = "qa") -> str:
    """Referencia a la tabla en el landing histórico LHF Genbet (genbet_stg)."""
    catalog = QA_LHF_GENBET_CATALOG if env == "qa" else PR_LHF_GENBET_CATALOG
    return f"`{catalog}`.`{LHF_GENBET_SCHEMA}`.`{table}`"


def bronze_genbet_api_ref(table: str) -> str:
    """Referencia a la tabla en el landing incremental Bronze Genbet API (PROD)."""
    return f"`{PR_BRONZE_GENBET_API_CATALOG}`.`{BRONZE_GENBET_API_SCHEMA}`.`{table}`"


def genbet_silver_ref(table: str, env: str = "qa") -> str:
    """Referencia a la tabla Silver Genbet (genbet schema)."""
    catalog = QA_GENBET_SILVER_CATALOG if env == "qa" else PR_GENBET_SILVER_CATALOG
    return f"`{catalog}`.`{GENBET_SILVER_SCHEMA}`.`{table}`"


def build_count_lhf_genbet(table: str, env: str, cfg: dict,
                           date_ini: str = None, date_fin: str = None) -> str:
    """COUNT sobre el landing histórico LHF Genbet (genbet_stg)."""
    ref = lhf_genbet_ref(table, env)
    df  = cfg.get("date_field")
    if df and date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    elif df and date_fin:
        where = f" WHERE `{df}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    if pk_expr:
        return f"SELECT COUNT(DISTINCT {pk_expr}) AS cnt FROM {ref}{where}"
    return f"SELECT COUNT(*) AS cnt FROM {ref}{where}"


def build_count_bronze_genbet_api(table: str, cfg: dict,
                                   date_ini: str = None, date_fin: str = None) -> str:
    """COUNT sobre el landing Bronze Genbet API PROD (genbet_api)."""
    ref = bronze_genbet_api_ref(table)
    df  = cfg.get("date_field")
    if df and date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    else:
        where = ""
    return f"SELECT COUNT(*) AS cnt FROM {ref}{where}"


def build_count_genbet_silver(table: str, env: str, cfg: dict,
                               date_ini: str = None, date_fin: str = None) -> str:
    """COUNT sobre Silver Genbet (genbet schema)."""
    ref = genbet_silver_ref(table, env)
    df  = cfg.get("date_field")
    if df and date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    elif df and date_fin:
        where = f" WHERE `{df}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    if pk_expr:
        return f"SELECT COUNT(DISTINCT {pk_expr}) AS cnt FROM {ref}{where}"
    return f"SELECT COUNT(*) AS cnt FROM {ref}{where}"

# COMMAND ----------

def _g(table, pk, lst_key, date_field, skip_lhf=False, skip_incr=False, skip_qa=False, lhf_name=None):
    """Factory de entradas del catálogo Genbet.

    lhf_name : override del nombre de la tabla en LHF (genbet_stg) cuando difiere
               del nombre Silver. Ej.: Silver 'cust_rate_change_segmentos'
               pero LHF 'custratechangesegmentos'. Si None se asume igual al Silver.
    skip_qa  : si True la tabla se omite en TODOS los flujos QA (V1/V2/V3 Genbet).
    """
    return {
        "table":            table,
        "primary_key":      pk,
        "lst_key":          lst_key,
        "date_field":       date_field,
        "has_date":         date_field is not None,
        "skip_lhf":         skip_lhf,
        "skip_incremental": skip_incr,
        "skip_qa":          skip_qa,
        "lhf_name":         lhf_name or table,
    }

GENBET_CATALOG = [
    _g("bonus",                      "bonus_id",    ["bonus_id"],                                                                                               "date_started_triggers",     skip_lhf=False, skip_incr=True),
    _g("campaigns",                  "campaign_id", ["campaign_id"],                                                                                            "cp_start_time",             skip_lhf=False, skip_incr=False),
    _g("cust_rate_change_segments",  "IdSistema",   ["IdSistema","ContactoNodoId","username"],                                                                   "SegmentoTradersLastUpdate", skip_lhf=False, skip_incr=False, lhf_name="custratechangesegmentos"),
    _g("custratechange",             "username",    ["username","rating_type","cust_segment_name","last_update"],                                                     "last_update",               skip_lhf=False, skip_incr=False),
    _g("customer",                   "cust_id",     ["cust_id"],                                                                                                 "cr_date",                   skip_lhf=False, skip_incr=False),
    _g("event_settled",              "ev_id",       ["ev_id","settled_at","is_inplay","start_time","end_time","sb_type_id","sb_class_id","sport_code","view_id"], "settled_at",                skip_lhf=False, skip_incr=False),
    _g("placed_bets",                "bet_id",      ["betslip_id","bet_id","leg_no","part_no","bet_type"],                                                        "cr_date",                   skip_lhf=False, skip_incr=False),
    _g("placed_bets_feed",           "bet_id",      ["betslip_id","bet_id","leg_no","part_no"],                                                                   "cr_date",                   skip_lhf=False, skip_incr=False),
    _g("resettled_bets",             "bet_id",      ["bet_id","placed_at","betslip_id","cust_id"],                                                                "placed_at",                 skip_lhf=False, skip_incr=False),
    _g("settled_bets",               "bet_id",      ["bet_id","leg_no","part_no","settled_at"],                                                                   "settled_at",                skip_lhf=False, skip_incr=False),
    _g("split_resettled_bets",       "bet_id",      ["bet_id","OrderId"],                                                                                         "settled_at",                skip_lhf=False, skip_incr=True),
]

GENBET_CATALOG_MAP = {c["table"]: c for c in GENBET_CATALOG}

print(f"\nGENBET_CATALOG cargado: {len(GENBET_CATALOG)} tablas")
print(f"  con fecha:          {sum(1 for c in GENBET_CATALOG if c['has_date'])}")
print(f"  sin fecha (COUNT*): {sum(1 for c in GENBET_CATALOG if not c['has_date'])}")
print(f"  skip_lhf:           {sum(1 for c in GENBET_CATALOG if c['skip_lhf'])} ({', '.join(c['table'] for c in GENBET_CATALOG if c['skip_lhf'])})")
print(f"  skip_incremental:   {sum(1 for c in GENBET_CATALOG if c['skip_incremental'])} ({', '.join(c['table'] for c in GENBET_CATALOG if c['skip_incremental'])})")
print(f"  skip_qa:            {sum(1 for c in GENBET_CATALOG if c['skip_qa'])} ({', '.join(c['table'] for c in GENBET_CATALOG if c['skip_qa'])})")
_lhf_overrides = [(c['table'], c['lhf_name']) for c in GENBET_CATALOG if c['lhf_name'] != c['table']]
if _lhf_overrides:
    print(f"  lhf_name override: {_lhf_overrides}")

# COMMAND ----------

# ==============================================================
# Builders DAILY Genbet — granularidad año-mes-día
# Reutilizan _date_expr() y run_daily_counts() definidos para DER.
# ==============================================================

def _lhf_genbet_ref_from_cfg(cfg: dict, env: str) -> str:
    """Resuelve la referencia LHF Genbet usando cfg['lhf_name'] (fallback a cfg['table'])."""
    return lhf_genbet_ref(cfg.get("lhf_name") or cfg["table"], env)


def build_count_lhf_genbet_daily(table: str, env: str, cfg: dict,
                                 date_ini: str = None, date_fin: str = None) -> str:
    """COUNT diario sobre LHF Genbet (genbet_stg) agrupado por DATE(date_field).
    Usa cfg['lhf_name'] si difiere del nombre Silver.
    """
    ref = _lhf_genbet_ref_from_cfg(cfg, env)
    df = cfg.get("date_field")
    if not df:
        raise ValueError(f"Tabla Genbet {table} sin date_field — no aplica daily")
    if date_ini and date_fin:
        where = f" WHERE `{df}` >= '{date_ini}' AND `{df}` < '{date_fin}'"
    elif date_fin:
        where = f" WHERE `{df}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    count_expr = f"COUNT(DISTINCT {pk_expr})" if pk_expr else "COUNT(*)"
    return (f"SELECT {_date_expr(df)} AS day, {count_expr} AS cnt "
            f"FROM {ref}{where} GROUP BY {_date_expr(df)}")


def build_count_bronze_genbet_api_daily(table: str, cfg: dict,
                                         date_ini: str = None, date_fin: str = None,
                                         group_field: str = None) -> str:
    """COUNT diario sobre Bronze Genbet API agrupado por DATE(group_field)."""
    ref = bronze_genbet_api_ref(table)
    gf = group_field or cfg.get("date_field")
    if not gf:
        raise ValueError(f"Tabla Genbet {table} sin group_field — no aplica daily")
    if date_ini and date_fin:
        where = f" WHERE `{gf}` >= '{date_ini}' AND `{gf}` < '{date_fin}'"
    else:
        where = ""
    return (f"SELECT {_date_expr(gf)} AS day, COUNT(*) AS cnt "
            f"FROM {ref}{where} GROUP BY {_date_expr(gf)}")


def build_count_genbet_silver_daily(table: str, env: str, cfg: dict, *,
                                     date_ini: str = None, date_fin: str = None,
                                     group_field: str = None) -> str:
    """COUNT diario sobre Silver Genbet agrupado por DATE(group_field)."""
    ref = genbet_silver_ref(table, env)
    gf = group_field or cfg.get("date_field")
    if not gf:
        raise ValueError(f"Tabla Genbet {table} sin group_field — no aplica daily")
    if date_ini and date_fin:
        where = f" WHERE `{gf}` >= '{date_ini}' AND `{gf}` < '{date_fin}'"
    elif date_fin:
        where = f" WHERE `{gf}` < '{date_fin}'"
    else:
        where = ""
    pk_expr = _pk_distinct_expr(cfg)
    count_expr = f"COUNT(DISTINCT {pk_expr})" if pk_expr else "COUNT(*)"
    return (f"SELECT {_date_expr(gf)} AS day, {count_expr} AS cnt "
            f"FROM {ref}{where} GROUP BY {_date_expr(gf)}")

# COMMAND ----------

# ==============================================================
# AUTOSAVE — Appenders CSV + checkpoint + drilldown-by-table + html-from-csv
# ==============================================================
#
# Patrón:
#   - CsvAppender abre el fichero en modo append e idempotente: escribe header
#     solo si el fichero no existe o está vacío. append() hace flush+fsync para
#     garantizar bytes en disco antes del checkpoint.
#   - El run_ts del notebook se persiste en el checkpoint JSON, así al reanudar
#     se reabren EXACTAMENTE los mismos CSV.
#   - run_drilldown_for_table acumula hasta max_per_side PKs por sentido a nivel
#     tabla (no por día), y corta en cuanto ambos cupos están llenos.
#   - write_html_report_from_csv lee los CSV finales con pandas para no depender
#     de listas en memoria (si el job se cae antes del HTML, los CSV están OK).
# ==============================================================


class CsvAppender:
    """CSV con escritura incremental flush+fsync. Idempotente al reanudar."""

    def __init__(self, path: str, fieldnames: list):
        self.path = path
        self.fieldnames = list(fieldnames)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        new_file = (not os.path.exists(path)) or os.path.getsize(path) == 0
        self._fh = open(path, "a", newline="", encoding="utf-8")
        self._w  = csv.DictWriter(self._fh, fieldnames=self.fieldnames,
                                  extrasaction="ignore")
        if new_file:
            self._w.writeheader()
            self._fh.flush()

    def append(self, rows: list) -> None:
        if not rows:
            return
        for r in rows:
            self._w.writerow({k: r.get(k, "") for k in self.fieldnames})
        self._fh.flush()
        try:
            os.fsync(self._fh.fileno())
        except OSError:
            # En FUSE de Workspace fsync puede no estar soportado: ignorar.
            pass

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass

    @property
    def filepath(self) -> str:
        return self.path


# ---- Schemas fijos -------------------------------------------------

DAILY_FIELDS     = ["table", "day", "src_cnt", "dst_cnt", "diff", "status", "run_ts"]
DRILLDOWN_FIELDS = ["table", "day", "side", "pk_value", "pk_fields", "run_ts"]


def open_summary_appender(flow: str, run_ts: str, fieldnames: list,
                          artifacts_path: str = None) -> CsvAppender:
    base = artifacts_path or ARTIFACTS_PATH
    path = f"{base}/der_{flow}_summary_{run_ts}.csv"
    return CsvAppender(path, fieldnames)


def open_daily_appender(flow: str, run_ts: str,
                        artifacts_path: str = None) -> CsvAppender:
    base = artifacts_path or ARTIFACTS_PATH
    path = f"{base}/der_{flow}_daily_{run_ts}.csv"
    return CsvAppender(path, DAILY_FIELDS)


def open_drilldown_appender(flow: str, run_ts: str,
                            artifacts_path: str = None) -> CsvAppender:
    base = artifacts_path or ARTIFACTS_PATH
    folder = f"{base}/drilldown"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/drilldown_{flow}_{run_ts}.csv"
    return CsvAppender(path, DRILLDOWN_FIELDS)


# ---- Checkpoint enriquecido ----------------------------------------

def load_checkpoint(path: str) -> dict:
    """Devuelve {'run_ts': str, 'completed': [str], 'csv_paths': {...}} o {}."""
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return {}
        return data
    except Exception:
        return {}


def save_checkpoint(path: str, run_ts: str, completed: set,
                    csv_paths: dict,
                    date_ini: str = None, date_fin: str = None) -> None:
    """Persistencia atómica con tmpfile + os.replace.
    Incluye date_ini/date_fin si se proporcionan para validar reanudación."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    payload = {
        "run_ts":    run_ts,
        "completed": sorted(completed),
        "csv_paths": csv_paths or {},
    }
    if date_ini:
        payload["hist_start_date"] = date_ini
    if date_fin:
        payload["hist_end_date"] = date_fin
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.flush()
        try:
            os.fsync(f.fileno())
        except OSError:
            pass
    os.replace(tmp, path)


# ---- Drill-down a nivel TABLA (tope por sentido) -------------------

def run_drilldown_for_table(src_ref: str, dst_ref: str, pk: str,
                            group_field_src: str, group_field_dst: str,
                            discrepant_days: list,
                            max_per_side: int = 5) -> list:
    """Drilldown con tope global por tabla.

    discrepant_days : lista de (day_str, abs_diff) ya filtrada a días con diff.
                      Se ordena por abs_diff desc para muestrear primero los días
                      con más discrepancia (más probable encontrar PKs pronto).
    max_per_side    : tope por sentido. Total máximo por tabla = 2*max_per_side.

    Devuelve lista de dicts {day, side, pk_value, pk_fields} apta para drilldown CSV.
    pk_fields es "campo1||campo2||..." para poder desglosar en el HTML.
    Si pk es falsy, devuelve [{'day':'', 'side':'skipped_no_pk', 'pk_value':'', 'pk_fields':''}].
    """
    pk_cols = pk if isinstance(pk, list) else [pk] if pk else []
    pk_fields_str = "||".join(pk_cols)

    if not pk_cols:
        return [{"day": "", "side": "skipped_no_pk", "pk_value": "", "pk_fields": ""}]

    days_sorted = sorted(discrepant_days, key=lambda t: -abs(t[1]))

    rows = []
    n_dst = 0  # missing_in_dst acumulado
    n_src = 0  # missing_in_src acumulado

    for day, _diff in days_sorted:
        if n_dst >= max_per_side and n_src >= max_per_side:
            break

        if n_dst < max_per_side:
            limit = max_per_side - n_dst
            sql_a = build_missing_pks(src_ref, dst_ref, pk,
                                      group_field_src, group_field_dst,
                                      day, "missing_in_dst", limit=limit)
            try:
                for r in spark.sql(sql_a).collect():
                    rows.append({"day": day, "side": "missing_in_dst",
                                 "pk_value": r["pk_value"], "pk_fields": pk_fields_str})
                    n_dst += 1
                    if n_dst >= max_per_side:
                        break
            except Exception as ex:
                rows.append({"day": day, "side": "error_missing_in_dst",
                             "pk_value": str(ex)[:200], "pk_fields": pk_fields_str})

        if n_src < max_per_side:
            limit = max_per_side - n_src
            sql_b = build_missing_pks(src_ref, dst_ref, pk,
                                      group_field_src, group_field_dst,
                                      day, "missing_in_src", limit=limit)
            try:
                for r in spark.sql(sql_b).collect():
                    rows.append({"day": day, "side": "missing_in_src",
                                 "pk_value": r["pk_value"], "pk_fields": pk_fields_str})
                    n_src += 1
                    if n_src >= max_per_side:
                        break
            except Exception as ex:
                rows.append({"day": day, "side": "error_missing_in_src",
                             "pk_value": str(ex)[:200], "pk_fields": pk_fields_str})

    return rows


# ---- Verificación date_moved (Opción B) ----------------------------

def run_date_moved_verification(src_ref: str, dst_ref: str, pk,
                                group_field_src: str, group_field_dst: str,
                                discrepant_days: list) -> list:
    """Verifica PKs 'missing_in_src' sin filtro de fecha para detectar cambios de fecha.

    pk: str (campo simple) o list (PK compuesta).

    Solo procesa días donde day_diff < 0 (más datos en dst que en src).

    Por cada día con diff negativo:
      1. Extrae TODOS los PKs presentes en dst y NO en src dentro del rango de fecha
         (anti-join ilimitado, missing_in_src).
      2. Deduplica y verifica cuáles de esos PKs existen en src_ref SIN filtro de fecha
         (buscando en toda la tabla).

    Devuelve lista de dicts {day, side, pk_value, pk_fields} con side='date_moved' para los PKs
    que SÍ existen en origen, confirmando que cambiaron de fecha y no se borraron.
    pk_fields es "campo1||campo2||..." para poder desglosar en el HTML.
    Si pk es falsy o lista vacía, devuelve lista vacía.
    """
    pk_cols = pk if isinstance(pk, list) else [pk]
    if not pk_cols:
        return []

    pk_fields_str = "||".join(pk_cols)
    negative_days = [(day, diff) for day, diff in discrepant_days if diff < 0]
    if not negative_days:
        return []

    # Paso 1: extraer TODOS los PKs candidatos (missing_in_src, ilimitado) por día
    candidates_by_day = {}
    all_candidates = set()

    for day, _diff in negative_days:
        sql = build_missing_pks(src_ref, dst_ref, pk_cols,
                                group_field_src, group_field_dst,
                                day, "missing_in_src", limit=None)
        try:
            day_pks = set()
            for r in spark.sql(sql).collect():
                day_pks.add(str(r["pk_value"]))
            if day_pks:
                candidates_by_day[day] = day_pks
                all_candidates.update(day_pks)
        except Exception:
            continue

    if not all_candidates:
        return []

    # Paso 2: verificar cuáles candidatos existen en src_ref SIN filtro de fecha
    # Para PK compuesta usamos CONCAT_WS en src_ref y comparamos con la lista de strings
    pk_concat = "CONCAT_WS('||', " + ", ".join(f"s.`{c}`" for c in pk_cols) + ")"
    candidate_list = ", ".join(f"'{v}'" for v in all_candidates)

    verify_sql = (
        f"SELECT DISTINCT {pk_concat} AS pk_value FROM {src_ref} s "
        f"WHERE {pk_concat} IN ({candidate_list})"
    )

    found_in_src = set()
    try:
        for r in spark.sql(verify_sql).collect():
            found_in_src.add(str(r["pk_value"]))
    except Exception:
        pass

    # Paso 3: construir resultado mapeando PKs encontrados a sus días
    rows = []
    for day, day_pks in candidates_by_day.items():
        for pk_val in day_pks:
            if pk_val in found_in_src:
                rows.append({"day": day, "side": "date_moved", "pk_value": pk_val, "pk_fields": pk_fields_str})

    return rows


# ---- HTML report leyendo los CSV finales ---------------------------

def write_html_report_from_csv(flow: str, csv_paths: dict,
                               params: dict = None,
                               artifacts_path: str = None) -> str:
    """Genera un HTML elegante con navegación jerárquica año/mes/día por tabla.

    csv_paths : {'summary': path, 'daily': path, 'drilldown': path}
    Lee los CSV ya escritos. Si alguno no existe o está vacío, esa sección
    sale vacía pero el HTML se genera igual.

    El HTML es autocontenido (CSS + JS inline, sin dependencias externas).
    Usa <details>/<summary> nativos para los acordeones.
    """
    try:
        import pandas as pd
    except ImportError:
        pd = None

    def _read(p):
        if not p or not os.path.exists(p) or os.path.getsize(p) == 0:
            return None
        if pd is None:
            return None
        try:
            df = pd.read_csv(p)
            return df.fillna("")
        except Exception:
            return None

    df_summary   = _read(csv_paths.get("summary"))
    df_daily     = _read(csv_paths.get("daily"))
    df_drilldown = _read(csv_paths.get("drilldown"))

    base = artifacts_path or ARTIFACTS_PATH
    _ensure_dir(base)
    path = f"{base}/der_volumetria_report_{flow}_{_ts_suffix()}.html"
    params = params or {}

    # ---- helpers locales ----
    def esc(v):
        return _html_escape(v)

    def fmt_int(v):
        try:
            n = int(v)
            if n < 0:
                return "—"
            return f"{n:,}".replace(",", ".")
        except Exception:
            return esc(v)

    def fmt_diff(v):
        try:
            n = int(v)
            if n == 0:
                return "0"
            sign = "+" if n > 0 else "−"
            return f"{sign}{abs(n):,}".replace(",", ".")
        except Exception:
            return esc(v) if v != "" else "—"

    def status_badge(st):
        st = str(st or "").upper()
        cls = {
            "OK": "ok", "MISMATCH": "mm", "ERROR": "err", "MISSING_TABLE": "err",
        }.get(st, "neu")
        icon = {"OK": "✓", "MISMATCH": "≠", "ERROR": "✗", "MISSING_TABLE": "✗"}.get(st, "•")
        return f'<span class="badge badge-{cls}"><span class="ic">{icon}</span>{esc(st or "-")}</span>'

    # ---- KPIs summary ----
    n_total = int(len(df_summary)) if df_summary is not None else 0
    n_ok    = int((df_summary["status"] == "OK").sum()) if df_summary is not None else 0
    n_mm    = int((df_summary["status"] == "MISMATCH").sum()) if df_summary is not None else 0
    n_err   = int(df_summary["status"].isin(["ERROR", "MISSING_TABLE"]).sum()) if df_summary is not None else 0

    # ---- pre-agregar drilldown por tabla ----
    dd_by_table = {}
    if df_drilldown is not None and not df_drilldown.empty:
        for tbl, g in df_drilldown.groupby("table"):
            pk_fields = str(g["pk_fields"].iloc[0]) if "pk_fields" in g.columns and len(g) > 0 else ""
            dd_by_table[str(tbl)] = {
                "pk_fields":      pk_fields,
                "missing_in_dst": [str(x) for x in g[g["side"] == "missing_in_dst"]["pk_value"].tolist() if str(x)],
                "missing_in_src": [str(x) for x in g[g["side"] == "missing_in_src"]["pk_value"].tolist() if str(x)],
                "date_moved":     [str(x) for x in g[g["side"] == "date_moved"]["pk_value"].tolist() if str(x)],
                "errors":         [{"side": str(r["side"]), "msg": str(r["pk_value"])}
                                   for _, r in g[g["side"].astype(str).str.startswith("error_")].iterrows()],
            }

    # ---- pre-agregar daily por tabla → año → mes → días ----
    daily_by_table = {}
    if df_daily is not None and not df_daily.empty:
        df_d = df_daily.copy()
        df_d["day_str"] = df_d["day"].astype(str)
        df_d["year"]    = df_d["day_str"].str.slice(0, 4)
        df_d["month"]   = df_d["day_str"].str.slice(5, 7)
        for tbl, g_tbl in df_d.groupby("table"):
            years = {}
            for yr, g_yr in g_tbl.groupby("year"):
                months = {}
                for mo, g_mo in g_yr.groupby("month"):
                    days = []
                    mo_src = mo_dst = mo_mm_count = 0
                    for _, r in g_mo.sort_values("day_str").iterrows():
                        try:
                            s_i = int(r["src_cnt"]); d_i = int(r["dst_cnt"]); df_i = int(r["diff"])
                        except Exception:
                            s_i = d_i = df_i = 0
                        mo_src += s_i; mo_dst += d_i
                        if str(r["status"]) == "MISMATCH":
                            mo_mm_count += 1
                        days.append({
                            "day": str(r["day_str"]),
                            "src": s_i, "dst": d_i, "diff": df_i,
                            "status": str(r["status"]),
                        })
                    months[str(mo)] = {"days": days, "src": mo_src, "dst": mo_dst, "mm": mo_mm_count}
                yr_src = sum(m["src"] for m in months.values())
                yr_dst = sum(m["dst"] for m in months.values())
                yr_mm  = sum(m["mm"]  for m in months.values())
                years[str(yr)] = {"months": months, "src": yr_src, "dst": yr_dst, "mm": yr_mm}
            daily_by_table[str(tbl)] = years

    # ---- builders ----
    def render_pks(pks_dst, pks_src, pks_dm, errors, pk_fields_str=""):
        pk_cols = pk_fields_str.split("||") if pk_fields_str else []
        is_compound = len(pk_cols) > 1

        def chip_list(label, cls, items):
            if not items:
                return (f'<div class="pk-col"><div class="pk-hdr pk-hdr-{cls}">{label} '
                        f'<span class="pk-count">(0)</span></div>'
                        f'<div class="pk-empty">Sin PKs</div></div>')
            if is_compound:
                # Tabla desglosada por campo
                ths = "".join(f'<th>{esc(c)}</th>' for c in pk_cols)
                trs = "".join(
                    f'<tr data-pk="{esc(p)}">'
                    + "".join(f'<td>{esc(v)}</td>' for v in p.split("||", len(pk_cols)-1))
                    + '</tr>'
                    for p in items
                )
                table_html = (
                    f'<table class="pk-table">'
                    f'<thead><tr>{ths}</tr></thead>'
                    f'<tbody>{trs}</tbody></table>'
                )
                return (f'<div class="pk-col"><div class="pk-hdr pk-hdr-{cls}">{label} '
                        f'<span class="pk-count">({len(items)})</span></div>'
                        f'{table_html}</div>')
            # Chips simples
            chips = "".join(
                f'<button type="button" class="pk-chip pk-chip-{cls}" data-pk="{esc(p)}" '
                f'title="Click para copiar">{esc(p)}</button>'
                for p in items
            )
            return (f'<div class="pk-col"><div class="pk-hdr pk-hdr-{cls}">{label} '
                    f'<span class="pk-count">({len(items)})</span></div>'
                    f'<div class="pk-chips">{chips}</div></div>')
        err_html = ""
        if errors:
            err_items = "".join(
                f'<li><code>{esc(e["side"])}</code>: {esc(e["msg"])}</li>' for e in errors
            )
            err_html = f'<div class="pk-errors"><strong>Errores drill-down:</strong><ul>{err_items}</ul></div>'
        return (f'<div class="pk-panel">'
                f'<div class="pk-title">🔍 PKs para rastrear</div>'
                f'<div class="pk-grid">'
                f'{chip_list("Missing in DST (falta en destino)", "dst", pks_dst)}'
                f'{chip_list("Missing in SRC (sobra en destino)", "src", pks_src)}'
                f'{chip_list("Date moved (cambiaron de fecha)", "dm", pks_dm)}'
                f'</div>{err_html}</div>')

    def render_day_row(d):
        st_cls = "row-ok" if d["status"] == "OK" else "row-mm"
        return (f'<tr class="{st_cls}">'
                f'<td class="mono">{esc(d["day"])}</td>'
                f'<td class="num">{fmt_int(d["src"])}</td>'
                f'<td class="num">{fmt_int(d["dst"])}</td>'
                f'<td class="num">{fmt_diff(d["diff"])}</td>'
                f'<td>{status_badge(d["status"])}</td>'
                f'</tr>')

    MES_NAMES = {
        "01": "Enero", "02": "Febrero", "03": "Marzo", "04": "Abril",
        "05": "Mayo", "06": "Junio", "07": "Julio", "08": "Agosto",
        "09": "Septiembre", "10": "Octubre", "11": "Noviembre", "12": "Diciembre",
    }

    def render_month(mo_key, mo_data):
        mm_badge = (f'<span class="badge-mm-count">{mo_data["mm"]} día(s) ≠</span>'
                    if mo_data["mm"] > 0 else '<span class="badge-ok-all">Todo OK</span>')
        rows = "".join(render_day_row(d) for d in mo_data["days"])
        diff_total = mo_data["src"] - mo_data["dst"]
        return (
            f'<details class="month">'
            f'<summary><span class="mo-label">{mo_key} — {MES_NAMES.get(mo_key, mo_key)}</span> '
            f'<span class="mo-totals">src: <b>{fmt_int(mo_data["src"])}</b> · '
            f'dst: <b>{fmt_int(mo_data["dst"])}</b> · diff: <b>{fmt_diff(diff_total)}</b></span> '
            f'{mm_badge}</summary>'
            f'<table class="day-table"><thead><tr>'
            f'<th>Día</th><th class="num">src</th><th class="num">dst</th>'
            f'<th class="num">diff</th><th>Status</th></tr></thead>'
            f'<tbody>{rows}</tbody></table>'
            f'</details>'
        )

    def render_year(yr_key, yr_data):
        months_html = "".join(render_month(m, yr_data["months"][m])
                              for m in sorted(yr_data["months"]))
        mm_badge = (f'<span class="badge-mm-count">{yr_data["mm"]} día(s) ≠</span>'
                    if yr_data["mm"] > 0 else '<span class="badge-ok-all">Todo OK</span>')
        diff_total = yr_data["src"] - yr_data["dst"]
        return (
            f'<details class="year">'
            f'<summary><span class="yr-label">📅 {yr_key}</span> '
            f'<span class="yr-totals">src: <b>{fmt_int(yr_data["src"])}</b> · '
            f'dst: <b>{fmt_int(yr_data["dst"])}</b> · diff: <b>{fmt_diff(diff_total)}</b></span> '
            f'{mm_badge}</summary>'
            f'{months_html}'
            f'</details>'
        )

    def render_table_card(row):
        tbl = str(row.get("table", ""))
        status = str(row.get("status", ""))
        has_diff = status in ("MISMATCH", "ERROR", "MISSING_TABLE")
        src = row.get("src_cnt", "")
        dst = row.get("dst_cnt", "")
        dif = row.get("diff", "")
        err = str(row.get("error", "") or "")
        lst_key = str(row.get("lst_key", "") or "")

        dd = dd_by_table.get(tbl, {})
        pks_dst = dd.get("missing_in_dst", [])
        pks_src = dd.get("missing_in_src", [])
        pks_dm  = dd.get("date_moved", [])
        pk_errors = dd.get("errors", [])
        pk_fields = dd.get("pk_fields", "")
        has_pks = bool(pks_dst or pks_src or pks_dm or pk_errors)
        pks_html = render_pks(pks_dst, pks_src, pks_dm, pk_errors, pk_fields) if has_pks else ""

        years = daily_by_table.get(tbl, {})
        if years:
            tree_html = "".join(render_year(y, years[y]) for y in sorted(years))
        else:
            tree_html = '<p class="no-daily">Sin detalle diario (tabla sin <code>date_field</code> o sin datos en el rango).</p>'

        err_html = f'<div class="err-msg"><strong>Error:</strong> {esc(err)}</div>' if err else ""
        lst_key_html = f'<div class="lst-key"><strong>LST_KEY:</strong> {esc(lst_key)}</div>' if lst_key else ""
        date_field = str(row.get("date_field", "") or "")
        date_field_html = f'<div class="lst-key date-field"><strong>FECHA:</strong> {esc(date_field)}</div>' if date_field else ""

        data_mm   = "1" if has_diff else "0"
        open_attr = " open" if has_diff else ""

        return (
            f'<details class="table-card" data-table="{esc(tbl)}" data-mm="{data_mm}" data-status="{esc(status)}"{open_attr}>'
            f'<summary>'
            f'<span class="t-status">{status_badge(status)}</span>'
            f'<code class="t-name">{esc(tbl)}</code>'
            f'<span class="t-totals">'
            f'src: <b>{fmt_int(src)}</b> · dst: <b>{fmt_int(dst)}</b> · '
            f'diff: <b class="diff-val">{fmt_diff(dif)}</b>'
            f'</span>'
            f'</summary>'
            f'<div class="card-body">'
            f'{date_field_html}{lst_key_html}{err_html}{pks_html}'
            f'<h4 class="tree-title">Desglose temporal</h4>'
            f'{tree_html}'
            f'</div>'
            f'</details>'
        )

    # MISMATCH/ERROR primero, luego OK, todo alfabético dentro
    cards_html = ""
    if df_summary is not None and not df_summary.empty:
        order_key = {"ERROR": 0, "MISSING_TABLE": 0, "MISMATCH": 1, "OK": 2}
        sorted_rows = sorted(
            df_summary.to_dict("records"),
            key=lambda r: (order_key.get(str(r.get("status", "")), 3), str(r.get("table", ""))),
        )
        cards_html = "".join(render_table_card(r) for r in sorted_rows)
    else:
        cards_html = '<p class="empty">No hay datos en el summary CSV.</p>'

    params_html = "".join(
        f'<div class="param"><span class="pk-k">{esc(k)}</span>'
        f'<span class="pk-v">{esc(v)}</span></div>'
        for k, v in params.items()
    )

    flow_label = {
        "V1":         "V1 — Histórico QA (LHF der_stg vs Silver QA)",
        "V2load":     "V2-load — Incremental PROD (MySQL vs Silver PROD, por der_update_time)",
        "V2business": "V2-business — Incremental PROD (MySQL vs Silver PROD, por date_field)",
        "V3":         "V3 — PROD vs LHF (Silver PROD vs LHF der_stg)",
        "V1genbet":   "V1 Genbet — Histórico QA (LHF genbet_stg vs Silver QA)",
        "V2genbet":   "V2 Genbet — Incremental PROD (Bronze API vs Silver PROD)",
        "V3genbet":   "V3 Genbet — Silver PROD vs LHF genbet_stg",
    }.get(flow, flow)

    generated_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    html = _HTML_TEMPLATE.format(
        flow=esc(flow), flow_label=esc(flow_label), generated_at=esc(generated_at),
        n_total=n_total, n_ok=n_ok, n_mm=n_mm, n_err=n_err,
        params_html=params_html, cards_html=cards_html,
    )
    with open(path, "w", encoding="utf-8") as f:
        f.write(html)
    return path


# Template autocontenido. Las llaves CSS/JS literales se duplican ({{...}}).
_HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Volumetría {flow}</title>
<style>
  * {{ box-sizing: border-box; }}
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Oxygen, Ubuntu, sans-serif;
         margin: 0; padding: 0; background: #f5f7fa; color: #212529; font-size: 14px; line-height: 1.5; }}
  header.top {{ position: sticky; top: 0; z-index: 100;
                background: linear-gradient(180deg, #fff 0%, #f8f9fc 100%);
                border-bottom: 2px solid #dee2e6; padding: 16px 28px;
                box-shadow: 0 2px 8px rgba(0,0,0,0.04); }}
  h1 {{ margin: 0 0 4px 0; font-size: 20px; font-weight: 600; color: #1e3a5f; }}
  .subtitle {{ color: #6c757d; font-size: 13px; margin-bottom: 12px; }}
  .kpis {{ display: flex; gap: 12px; flex-wrap: wrap; margin: 10px 0; }}
  .kpi {{ background: #fff; border: 1px solid #dee2e6; border-radius: 6px;
          padding: 10px 16px; min-width: 110px; }}
  .kpi .n {{ font-size: 22px; font-weight: 700; display: block; }}
  .kpi .l {{ font-size: 11px; text-transform: uppercase; color: #6c757d; letter-spacing: 0.5px; }}
  .kpi-ok  .n {{ color: #198754; }}
  .kpi-mm  .n {{ color: #dc3545; }}
  .kpi-err .n {{ color: #fd7e14; }}
  .kpi-tot .n {{ color: #0d6efd; }}
  .params {{ display: flex; flex-wrap: wrap; gap: 8px; margin-top: 8px; }}
  .param {{ background: #e9ecef; border-radius: 4px; padding: 3px 10px; font-size: 12px; }}
  .param .pk-k {{ color: #495057; font-weight: 600; }}
  .param .pk-v {{ color: #1e3a5f; margin-left: 6px; font-family: 'Consolas', 'Courier New', monospace; }}
  .toolbar {{ display: flex; gap: 12px; align-items: center; flex-wrap: wrap;
              padding: 12px 28px; background: #fff; border-bottom: 1px solid #dee2e6;
              position: sticky; top: 113px; z-index: 99; }}
  .toolbar input[type="text"] {{ padding: 7px 12px; border: 1px solid #ced4da; border-radius: 4px;
                                  font-size: 13px; min-width: 260px; font-family: inherit; }}
  .toolbar label {{ font-size: 13px; cursor: pointer; user-select: none; }}
  .toolbar button {{ padding: 6px 14px; border: 1px solid #ced4da; background: #fff; border-radius: 4px;
                     font-size: 12px; cursor: pointer; transition: background 0.15s; }}
  .toolbar button:hover {{ background: #e9ecef; }}
  main {{ padding: 20px 28px 60px 28px; max-width: 1600px; margin: 0 auto; }}
  details.table-card {{ background: #fff; border: 1px solid #dee2e6; border-radius: 6px;
                        margin-bottom: 10px; overflow: hidden; }}
  details.table-card[data-status="MISMATCH"] {{ border-left: 4px solid #dc3545; }}
  details.table-card[data-status="ERROR"],
  details.table-card[data-status="MISSING_TABLE"] {{ border-left: 4px solid #fd7e14; }}
  details.table-card[data-status="OK"] {{ border-left: 4px solid #198754; }}
  details.table-card > summary {{ cursor: pointer; padding: 12px 16px; display: flex;
                                   align-items: center; gap: 14px; font-size: 14px; list-style: none; }}
  details.table-card > summary::-webkit-details-marker {{ display: none; }}
  details.table-card > summary::before {{ content: "▶"; color: #6c757d; font-size: 10px;
                                           transition: transform 0.2s; display: inline-block; }}
  details.table-card[open] > summary::before {{ transform: rotate(90deg); }}
  .t-name {{ font-size: 14px; font-weight: 600; color: #1e3a5f;
             background: #f8f9fa; padding: 3px 8px; border-radius: 3px; }}
  .t-totals {{ color: #495057; font-size: 13px; margin-left: auto; }}
  .t-totals b {{ color: #212529; }}
  .card-body {{ padding: 16px 20px 20px 20px; border-top: 1px solid #e9ecef; background: #fafbfc; }}
  .err-msg {{ background: #fff3cd; border: 1px solid #ffe69c; color: #664d03;
              padding: 10px 14px; border-radius: 4px; margin-bottom: 14px; font-size: 13px; }}
  .pk-panel {{ background: #fff; border: 1px solid #dee2e6; border-radius: 6px;
               padding: 14px 18px; margin-bottom: 18px; }}
  .pk-title {{ font-size: 14px; font-weight: 600; margin-bottom: 10px; color: #1e3a5f; }}
  .pk-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }}
  @media (max-width: 900px) {{ .pk-grid {{ grid-template-columns: 1fr; }} }}
  .pk-col {{ background: #f8f9fa; border-radius: 4px; padding: 10px 12px; }}
  .pk-hdr {{ font-size: 12px; font-weight: 600; text-transform: uppercase;
             letter-spacing: 0.3px; margin-bottom: 8px; }}
  .pk-hdr-dst {{ color: #dc3545; }}
  .pk-hdr-src {{ color: #0d6efd; }}
  .pk-hdr-dm  {{ color: #fd7e14; }}
  .pk-count {{ font-weight: 400; color: #6c757d; }}
  .pk-empty {{ color: #adb5bd; font-style: italic; font-size: 12px; }}
  .pk-chips {{ display: flex; flex-wrap: wrap; gap: 6px; }}
  .pk-chip {{ font-family: 'Consolas', 'Courier New', monospace; font-size: 12px;
              padding: 4px 10px; border-radius: 12px; border: 1px solid;
              cursor: pointer; transition: all 0.15s; }}
  .pk-chip-dst {{ background: #fff5f5; border-color: #f5c2c7; color: #842029; }}
  .pk-chip-src {{ background: #eff6ff; border-color: #b6d4fe; color: #084298; }}
  .pk-chip-dm  {{ background: #fff8e1; border-color: #ffecb3; color: #e65100; }}
  .pk-chip:hover {{ transform: translateY(-1px); box-shadow: 0 2px 4px rgba(0,0,0,0.12); }}
  .pk-chip.copied {{ background: #d1e7dd !important; border-color: #a3cfbb !important; color: #0f5132 !important; }}
  .pk-errors {{ margin-top: 10px; font-size: 12px; color: #664d03; }}
  .pk-errors ul {{ margin: 4px 0 0 0; padding-left: 20px; }}
  .lst-key {{ font-size: 12px; color: #495057; margin-bottom: 8px; padding: 6px 10px;
             background: #e9ecef; border-radius: 4px; font-family: 'Consolas', 'Courier New', monospace; }}
  .date-field {{ background: #d1ecf1; color: #0c5460; }}
  .pk-table {{ width: 100%; border-collapse: collapse; font-size: 12px;
               font-family: 'Consolas', 'Courier New', monospace; }}
  .pk-table th {{ background: #e9ecef; color: #495057; padding: 4px 8px;
                   text-align: left; border-bottom: 1px solid #ced4da; font-weight: 600; }}
  .pk-table td {{ padding: 3px 8px; border-bottom: 1px solid #e9ecef; color: #212529; }}
  .pk-table tr:hover {{ background: #f1f3f5; }}
  .tree-title {{ margin: 18px 0 8px 0; font-size: 13px; font-weight: 600; color: #495057;
                 text-transform: uppercase; letter-spacing: 0.3px; }}
  details.year, details.month {{ background: #fff; border: 1px solid #e9ecef;
                                  border-radius: 4px; margin-bottom: 6px; }}
  details.year > summary, details.month > summary {{ cursor: pointer; padding: 8px 14px;
                                                      list-style: none; display: flex;
                                                      align-items: center; gap: 10px;
                                                      flex-wrap: wrap; font-size: 13px; }}
  details.year > summary::-webkit-details-marker,
  details.month > summary::-webkit-details-marker {{ display: none; }}
  details.year > summary::before, details.month > summary::before {{
      content: "▸"; color: #adb5bd; font-size: 11px; transition: transform 0.2s; }}
  details.year[open] > summary::before, details.month[open] > summary::before {{
      transform: rotate(90deg); }}
  .yr-label {{ font-weight: 600; color: #1e3a5f; }}
  .mo-label {{ font-weight: 500; color: #495057; }}
  .yr-totals, .mo-totals {{ color: #6c757d; font-size: 12px; margin-left: auto; }}
  .yr-totals b, .mo-totals b {{ color: #212529; }}
  details.month {{ margin: 4px 10px 4px 24px; }}
  .badge-mm-count {{ background: #f8d7da; color: #842029; padding: 2px 8px;
                     border-radius: 10px; font-size: 11px; font-weight: 600; }}
  .badge-ok-all {{ background: #d1e7dd; color: #0f5132; padding: 2px 8px;
                   border-radius: 10px; font-size: 11px; font-weight: 500; }}
  .day-table {{ width: calc(100% - 40px); margin: 6px 20px 12px 38px;
                border-collapse: collapse; font-size: 12px; background: #fff; }}
  .day-table th, .day-table td {{ padding: 5px 10px; border-bottom: 1px solid #f1f3f5; text-align: left; }}
  .day-table th {{ background: #f8f9fa; color: #495057; font-weight: 600;
                   text-transform: uppercase; font-size: 11px; letter-spacing: 0.3px; }}
  .day-table tr:hover td {{ background: #fafbfc; }}
  .day-table .num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  .day-table .mono {{ font-family: 'Consolas', 'Courier New', monospace; }}
  .day-table tr.row-mm td:first-child {{ border-left: 3px solid #dc3545; }}
  .day-table tr.row-ok td:first-child {{ border-left: 3px solid #198754; }}
  .no-daily {{ color: #6c757d; font-style: italic; font-size: 13px; }}
  .badge {{ display: inline-flex; align-items: center; gap: 4px;
            padding: 2px 10px; border-radius: 10px; font-size: 11px;
            font-weight: 600; text-transform: uppercase; letter-spacing: 0.3px; }}
  .badge .ic {{ font-size: 12px; }}
  .badge-ok  {{ background: #d1e7dd; color: #0f5132; }}
  .badge-mm  {{ background: #f8d7da; color: #842029; }}
  .badge-err {{ background: #ffe69c; color: #664d03; }}
  .badge-neu {{ background: #e9ecef; color: #495057; }}
  .hidden {{ display: none !important; }}
  .toast {{ position: fixed; bottom: 24px; right: 24px;
            background: #0f5132; color: #fff; padding: 10px 18px;
            border-radius: 4px; font-size: 13px; font-weight: 500;
            box-shadow: 0 4px 12px rgba(0,0,0,0.2);
            opacity: 0; transform: translateY(10px);
            transition: opacity 0.2s, transform 0.2s;
            pointer-events: none; z-index: 1000; }}
  .toast.show {{ opacity: 1; transform: translateY(0); }}
  .empty {{ color: #6c757d; font-style: italic; padding: 40px; text-align: center; }}
  footer {{ text-align: center; padding: 20px; color: #adb5bd; font-size: 12px; }}
</style>
</head>
<body>
<header class="top">
  <h1>{flow_label}</h1>
  <div class="subtitle">Generado: {generated_at}</div>
  <div class="kpis">
    <div class="kpi kpi-tot"><span class="n">{n_total}</span><span class="l">Tablas</span></div>
    <div class="kpi kpi-ok"><span class="n">{n_ok}</span><span class="l">OK</span></div>
    <div class="kpi kpi-mm"><span class="n">{n_mm}</span><span class="l">Mismatch</span></div>
    <div class="kpi kpi-err"><span class="n">{n_err}</span><span class="l">Error</span></div>
  </div>
  <div class="params">{params_html}</div>
</header>
<div class="toolbar">
  <input type="text" id="search" placeholder="🔎 Filtrar tabla por nombre...">
  <label><input type="checkbox" id="only-mm"> Solo MISMATCH/ERROR</label>
  <button type="button" id="btn-expand">Expandir todo</button>
  <button type="button" id="btn-collapse">Colapsar todo</button>
  <span id="count-visible" style="margin-left:auto;color:#6c757d;font-size:12px;"></span>
</div>
<main id="cards">
{cards_html}
</main>
<div class="toast" id="toast">Copiado ✓</div>
<footer>Report generado por qa_migration/playtech — flow {flow}</footer>
<script>
(function() {{
  var cards = document.querySelectorAll('details.table-card');
  var search = document.getElementById('search');
  var onlyMm = document.getElementById('only-mm');
  var btnExpand = document.getElementById('btn-expand');
  var btnCollapse = document.getElementById('btn-collapse');
  var countVisible = document.getElementById('count-visible');
  var toast = document.getElementById('toast');
  var toastTimer = null;

  function applyFilters() {{
    var q = (search.value || '').trim().toLowerCase();
    var mm = onlyMm.checked;
    var n = 0;
    cards.forEach(function(c) {{
      var tbl = (c.getAttribute('data-table') || '').toLowerCase();
      var isMm = c.getAttribute('data-mm') === '1';
      var matchQ = !q || tbl.indexOf(q) !== -1;
      var matchMm = !mm || isMm;
      if (matchQ && matchMm) {{ c.classList.remove('hidden'); n++; }}
      else {{ c.classList.add('hidden'); }}
    }});
    countVisible.textContent = n + ' / ' + cards.length + ' tablas visibles';
  }}
  search.addEventListener('input', applyFilters);
  onlyMm.addEventListener('change', applyFilters);
  btnExpand.addEventListener('click', function() {{
    document.querySelectorAll('details').forEach(function(d) {{ d.open = true; }});
  }});
  btnCollapse.addEventListener('click', function() {{
    document.querySelectorAll('details').forEach(function(d) {{ d.open = false; }});
  }});

  function showToast(msg) {{
    toast.textContent = msg;
    toast.classList.add('show');
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(function() {{ toast.classList.remove('show'); }}, 1600);
  }}

  document.addEventListener('click', function(ev) {{
    var chip = ev.target.closest('.pk-chip');
    var row = ev.target.closest('.pk-table tr');
    if (!chip && !row) return;
    var el = chip || row;
    var pk = el.getAttribute('data-pk') || (chip ? chip.textContent : '');
    if (!pk) return;
    var done = function() {{
      if (chip) {{
        chip.classList.add('copied');
        setTimeout(function() {{ chip.classList.remove('copied'); }}, 900);
      }}
      showToast('Copiado: ' + pk);
    }};
    if (navigator.clipboard && navigator.clipboard.writeText) {{
      navigator.clipboard.writeText(pk).then(done).catch(function() {{
        var ta = document.createElement('textarea');
        ta.value = pk; document.body.appendChild(ta); ta.select();
        try {{ document.execCommand('copy'); done(); }} catch(e) {{}}
        document.body.removeChild(ta);
      }});
    }} else {{
      var ta = document.createElement('textarea');
      ta.value = pk; document.body.appendChild(ta); ta.select();
      try {{ document.execCommand('copy'); done(); }} catch(e) {{}}
      document.body.removeChild(ta);
    }}
  }});

  applyFilters();
}})();
</script>
</body>
</html>
"""
