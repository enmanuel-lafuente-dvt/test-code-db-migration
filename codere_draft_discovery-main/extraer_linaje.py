#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Paso 1 de 2 - EXTRACCION del linaje de traders / trading.

Recorre los notebooks Databricks (.py) y los .sql de Projects/qa/Projects/Projects/
y resuelve, para cada script, que tabla escribe y que tablas lee. Despues recorta
el grafo al subconjunto relacionado con traders/trading (semillas por nombre mas
su linaje completo aguas arriba y aguas abajo) y lo escribe en CSV.

Determinista por diseno:
  - Cada arista sale de una referencia literal del codigo, de una variable
    resuelta en el propio fichero o de los base_parameters de un workflow .yml.
  - Lo que no se puede resolver NO se inventa: se anota en el informe de
    diagnostico (destinos sin resolver, placeholders abiertos, tablas sin
    productor, catalogos fuera del modelo de 5 capas...).
  - Las celdas %md y el codigo comentado se descartan antes de analizar: ahi
    aparecen nombres de tabla que el notebook no llega a leer.

Salidas, junto a este script:
  linaje_traders.csv              tabla_destino, tablas_origen (" | "), ...
  linaje_traders_sistemas.csv     catalogo de sistemas origen (columna ORIGEN)
  linaje_traders_diagnostico.txt  informe de lo que no se ha podido resolver

Uso:  python3 extraer_linaje.py
"""
import csv
import json
import os
import re
import sys
from collections import defaultdict, deque

import yaml

SCR = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(SCR, "Projects", "qa", "Projects", "Projects")
OUT_CSV = os.path.join(SCR, "linaje_traders.csv")
OUT_SYS = os.path.join(SCR, "linaje_traders_sistemas.csv")
OUT_DIAG = os.path.join(SCR, "linaje_traders_diagnostico.txt")

# Catalogos del lakehouse. Los tres primeros niveles de un nombre cualificado
# solo se aceptan como tabla si el catalogo empieza por uno de estos prefijos.
CATALOGS = (
    "bronze_", "silver_", "gold_", "stnd_", "enrch_", "pre_enrch_",
    "landing_", "lhf_", "raw_", "common",
)

# qa_migration son scripts de validacion y SSIS legado (SQL Server), no linaje
# del lakehouse. core.library es la libreria de utilidades.
SKIP_PARTS = ("/qa_migration/", "/ssis_old_scripts/", "/old_scripts_ssis/", "/ssis_codes/")

# Semilla del recorte: traders, trading, tradereportdata...
SEED = re.compile(r"trade", re.I)

# Tablas de scratch de ETL (silver_staging.etl.aux_*): se materializan y se
# borran en el mismo notebook. No son nodos del linaje, se puentean.
AUX = re.compile(r"^[^.]+\.etl\.aux_")

# Tablas que el codigo dice que existen pero que se ha verificado a mano en
# Unity Catalog que NO existen: la migracion one-time nunca se ha ejecutado
# o la tabla origen que el notebook declara ya no esta en el catalogo. Esto
# no se puede deducir del repositorio (hace falta mirar el catalogo real), asi
# que se anota aqui con la comprobacion y la fecha en vez de inventar una regla
# generica. Se excluyen del grafo entero, no solo del recorte de traders.
VERIFICADAS_INEXISTENTES = {
    "gold_products.sportbook.segment_traders_hall":
        "Comprobado en Unity Catalog (2026-11-11): ni la tabla destino ni su "
        "origen declarado lhf_esazstgaadd_codereframeworkbi_stg.stg."
        "segmentostraderssalas existen. migration_26_segment_traders_hall.py "
        "(orquestador ONE-TIME) nunca se ha ejecutado.",
}

ENVPFX = re.compile(r"^(?:dv|qa|pr)_", re.I)


# --------------------------------------------------------------- utilidades
def strip_prose(src):
    """Quita celdas %md y comentarios, conserva %sql y %run (son codigo)."""
    out, in_md = [], False
    for line in src.split("\n"):
        ls = line.strip()
        if ls.startswith("# COMMAND"):
            in_md = False
            out.append(line)
            continue
        if re.match(r"#\s*MAGIC\s*%md", ls):
            in_md = True
            continue
        if in_md:
            if ls.startswith("# MAGIC"):
                continue
            in_md = False
        if ls.startswith("# MAGIC"):
            out.append(line)          # %sql / %run: codigo ejecutable
            continue
        if ls.startswith("#"):
            continue                  # comentario o codigo comentado
        out.append(re.sub(r"\s+#\s.*$", "", line))   # comentario de fin de linea
    return "\n".join(out)


def strip_sql_comments(src):
    """Para los .sql: fuera /* */ y -- ..."""
    src = re.sub(r"/\*.*?\*/", " ", src, flags=re.S)
    return re.sub(r"--[^\n]*", " ", src)


def strip_env(s):
    """Quita el prefijo de entorno (dv_/qa_/pr_) del catalogo."""
    head, sep, rest = s.partition(".")
    return ENVPFX.sub("", head) + sep + rest


PLACE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)(?:\.[a-z]+\(\))?\}")


def norm_placeholder(v):
    """Normaliza los placeholders de entorno; el resto se deja tal cual."""
    v = v.replace("{CATALOG_PREFIX}", "").replace("{catalog_prefix}", "")
    v = re.sub(r"\{ENV[^}]*\}", "", v, flags=re.I)
    return v


def resolve(val, env, depth=0):
    """Sustituye {VAR} por su valor conocido, iterativamente."""
    if depth > 6:
        return val
    val = norm_placeholder(val)

    def sub(m):
        name = m.group(1)
        if name in env:
            return resolve(env[name], env, depth + 1)
        return m.group(0)

    new = PLACE.sub(sub, val)
    return new if new == val else resolve(new, env, depth + 1)


def is_table(s):
    """True si s parece un nombre cualificado catalogo.esquema.tabla real."""
    if not s or s.count(".") < 2:
        return False
    if "(" in s or "-" in s or "/" in s or "{" in s:
        return False
    if not strip_env(s).lower().startswith(CATALOGS):
        return False
    parts = s.split(".")
    return len(parts) >= 3 and all(parts[:3])


def canon(s):
    """catalogo.esquema.tabla normalizado: sin entorno y en minusculas.

    Unity Catalog no distingue mayusculas: ContactBase y contactbase son la
    misma tabla y deben colapsar en el mismo nodo del grafo.
    """
    p = strip_env(s).split(".")
    return ".".join(p[:3]).strip().rstrip(",;)'\"").lower()


# Catalogos del modelo anterior que siguen vivos en algunos notebooks. Se les
# asigna capa para que el nodo no desaparezca del diagrama, pero se marcan.
LEGACY_LAYER = (("stnd_", "SILVER"), ("pre_enrch_", "GOLD"), ("enrch_", "GOLD"))


def layer_of(table, legacy=True):
    """Capa a partir del catalogo, mismo criterio que el generador."""
    cat = table.split(".", 1)[0]
    if cat.startswith("bronze_"):
        return "BRONZE"
    if cat.startswith("silver_staging"):
        return "SILVER STAGING"
    if cat.startswith("silver_"):
        return "SILVER"
    if cat.startswith("gold_"):
        return "GOLD"
    if legacy:
        for pfx, lay in LEGACY_LAYER:
            if cat.startswith(pfx):
                return lay
    return None                       # fuera del modelo de 5 columnas


# --------------------------------------------------- sistemas origen (ORIGEN)
# clase: db = base de datos SQL, api = servicio HTTP, file = ficheros,
#        unknown = no determinado (se dibuja con borde rojo discontinuo)
SYSTEMS = {}


def add_system(sid, label, short, engine, detail, cls, order):
    SYSTEMS.setdefault(sid, dict(label=label, short=short, engine=engine,
                                 detail=detail, cls=cls, order=order,
                                 remote=set()))
    return sid


SERVICE = {
    "bettingservice": "BettingService", "bonusservice": "BonusService",
    "generalservice": "GeneralService", "paymentservice": "PaymentService",
    "userservice": "UserService",
}
LIC_ORDER = {"madrid": 0, "valencia": 1, "victoria": 2, "viena": 3}
SVC_ORDER = {k: i for i, k in enumerate(SERVICE)}

# Secretos de conexion JDBC: sql-connectionString-bgt-<licencia>-<servicio>
SECRET_BGT = re.compile(r"sql-connectionString-bgt-([a-z]+)-([A-Za-z]+)", re.I)


def bgt_system(lic, svc):
    """Una BD SQL Server por licencia y por servicio BGT (on-premise)."""
    lic, svc = lic.lower(), svc.lower()
    if svc == "codere":               # viena no expone servicios, sino el OLAP
        return add_system(
            "bgt_viena_olap", "BGT Viena · OLAP consolidado", "BGT Viena",
            "SQL Server (JDBC + stored procedure)",
            "Cubo OLAP_P_CONSOLIDATED_CODERE. Se lee con CODERE.sp_GetCubeData_V7, "
            "no por tabla.", "db", 130)
    return add_system(
        f"bgt_{lic}_{svc}", f"BGT {lic.capitalize()} · BD {SERVICE.get(svc, svc)}",
        f"BGT {lic.capitalize()}", "SQL Server (JDBC)",
        "On-premise de Codere. Una base de datos por servicio de la plataforma BGT.",
        "db", 100 + LIC_ORDER.get(lic, 9) * 10 + SVC_ORDER.get(svc, 9))


# Catalogos federados lhf_* -> sistema externo al que pertenecen. La tabla
# federada no es un nodo del diagrama: se pliega en su sistema y el nombre
# remoto se conserva como dato del nodo que la lee.
LHF_MAP = (
    ("lhf_esazstgaadd_codereframeworkbi_stg",
     ("bi_framework_stg", "Codere BI · FrameworkBI (staging)", "FrameworkBI",
      "SQL Server (Lakehouse Federation)",
      "Area de staging del reporting SSIS/SSRS legado. Es el atajo del que "
      "cuelgan las migraciones one-time de dimensiones.", "db", 200)),
    ("lhf_esazstgaadd_playtechcodereonlinemx_stg",
     ("playtech_mx_stg", "Playtech MX · staging", "Playtech MX stg",
      "SQL Server (Lakehouse Federation)",
      "Staging de la plataforma online de Mexico.", "db", 210)),
    ("lhf_esazstgaadd_coderepbs_stg",
     ("pbs_stg", "Codere PBS · staging", "PBS stg",
      "SQL Server (Lakehouse Federation)",
      "Staging de mapeos historicos del PBS.", "db", 211)),
    ("lhf_playtechcodereonlinemx_stg",
     ("playtech_mx_stg", "Playtech MX · staging", "Playtech MX stg",
      "SQL Server (Lakehouse Federation)",
      "Staging de la plataforma online de Mexico.", "db", 210)),
    ("lhf_bitabular",
     ("bi_tabular", "Codere BI Tabular (Azure SQL DB)", "BI Tabular",
      "Azure SQL DB (Lakehouse Federation)",
      "Host bitabular.database.windows.net. Atajo del reporting legado.", "db", 220)),
    ("lhf_codereid_cdrid_mscrm",
     ("crm_cdrid", "Dynamics CRM · CodereID", "CRM CodereID",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 230)),
    ("lhf_codereid_playtechmx",
     ("crm_pmx", "Dynamics CRM · Playtech MX", "CRM Playtech MX",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 232)),
    ("lhf_codereid_aux_cdrid",
     ("crm_aux", "Dynamics CRM · CodereID aux", "CRM CodereID aux",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 233)),
    ("lhf_codereid_monitoring",
     ("crm_monitoring", "Dynamics CRM · monitorizacion", "CRM monitoring",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 234)),
    ("lhf_caba_mscrm",
     ("crm_caba", "Dynamics CRM · CABA", "CRM CABA",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 231)),
    ("lhf_gametransactions",
     ("casino_tx", "Casino · Game Transactions", "Casino Tx",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 240)),
    ("lhf_cdrsbg_promoscdr",
     ("casino_promos", "Casino · Promos / Reports", "Casino Promos",
      "SQL Server (Lakehouse Federation)", "Codere Azure.", "db", 241)),
    ("lhf_coazdwh",
     ("dwh_pan", "DWH Panama", "DWH Panama",
      "SQL Server (Lakehouse Federation)", "Data mart de retail Panama.", "db", 250)),
    ("lhf_playtech",
     ("playtech_db", "Playtech · BD online", "Playtech",
      "SQL Server (Lakehouse Federation)", "Plataforma online Playtech.", "db", 212)),
    ("lhf_pr_siebel", ("siebel", "Siebel · CRM retail", "Siebel",
                       "SQL Server (Lakehouse Federation)",
                       "CRM de retail.", "db", 260)),
    ("lhf_pr_betslot", ("betslots", "Betslots · sistemas de maquinas", "Betslots",
                        "SQL Server (Lakehouse Federation)",
                        "Sistemas de maquinas de salas.", "db", 261)),
    ("lhf_pr_bistgesp", ("bi_stg_esp", "Codere BI · staging ESP", "BI stg ESP",
                         "SQL Server (Lakehouse Federation)",
                         "Staging del reporting de Espana.", "db", 221)),
)


def lhf_system(table):
    """Sistema al que pertenece una tabla federada lhf_*."""
    cat = table.split(".", 1)[0].lower()
    for pfx, args in LHF_MAP:
        if cat.startswith(pfx):
            sid = add_system(*args)
            SYSTEMS[sid]["remote"].add(table)
            return sid
    sid = add_system("federado_sin_clasificar",
                     "Federacion sin clasificar", "Federado ?",
                     "Lakehouse Federation",
                     "Catalogo lhf_* que no corresponde a ningun sistema conocido.",
                     "unknown", 900)
    SYSTEMS[sid]["remote"].add(table)
    return sid


# Volumenes de aterrizaje: ficheros depositados por un sistema externo.
VOLUME_MAP = (
    ("landing_area/traders",
     ("files_traders", "Ficheros de Traders · Codere PowerApps", "Ficheros Traders",
      "CSV en Volume de Unity Catalog",
      "Los traders publican los ficheros desde PowerApps "
      "(/Volumes/landing_area/traders/analisis_clientes).", "file", 300)),
    ("landing_area",
     ("files_landing", "Ficheros de aterrizaje · landing_area", "Ficheros landing",
      "Ficheros en Volume de Unity Catalog",
      "Volumen de aterrizaje de ficheros de sistemas externos.", "file", 301)),
)


def volume_system(path):
    for pfx, args in VOLUME_MAP:
        if pfx in path:
            sid = add_system(*args)
            SYSTEMS[sid]["remote"].add(path)
            return sid
    sid = add_system("files_sin_clasificar", "Ficheros sin clasificar",
                     "Ficheros ?", "Ficheros en Volume",
                     "Volumen que no corresponde a ninguna zona conocida.",
                     "unknown", 901)
    SYSTEMS[sid]["remote"].add(path)
    return sid


def api_system(endpoint):
    sid = add_system("genbet_api", "GenBet · API de feeds", "GenBet API",
                     "API HTTP (REST, paginada)",
                     "Feeds de apuestas, bonos y clientes de GenBet/Playtech. "
                     "Credenciales en el secreto genbet-url.", "api", 310)
    if endpoint:
        SYSTEMS[sid]["remote"].add(endpoint)
    return sid


# --------------------------------------------------------- analisis de codigo
ASSIGN_ANY = re.compile(
    r"""^[ \t]*([A-Za-z_]\w*)[ \t]*=[ \t]*(f?)(["'])(.*?)\3[ \t]*(?:#.*)?$""", re.M)
FQN = re.compile(
    r"\b((?:bronze|silver|gold|stnd|enrch|pre_enrch|landing|lhf|raw)_[a-z0-9_]+|common)"
    r"\.([a-z0-9_]+)\.([a-z0-9_{}.()]+)", re.I)
CREATE_STMT = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_{][\w.{}]*)",
    re.I)
WIDGET_GET = re.compile(
    r"""^[ \t]*(\w+)\s*=\s*dbutils\.widgets\.get\(\s*["'](\w+)["']""", re.M)
VOLUME = re.compile(r"/Volumes/\{?[A-Za-z_]*\}?([a-z_]+)/([a-z_0-9/]+)")

DEST_VAR = re.compile(r"(DST|DEST|TARGET|OUTPUT).*(FULL|TABLE_NAME)|^(DST|DEST|TARGET)_FULL")
# DST_TABLE = file_config["name"]: el nombre de la tabla destino lo decide un
# diccionario del propio notebook, una entrada por fichero de entrada.
DICT_NAME_DEST = re.compile(
    r"""(?:DST|DEST|TARGET)_TABLE\s*=\s*\w+(?:\.get\([^)]*\))?\[["']name["']\]""")


def build_env(src, params):
    """Variables literales del fichero mas los widgets del workflow."""
    env, notes = {}, []
    for m in ASSIGN_ANY.finditer(src):
        env.setdefault(m.group(1), m.group(4))

    # Un widget sin valor en el workflow queda como placeholder {nombre}: el
    # nombre de tabla no se puede cerrar y se reporta.
    for m in WIDGET_GET.finditer(src):
        var, w = m.group(1), m.group(2)
        if w in params:
            env[var] = params[w]
        else:
            env.setdefault(var, "{" + w.lower() + "}")
            notes.append(f"widget sin valor en ningun workflow: {w}")

    # alias variable-a-variable (DST_SCHEMA = SCHEMA)
    for m in re.finditer(r"^[ \t]*([A-Za-z_]\w*)\s*=\s*([A-Za-z_]\w*)[ \t]*(?:#.*)?$",
                         src, re.M):
        if m.group(2) in env:
            env.setdefault(m.group(1), env[m.group(2)])
    return env, notes


def find_dests(src, env, resolved, notes):
    """Tabla(s) que escribe el script, por orden de fiabilidad."""
    dests, primary = [], []

    # a) variable *_FULL_TABLE_NAME ya compuesta
    for k, v in resolved.items():
        if DEST_VAR.search(k) and is_table(v):
            dests.append(canon(v))

    # b) composicion DST_CATALOG + DST_SCHEMA + DST_TABLE
    if not dests:
        cat = next((resolved[k] for k in ("DST_CATALOG", "DEST_CATALOG", "TARGET_CATALOG")
                    if k in resolved), None)
        sch = next((resolved[k] for k in ("DST_SCHEMA", "DEST_SCHEMA", "TARGET_SCHEMA")
                    if k in resolved), None)
        tbl = next((resolved[k] for k in ("DST_TABLE", "DEST_TABLE", "TARGET_TABLE")
                    if k in resolved), None)
        cand = f"{cat}.{sch}.{tbl}" if (cat and sch and tbl) else None
        if cand and is_table(cand):
            dests.append(canon(cand))
        elif cat and sch and DICT_NAME_DEST.search(src):
            # El nombre de la tabla sale de un diccionario declarado en el
            # propio fichero (DST_TABLE = file_config["name"]): se toman todos
            # los valores "name" que declara, que son los que el job recorre.
            names = sorted(set(re.findall(r'"name"\s*:\s*"([a-z0-9_]+)"', src)))
            for n in names:
                if is_table(f"{cat}.{sch}.{n}"):
                    dests.append(canon(f"{cat}.{sch}.{n}"))
            if names:
                notes.append("destino resuelto por el diccionario de nombres del "
                             "fichero: " + ", ".join(names))
        elif cand:
            notes.append(f"destino sin cerrar: {cand}")
        elif any([cat, sch, tbl]):
            notes.append(f"destino parcial: CATALOG={cat} SCHEMA={sch} TABLE={tbl}")

    # c) escrituras explicitas
    if not dests:
        for pat in (r"saveAsTable\(\s*f?[\"']?([A-Za-z_][\w.{}]*)",
                    r"(?:MERGE\s+INTO|INSERT\s+(?:INTO|OVERWRITE))\s+([A-Za-z_{][\w.{}]*)",
                    r"merge_data[\w]*\(\s*spark\s*,\s*([A-Za-z_]\w*)",
                    r"forName\(\s*spark\s*,\s*([A-Za-z_]\w*)"):
            for m in re.finditer(pat, src, re.I):
                v = resolved.get(m.group(1)) or resolve(m.group(1), env)
                if is_table(v):
                    dests.append(canon(v))

    # d) create_table_uc_if_notExist_from_df(spark, CAT, SCH, TBL, df)
    if not dests:
        m = re.search(r"create_table_uc[\w]*\(\s*spark\s*,\s*(\w+)\s*,\s*(\w+)\s*,\s*(\w+)",
                      src)
        if m:
            c, s_, t = (resolved.get(g, "") for g in m.groups())
            cand = f"{c}.{s_}.{t}"
            if is_table(cand):
                dests.append(canon(cand))

    primary = list(dict.fromkeys(dests))

    # e) tablas materializadas con CREATE TABLE dentro del propio notebook
    for m in CREATE_STMT.finditer(src):
        v = resolve(m.group(1), env)
        if is_table(v):
            dests.append(canon(v))

    return list(dict.fromkeys(dests)), primary


def find_srcs(src, env, resolved, dests_primary):
    """Tablas que lee el script."""
    # Una tabla que solo se borra no es origen de datos.
    body = re.sub(r"DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?[A-Za-z_{][\w.{}]*", "",
                  src, flags=re.I)
    srcs = set()

    # a) variables de tabla referenciadas en el cuerpo
    used = set(re.findall(r"\{([A-Za-z_]\w*)\}", body))
    used |= set(re.findall(r"(?:read\.table|spark\.table)\(\s*([A-Za-z_]\w*)\s*\)", body))
    used |= {k for k in resolved if re.match(r"^(SRC|SOURCE|ORIGIN)_", k)}
    for vn in used:
        if re.match(r"^(DST|DEST|TARGET|OUTPUT)", vn):
            continue
        v = resolved.get(vn)
        if v and is_table(v):
            srcs.add(canon(v))

    # b) nombres cualificados en el SQL, con las variables ya sustituidas.
    #    Se quitan las lineas de declaracion: una constante que el notebook no
    #    llega a usar no es un origen.
    body_nodecl = ASSIGN_ANY.sub("", body)
    expanded = PLACE.sub(
        lambda m: resolved.get(m.group(1), m.group(0)),
        norm_placeholder(body_nodecl))
    for m in FQN.finditer(expanded):
        if is_table(m.group(0)):
            srcs.add(canon(m.group(0)))

    srcs -= set(dests_primary)
    # las tablas de control de carga incremental no son linaje de datos
    return {s for s in srcs if not s.endswith(".load_checkpoint")}


def find_origins(src, env, resolved, srcs):
    """Sistemas externos de los que bebe el script (columna ORIGEN)."""
    out = set()

    # a) conexion JDBC por secreto
    for m in SECRET_BGT.finditer(src):
        sid = bgt_system(m.group(1), m.group(2))
        remote = None
        if "DATABASE" in resolved and "sp_" in src.lower():
            remote = resolved.get("DATABASE")
        else:
            sch = resolved.get("SRC_SCHEMA") or resolved.get("SOURCE_SCHEMA")
            tbl = resolved.get("SRC_TABLE") or resolved.get("SOURCE_TABLE")
            if sch and tbl and "{" not in f"{sch}{tbl}":
                remote = f"{sch}.{tbl}"
        if remote:
            SYSTEMS[sid]["remote"].add(remote)
        out.add(sid)

    # b) API HTTP
    if "genbet-url" in src or re.search(r"API_ENDPOINT\s*=", src):
        m = re.search(r"""API_ENDPOINT\s*=\s*["']([^"']+)["']""", src)
        out.add(api_system(m.group(1) if m else None))

    # c) ficheros en Volumes
    for m in VOLUME.finditer(src):
        path = f"{m.group(1)}/{m.group(2)}".rstrip("/")
        if "logs" in path:
            continue              # el volumen de logs no es origen de datos
        out.add(volume_system(path))

    return out


def is_federated(t):
    """Una tabla lhf_* no es un nodo del lakehouse: es una vista federada."""
    return strip_env(t).startswith("lhf_")


def analyze(path, src, params):
    """Devuelve (dests, {dest: srcs}, {dest: sistemas}, notas) de una instancia."""
    notes = []
    env, wnotes = build_env(src, params)
    notes += wnotes
    resolved = {k: resolve(v, env) for k, v in env.items()}

    dests, primary = find_dests(src, env, resolved, notes)
    srcs = find_srcs(src, env, resolved, primary)
    del_sistema = find_origins(src, env, resolved, srcs)

    if not dests:
        notes.append("SIN DESTINO resuelto")

    # Las tablas federadas se pliegan en su sistema origen: no son nodos del
    # diagrama, pero quien las lee hereda el sistema del que cuelgan.
    per_dest, per_org = {}, {}
    for d in dests:
        propias = srcs - {d}
        per_dest[d] = sorted(t for t in propias if not is_federated(t))
        per_org[d] = set(del_sistema) | {lhf_system(t) for t in propias
                                         if is_federated(t)}
    return dests, per_dest, per_org, notes


# ---------------------------------------------------------- workflows (.yml)
def yml_tasks(path):
    """Tareas notebook de un .yml: (notebook_path, parametros, job, cron) por tarea.

    job es el nombre del job (clave bajo resources.jobs) y cron el
    quartz_cron_expression de su schedule, o None si no tiene. Los usa tanto
    la extraccion del linaje (que solo necesita notebook_path/parametros) como
    el catalogo de columnas (que ademas necesita saber que job y que
    frecuencia programada tiene cada notebook).
    """
    try:
        doc = yaml.safe_load(open(path, encoding="utf-8"))
    except Exception as e:
        return [], [f"{path}: yaml ilegible ({e})"]
    if not isinstance(doc, dict):
        return [], []
    out, diag = [], []

    def walk_task(task, job_params, job, cron):
        if not isinstance(task, dict):
            return
        nb = task.get("notebook_task")
        if isinstance(nb, dict) and nb.get("notebook_path"):
            base = {k: v for k, v in (nb.get("base_parameters") or {}).items()
                    if isinstance(v, str)}
            params = dict(job_params)
            params.update(base)
            out.append((nb["notebook_path"], params, job, cron))
        fe = task.get("for_each_task")
        if isinstance(fe, dict):
            try:
                inputs = json.loads(fe.get("inputs", "[]"))
            except Exception:
                inputs = []
                diag.append(f"{path}: for_each con inputs no literales")
            inner = fe.get("task")
            if isinstance(inner, dict):
                nb2 = inner.get("notebook_task") or {}
                base = {k: v for k, v in (nb2.get("base_parameters") or {}).items()
                        if isinstance(v, str)}
                for val in (inputs or [None]):
                    p = dict(job_params)
                    for k, v in base.items():
                        p[k] = val if (v.strip() == "{{input}}" and val is not None) else v
                    if nb2.get("notebook_path"):
                        out.append((nb2["notebook_path"], p, job, cron))

    for job_key, job in (doc.get("resources", {}).get("jobs", {}) or {}).items():
        if not isinstance(job, dict):
            continue
        job_name = job.get("name") or job_key
        cron = (job.get("schedule") or {}).get("quartz_cron_expression") \
            if isinstance(job.get("schedule"), dict) else None
        job_params = {}
        for p in (job.get("parameters") or []):
            if isinstance(p, dict) and isinstance(p.get("name"), str):
                d = p.get("default")
                if isinstance(d, str):
                    job_params[p["name"]] = d
        for t in (job.get("tasks") or []):
            walk_task(t, job_params, job_name, cron)
    return out, diag


def nb_key(notebook_path):
    """Sufijo comparable de un notebook_path de workflow.

    Los paths llegan como ${var.notebook_base_xxx}/src/python/... o como
    /Workspace/Users/<usuario>/<repo>/src/python/..., asi que se compara por
    sufijo contra los ficheros del repositorio.
    """
    p = notebook_path.replace("\\", "/")
    p = re.sub(r"^\$\{[^}]*\}/?", "", p)
    p = re.sub(r"^/Workspace/Users/[^/]+/", "", p)
    return p.strip("/").lower()


# ------------------------------------------------------------------ recorrido
def main():
    if not os.path.isdir(ROOT):
        sys.exit(f"No encuentro el arbol de codigo: {ROOT}")

    files, ymls = [], []
    for dirpath, _dirs, fns in os.walk(ROOT):
        rel_dir = "/" + os.path.relpath(dirpath, ROOT).replace("\\", "/") + "/"
        if any(sk in rel_dir for sk in SKIP_PARTS):
            continue
        for fn in fns:
            p = os.path.join(dirpath, fn)
            if fn.endswith((".py", ".sql")):
                files.append(p)
            elif fn.endswith((".yml", ".yaml")):
                ymls.append(p)

    rel = lambda p: os.path.relpath(p, ROOT).replace("\\", "/")
    by_key = {}
    for p in files:
        if p.endswith(".py"):
            by_key.setdefault(rel(p)[:-3].lower(), []).append(p)

    diag = []

    # ---- 1) parametros de workflow por notebook
    params_of = defaultdict(list)       # fichero -> lista de dicts de parametros
    yml_fw = []                         # tareas del framework generico
    unmatched = set()
    for y in ymls:
        tasks, d = yml_tasks(y)
        diag += d
        for nb, params, _job, _cron in tasks:
            key = nb_key(nb)
            hits = [p for k, ps in by_key.items()
                    if k.endswith(key) or key.endswith(k) for p in ps]
            if len(hits) != 1:
                if not hits:
                    unmatched.add((rel(y), nb))
                else:
                    diag.append(f"{rel(y)}: notebook ambiguo {nb} -> "
                                + ", ".join(sorted(rel(h) for h in hits)))
                continue
            f = hits[0]
            if params not in params_of[f]:
                params_of[f].append(params)
            if {"base_target_catalog_name", "target_schema_name",
                    "target_table_name"} <= set(params):
                yml_fw.append((rel(y), f, params))

    for y, nb in sorted(unmatched):
        diag.append(f"{y}: notebook del workflow no esta en el repositorio: {nb}")

    # ---- 2) analisis del codigo
    edges = defaultdict(set)            # dest -> srcs
    origins = defaultdict(set)          # dest -> sistemas
    scripts = defaultdict(set)          # dest -> scripts que la escriben
    nfiles = 0
    sin_destino = []
    for p in sorted(files):
        try:
            raw = open(p, encoding="utf-8", errors="replace").read()
        except Exception as e:
            diag.append(f"{rel(p)}: no se pudo leer ({e})")
            continue
        nfiles += 1
        raw = raw.replace("\r\n", "\n").replace("\r", "\n")
        src = strip_sql_comments(raw) if p.endswith(".sql") else strip_prose(raw)

        instances = params_of.get(p) or [{}]
        file_dests, file_notes = set(), set()
        for params in instances:
            dests, per_dest, per_org, notes = analyze(p, src, params)
            file_dests |= set(dests)
            file_notes |= set(notes)
            for d in dests:
                if is_federated(d):
                    file_notes.add(f"escritura sobre una vista federada: {d}")
                    continue
                edges[d] |= set(per_dest.get(d, ()))
                origins[d] |= per_org.get(d, set())
                scripts[d].add(rel(p))
        if not file_dests:
            sin_destino.append(rel(p))
        notes = {n for n in file_notes if n != "SIN DESTINO resuelto" or not file_dests}
        if notes:
            diag.append(f"{rel(p)}: " + " ; ".join(sorted(notes)))

    # ---- 3) aristas declaradas en los workflows del framework generico
    n_yml = 0
    for y, f, params in yml_fw:
        dest = canon("{}.{}.{}".format(params["base_target_catalog_name"],
                                       params["target_schema_name"],
                                       params["target_table_name"]))
        if not is_table(dest):
            diag.append(f"{y}: destino de workflow no valido: {dest}")
            continue
        scripts[dest].add(rel(f))
        n_yml += 1
        raw_src = params.get("source")
        if raw_src:
            try:
                s = json.loads(raw_src)
            except Exception:
                diag.append(f"{y}: source no es JSON en {dest}")
                s = {}
            if s.get("type") == "catalog":
                cand = canon("{}.{}.{}".format(s.get("base_catalog_name", ""),
                                               s.get("schema_name", ""),
                                               s.get("table_name", "")))
                if is_federated(cand):
                    origins[dest].add(lhf_system(cand))
                elif is_table(cand):
                    edges[dest].add(cand)
                else:
                    diag.append(f"{y}: origen de workflow no valido para {dest}")
        if params.get("connection_string_secret_key"):
            m = SECRET_BGT.search(params["connection_string_secret_key"])
            if m:
                sid = bgt_system(m.group(1), m.group(2))
                if params.get("qualified_table"):
                    SYSTEMS[sid]["remote"].add(params["qualified_table"].lower())
                origins[dest].add(sid)
            else:
                diag.append(f"{y}: secreto de conexion no reconocido para {dest}")

    # ---- 4) puentear las tablas de scratch (etl.aux_*)
    # Se sustituye cada aux por sus propios origenes. El recorrido lleva un
    # conjunto de visitados porque una aux se lee a si misma (MERGE sobre la
    # propia tabla) y porque pueden encadenarse varias en el mismo notebook.
    def sin_aux(t):
        padres, sistemas, vistos = set(), set(), {t}
        cola = deque(edges.get(t, ()))
        while cola:
            s = cola.popleft()
            if s in vistos:
                continue
            vistos.add(s)
            if AUX.match(s):
                sistemas |= origins.get(s, set())
                cola.extend(edges.get(s, ()))
            else:
                padres.add(s)
        return padres - {t}, sistemas

    aux = {t for t in set(edges) | {s for v in edges.values() for s in v}
           if AUX.match(t)}
    nuevas = {}
    for t in list(edges):
        if t in aux:
            continue
        nuevas[t], sistemas = sin_aux(t)
        origins[t] |= sistemas
    edges = defaultdict(set, nuevas)
    for a in aux:
        origins.pop(a, None)
        scripts.pop(a, None)

    # ---- 4.5) tablas verificadas a mano como inexistentes en Unity Catalog
    for t in VERIFICADAS_INEXISTENTES:
        edges.pop(t, None)
        origins.pop(t, None)
        scripts.pop(t, None)
        for d in edges:
            edges[d].discard(t)

    # ---- 5) recorte al linaje de traders / trading
    nodes = set(edges) | {s for v in edges.values() for s in v} | set(origins)
    children = defaultdict(set)
    for d, ss in edges.items():
        for s in ss:
            children[s].add(d)

    seeds = {n for n in nodes if SEED.search(n)}
    if not seeds:
        sys.exit("No se ha encontrado ninguna tabla de traders/trading")

    def closure(start, adj):
        seen, q = set(), deque(start)
        while q:
            n = q.popleft()
            for m in adj.get(n, ()):  # noqa: E501
                if m not in seen:
                    seen.add(m)
                    q.append(m)
        return seen

    up = closure(seeds, edges)
    down = closure(seeds, children)
    scope = seeds | up | down

    def alcance(n):
        if n in seeds:
            return "semilla"
        if n in up and n in down:
            return "aguas arriba y abajo"
        return "aguas arriba" if n in up else "aguas abajo"

    # ---- 6) salida
    rows = []
    for n in sorted(scope):
        dentro = sorted(edges.get(n, set()) & scope)
        fuera = len(edges.get(n, set()) - scope)
        rows.append({
            "tabla_destino": n,
            "tablas_origen": " | ".join(dentro),
            "sistemas_origen": " | ".join(sorted(origins.get(n, ()))),
            "alcance": alcance(n),
            "scripts": " | ".join(sorted(scripts.get(n, ()))),
            "origenes_fuera_alcance": fuera,
        })

    with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), quoting=csv.QUOTE_ALL)
        w.writeheader()
        w.writerows(rows)

    usados = sorted({s for n in scope for s in origins.get(n, ())},
                    key=lambda s: (SYSTEMS[s]["order"], s))
    with open(OUT_SYS, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, quoting=csv.QUOTE_ALL)
        w.writerow(["id_sistema", "etiqueta", "corto", "motor", "detalle",
                    "clase", "orden", "objetos_remotos"])
        for s in usados:
            d = SYSTEMS[s]
            w.writerow([s, d["label"], d["short"], d["engine"], d["detail"],
                        d["cls"], d["order"], " | ".join(sorted(d["remote"]))])

    # ---- 7) diagnostico
    sin_productor = sorted(n for n in scope
                           if not scripts.get(n) and not origins.get(n))
    sin_capa = sorted(n for n in scope if layer_of(n) is None)
    legados = sorted(n for n in scope
                     if layer_of(n, legacy=False) is None and layer_of(n))
    capas = defaultdict(int)
    for n in scope:
        capas[layer_of(n) or "(sin capa)"] += 1

    with open(OUT_DIAG, "w", encoding="utf-8") as f:
        W = lambda s="": f.write(s + "\n")
        W("INFORME DE EXTRACCION - linaje de traders / trading")
        W("=" * 62)
        W(f"Arbol analizado            : {ROOT}")
        W(f"Ficheros .py/.sql leidos   : {nfiles}")
        W(f"Workflows .yml leidos      : {len(ymls)}")
        W(f"Tareas resueltas por .yml  : {n_yml}")
        W(f"Tablas destino en el repo  : {len(edges)}")
        W(f"Nodos del grafo completo   : {len(nodes)}")
        W()
        W(f"Semillas (nombre con 'trade')      : {len(seeds)}")
        W(f"Nodos en el recorte de traders     : {len(scope)}")
        W(f"Aristas en el recorte              : "
          f"{sum(len(edges.get(n, set()) & scope) for n in scope)}")
        for k in ("ORIGEN", "BRONZE", "SILVER", "SILVER STAGING", "GOLD", "(sin capa)"):
            if capas.get(k):
                W(f"  - {k:<16}: {capas[k]}")
        W()
        W("== Semillas ==")
        for s in sorted(seeds):
            W(f"  {s}")
        W()
        W("== Tablas excluidas: verificadas a mano como inexistentes en Unity Catalog ==")
        W("   (el codigo las declara, pero no estan en el catalogo real; no se dibujan)")
        for t, motivo in sorted(VERIFICADAS_INEXISTENTES.items()):
            W(f"  {t}")
            W(f"    {motivo}")
        W()
        W("== Tablas del recorte SIN PRODUCTOR ni sistema origen ==")
        W("   (las lee alguien pero ningun script del repositorio las escribe)")
        for n in sin_productor:
            W(f"  {n}")
        W()
        W("== Tablas del recorte con catalogo fuera del modelo de 5 capas ==")
        for n in sin_capa:
            W(f"  {n}")
        W()
        W("== Tablas en catalogo del modelo anterior (capa inferida) ==")
        for n in legados:
            W(f"  {n}   [{layer_of(n)}]")
        W()
        W("== Scripts sin destino resuelto (no escriben tabla o no se deduce) ==")
        for p in sin_destino:
            W(f"  {p}")
        W()
        W("== Incidencias por fichero ==")
        for d in sorted(diag):
            W(f"  {d}")

    print(f"Ficheros analizados   : {nfiles}")
    print(f"Semillas trader/trading: {len(seeds)}")
    print(f"Nodos en el recorte   : {len(scope)}")
    print(f"Aristas en el recorte : "
          f"{sum(len(edges.get(n, set()) & scope) for n in scope)}")
    print(f"Sistemas origen       : {len(usados)}")
    print(f"Sin productor         : {len(sin_productor)}")
    print(f"Sin capa asignada     : {len(sin_capa)}")
    print(f"Catalogo legado       : {len(legados)}")
    print()
    print(f"CSV        : {OUT_CSV}")
    print(f"Sistemas   : {OUT_SYS}")
    print(f"Diagnostico: {OUT_DIAG}")


if __name__ == "__main__":
    main()
