#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Paso 1 de 2 - EXTRACCION del linaje de RETAIL (salas, maquinas, tienda).

Recorre los notebooks Databricks (.py), los .sql y los workflows (.yml) de
Projects/qa/Projects/Projects/ y resuelve, para cada script, que tabla escribe
y que tablas lee. Despues recorta el grafo al subconjunto de retail y lo
escribe en CSV.

Que es "retail" aqui (criterio determinista, ver RETAIL_REPOS):
  semillas = tablas que escribe algun notebook de un repositorio del dominio
  retail (Siebel retail, maquinas/betslots, IBM SICCOD, Bolt, Wigos, Pazbibdita,
  staging/gold de productos y clientes de sala). El recorte es la semilla mas su
  linaje completo aguas arriba y aguas abajo.

Determinista por diseno:
  - Cada arista sale de una referencia literal del codigo, de una variable
    resuelta en el propio fichero o de los base_parameters de un workflow.
  - Lo que no se puede resolver NO se inventa: va al informe de diagnostico.
  - Se descartan las celdas %md, el codigo comentado, los docstrings sueltos
    y las lineas print()/log: ahi aparecen nombres de tabla que no se leen.
  - Los nombres se normalizan quitando el prefijo de entorno (dv_/qa_/pr_)
    y en minusculas (Unity Catalog no distingue mayusculas).

Ademas de los patrones del linaje de traders, entiende el framework
dbx_library de los repositorios retail:
  get_catalog_name(...), read_catalog(spark, cat, sch, tbl),
  overwrite_table/upsert_to_table/overwrite_where_table(catalog_name=...),
  context.target_catalog_name / context.task.target_*_name,
  context.task.source.read(spark) con el JSON 'source' del workflow,
  for_each_task con {{input.campo}}, y tareas de workflow cuyo notebook no
  esta en el arbol (repositorio no descargado): su destino y su origen se
  toman del .yml y se marcan.

Salidas, junto a este script:
  linaje_retail.csv              tabla_destino, tablas_origen (" | "), ...
  linaje_retail_sistemas.csv     catalogo de sistemas origen (columna ORIGEN)
  linaje_retail_diagnostico.txt  informe de lo que no se ha podido resolver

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
BASE = os.path.dirname(SCR)
ROOT = os.path.join(BASE, "Projects", "qa", "Projects", "Projects")
WF_VARS = os.path.join(ROOT, "core.workflows", "files", "databricks.yml")
OUT_CSV = os.path.join(SCR, "linaje_retail.csv")
OUT_SYS = os.path.join(SCR, "linaje_retail_sistemas.csv")
OUT_DIAG = os.path.join(SCR, "linaje_retail_diagnostico.txt")

# Repositorios del dominio retail. Los que no estan en el arbol solo se ven a
# traves de sus workflows en core.workflows.
RETAIL_REPOS = {
    "core.rep_siebel_retail":   "Siebel retail (PAN/ESP/ARG/URY) + contadores ARG",
    "dbx_rep_betslots_systems": "Sistemas de maquinas ESP (Crespo, ICX, Bimto)",
    "dbx_staging_products":     "Silver staging de productos de sala",
    "dbx_gold_products":        "Gold de productos de sala (maquinas, salas, sesiones)",
    "dbx_gold_client":          "Gold de clientes de sala PAN",
    "dbx_rep_ibm":              "IBM Informix SICCOD ESP (no esta en el arbol)",
    "dbx_rep_bolt":             "Bolt URY (no esta en el arbol)",
    "dbx_rep_pazbibdita":       "Pazbibdita ITA (no esta en el arbol)",
    "core.rep_wigos":           "Wigos PAN/ARG (no esta en el arbol)",
}

CATALOGS = (
    "bronze_", "silver_", "gold_", "stnd_", "enrch_", "pre_enrch_",
    "landing_", "lhf_", "raw_", "common",
)

# qa_migration son validaciones y SSIS legado; DVtoQA son copias de entorno.
SKIP_PARTS = ("/qa_migration/", "/ssis_old_scripts/", "/old_scripts_ssis/",
              "/ssis_codes/", "/dvtoqa/")

# Tablas de scratch de ETL: se materializan y se borran en el mismo notebook.
AUX = re.compile(r"^[^.]+\.etl\.aux_")

# Tablas tecnicas (logs, auditoria, control de carga): no son linaje de datos.
TECH = re.compile(
    r"^[^.]+\.(?:logs?|audit|control|config|monitoring_etl)\.|"
    r"\.(?:[a-z0-9_]*_)?(?:log|logs|audit|control|checkpoint|checkpoints|"
    r"load_checkpoint|execution_log|etl_log)(?:_[a-z0-9]+)?$")

# Verificadas a mano en Unity Catalog como inexistentes (no deducible del repo).
VERIFICADAS_INEXISTENTES = {
    "gold_products.sportbook.segment_traders_hall":
        "Comprobado en Unity Catalog (2026-11-11): ni la tabla destino ni su "
        "origen declarado existen. migration_26_segment_traders_hall.py "
        "(orquestador ONE-TIME) nunca se ha ejecutado.",
}

ENVPFX = re.compile(r"^(?:dv|qa|pr)_", re.I)


# --------------------------------------------------------------- utilidades
def strip_prose(src):
    """Quita celdas %md, comentarios, docstrings sueltos y print/log."""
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
            body = re.sub(r"^#\s*MAGIC ?", "", ls)
            if body.startswith("--"):
                continue              # comentario SQL dentro de %sql
            out.append(body)          # %sql / %run: codigo ejecutable
            continue
        if ls.startswith("#"):
            continue                  # comentario o codigo comentado
        out.append(re.sub(r"\s+#\s.*$", "", line))
    src = "\n".join(out)
    src = drop_docstrings(src)
    # trazas: no leen ni escriben datos
    src = re.sub(r"(?m)^[ \t]*(?:print|log_event|logger\.\w+|logging\.\w+|"
                 r"display)\(.*\)[ \t]*$", "", src)
    return src


TRIPLE = re.compile(r"""[rRuUfFbB]{0,2}(\"\"\"|\'\'\')""")


def drop_docstrings(src):
    """Quita los strings triples sueltos (docstrings, texto explicativo).

    Se emparejan las comillas triples en orden de aparicion; un bloque solo se
    descarta si no hay nada delante en su linea de apertura (no esta asignado
    ni pasado a spark.sql) y nada detras en su linea de cierre.
    """
    out, i = [], 0
    while True:
        m = TRIPLE.search(src, i)
        if not m:
            out.append(src[i:])
            break
        fin = src.find(m.group(1), m.end())
        if fin < 0:
            out.append(src[i:])
            break
        fin += 3
        ini_linea = src.rfind("\n", 0, m.start()) + 1
        fin_linea = src.find("\n", fin)
        fin_linea = len(src) if fin_linea < 0 else fin_linea
        suelto = (not src[ini_linea:m.start()].strip()
                  and not src[fin:fin_linea].strip())
        out.append(src[i:m.start()] if suelto else src[i:fin])
        i = fin
    return "".join(out)


def strip_sql_comments(src):
    src = re.sub(r"/\*.*?\*/", " ", src, flags=re.S)
    return re.sub(r"--[^\n]*", " ", src)


def strip_env(s):
    head, sep, rest = s.partition(".")
    return ENVPFX.sub("", head) + sep + rest


PLACE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)(?:\.[a-z]+\(\))?\}")


def norm_placeholder(v):
    v = v.replace("{CATALOG_PREFIX}", "").replace("{catalog_prefix}", "")
    v = re.sub(r"\{ENV[^}]*\}_?", "", v, flags=re.I)
    v = re.sub(r"\{_?env[^}]*\}_?", "", v)
    return v


def resolve(val, env, depth=0):
    if depth > 8:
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
    if not s or s.count(".") < 2:
        return False
    if any(c in s for c in "(-/{ *`?"):
        return False
    if not strip_env(s).lower().startswith(CATALOGS):
        return False
    parts = s.split(".")
    return len(parts) >= 3 and all(parts[:3])


def canon(s):
    p = strip_env(s.strip().strip("`")).split(".")
    return ".".join(x.strip("`") for x in p[:3]).strip().rstrip(",;)'\"").lower()


LEGACY_LAYER = (("stnd_", "SILVER"), ("pre_enrch_", "GOLD"), ("enrch_", "GOLD"))


def layer_of(table, legacy=True):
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
    return None


# --------------------------------------------------- sistemas origen (ORIGEN)
# clase: db = base de datos, api = servicio HTTP, file = ficheros,
#        unknown = no determinado (borde rojo discontinuo en el diagrama)
SYSTEMS = {}


def add_system(sid, label, short, engine, detail, cls, order):
    SYSTEMS.setdefault(sid, dict(label=label, short=short, engine=engine,
                                 detail=detail, cls=cls, order=order,
                                 remote=set()))
    return sid


SERVICE = {
    "bettingservice": "BettingService", "bonusservice": "BonusService",
    "generalservice": "GeneralService", "paymentservice": "PaymentService",
    "userservice": "UserService", "bonusvouchers": "BonusVouchers",
}
LIC_ORDER = {"madrid": 0, "valencia": 1, "victoria": 2, "viena": 3}
SVC_ORDER = {k: i for i, k in enumerate(SERVICE)}
SECRET_BGT = re.compile(r"sql-connectionString-bgt-([a-z]+)-([A-Za-z]+)", re.I)


def bgt_system(lic, svc):
    lic, svc = lic.lower(), svc.lower()
    if svc == "codere":
        return add_system(
            "bgt_viena_olap", "BGT Viena · OLAP consolidado", "BGT Viena",
            "SQL Server (JDBC + stored procedure)",
            "Cubo OLAP_P_CONSOLIDATED_CODERE, leido con CODERE.sp_GetCubeData_V7.",
            "db", 130)
    return add_system(
        f"bgt_{lic}_{svc}", f"BGT {lic.capitalize()} · BD {SERVICE.get(svc, svc)}",
        f"BGT {lic.capitalize()}", "SQL Server (JDBC)",
        "On-premise de Codere. Una base de datos por servicio de la plataforma BGT.",
        "db", 100 + LIC_ORDER.get(lic, 9) * 10 + SVC_ORDER.get(svc, 9))


FED = "SQL Server (Lakehouse Federation)"
# Catalogo federado lhf_* -> sistema. El orden importa: primero el mas largo.
LHF_MAP = (
    ("lhf_siebel_pan", ("siebel_pan", "Siebel · CRM retail Panama", "Siebel PAN",
                        FED, "CRM de salas de Panama (psieappan).", "db", 10)),
    ("lhf_pr_siebel_esp", ("siebel_esp", "Siebel · CRM retail Espana", "Siebel ESP",
                           FED, "CRM de salas de Espana (psieapesp).", "db", 11)),
    ("lhf_siebel_esp", ("siebel_esp", "Siebel · CRM retail Espana", "Siebel ESP",
                        FED, "CRM de salas de Espana (psieapesp).", "db", 11)),
    ("lhf_siebel_arg", ("siebel_arg", "Siebel · CRM retail Argentina", "Siebel ARG",
                        FED, "CRM de salas de Argentina (psieaparg).", "db", 12)),
    ("lhf_siebel_ury_psieaphru", ("siebel_ury_hru", "Siebel · CRM retail Uruguay HRU",
                                  "Siebel URY HRU", FED,
                                  "CRM de salas de Uruguay, instancia HRU.", "db", 13)),
    ("lhf_siebel_ury_psieapuru", ("siebel_ury_car", "Siebel · CRM retail Uruguay CAR",
                                  "Siebel URY CAR", FED,
                                  "CRM de salas de Uruguay, instancia URU/CAR.", "db", 14)),
    ("lhf_pr_siebel", ("siebel", "Siebel · CRM retail", "Siebel", FED,
                       "CRM de retail.", "db", 15)),
    ("lhf_pr_betslot", ("betslots_esp", "Betslots · sistemas de maquinas ESP",
                        "Betslots ESP", FED,
                        "BD de sistemas de maquinas de salas de Espana (Crespo).",
                        "db", 30)),
    ("lhf_pr_bistgesp", ("bi_stg_esp", "Codere BI · staging ESP", "BI stg ESP", FED,
                         "Staging del reporting de Espana (mapeos Bimto).", "db", 31)),
    ("lhf_rep_interconexion", ("interconexion_esp", "Interconexion de maquinas ESP",
                               "Interconexion ESP", FED,
                               "Replica de interconexion de maquinas de Espana.",
                               "db", 32)),
    ("lhf_pazbibdita_mds", ("pazb_mds", "Pazbibdita ITA · MDS", "Pazb MDS", FED,
                            "Master data services de Italia.", "db", 50)),
    ("lhf_pazbibdita_biitadwh", ("pazb_dwh", "Pazbibdita ITA · DWH", "Pazb DWH", FED,
                                 "DWH de Italia (biitadwh).", "db", 51)),
    ("lhf_pazbibdita_biitaawpdm", ("pazb_awpdm", "Pazbibdita ITA · AWP DM",
                                   "Pazb AWP DM", FED, "Data mart AWP de Italia.",
                                   "db", 52)),
    ("lhf_pazbibdita_biitavltdm", ("pazb_vltdm", "Pazbibdita ITA · VLT DM",
                                   "Pazb VLT DM", FED, "Data mart VLT de Italia.",
                                   "db", 53)),
    ("lhf_pazbibdita_biitaawpsismistg", ("pazb_sismi", "Pazbibdita ITA · AWP SISMI stg",
                                         "Pazb SISMI", FED, "Staging AWP SISMI.",
                                         "db", 54)),
    ("lhf_pazbibdita_biitaawpselstg", ("pazb_sel", "Pazbibdita ITA · AWP SEL stg",
                                       "Pazb SEL", FED, "Staging AWP SEL.", "db", 55)),
    ("lhf_pazbibdita_biitaallin", ("pazb_allin", "Pazbibdita ITA · ALLIN",
                                   "Pazb ALLIN", FED, "Lecturas AWP/VLT ALLIN.",
                                   "db", 56)),
    ("lhf_esazstgaadd_codereframeworkbi_stg",
     ("bi_framework_stg", "Codere BI · FrameworkBI (staging)", "FrameworkBI", FED,
      "Staging del reporting SSIS/SSRS legado.", "db", 200)),
    ("lhf_esazstgaadd_playtechcodereonlinemx_stg",
     ("playtech_mx_stg", "Playtech MX · staging", "Playtech MX stg", FED,
      "Staging de la plataforma online de Mexico.", "db", 210)),
    ("lhf_playtechcodereonlinemx_stg",
     ("playtech_mx_stg", "Playtech MX · staging", "Playtech MX stg", FED,
      "Staging de la plataforma online de Mexico.", "db", 210)),
    ("lhf_esazstgaadd_coderepbs_stg",
     ("pbs_stg", "Codere PBS · staging", "PBS stg", FED,
      "Staging de mapeos historicos del PBS.", "db", 211)),
    ("lhf_playtech", ("playtech_db", "Playtech · BD online", "Playtech", FED,
                      "Plataforma online Playtech.", "db", 212)),
    ("lhf_bitabular", ("bi_tabular", "Codere BI Tabular (Azure SQL DB)", "BI Tabular",
                       "Azure SQL DB (Lakehouse Federation)",
                       "Host bitabular.database.windows.net.", "db", 220)),
    ("lhf_codereid_cdrid_mscrm", ("crm_cdrid", "Dynamics CRM · CodereID",
                                  "CRM CodereID", FED, "Codere Azure.", "db", 230)),
    ("lhf_caba_mscrm", ("crm_caba", "Dynamics CRM · CABA", "CRM CABA", FED,
                        "Codere Azure.", "db", 231)),
    ("lhf_codereid_playtechmx", ("crm_pmx", "Dynamics CRM · Playtech MX",
                                 "CRM Playtech MX", FED, "Codere Azure.", "db", 232)),
    ("lhf_codereid_aux_cdrid", ("crm_aux", "Dynamics CRM · CodereID aux",
                                "CRM CodereID aux", FED, "Codere Azure.", "db", 233)),
    ("lhf_codereid_monitoring", ("crm_monitoring", "Dynamics CRM · monitorizacion",
                                 "CRM monitoring", FED, "Codere Azure.", "db", 234)),
    ("lhf_caba_monitoring", ("caba_monitoring", "CABA · monitorizacion",
                             "CABA monitoring", FED, "Codere Azure.", "db", 235)),
    ("lhf_gametransactions", ("casino_tx", "Casino · Game Transactions", "Casino Tx",
                              FED, "Codere Azure.", "db", 240)),
    ("lhf_cdrsbg_promoscdr", ("casino_promos", "Casino · Promos / Reports",
                              "Casino Promos", FED, "Codere Azure.", "db", 241)),
    ("lhf_coazdwh", ("dwh_pan", "DWH Panama", "DWH Panama", FED,
                     "Data mart de retail Panama.", "db", 250)),
)


def lhf_system(table):
    cat = table.split(".", 1)[0].lower()
    for pfx, args in LHF_MAP:
        if cat.startswith(pfx):
            sid = add_system(*args)
            SYSTEMS[sid]["remote"].add(table)
            return sid
    sid = add_system("federado_sin_clasificar", "Federacion sin clasificar",
                     "Federado ?", "Lakehouse Federation",
                     "Catalogo lhf_* que no corresponde a ningun sistema conocido.",
                     "unknown", 900)
    SYSTEMS[sid]["remote"].add(table)
    return sid


PAIS = {"arg": "Argentina", "pan": "Panama", "uru": "Uruguay", "ury": "Uruguay",
        "esp": "Espana", "ita": "Italia", "mex": "Mexico", "col": "Colombia"}


def volume_system(path):
    """path = <volumen>/<resto> ya sin prefijo de entorno."""
    p = path.lower()
    m = re.match(r"landing_area/([a-z]+)/retail_data", p)
    if m:
        c = m.group(1)
        sid = add_system(f"files_retail_{c}",
                         f"Ficheros retail_data · {PAIS.get(c, c.upper())}",
                         f"Ficheros {c.upper()}", "CSV en Volume de Unity Catalog",
                         f"Maestros y contadores de salas depositados en "
                         f"/Volumes/landing_area/{c}/retail_data.", "file", 400)
    elif p.startswith("landing_area/esp/icx_system"):
        sid = add_system("files_icx_esp", "Ficheros ICX · contadores de maquinas ESP",
                         "Ficheros ICX", "Ficheros en Volume de Unity Catalog",
                         "Contadores incrementales del sistema ICX "
                         "(/Volumes/landing_area/esp/icx_system).", "file", 410)
    elif p.startswith("landing_area/traders"):
        sid = add_system("files_traders", "Ficheros de Traders · PowerApps",
                         "Ficheros Traders", "CSV en Volume de Unity Catalog",
                         "Ficheros publicados por los traders.", "file", 420)
    elif p.startswith("landing_area"):
        sid = add_system("files_landing", "Ficheros de aterrizaje · landing_area",
                         "Ficheros landing", "Ficheros en Volume de Unity Catalog",
                         "Volumen de aterrizaje de ficheros externos.", "file", 430)
    else:
        sid = add_system("files_sin_clasificar", "Ficheros sin clasificar",
                         "Ficheros ?", "Ficheros en Volume",
                         "Volumen que no corresponde a ninguna zona conocida.",
                         "unknown", 901)
    SYSTEMS[sid]["remote"].add(path)
    return sid


def connection_system(kind, key):
    """Origen declarado en el JSON 'source' de un workflow (no catalogo)."""
    k = (key or "").lower()
    if "informix" in (kind or "") or "informix" in k:
        return add_system("ibm_informix_siccod", "IBM Informix · SICCOD (ESP)",
                          "IBM SICCOD", "Informix (JDBC)",
                          "Sistema de gestion de maquinas y salas de Espana. "
                          f"Secreto {key}.", "db", 60)
    if SECRET_BGT.search(k):
        m = SECRET_BGT.search(k)
        return bgt_system(m.group(1), m.group(2))
    return add_system(f"conn_{re.sub(r'[^a-z0-9]+', '_', k or kind or 'x')}",
                      f"Conexion {kind} {key}", f"{kind}", f"{kind}",
                      "Origen declarado en el workflow sin clasificar.", "unknown", 902)


def api_system(endpoint):
    sid = add_system("genbet_api", "GenBet · API de feeds", "GenBet API",
                     "API HTTP (REST, paginada)",
                     "Feeds de apuestas, bonos y clientes de GenBet/Playtech.",
                     "api", 310)
    if endpoint:
        SYSTEMS[sid]["remote"].add(endpoint)
    return sid


# ------------------------------------------- framework dbx_library -> texto
CTX_ATTR = {
    "target_catalog_name": "base_target_catalog_name",
    "base_target_catalog_name": "base_target_catalog_name",
    "target_schema_name": "target_schema_name",
    "target_table_name": "target_table_name",
}
CTX = r"(?:ctx_context\.get\(\)|context|ctx)(?:\.task|\.job)?\."


def normalize_framework(src):
    """Reescribe get_catalog_name(...) y context.* como texto resoluble."""
    # {get_catalog_name('bronze_x', env)} dentro de un f-string
    src = re.sub(
        r"\{\s*get_catalog_name\(\s*(?:base_catalog\s*=\s*)?([\"'])(\w+)\1[^)]*\)\s*\}",
        lambda m: m.group(2), src)
    src = re.sub(
        r"\{\s*get_catalog_name\(\s*(?:base_catalog\s*=\s*)?([A-Za-z_]\w*)[^)]*\)\s*\}",
        lambda m: "{" + m.group(1) + "}", src)
    # X = get_catalog_name(...)  ->  X = "bronze_x" / X = f"{BASE}"
    src = re.sub(
        r"get_catalog_name\(\s*(?:base_catalog\s*=\s*)?([\"'])(\w+)\1[^)]*\)",
        lambda m: f'"{m.group(2)}"', src)
    src = re.sub(
        r"get_catalog_name\(\s*(?:base_catalog\s*=\s*)?([A-Za-z_]\w*)[^)]*\)",
        lambda m: 'f"{' + m.group(1) + '}"', src)
    # context.env_short: prefijo de entorno -> se fija a dv_ y se normaliza
    src = re.sub(r"\{\s*" + CTX + r"env_short\s*\}", "dv", src)
    # {context.target_catalog_name} y context.target_catalog_name sueltos
    for attr, par in CTX_ATTR.items():
        src = re.sub(r"\{\s*" + CTX + attr + r"\s*\}", "{" + par + "}", src)
        src = re.sub(CTX + attr + r"\b", f'f"{{{par}}}"', src)
    return src


# --------------------------------------------------------- analisis de codigo
ASSIGN_ANY = re.compile(
    r"""^[ \t]*([A-Za-z_]\w*)[ \t]*(?::[ \t]*str[ \t]*)?=[ \t]*(f?)(["'])(.*?)\3[ \t]*(?:#.*)?$""",
    re.M)
FQN = re.compile(
    r"(?<![\w.])(?:(?:dv|qa|pr)_)?((?:bronze|silver|gold|stnd|enrch|pre_enrch|landing|lhf|raw)"
    r"_[a-z0-9_]+|common)`?\.`?([a-z0-9_]+)`?\.`?([a-z0-9_{}]+)", re.I)
SQL_WRITE = re.compile(
    r"(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?|"
    r"MERGE\s+INTO\s+|INSERT\s+(?:INTO|OVERWRITE)\s+(?:TABLE\s+)?)"
    r"`?([A-Za-z_{][\w.{}`]*)", re.I)
WIDGET_GET = re.compile(
    r"""^[ \t]*(\w+)\s*=\s*dbutils\.widgets\.get\(\s*["'](\w+)["']""", re.M)
VOLUME = re.compile(r"/Volumes/(?:\{[^}]*\})?([A-Za-z0-9_]+)/([A-Za-z0-9_/.\-]+)")

DEST_VAR = re.compile(r"(DST|DEST|TARGET|OUTPUT).*(FULL|TABLE_NAME)|^(DST|DEST|TARGET)_FULL")
DICT_NAME_DEST = re.compile(
    r"""(?:DST|DEST|TARGET)_TABLE\s*=\s*\w+(?:\.get\([^)]*\))?\[["']name["']\]""")
WRITERS = ("overwrite_table", "upsert_to_table", "overwrite_where_table",
           "ensure_table", "write_delta_table", "create_or_replace_table")


def call_args(src, start):
    """Texto entre el '(' en src[start-1] y su ')' de cierre."""
    depth, i = 1, start
    while i < len(src) and depth:
        c = src[i]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        i += 1
    return src[start:i - 1]


def split_args(a):
    out, depth, cur, q = [], 0, "", None
    for c in a:
        if q:
            cur += c
            if c == q:
                q = None
            continue
        if c in "\"'":
            q = c
        elif c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
        if c == "," and depth == 0:
            out.append(cur.strip())
            cur = ""
        else:
            cur += c
    if cur.strip():
        out.append(cur.strip())
    return out


def value_of(expr, resolved, env):
    """Valor de una expresion simple: literal, f-string o variable."""
    e = expr.strip()
    m = re.fullmatch(r"""[fF]?(["'])(.*)\1""", e, re.S)
    if m:
        return resolve(m.group(2), {**env, **resolved})
    if re.fullmatch(r"[A-Za-z_]\w*", e):
        return resolved.get(e)
    return None


def build_env(src, params):
    env, notes = {}, []
    for m in ASSIGN_ANY.finditer(src):
        env.setdefault(m.group(1), m.group(4))
    for m in WIDGET_GET.finditer(src):
        var, w = m.group(1), m.group(2)
        if w in params:
            env[var] = params[w]
        elif w.lower() not in ("env", "environment"):
            env.setdefault(var, "{" + w.lower() + "}")
            notes.append(f"widget sin valor en ningun workflow: {w}")
    for m in re.finditer(r"^[ \t]*([A-Za-z_]\w*)\s*=\s*([A-Za-z_]\w*)[ \t]*(?:#.*)?$",
                         src, re.M):
        if m.group(2) in env:
            env.setdefault(m.group(1), env[m.group(2)])
    # X = DICT[VAR] con DICT literal de una sola entrada: solo hay un valor posible
    for m in re.finditer(r"^[ \t]*([A-Za-z_]\w*)\s*=\s*\{([^{}]*)\}", src, re.M):
        vals = re.findall(r"""["'][^"']*["']\s*:\s*["']([^"']*)["']""", m.group(2))
        if len(vals) == 1:
            for mm in re.finditer(r"^[ \t]*([A-Za-z_]\w*)\s*=\s*" + m.group(1)
                                  + r"\[[^\]]+\][ \t]*$", src, re.M):
                env.setdefault(mm.group(1), vals[0])
                notes.append(f"{mm.group(1)} resuelto por el diccionario de una sola "
                             f"entrada {m.group(1)}")
    for m in re.finditer(r"^[ \t]*([A-Za-z_]\w*)\s*=\s*([A-Za-z_]\w*)[ \t]*(?:#.*)?$",
                         src, re.M):
        if m.group(2) in env:
            env.setdefault(m.group(1), env[m.group(2)])
    for k in ("base_target_catalog_name", "target_schema_name", "target_table_name"):
        if k in params:
            env[k] = params[k]
    return env, notes


def find_dests(src, env, resolved, notes):
    dests = []

    # a) writers del framework con catalog_name/schema_name/table_name
    for m in re.finditer(r"\b(" + "|".join(WRITERS) + r")\(", src):
        args = split_args(call_args(src, m.end()))
        kw = {}
        pos = []
        for a in args:
            mm = re.match(r"([A-Za-z_]\w*)\s*=(?!=)\s*(.*)", a, re.S)
            if mm:
                kw[mm.group(1)] = mm.group(2)
            else:
                pos.append(a)
        cand = None
        if {"catalog_name", "schema_name", "table_name"} <= set(kw):
            parts = [value_of(kw[k], resolved, env)
                     for k in ("catalog_name", "schema_name", "table_name")]
            cand = ".".join(p or "?" for p in parts)
        elif "target_table" in kw:
            cand = value_of(kw["target_table"], resolved, env)
        elif m.group(1) == "write_delta_table" and len(pos) >= 2:
            cand = value_of(pos[1], resolved, env)
        else:
            # posicionales: (spark, df, catalogo, esquema, tabla, ...)
            resto = list(pos)
            while resto and re.fullmatch(r"spark|df\w*|\w*_df", resto[0]):
                resto.pop(0)
            if len(resto) >= 3:
                parts = [value_of(x, resolved, env) for x in resto[:3]]
                cand = ".".join(p or "?" for p in parts)
        if cand and is_table(cand):
            dests.append(canon(cand))
        elif cand:
            notes.append(f"destino sin cerrar en {m.group(1)}: {cand}")

    # b) escrituras explicitas
    for pat in (r"saveAsTable\(\s*([^)]*)\)",
                r"DeltaTable\.forName\(\s*spark\s*,\s*([^)]*)\)",
                r"merge_data[\w]*\(\s*spark\s*,\s*([A-Za-z_]\w*)",
                r"forName\(\s*spark\s*,\s*([A-Za-z_]\w*)"):
        for m in re.finditer(pat, src):
            v = value_of(m.group(1), resolved, env) or resolve(m.group(1), env)
            if v and is_table(v):
                dests.append(canon(v))

    # c) variables de destino compuestas (patron de core.rep_bgt / master_data)
    if not dests:
        for k, v in resolved.items():
            if DEST_VAR.search(k) and is_table(v):
                dests.append(canon(v))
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
            names = sorted(set(re.findall(r'"name"\s*:\s*"([a-z0-9_]+)"', src)))
            for n in names:
                if is_table(f"{cat}.{sch}.{n}"):
                    dests.append(canon(f"{cat}.{sch}.{n}"))
            if names:
                notes.append("destino resuelto por el diccionario de nombres: "
                             + ", ".join(names))
        elif cand:
            notes.append(f"destino sin cerrar: {cand}")

    if not dests:
        mm = re.search(r"create_table_uc[\w]*\(\s*spark\s*,\s*(\w+)\s*,\s*(\w+)\s*,\s*(\w+)",
                       src)
        if mm:
            cand = ".".join(resolved.get(g, "") for g in mm.groups())
            if is_table(cand):
                dests.append(canon(cand))

    # d) SQL: CREATE TABLE/VIEW, MERGE INTO, INSERT INTO/OVERWRITE
    expanded = PLACE.sub(lambda m: resolved.get(m.group(1), m.group(0)),
                         norm_placeholder(src))
    for m in SQL_WRITE.finditer(expanded):
        v = m.group(1).replace("`", "")
        if is_table(v):
            dests.append(canon(v))

    dests = list(dict.fromkeys(dests))
    tecnicas = [d for d in dests if TECH.search(d)]
    for t in tecnicas:
        notes.append(f"tabla tecnica ignorada (log/auditoria/control): {t}")
    return [d for d in dests if d not in tecnicas]


def find_srcs(src, env, resolved, dests):
    body = re.sub(r"DROP\s+(?:TABLE|VIEW)\s+(?:IF\s+EXISTS\s+)?[A-Za-z_{][\w.{}`]*", "",
                  src, flags=re.I)
    srcs = set()

    # a) read_catalog(spark, CAT, SCH, TBL) / read_catalog(..., catalog_name=...)
    for m in re.finditer(r"\bread_catalog\(", body):
        args = split_args(call_args(body, m.end()))
        kw = {mm.group(1): mm.group(2) for a in args
              for mm in [re.match(r"([A-Za-z_]\w*)\s*=(?!=)\s*(.*)", a, re.S)] if mm}
        pos = [a for a in args if not re.match(r"[A-Za-z_]\w*\s*=(?!=)", a)]
        if {"catalog_name", "schema_name", "table_name"} <= set(kw):
            parts = [kw[k] for k in ("catalog_name", "schema_name", "table_name")]
        else:
            parts = pos[1:4]
        vals = [value_of(p, resolved, env) for p in parts]
        if len(vals) == 3 and all(vals):
            cand = ".".join(vals)
            if is_table(cand):
                srcs.add(canon(cand))

    # b) spark.table(X) / spark.read.table(X) / variables de tabla usadas
    used = set(re.findall(r"\{([A-Za-z_]\w*)\}", body))
    used |= set(re.findall(r"(?:read\.table|spark\.table|tableExists)\(\s*([A-Za-z_]\w*)\s*\)",
                           body))
    used |= {k for k in resolved if re.match(r"^(SRC|SOURCE|ORIGIN)_", k, re.I)}
    for vn in used:
        if re.match(r"^(DST|DEST|TARGET|OUTPUT)", vn, re.I):
            continue
        v = resolved.get(vn)
        if v and is_table(v):
            srcs.add(canon(v))

    # c) nombres cualificados en el SQL / strings, con variables sustituidas.
    #    Se quitan las declaraciones: una constante sin usar no es un origen.
    body_nodecl = ASSIGN_ANY.sub("", body)
    expanded = PLACE.sub(lambda m: resolved.get(m.group(1), m.group(0)),
                         norm_placeholder(body_nodecl))
    for m in FQN.finditer(expanded):
        t = m.group(0).replace("`", "")
        if is_table(t):
            srcs.add(canon(t))

    srcs -= set(dests)
    return {s for s in srcs if not TECH.search(s)}


def source_json(params):
    """Origen del JSON 'source' de un workflow: ('table', t) | ('sys', sid) | None."""
    raw = params.get("source")
    if not raw or not isinstance(raw, str) or not raw.strip().startswith("{"):
        return None, None
    try:
        s = json.loads(raw)
    except Exception:
        return None, "source no es JSON"
    if isinstance(s.get("source"), dict):
        s = s["source"]
    kind = s.get("type")
    if kind == "catalog":
        cand = canon("{}.{}.{}".format(s.get("base_catalog_name", ""),
                                       s.get("schema_name", ""),
                                       s.get("table_name", "")))
        if cand.startswith("lhf_"):
            return ("sys", lhf_system(cand)), None
        if is_table(cand):
            return ("table", cand), None
        return None, f"origen de catalogo no valido: {cand}"
    if kind:
        sid = connection_system(kind, s.get("connection_key"))
        q = s.get("qualified_table") or ("pushdown_query" if s.get("pushdown_query")
                                         else None)
        if q:
            SYSTEMS[sid]["remote"].add(str(q).lower())
        return ("sys", sid), None
    return None, "source sin tipo"


def find_origins(src, resolved, params):
    out = set()
    for m in SECRET_BGT.finditer(src):
        sid = bgt_system(m.group(1), m.group(2))
        sch = resolved.get("SRC_SCHEMA") or resolved.get("SOURCE_SCHEMA")
        tbl = resolved.get("SRC_TABLE") or resolved.get("SOURCE_TABLE")
        if sch and tbl and "{" not in f"{sch}{tbl}":
            SYSTEMS[sid]["remote"].add(f"{sch}.{tbl}")
        out.add(sid)
    if "genbet-url" in src or re.search(r"API_ENDPOINT\s*=", src):
        m = re.search(r"""API_ENDPOINT\s*=\s*["']([^"']+)["']""", src)
        out.add(api_system(m.group(1) if m else None))
    for m in VOLUME.finditer(src):
        vol = ENVPFX.sub("", m.group(1))
        path = f"{vol}/{m.group(2)}".rstrip("/")
        if "logs" in path or vol in ("resources",) or path.endswith((".yml", ".yaml")):
            continue
        path = re.sub(r"/(procesado|processed|error)(/.*)?$", "", path)
        out.add(volume_system(path))
    return out


def is_federated(t):
    return strip_env(t).startswith("lhf_")


def analyze(src, params):
    notes = []
    src = normalize_framework(src)
    env, wnotes = build_env(src, params)
    notes += wnotes
    resolved = {k: resolve(v, env) for k, v in env.items()}

    dests = find_dests(src, env, resolved, notes)
    srcs = find_srcs(src, env, resolved, dests)
    del_sistema = find_origins(src, resolved, params)

    # el notebook lee el 'source' del workflow (framework generico)
    if re.search(r"\.source\.read\(", src):
        org, err = source_json(params)
        if org and org[0] == "table":
            srcs.add(org[1])
        elif org:
            del_sistema.add(org[1])
        elif err:
            notes.append(err)

    if not dests:
        notes.append("SIN DESTINO resuelto")

    per_dest, per_org = {}, {}
    for d in dests:
        propias = srcs - {d}
        per_dest[d] = sorted(t for t in propias if not is_federated(t))
        per_org[d] = set(del_sistema) | {lhf_system(t) for t in propias
                                         if is_federated(t)}
    return dests, per_dest, per_org, notes


# ---------------------------------------------------------- workflows (.yml)
INPUT = re.compile(r"\{\{\s*input(?:\.(\w+))?\s*\}\}")


def sub_input(v, val):
    def rep(m):
        if m.group(1) is None:
            return val if isinstance(val, str) else json.dumps(val)
        if isinstance(val, dict) and m.group(1) in val:
            return str(val[m.group(1)])
        return m.group(0)
    return INPUT.sub(rep, v)


def yml_tasks(path):
    """(notebook_path, parametros) por tarea notebook de un .yml."""
    try:
        doc = yaml.safe_load(open(path, encoding="utf-8"))
    except Exception as e:
        return [], [f"{path}: yaml ilegible ({e})"]
    if not isinstance(doc, dict):
        return [], []
    out, diag = [], []

    def base_of(nb):
        return {k: v for k, v in (nb.get("base_parameters") or {}).items()
                if isinstance(v, str)}

    def walk_task(task, job_params):
        if not isinstance(task, dict):
            return
        nb = task.get("notebook_task")
        if isinstance(nb, dict) and nb.get("notebook_path"):
            params = dict(job_params)
            params.update(base_of(nb))
            out.append((nb["notebook_path"], params))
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
                base = base_of(nb2)
                for val in (inputs or [None]):
                    p = dict(job_params)
                    for k, v in base.items():
                        p[k] = sub_input(v, val) if val is not None else v
                    if nb2.get("notebook_path"):
                        out.append((nb2["notebook_path"], p))

    jobs = (doc.get("resources") or {}).get("jobs") or {}
    for _k, job in jobs.items():
        if not isinstance(job, dict):
            continue
        job_params = {}
        for p in (job.get("parameters") or []):
            if isinstance(p, dict) and isinstance(p.get("name"), str) \
                    and isinstance(p.get("default"), str):
                job_params[p["name"]] = p["default"]
        for t in (job.get("tasks") or []):
            walk_task(t, job_params)
    return out, diag


def workflow_vars():
    """notebook_base_xxx -> (repo, subruta) desde core.workflows/files/databricks.yml."""
    out = {}
    try:
        doc = yaml.safe_load(open(WF_VARS, encoding="utf-8")) or {}
    except Exception:
        return out
    blocks = [doc.get("variables") or {}]
    for t in (doc.get("targets") or {}).values():
        if isinstance(t, dict):
            blocks.append(t.get("variables") or {})
    for blk in blocks:
        for name, v in blk.items():
            d = v.get("default") if isinstance(v, dict) else v
            if isinstance(d, str):
                m = re.search(r"/Projects/([^/]+)/?(.*)$", d)
                if m and name not in out:
                    out[name] = (m.group(1), m.group(2).strip("/"))
    return out


def nb_key(notebook_path):
    p = notebook_path.replace("\\", "/")
    p = re.sub(r"^\$\{[^}]*\}/?", "", p)
    p = re.sub(r"^/Workspace/Users/[^/]+/", "", p)
    p = re.sub(r"^/Workspace/[^/]+/Projects/", "", p)
    return p.strip("/").lower()


def nb_repo(notebook_path, wvars):
    m = re.match(r"^\$\{var\.(\w+)\}/?(.*)$", notebook_path)
    if m and m.group(1) in wvars:
        repo, sub = wvars[m.group(1)]
        return repo, "/".join(x for x in (repo, sub, m.group(2)) if x).lower()
    m = re.search(r"/Projects/([^/]+)/(.*)$", notebook_path)
    if m:
        return m.group(1), f"{m.group(1)}/{m.group(2)}".lower()
    return None, None


# ------------------------------------------------------------------ recorrido
def main():
    if not os.path.isdir(ROOT):
        sys.exit(f"No encuentro el arbol de codigo: {ROOT}")

    files, ymls = [], []
    for dirpath, _dirs, fns in os.walk(ROOT):
        rel_dir = ("/" + os.path.relpath(dirpath, ROOT).replace("\\", "/") + "/").lower()
        if any(sk in rel_dir for sk in SKIP_PARTS):
            continue
        for fn in fns:
            p = os.path.join(dirpath, fn)
            if fn.endswith((".py", ".sql")):
                files.append(p)
            elif fn.endswith((".yml", ".yaml")):
                ymls.append(p)

    rel = lambda p: os.path.relpath(p, ROOT).replace("\\", "/")
    repo_of = lambda r: r.split("/", 1)[0]
    by_key = {}
    for p in files:
        if p.endswith(".py"):
            by_key.setdefault(rel(p)[:-3].lower(), []).append(p)

    wvars = workflow_vars()
    diag = []

    # ---- 1) parametros de workflow por notebook
    params_of = defaultdict(list)
    yml_fw = []                         # (yml, fichero o None, repo, notebook, params)
    fuera_arbol = defaultdict(set)      # repo -> notebooks que no estan en el arbol
    n_tasks = 0
    for y in ymls:
        tasks, d = yml_tasks(y)
        diag += d
        for nb, params in tasks:
            n_tasks += 1
            repo, exact = nb_repo(nb, wvars)
            hits = by_key.get(exact, []) if exact else []
            if not hits:
                key = nb_key(nb)
                hits = [p for k, ps in by_key.items()
                        if (k.endswith("/" + key) or k == key)
                        and (repo is None or k.startswith(repo.lower() + "/"))
                        for p in ps]
            if len(hits) > 1:
                diag.append(f"{rel(y)}: notebook ambiguo {nb} -> "
                            + ", ".join(sorted(rel(h) for h in hits)))
                continue
            f = hits[0] if hits else None
            if f is None:
                fuera_arbol[repo or "?"].add(nb)
            elif params not in params_of[f]:
                params_of[f].append(params)
            if {"base_target_catalog_name", "target_schema_name",
                    "target_table_name"} <= set(params):
                yml_fw.append((rel(y), f, repo or (repo_of(rel(f)) if f else "?"),
                               nb, params))

    # ---- 2) analisis del codigo
    edges = defaultdict(set)
    origins = defaultdict(set)
    scripts = defaultdict(set)
    producer_repos = defaultdict(set)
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
            dests, per_dest, per_org, notes = analyze(src, params)
            file_dests |= set(dests)
            file_notes |= set(notes)
            for d in dests:
                if is_federated(d):
                    file_notes.add(f"escritura sobre una vista federada: {d}")
                    continue
                edges[d] |= set(per_dest.get(d, ()))
                origins[d] |= per_org.get(d, set())
                scripts[d].add(rel(p))
                producer_repos[d].add(repo_of(rel(p)))
        if not file_dests:
            sin_destino.append(rel(p))
        notes = {n for n in file_notes if n != "SIN DESTINO resuelto" or not file_dests}
        if notes:
            diag.append(f"{rel(p)}: " + " ; ".join(sorted(notes)))

    # ---- 3) destinos y origenes declarados en los workflows del framework
    n_yml, n_yml_fuera = 0, 0
    for y, f, repo, nb, params in yml_fw:
        dest = canon("{}.{}.{}".format(params["base_target_catalog_name"],
                                       params["target_schema_name"],
                                       params["target_table_name"]))
        if not is_table(dest) or "{{" in dest:
            diag.append(f"{y}: destino de workflow no valido: {dest}")
            continue
        if TECH.search(dest):
            continue
        n_yml += 1
        producer_repos[dest].add(repo)
        if f:
            scripts[dest].add(rel(f))
        else:
            n_yml_fuera += 1
            scripts[dest].add(f"{y} -> {nb} (notebook fuera del arbol)")
        org, err = source_json(params)
        if org and org[0] == "table":
            edges[dest].add(org[1])
        elif org:
            origins[dest].add(org[1])
        elif err:
            diag.append(f"{y}: {err} para {dest}")
        if params.get("connection_string_secret_key"):
            m = SECRET_BGT.search(params["connection_string_secret_key"])
            if m:
                sid = bgt_system(m.group(1), m.group(2))
                if params.get("qualified_table"):
                    SYSTEMS[sid]["remote"].add(params["qualified_table"].lower())
                origins[dest].add(sid)
            else:
                diag.append(f"{y}: secreto de conexion no reconocido para {dest}")
        edges.setdefault(dest, set())

    # ---- 4) puentear las tablas de scratch (etl.aux_*)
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

    aux = {t for t in set(edges) | {s for v in edges.values() for s in v} if AUX.match(t)}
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

    for t in VERIFICADAS_INEXISTENTES:
        edges.pop(t, None)
        origins.pop(t, None)
        scripts.pop(t, None)
        for d in edges:
            edges[d].discard(t)

    # ---- 5) recorte al linaje de retail
    nodes = set(edges) | {s for v in edges.values() for s in v} | set(origins)
    children = defaultdict(set)
    for d, ss in edges.items():
        for s in ss:
            children[s].add(d)

    seeds = {n for n in nodes if producer_repos.get(n, set()) & set(RETAIL_REPOS)}
    if not seeds:
        sys.exit("No se ha encontrado ninguna tabla producida por un repositorio retail")

    def closure(start, adj):
        seen, q = set(), deque(start)
        while q:
            n = q.popleft()
            for m in adj.get(n, ()):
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
            "repos_productores": " | ".join(sorted(producer_repos.get(n, ()))),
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
    sin_productor = sorted(n for n in scope if not scripts.get(n) and not origins.get(n))
    sin_origen_wf = sorted(n for n in scope if scripts.get(n) and not edges.get(n)
                           and not origins.get(n))
    sin_capa = sorted(n for n in scope if layer_of(n) is None)
    legados = sorted(n for n in scope if layer_of(n, legacy=False) is None and layer_of(n))
    capas = defaultdict(int)
    for n in scope:
        capas[layer_of(n) or "(sin capa)"] += 1
    n_aristas = sum(len(edges.get(n, set()) & scope) for n in scope)
    retail_files = [p for p in sin_destino if repo_of(p) in RETAIL_REPOS]

    with open(OUT_DIAG, "w", encoding="utf-8") as f:
        W = lambda s="": f.write(s + "\n")
        W("INFORME DE EXTRACCION - linaje de RETAIL")
        W("=" * 62)
        W(f"Arbol analizado               : {ROOT}")
        W(f"Ficheros .py/.sql leidos      : {nfiles}")
        W(f"Workflows .yml leidos         : {len(ymls)}")
        W(f"Tareas notebook en workflows  : {n_tasks}")
        W(f"Destinos declarados por .yml  : {n_yml} "
          f"({n_yml_fuera} con el notebook fuera del arbol)")
        W(f"Tablas destino en el repo     : {len(edges)}")
        W(f"Nodos del grafo completo      : {len(nodes)}")
        W()
        W("Criterio de recorte: tablas escritas por un repositorio retail")
        for r, d in RETAIL_REPOS.items():
            n = sum(1 for s in seeds if r in producer_repos.get(s, ()))
            W(f"  {r:<26} {n:>4} semillas   {d}")
        W()
        W(f"Semillas                      : {len(seeds)}")
        W(f"Nodos en el recorte de retail : {len(scope)}")
        W(f"Aristas en el recorte         : {n_aristas}")
        for k in ("BRONZE", "SILVER", "SILVER STAGING", "GOLD", "(sin capa)"):
            if capas.get(k):
                W(f"  - {k:<16}: {capas[k]}")
        W(f"Sistemas origen               : {len(usados)}")
        W()
        W("== Tablas excluidas: verificadas a mano como inexistentes en Unity Catalog ==")
        for t, motivo in sorted(VERIFICADAS_INEXISTENTES.items()):
            W(f"  {t}\n    {motivo}")
        W()
        W("== Tablas del recorte SIN PRODUCTOR ni sistema origen ==")
        W("   (las lee alguien pero ningun script ni workflow del arbol las escribe)")
        for n in sin_productor:
            W(f"  {n}")
        W()
        W("== Tablas con productor pero SIN ORIGEN declarado ==")
        W("   (el workflow las escribe pero ni el codigo ni el .yml dicen de donde leen;")
        W("    tipicamente el notebook esta en un repositorio que no esta en el arbol)")
        for n in sin_origen_wf:
            W(f"  {n}   <- {' | '.join(sorted(scripts[n]))}")
        W()
        W("== Notebooks referenciados por workflows que NO estan en el arbol ==")
        for r in sorted(fuera_arbol):
            if r in RETAIL_REPOS:
                W(f"  [{r}] {len(fuera_arbol[r])} notebooks")
                for nb in sorted(fuera_arbol[r]):
                    W(f"      {nb}")
        otros = sum(len(v) for r, v in fuera_arbol.items() if r not in RETAIL_REPOS)
        W(f"  (+ {otros} notebooks de repositorios no retail)")
        W()
        W("== Tablas del recorte con catalogo fuera del modelo de 5 capas ==")
        for n in sin_capa:
            W(f"  {n}")
        W()
        W("== Tablas en catalogo del modelo anterior (capa inferida) ==")
        for n in legados:
            W(f"  {n}   [{layer_of(n)}]")
        W()
        W("== Scripts RETAIL sin destino resuelto ==")
        for p in retail_files:
            W(f"  {p}")
        W()
        W(f"== Scripts no retail sin destino resuelto: {len(sin_destino) - len(retail_files)} ==")
        W()
        W("== Incidencias por fichero (repositorios retail primero) ==")
        for d in sorted(diag, key=lambda s: (repo_of(s) not in RETAIL_REPOS, s)):
            W(f"  {d}")

    print(f"Ficheros analizados    : {nfiles}")
    print(f"Destinos por workflow  : {n_yml} ({n_yml_fuera} con notebook fuera del arbol)")
    print(f"Semillas retail        : {len(seeds)}")
    print(f"Nodos en el recorte    : {len(scope)}")
    print(f"Aristas en el recorte  : {n_aristas}")
    for k in ("BRONZE", "SILVER", "SILVER STAGING", "GOLD", "(sin capa)"):
        if capas.get(k):
            print(f"  - {k:<16}: {capas[k]}")
    print(f"Sistemas origen        : {len(usados)}")
    print(f"Sin productor          : {len(sin_productor)}")
    print(f"Con productor sin origen: {len(sin_origen_wf)}")
    print(f"Sin capa asignada      : {len(sin_capa)}")
    print(f"Scripts retail sin dest: {len(retail_files)}")
    print()
    print(f"CSV        : {OUT_CSV}")
    print(f"Sistemas   : {OUT_SYS}")
    print(f"Diagnostico: {OUT_DIAG}")


if __name__ == "__main__":
    main()
