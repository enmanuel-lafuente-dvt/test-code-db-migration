"""
Diagrama Cytoscape v3: linaje Online en 5 columnas
    ORIGEN | BRONZE | SILVER | SILVER STAGING | GOLD

- Silver es una sola columna (BGT, Playtech, Dynamics, Casino...) aunque la familia
  se distingue por el color del borde.
- La columna ORIGEN contiene el sistema externo del que sale cada dato (BD SQL Server,
  API, archivos...). Las tablas federadas lhf_* se pliegan en su sistema y la tabla
  remota se conserva como dato del nodo que la lee.
- Fuentes: docs/linaje_online_v2.csv (aristas publicadas), la extraccion congelada
  (padres de los bronze) y docs/data_origins.csv + el codigo para el sistema/motor.
"""
import csv, re, json, os
from collections import defaultdict

DOCS = r"C:\Users\miguel.traspuesto_ev\Documents\workspace\codere\propuesta\docs"
SCR = os.path.dirname(os.path.abspath(__file__))
V2 = os.path.join(DOCS, "linaje_online_v2.csv")
EXT = os.path.join(SCR, "linaje_extraido_expandido.csv")
BGT_REMOTE = os.path.join(SCR, "bgt_remote.json")
OUT = os.path.join(SCR, "linaje_v3.html")

# ------------------------------------------------------------------ carga
v2_rows = list(csv.DictReader(open(V2, encoding="utf-8")))
ext_rows = list(csv.DictReader(open(EXT, encoding="utf-8")))
assert len(ext_rows) == 1381, f"la extraccion expandida por licencia deberia tener 1381 filas ({len(ext_rows)})"
bgt_remote = json.load(open(BGT_REMOTE, encoding="utf-8"))

def split(s):
    return [x.strip() for x in s.split(" | ") if x.strip()]

ext_dests = set()
ext_srcs = defaultdict(set)
for r in ext_rows:
    d = r["tabla_destino"].strip()
    ext_dests.add(d)
    ext_srcs[d] |= set(split(r["tablas_origen"]))

PH = re.compile(r"\{[^}]*\}")
def _pat(s):
    if not PH.search(s):
        return None
    esc = re.escape(s).replace(r"\{", "{").replace(r"\}", "}")
    return re.compile("^" + PH.sub(r"[a-z0-9_]+", esc) + "$")
_DP = [(d, _pat(d)) for d in ext_dests]
_DP = [(d, p) for d, p in _DP if p]

def has_producer(t):
    if t in ext_dests:
        return True
    if "{license}" in t:                       # caja agrupada: basta con que exista alguna licencia
        return any(has_producer(t.replace("{license}", l)) for l in ("madrid", "valencia", "victoria"))
    p = _pat(t)
    if p and any(p.match(d) for d in ext_dests):
        return True
    return any(pp.match(t) for _d, pp in _DP)

# ------------------------------------------------------------------ sistemas origen
# clase -> (fondo, borde, texto, estilo_borde)
SCLASS = {
    "db":      ("#0c4a6e", "#38bdf8", "#e0f2fe", "solid"),
    "api":     ("#14532d", "#4ade80", "#dcfce7", "solid"),
    "file":    ("#713f12", "#facc15", "#fef9c3", "solid"),
    "unknown": ("#3f0d0d", "#f87171", "#fee2e2", "dashed"),
    "static":  ("#1f2937", "#9ca3af", "#e5e7eb", "solid"),
}
SYSTEMS = {}   # id -> dict(label, short, engine, detail, cls, order)

def add_system(sid, label, short, engine, detail, cls, order):
    if sid not in SYSTEMS:
        SYSTEMS[sid] = dict(label=label, short=short, engine=engine, detail=detail,
                            cls=cls, order=order)
    return sid

SERVICE = {"bettingservice": "BettingService", "bonusservice": "BonusService",
           "generalservice": "GeneralService", "paymentservice": "PaymentService",
           "userservice": "UserService"}
LIC_ORDER = {"madrid": 0, "valencia": 1, "victoria": 2, "viena": 3}
SVC_ORDER = {k: i for i, k in enumerate(SERVICE)}

def bgt_system(lic, svc):
    lic_t = lic.capitalize()
    svc_t = SERVICE.get(svc, svc)
    return add_system(
        f"bgt_{lic}_{svc}", f"BGT {lic_t} \u00b7 BD {svc_t}", f"BGT {lic_t}",
        "SQL Server (JDBC)", "On-premise de Codere. Una BD por servicio.",
        "db", 100 + LIC_ORDER.get(lic, 9) * 10 + SVC_ORDER.get(svc, 9))

def lhf_system(fq):
    """Sistema al que pertenece una tabla federada lhf_*, segun docs/data_origins.csv."""
    cat, sch = (fq.split(".") + ["", ""])[:2]
    c = cat.lower()
    if c.startswith("lhf_codereid_cdrid_mscrm"):
        return add_system("crm_cdrid", "Dynamics CRM \u00b7 CodereID", "CRM CodereID",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_codereid_cdrid_mscrm.", "db", 200)
    if c.startswith("lhf_caba_mscrm"):
        return add_system("crm_caba", "Dynamics CRM \u00b7 CABA", "CRM CABA",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_caba_mscrm.", "db", 201)
    if c.startswith("lhf_codereid_playtechmx"):
        return add_system("crm_pmx", "Dynamics CRM \u00b7 Playtech MX", "CRM Playtech MX",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_codereid_playtechmx.", "db", 202)
    if c.startswith("lhf_codereid_aux_cdrid"):
        return add_system("crm_aux", "Dynamics CRM \u00b7 CodereID aux", "CRM CodereID aux",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_codereid_aux_cdrid.", "db", 203)
    if c.startswith("lhf_gametransactions"):
        return add_system("casino_tx", "Casino \u00b7 Game Transactions", "Casino Tx",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_gametransactions.", "db", 210)
    if c.startswith("lhf_cdrsbg_promoscdr"):
        return add_system("casino_promos", "Casino \u00b7 Promos / Reports", "Casino Promos",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_cdrsbg_promoscdr.", "db", 211)
    if c.startswith("lhf_bitabular"):
        return add_system("bi_tabular", "Codere BI Tabular (Azure SQL DB)", "BI Tabular",
                          "Azure SQL DB (LHF)",
                          "Host bitabular.database.windows.net. Atajo del reporting SSIS/SSRS legado; "
                          "backfill one-time en retirada.", "db", 220)
    if c.startswith("lhf_esazstgaadd"):
        return add_system("viena_hist", "Viena \u00b7 mapeos historicos", "Viena",
                          "SQL Server (LHF)", "Codere Azure. Catalogo lhf_esazstgaadd_coderepbs_stg.", "db", 221)
    if c.startswith("lhf_playtechcodereonlinemx_stg"):
        if "genbet" in sch.lower():
            return add_system("pt_genbet_stg", "Playtech GenBet \u00b7 staging", "Playtech GenBet",
                              "Motor sin confirmar",
                              "lhf_playtechcodereonlinemx_stg.genbet_stg. Ausente del listado de "
                              "SHOW CONNECTIONS (oct-2026).", "unknown", 300)
        return add_system("pt_der_stg", "Playtech DER \u00b7 staging", "Playtech DER",
                          "Motor sin confirmar",
                          "lhf_playtechcodereonlinemx_stg.der_stg. El inventario cita MySQL como "
                          "origen original, pero el codigo actual lee por LHF; ausente de SHOW CONNECTIONS.",
                          "unknown", 301)
    if c.startswith("lhf_playtech"):
        return add_system("pt_lhf", "Playtech \u00b7 catalogo lhf_playtech", "Playtech",
                          "Motor sin confirmar", "No figura en docs/data_origins.csv.", "unknown", 302)
    return add_system(f"lhf_{c}", f"{cat} (no inventariado)", cat, "Motor sin confirmar",
                      "Catalogo federado que no figura en docs/data_origins.csv.", "unknown", 390)

SYS_GENBET_API = lambda: add_system(
    "genbet_api", "Playtech GenBet \u00b7 API REST", "GenBet API", "API HTTP",
    "Proveedor externo. Ingesta por main_api_ingestion.", "api", 310)
SYS_COSMOS = lambda: add_system(
    "synapse_cosmos", "Azure Synapse Serverless \u00b7 Cosmos DB (wallet)", "Cosmos/Synapse",
    "SQL Server (Synapse, JDBC)", "Codere Azure. Funcion synapse.dbo.balances_by_region.", "db", 230)
SYS_CSS = lambda: add_system(
    "crm_css", "Dynamics CRM \u00b7 CSS", "CRM CSS", "No inventariado",
    "silver_dynamics.css.* no tiene productor en el repo ni conexion en data_origins.csv.",
    "unknown", 391)
SYS_STATIC = lambda: add_system(
    "static_code", "Datos fijos en el codigo", "Estatica", "Sin sistema origen",
    "Tabla estatica: los datos estan definidos en el notebook (createDataFrame / VALUES) "
    "y no se leen de ningun sistema.", "static", 500)
SYS_FILES = lambda: add_system(
    "files_traders", "Archivos \u00b7 anotaciones traders GenBet", "Archivos traders",
    "Ficheros (Volume landing_area)", "Excel/CSV depositado en /Volumes/landing_area/traders/.",
    "file", 400)

# ------------------------------------------------------------------ clasificacion
def kind(n):
    if n.startswith("[Volume]"):               return "volume"
    if n.startswith("lhf_"):                   return "lhf"
    if n.startswith("bronze_"):                return "bronze"
    if n.startswith("silver_staging"):         return "staging"
    if n.startswith(("silver_", "stnd_")):     return "silver"
    if n.startswith(("gold_", "enrch_", "pre_enrch_")): return "gold"
    return "other"

# ------------------------------------------------------------------ grafo
# Instancias por licencia: las tablas que generan los notebooks con LICENSE (madrid, valencia,
# victoria) se agrupan en UNA caja "{license}" (x3) cuyo linaje es la union de las tres. En el
# CSV siguen siendo tres filas separadas.
EXP = set(json.load(open(os.path.join(SCR, "expansion_origen.json"), encoding="utf-8")))
LIC_RE = [re.compile(r"(?<![A-Za-z0-9])%s(?![A-Za-z0-9])" % l) for l in ("madrid", "valencia", "victoria")]

def collapse(n):
    if n not in EXP:
        return n
    for rx in LIC_RE:
        n = rx.sub("{license}", n)
    return n

COLLAPSED = {collapse(n) for n in EXP if collapse(n) != n}

universe = set()
edges_v2 = set()
for r in v2_rows:
    d = collapse(r["tabla_destino"].strip())
    universe.add(d)
    for s in split(r["tablas_origen"]):
        s = collapse(s)
        universe.add(s)
        if s != d:
            edges_v2.add((s, d))

edges = set()
remote = defaultdict(set)    # nodo -> tablas remotas que lee directamente
notes = defaultdict(list)    # nodo -> avisos
sys_nodes = set()

def link_sys(sid, node):
    sys_nodes.add(sid)
    edges.add((sid, node))

for s, d in edges_v2:
    ks = kind(s)
    if ks == "lhf":
        link_sys(lhf_system(s), d)
        remote[d].add(s)
    elif ks == "volume":
        link_sys(SYS_FILES(), d)
        remote[d].add(s.replace("[Volume] ", "/Volumes/*_"))
    else:
        edges.add((s, d))

real_nodes = {n for n in universe if kind(n) not in ("lhf", "volume")}

# bronze: su origen real
for b in sorted(n for n in real_nodes if kind(n) == "bronze"):
    cat, sch, tbl = (b.split(".") + ["", "", ""])[:3]
    placed = False
    for s in ext_srcs.get(b, ()):
        if kind(s) == "lhf":
            link_sys(lhf_system(s), b)
            remote[b].add(s)
            placed = True
    m = re.match(r"^bronze_bgt_(\w+)$", cat)
    if m and not placed:
        mm = re.match(r"^(madrid|valencia|victoria|viena)_(\w+)$", sch)
        if mm:
            link_sys(bgt_system(mm.group(1), mm.group(2)), b)
            rm = bgt_remote.get(b)
            remote[b].add((rm or {}).get("remote") or f"dbo.{tbl}")
            placed = True
    if cat == "bronze_playtech" and sch == "genbet_api":
        link_sys(SYS_GENBET_API(), b)
        placed = True
    if cat == "bronze_cosmos":
        link_sys(SYS_COSMOS(), b)
        notes[b].append(
            "Sin productor en el repo. El unico script que carga synapse.dbo.balances_by_region "
            "escribe silver_cosmos.wallet.*, pero Gold lee bronze_cosmos.wallet.* "
            "(posible errata de catalogo).")
        placed = True
    if not placed:
        fb = {"coderemex": "lhf_playtech.coderemx", "der": "lhf_playtechcodereonlinemx_stg.der_stg",
              "genbet": "lhf_playtechcodereonlinemx_stg.genbet_stg"}.get(sch) if cat == "bronze_playtech" else None
        if fb:
            link_sys(lhf_system(fb), b)
        else:
            notes[b].append("Origen no determinado en el codigo.")

# silver_dynamics.css: federado sin productor
for n in real_nodes:
    if n.startswith("silver_dynamics.css."):
        link_sys(SYS_CSS(), n)

# tablas estaticas: el dato esta fijo en el notebook, no hay sistema origen
script_of = {}
for r in v2_rows:
    _d0 = r["tabla_destino"].strip()
    script_of.setdefault(_d0, r["script"].lower())
    script_of.setdefault(collapse(_d0), r["script"].lower())
has_parent = {b for _a, b in edges}
static_nodes = set()
for n in real_nodes:
    if kind(n) in ("silver", "staging", "gold") and n not in has_parent and "/static" in script_of.get(n, ""):
        static_nodes.add(n)
        link_sys(SYS_STATIC(), n)

LICENSES = ("madrid", "valencia", "victoria")
def license_sibling(n):
    """True si n es la instancia de una licencia y existe el productor de otra licencia."""
    for lic in LICENSES:
        if lic in n:
            for other in LICENSES:
                if other != lic and n.replace(lic, other) in ext_dests:
                    return True
    return False

def is_tmp_prefix(n):
    """True si n es solo el prefijo con el que un notebook nombra sus tablas temporales."""
    if "{license}" in n:
        return any(is_tmp_prefix(n.replace("{license}", l)) for l in ("madrid", "valencia", "victoria"))
    return any(d.startswith(n + "_") for d in ext_dests)

# referencias sin productor (el codigo las lee pero nada las escribe)
dangling, inst_nodes, tmp_nodes, nosrc_nodes = set(), set(), set(), set()
for n in real_nodes:
    if kind(n) in ("silver", "staging", "gold", "other") and n not in has_parent \
            and n not in static_nodes and has_producer(n) and not n.startswith("silver_dynamics.css."):
        nosrc_nodes.add(n)
        notes[n].append("Tabla producida por un script, pero el extractor no detecto sus origenes.")
for n in real_nodes:
    if kind(n) in ("silver", "staging", "gold", "other") and not n.startswith("silver_dynamics.css."):
        if n in static_nodes or has_producer(n):
            continue
        if is_tmp_prefix(n):
            tmp_nodes.add(n)
            notes[n].append(
                "No es una tabla: es el prefijo (variable TMP) con el que el notebook nombra sus tablas "
                "temporales. Artefacto conocido del extractor; las tablas reales llevan sufijo.")
        elif license_sibling(n):
            inst_nodes.add(n)
            notes[n].append(
                "Instancia por licencia de un script parametrizado por LICENSE (core.workflows). "
                "El productor existe para otra licencia, pero esta instancia no esta expandida en el linaje.")
        else:
            dangling.add(n)
            notes[n].append("Referencia sin productor: ningun script del repo escribe esta tabla.")

# ------------------------------------------------------------------ columnas y familias
COLS = ["origen", "bronze", "silver", "staging", "gold"]
COLNAME = {"origen": "ORIGEN", "bronze": "BRONZE", "silver": "SILVER",
           "staging": "SILVER STAGING", "gold": "GOLD"}

def col_of(n):
    if n in SYSTEMS_BY_NODE:
        return "origen"
    k = kind(n)
    return {"bronze": "bronze", "silver": "silver", "staging": "staging",
            "gold": "gold"}.get(k, "staging")

SYSTEMS_BY_NODE = {("sys:" + sid): sid for sid in sys_nodes}
def nid_of_sys(sid):
    return "sys:" + sid

all_nodes = {nid_of_sys(s) for s in sys_nodes} | real_nodes
edges_f = set()
for a, b in edges:
    a2 = nid_of_sys(a) if a in sys_nodes and a in SYSTEMS else a
    edges_f.add((a2, b))
edges = edges_f
for a, b in edges:
    assert a in all_nodes and b in all_nodes, (a, b)

fam_style = {
    # (fondo, borde, texto)
    "bronze_bgt":   ("#431407", "#fb923c", "#fed7aa"),
    "bronze_pt":    ("#431407", "#ea580c", "#fed7aa"),
    "bronze_cos":   ("#431407", "#ef4444", "#fecaca"),
    "bronze_o":     ("#431407", "#c2410c", "#fed7aa"),
    "silver_bgt":   ("#172554", "#2563eb", "#bfdbfe"),
    "silver_pt":    ("#172554", "#38bdf8", "#bae6fd"),
    "silver_dyn":   ("#172554", "#818cf8", "#c7d2fe"),
    "silver_css":   ("#172554", "#14b8a6", "#99f6e4"),
    "silver_cas":   ("#172554", "#d946ef", "#f5d0fe"),
    "silver_o":     ("#172554", "#60a5fa", "#bfdbfe"),
    "stg_online":   ("#2e1065", "#c4b5fd", "#ede9fe"),
    "stg_etl":      ("#2e1065", "#8b5cf6", "#ddd6fe"),
    "stg_o":        ("#2e1065", "#6d28d9", "#ddd6fe"),
    "gold_fact":    ("#451a03", "#f59e0b", "#fde68a"),
    "gold_dim":     ("#052e16", "#22c55e", "#bbf7d0"),
    "gold_o":       ("#083344", "#06b6d4", "#a5f3fc"),
}
def fam_of(n):
    if n.startswith("bronze_bgt"):                  return "bronze_bgt"
    if n.startswith("bronze_playtech"):             return "bronze_pt"
    if n.startswith("bronze_cosmos"):               return "bronze_cos"
    if n.startswith("bronze_"):                     return "bronze_o"
    if n.startswith("silver_bgt"):                  return "silver_bgt"
    if n.startswith("silver_playtech"):             return "silver_pt"
    if n.startswith("silver_dynamics.css"):         return "silver_css"
    if n.startswith("silver_dynamics"):             return "silver_dyn"
    if n.startswith("silver_casino"):               return "silver_cas"
    if n.startswith(("silver_", "stnd_")) and not n.startswith("silver_staging"): return "silver_o"
    if n.startswith("silver_staging.online"):       return "stg_online"
    if n.startswith("silver_staging.etl"):          return "stg_etl"
    if n.startswith("silver_staging"):              return "stg_o"
    if ".fact" in n.split("gold_products", 1)[-1][:40] or n.split(".")[-1].startswith("fact") or "casino_game_sessions" in n or "customer_balances" in n:
        return "gold_fact"
    if n.split(".")[-1].startswith("dim"):          return "gold_dim"
    return "gold_o"

# ------------------------------------------------------------------ origenes por nodo
children = defaultdict(set)
parents = defaultdict(set)
for a, b in edges:
    children[a].add(b)
    parents[b].add(a)

def reach_up(n):
    seen, st = set(), [n]
    while st:
        x = st.pop()
        for p in parents.get(x, ()):
            if p not in seen:
                seen.add(p); st.append(p)
    return seen

origins = {}
for n in all_nodes:
    if n in SYSTEMS_BY_NODE:
        origins[n] = [SYSTEMS_BY_NODE[n]]
    else:
        origins[n] = sorted(SYSTEMS_BY_NODE[u] for u in reach_up(n) if u in SYSTEMS_BY_NODE)

# ------------------------------------------------------------------ orden y posiciones
# Bronze y Silver: orden ALFABETICO por nombre completo (columnas ancla).
# Origen, Silver staging y Gold: se ordenan para minimizar los cruces de flechas.
import time
col_nodes = defaultdict(list)
for n in all_nodes:
    col_nodes[col_of(n)].append(n)

XS = {"origen": 0, "bronze": 440, "silver": 880, "staging": 1320, "gold": 1760}
STEP = 58

def sort_key_origin(n):
    s = SYSTEMS[SYSTEMS_BY_NODE[n]]
    return (s["order"], s["label"])

nbr = defaultdict(list)            # vecinos en OTRA columna (las aristas intra-columna son arcos)
for a, b in sorted(edges):
    if col_of(a) != col_of(b):
        nbr[a].append(b)
        nbr[b].append(a)

def pav(targets):
    """y_i con y_i >= y_(i-1)+STEP lo mas cerca posible de targets, por MEDIANA (L1).

    Con minimos cuadrados unas pocas aristas atipicas arrastraban un tramo entero y lo
    desplazaban una o dos filas; con la mediana el tramo recto queda exactamente a su altura.
    """
    t = [v - i * STEP for i, v in enumerate(targets)]
    blocks = []                    # [valores, mediana]
    def med(vs):
        s = sorted(vs)
        return s[(len(s) - 1) // 2]
    for v in t:
        blocks.append([[v], v])
        while len(blocks) > 1 and blocks[-2][1] > blocks[-1][1]:
            b2 = blocks.pop()
            b1 = blocks.pop()
            vs = b1[0] + b2[0]
            blocks.append([vs, med(vs)])
    out = []
    for vs, m in blocks:
        out.extend([m] * len(vs))
    return [v + i * STEP for i, v in enumerate(out)]

SEG_EDGES = [(a, b) for a, b in sorted(edges) if XS[col_of(a)] != XS[col_of(b)]]

def count_crossings(y):
    """Cruces entre segmentos rectos de las aristas entre columnas (comparten extremo: no cuentan)."""
    by_span = defaultdict(list)
    for a, b in SEG_EDGES:
        xa, xb = XS[col_of(a)], XS[col_of(b)]
        ya, yb = y[a], y[b]
        if xa > xb:
            xa, ya, xb, yb, a, b = xb, yb, xa, ya, b, a
        by_span[(xa, xb)].append((ya, yb, a, b))
    total = 0
    for lst in by_span.values():                      # mismo par de columnas: inversiones
        for i in range(len(lst)):
            ai, bi = lst[i][0], lst[i][1]
            for k in range(i + 1, len(lst)):
                if (ai - lst[k][0]) * (bi - lst[k][1]) < 0:
                    total += 1
    def orient(ax, ay, bx, by, cx, cy):
        v = (bx - ax) * (cy - ay) - (by - ay) * (cx - ax)
        return (v > 0) - (v < 0)
    keys = list(by_span)
    for i in range(len(keys)):
        for k in range(i + 1, len(keys)):
            (a1, a2), (b1, b2) = keys[i], keys[k]
            if max(a1, b1) >= min(a2, b2):
                continue
            for sa, sb, na, nb_ in by_span[keys[i]]:
                for ta, tb, ma, mb in by_span[keys[k]]:
                    if na in (ma, mb) or nb_ in (ma, mb):
                        continue
                    if (orient(a1, sa, a2, sb, b1, ta) * orient(a1, sa, a2, sb, b2, tb) < 0 and
                            orient(b1, ta, b2, tb, a1, sa) * orient(b1, ta, b2, tb, a2, sb) < 0):
                        total += 1
    return total

order = {c: list(v) for c, v in col_nodes.items()}
order["bronze"].sort()
order["silver"].sort()
order["origen"].sort(key=sort_key_origin)
order["staging"].sort()
order["gold"].sort()

y = {}
for c in COLS:                                           # silver anclada; el resto, estirado sobre su altura
    lst = order[c]
    if c == "silver":
        for i, n in enumerate(lst):
            y[n] = (i - (len(lst) - 1) / 2) * STEP
SPAN = (len(order["silver"]) - 1) * STEP
for c in COLS:
    if c != "silver":
        lst = order[c]
        for i, n in enumerate(lst):
            y[n] = (i / max(1, len(lst) - 1) - 0.5) * SPAN

def update(c):
    tg = {}
    for n in order[c]:
        if c == "bronze":                                # recto con su silver
            vs = [y[m] for m in nbr[n] if col_of(m) == "silver"] or [y[m] for m in nbr[n]]
        else:
            vs = [y[m] for m in nbr[n]]
        tg[n] = sum(vs) / len(vs) if vs else y[n]
    if c != "bronze":
        order[c] = sorted(order[c], key=lambda n: (tg[n], n))
    for n, v in zip(order[c], pav([tg[n] for n in order[c]])):
        y[n] = v

t0 = time.time()
best = (count_crossings(y), {c: list(v) for c, v in order.items()}, dict(y))
print(f"cruces con el orden inicial          : {best[0]}")
for sweep in range(30):
    for c in ("bronze", "origen", "staging", "gold"):
        update(c)
    cur = count_crossings(y)
    if cur < best[0]:
        best = (cur, {c: list(v) for c, v in order.items()}, dict(y))
order, y = best[1], dict(best[2])
print(f"cruces tras barrido por baricentro   : {best[0]}   ({time.time() - t0:.0f}s)")

# refinamiento: intercambios de vecinos adyacentes con recuento real de cruces
cur = best[0]
for rnd in range(3):
    improved = 0
    for c in ("staging", "gold", "origen"):
        lst = order[c]
        for i in range(len(lst) - 1):
            u, v = lst[i], lst[i + 1]
            y[u], y[v] = y[v], y[u]
            new = count_crossings(y)
            if new < cur:
                cur = new
                lst[i], lst[i + 1] = v, u
                improved += 1
            else:
                y[u], y[v] = y[v], y[u]
    print(f"  ronda {rnd + 1}: {improved} intercambios -> {cur} cruces   ({time.time() - t0:.0f}s)")
    if not improved:
        break
print(f"CRUCES finales                       : {cur}")

col_nodes = order                                        # el resto del generador lee este orden
ymin, ymax = min(y.values()), max(y.values())
shift = -(ymin + ymax) / 2
H = ymax - ymin
pos = {n: (XS[col_of(n)], round(y[n] + shift)) for n in all_nodes}

# ------------------------------------------------------------------ elementos
def subtitle(n):
    if n in SYSTEMS_BY_NODE:
        return SYSTEMS[SYSTEMS_BY_NODE[n]]["engine"]
    sh = []
    for sid in origins[n]:
        s = SYSTEMS[sid]["short"]
        if s not in sh:
            sh.append(s)
    if not sh:
        return "\u2190 origen no determinado"
    if len(sh) <= 3:
        return "\u2190 " + " \u00b7 ".join(sh)
    return f"\u2190 {len(sh)} origenes"

_subtitle_base = subtitle
def subtitle(n):
    t = _subtitle_base(n)
    return t + "  ×3" if n in COLLAPSED else t

WRAP = 52
def wrap_name(name, width=WRAP):
    """Parte un nombre sin espacios en lineas de <= width, preferentemente tras '_' o '.'."""
    lines, cur = [], name
    while len(cur) > width:
        cut = max(cur.rfind("_", 0, width), cur.rfind(".", 0, width))
        if cut < 20:
            cut = width - 1
        lines.append(cur[:cut + 1])
        cur = cur[cut + 1:]
    lines.append(cur)
    return lines

elements, META = [], {}
n_lines = defaultdict(int)
for n in all_nodes:
    c = col_of(n)
    x, y = pos[n]
    if n in SYSTEMS_BY_NODE:
        s = SYSTEMS[SYSTEMS_BY_NODE[n]]
        bg, bd, tc, bst = SCLASS[s["cls"]]
        label = s["label"] + "\n" + s["engine"]
        tbl = s["label"]
        w = 330
        h = 44
    else:
        bg, bd, tc = fam_style[fam_of(n)]
        bst = "solid"
        if n in inst_nodes:
            bst = "dashed"
            bd = "#fbbf24"
        elif n in tmp_nodes:
            bst = "dashed"
            bd = "#a3a3a3"
        elif n in dangling or (c != "origen" and not origins[n]):
            bst = "dashed"
            bd = "#f87171"
        lines = wrap_name(n)
        n_lines[len(lines)] += 1
        label = "\n".join(lines) + "\n" + subtitle(n)
        tbl = n
        w = 330
        h = 12 * (len(lines) + 1) + 16
    elements.append({"data": {"id": n, "label": label, "tbl": tbl, "col": c, "bg": bg, "border": bd,
                              "textColor": tc, "bstyle": bst, "w": w, "h": h},
                     "position": {"x": x, "y": y}})
    META[n] = {"c": c, "o": origins[n]}
    if n in COLLAPSED:
        META[n]["g"] = ("Agrupa las 3 instancias por licencia (madrid, valencia, victoria) del mismo "
                        "notebook; el linaje mostrado es la union de las tres.")
    if remote.get(n):
        META[n]["r"] = sorted(remote[n])
    if notes.get(n):
        META[n]["n"] = notes[n]

rank = {n: i for c in COLS for i, n in enumerate(col_nodes[c])}
for a, b in sorted(edges):
    intra = col_of(a) == col_of(b)
    d = {"id": f"e|{a}|{b}", "source": a, "target": b}
    if intra:
        span = abs(rank[a] - rank[b])
        d["intra"] = 1
        d["far"] = 1 if span > 1 else 0
    elements.append({"data": d, "classes": ("intra far" if intra and span > 1 else ("intra" if intra else ""))})

for c in COLS:
    n = len(col_nodes[c])
    elements.append({"data": {"id": f"hdr_{c}", "label": f"{COLNAME[c]}  ({n})", "hdr": 1, "tbl": c,
                              "bg": "#0f172a", "border": "#0f172a", "textColor": "#e2e8f0",
                              "bstyle": "solid", "w": 300},
                     "position": {"x": XS[c], "y": round(-H / 2 - 110)}, "classes": "hdr",
                     "selectable": False, "grabbable": False})

SYSJ = {sid: {"l": s["label"], "e": s["engine"], "d": s["detail"], "k": s["cls"]}
        for sid, s in SYSTEMS.items() if sid in sys_nodes}

# ------------------------------------------------------------------ leyenda
cnt = defaultdict(int)
for n in all_nodes:
    cnt[("f", fam_of(n)) if n not in SYSTEMS_BY_NODE else ("s", SYSTEMS[SYSTEMS_BY_NODE[n]]["cls"])] += 1

def leg(color, label, n=None, dashed=False):
    if n == 0:
        return ""
    t = f" ({n})" if n is not None else ""
    st = f"border:2px dashed {color};background:transparent" if dashed else f"background:{color}"
    return f'<div class="r"><span class="d" style="{st}"></span>{label}{t}</div>'

LEGEND = (
    '<div class="g">Origen</div>'
    + leg(SCLASS["db"][1], "Base de datos (SQL Server / Azure SQL / Synapse)", cnt[("s", "db")])
    + leg(SCLASS["api"][1], "API", cnt[("s", "api")])
    + leg(SCLASS["file"][1], "Archivos", cnt[("s", "file")])
    + leg(SCLASS["unknown"][1], "Motor sin confirmar / no inventariado", cnt[("s", "unknown")], True)
    + leg(SCLASS["static"][1], "Datos fijos en el codigo (tablas estaticas)", cnt[("s", "static")])
    + '<div class="g">Bronze</div>'
    + leg(fam_style["bronze_bgt"][1], "BGT", cnt[("f", "bronze_bgt")])
    + leg(fam_style["bronze_pt"][1], "Playtech", cnt[("f", "bronze_pt")])
    + leg(fam_style["bronze_cos"][1], "Cosmos", cnt[("f", "bronze_cos")])
    + '<div class="g">Silver</div>'
    + leg(fam_style["silver_bgt"][1], "BGT", cnt[("f", "silver_bgt")])
    + leg(fam_style["silver_pt"][1], "Playtech", cnt[("f", "silver_pt")])
    + leg(fam_style["silver_dyn"][1], "Dynamics", cnt[("f", "silver_dyn")])
    + leg(fam_style["silver_css"][1], "Dynamics CSS", cnt[("f", "silver_css")])
    + leg(fam_style["silver_cas"][1], "Casino", cnt[("f", "silver_cas")])
    + '<div class="g">Silver staging</div>'
    + leg(fam_style["stg_online"][1], "online", cnt[("f", "stg_online")])
    + leg(fam_style["stg_etl"][1], "etl / aux", cnt[("f", "stg_etl")])
    + leg(fam_style["stg_o"][1], "otros", cnt[("f", "stg_o")])
    + '<div class="g">Gold</div>'
    + leg(fam_style["gold_fact"][1], "Fact", cnt[("f", "gold_fact")])
    + leg(fam_style["gold_dim"][1], "Dim", cnt[("f", "gold_dim")])
    + leg(fam_style["gold_o"][1], "Otras", cnt[("f", "gold_o")])
    + '<div class="g">Aviso</div>'
    + leg("#f87171", "Sin productor u origen no determinado", len(
        [n for n in all_nodes if n not in SYSTEMS_BY_NODE and n not in inst_nodes
         and n not in tmp_nodes and not origins[n]]), True)
    + leg("#fbbf24", "Instancia por licencia sin expandir", len(inst_nodes), True)
    + leg("#a3a3a3", "Prefijo TMP (artefacto, no es una tabla)", len(tmp_nodes), True)
    + '<div class="g">Agrupado</div><div class="r">×3 = una caja agrupa las instancias de Madrid, '
      'Valencia y Victoria (' + str(sum(1 for n in all_nodes if n in COLLAPSED)) + ' cajas)</div>'
)

def js(o):
    return json.dumps(o, ensure_ascii=False).replace("</", "<\\/")

n_edges = len(edges)
html = f"""<!DOCTYPE html>
<html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Linaje Online</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/cytoscape/3.28.1/cytoscape.min.js"></script>
<style>
html,body{{margin:0;padding:0;background:#0f172a;width:100%;height:100%;overflow:hidden}}
#cy{{width:100%;height:100%;display:block}}
#lg{{position:fixed;top:10px;left:10px;background:#1e293bee;border:1px solid #334155;border-radius:8px;
  padding:10px 14px;font:11px system-ui,sans-serif;color:#94a3b8;z-index:9;max-height:90vh;overflow:auto;
  backdrop-filter:blur(4px)}}
#lg #lgt{{cursor:pointer}}
#lg #lgt::after{{content:' ▾'}}
#lg.c #lgt::after{{content:' ▸'}}
#lg.c #lgb{{display:none}}
#lg b{{display:block;color:#e2e8f0;margin-bottom:4px;font-size:12px}}
#lg .g{{color:#cbd5e1;font-weight:600;margin:7px 0 2px}}
.r{{display:flex;align-items:center;gap:6px;margin:2px 0}}
.d{{width:10px;height:10px;border-radius:2px;flex-shrink:0;box-sizing:border-box}}
#h{{position:fixed;bottom:10px;right:12px;font:10px system-ui;color:#475569}}
#ip{{display:none;position:fixed;top:10px;right:10px;width:380px;box-sizing:border-box;
  background:#1e293bf2;border:1px solid #475569;border-radius:10px;padding:12px 16px;
  font:12px system-ui,sans-serif;color:#e2e8f0;z-index:9;max-height:calc(100vh - 20px);overflow:auto;
  backdrop-filter:blur(4px)}}
#ip .t{{font:600 12px 'Courier New',monospace;word-break:break-all}}
#ip .m{{color:#94a3b8;margin:3px 0 6px}}
#ip .s{{color:#94a3b8;font-size:11px;margin-top:7px}}
#ip ul{{margin:3px 0 0;padding-left:18px}}
#ip li{{margin:1px 0;word-break:break-all}}
#ip .b{{display:inline-block;margin:2px 0 6px;padding:3px 10px;border:1px solid #475569;border-radius:6px;cursor:pointer;color:#7dd3fc;font-size:11px}}
#ip .b:hover{{background:#334155}}
#ip .e{{color:#7dd3fc}}
#ip .w{{color:#fca5a5;margin-top:6px}}
#ip .x{{float:right;cursor:pointer;color:#64748b;padding-left:12px}}
#sb{{position:fixed;top:10px;left:50%;transform:translateX(-50%);width:min(520px,calc(100vw - 720px));
  min-width:300px;z-index:10}}
#q{{width:100%;box-sizing:border-box;background:#1e293bf2;border:1px solid #475569;border-radius:8px;
  padding:8px 12px;color:#e2e8f0;font:13px system-ui,sans-serif;outline:none}}
#q:focus{{border-color:#38bdf8}}
#sr{{display:none;margin-top:4px;background:#1e293bfa;border:1px solid #475569;border-radius:8px;
  max-height:55vh;overflow:auto;font:12px 'Courier New',monospace}}
#sr div{{padding:5px 10px;cursor:pointer;color:#cbd5e1;border-bottom:1px solid #334155;word-break:break-all}}
#sr div:hover,#sr div.on{{background:#334155}}
#sr div.n{{color:#64748b;cursor:default;font:11px system-ui,sans-serif}}
#sr small{{color:#64748b;font:10px system-ui,sans-serif;margin-left:8px;white-space:nowrap}}
#sr mark{{background:#854d0e;color:#fde68a}}
</style></head><body>
<div id="lg"><b id="lgt" title="Plegar / desplegar">Linaje Online \u2014 Codere</b><div id="lgb">{LEGEND}
<div style="margin-top:8px;padding-top:6px;border-top:1px solid #334155;color:#64748b">
{len(all_nodes)} nodos \u00b7 {n_edges} dependencias</div></div></div>
<div id="sb"><input id="q" type="search" placeholder="Buscar tabla...  (varias palabras: todas deben aparecer; / para enfocar)" autocomplete="off" spellcheck="false"><div id="sr"></div></div>
<div id="cy"></div>
<div id="h">Scroll: zoom \u00b7 Arrastrar: mover \u00b7 Click en una tabla: linaje y origen</div>
<div id="ip"></div>
<script>
const elements = {js(elements)};
const META = {js(META)};
const SYS = {js(SYSJ)};
const COLN = {js(COLNAME)};
const cy = cytoscape({{
  container: document.getElementById('cy'), elements,
  style: [
    {{selector:'node', style:{{
      'label':'data(label)','background-color':'data(bg)','border-color':'data(border)',
      'border-width':1.5,'border-style':'data(bstyle)','color':'data(textColor)',
      'font-size':10,'font-family':'Courier New,monospace','text-valign':'center','text-halign':'center',
      'text-wrap':'wrap','text-max-width':'312px','width':'data(w)','height':'data(h)','shape':'roundrectangle'}}}},
    {{selector:'node.hdr', style:{{'font-size':22,'font-family':'system-ui,sans-serif','font-weight':700,
      'background-opacity':0,'border-width':0,'height':40,'events':'no','text-wrap':'none'}}}},
    {{selector:'edge', style:{{'curve-style':'bezier','target-arrow-shape':'triangle',
      'target-arrow-color':'#475569','line-color':'#475569','width':1,'arrow-scale':0.55,'opacity':0.32}}}},
    {{selector:'edge.far', style:{{'curve-style':'unbundled-bezier','control-point-distances':[-420],
      'control-point-weights':[0.5]}}}},
    {{selector:'.hidden', style:{{'display':'none'}}}},
    {{selector:'.faded', style:{{'opacity':0.06}}}},
    {{selector:'node.sel', style:{{'border-width':4,'border-color':'#fbbf24','opacity':1}}}},
    {{selector:'node.up', style:{{'border-width':3,'border-color':'#fb923c','opacity':1}}}},
    {{selector:'node.dn', style:{{'border-width':3,'border-color':'#4ade80','opacity':1}}}},
    {{selector:'edge.up', style:{{'line-color':'#fb923c','target-arrow-color':'#fb923c','width':2.2,'opacity':1}}}},
    {{selector:'edge.dn', style:{{'line-color':'#4ade80','target-arrow-color':'#4ade80','width':2.2,'opacity':1}}}},
  ],
  layout:{{name:'preset'}}, minZoom:0.02, maxZoom:1.4, wheelSensitivity:0.25,
}});
cy.fit(undefined, 40);

document.getElementById('lgt').onclick = function () {{ document.getElementById('lg').classList.toggle('c'); }};
const body = cy.elements().not('.hdr');
let act = null, lin = null, focusOn = false;
const ORIG = {{}}; body.nodes().forEach(n => {{ ORIG[n.id()] = {{x:n.position('x'), y:n.position('y')}}; }});
const HDRY = cy.getElementById('hdr_origen').position('y'), HLAB = {{}};
cy.nodes('.hdr').forEach(h => {{ HLAB[h.id()] = h.data('label'); }});
const STEP = {STEP};
function applyFocus() {{
  body.not(lin).addClass('hidden');
  const by = {{}}; let maxN = 1;
  lin.nodes().forEach(n => {{ const c = META[n.id()].c; (by[c] = by[c] || []).push(n); }});
  Object.keys(by).forEach(c => {{
    const arr = by[c].sort((a, b) => ORIG[a.id()].y - ORIG[b.id()].y);
    maxN = Math.max(maxN, arr.length);
    arr.forEach((n, i) => n.position({{x:ORIG[n.id()].x, y:(i - (arr.length - 1) / 2) * STEP}}));
  }});
  cy.nodes('.hdr').forEach(h => {{
    const c = h.id().slice(4), k = (by[c] || []).length;
    h.position({{x:h.position('x'), y:-((maxN - 1) / 2) * STEP - 100}});
    h.data('label', COLN[c] + '  (' + k + ')');
    k ? h.removeClass('hidden') : h.addClass('hidden');
  }});
}}
function clearFocus() {{
  body.removeClass('hidden');
  body.nodes().forEach(n => n.position(ORIG[n.id()]));
  cy.nodes('.hdr').forEach(h => {{ h.position({{x:h.position('x'), y:HDRY}}); h.data('label', HLAB[h.id()]); h.removeClass('hidden'); }});
}}
function fbtn() {{
  const b = document.getElementById('fbtn');
  if (b) b.textContent = focusOn ? 'Ver todo el diagrama' : 'Mostrar solo este linaje';
}}
function toggleFocus() {{
  if (!act) return;
  focusOn = !focusOn;
  focusOn ? applyFocus() : clearFocus();
  fbtn();
  cy.animate({{fit:{{eles:lin, padding:70}}}}, {{duration:300}});
}}
function esc(s) {{ return String(s).replace(/[&<>]/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;'}}[c])); }}
function room(open) {{
  document.getElementById('cy').style.width = open ? 'calc(100% - 400px)' : '100%';
  cy.resize();
}}
function reset() {{
  clearFocus();
  body.removeClass('faded sel up dn'); act = null; lin = null;
  document.getElementById('ip').style.display = 'none';
  room(false);
  cy.animate({{fit:{{eles:body, padding:40}}}}, {{duration:300}});
}}
function panel(n, up, dn) {{
  const m = META[n.id()] || {{}}, isSys = n.id().startsWith('sys:');
  let h = '<span class="x" onclick="reset()">\\u2715</span><div class="t">' + esc(n.data('tbl')) + '</div>';
  h += '<div class="m">' + esc(COLN[m.c] || '') + ' \\u00b7 <span style="color:#fb923c">\\u2191 ' + up.nodes().length +
       ' upstream</span> \\u00b7 <span style="color:#4ade80">\\u2193 ' + dn.nodes().length + ' downstream</span></div>';
  h += '<div id="fbtn" class="b" onclick="toggleFocus()"></div>';
  if (isSys) {{
    const s = SYS[(m.o || [])[0]] || {{}};
    h += '<div><span class="e">' + esc(s.e || '') + '</span></div><div class="s">' + esc(s.d || '') + '</div>';
  }} else {{
    const os = m.o || [];
    h += '<div class="s">Origen' + (os.length === 1 ? '' : 'es') + ' (' + os.length + ')</div>';
    if (!os.length) h += '<div class="w">No determinado en el codigo.</div>';
    else {{
      h += '<ul>';
      os.slice(0, 40).forEach(id => {{ const s = SYS[id]; h += '<li>' + esc(s.l) + ' \\u2014 <span class="e">' + esc(s.e) + '</span></li>'; }});
      if (os.length > 40) h += '<li>... y ' + (os.length - 40) + ' mas</li>';
      h += '</ul>';
    }}
    if (m.r && m.r.length) {{
      h += '<div class="s">Lee directamente de</div><ul>' +
           m.r.slice(0, 8).map(r => '<li>' + esc(r) + '</li>').join('') +
           (m.r.length > 8 ? '<li>... y ' + (m.r.length - 8) + ' mas</li>' : '') + '</ul>';
    }}
  }}
  if (m.g) {{ h += '<div class="s">' + esc(m.g) + '</div>'; }}
  (m.n || []).forEach(t => {{ h += '<div class="w">' + esc(t) + '</div>'; }});
  const p = document.getElementById('ip'); p.innerHTML = h; p.style.display = 'block'; fbtn();
}}
function selectNode(n) {{
  if (focusOn) clearFocus();
  body.removeClass('faded sel up dn');
  act = n.id();
  const up = n.predecessors(), dn = n.successors();
  lin = n.union(up).union(dn);
  body.addClass('faded');
  n.removeClass('faded').addClass('sel');
  up.removeClass('faded').addClass('up');
  dn.removeClass('faded').addClass('dn');
  panel(n, up, dn);
  room(true);
  if (focusOn) applyFocus();
  cy.animate({{fit:{{eles:lin, padding:70}}}}, {{duration:350}});
}}
cy.on('tap', 'node', e => {{
  const n = e.target;
  if (n.hasClass('hdr')) return;
  if (act === n.id()) {{ reset(); return; }}
  selectNode(n);
}});
cy.on('tap', e => {{ if (e.target === cy && act) reset(); }});
cy.on('mouseover', 'node', e => {{ if (!act && !e.target.hasClass('hdr')) e.target.style({{'border-width':3,'border-color':'#f59e0b'}}); }});
cy.on('mouseout', 'node', e => {{ if (!act && !e.target.hasClass('hdr')) e.target.style({{'border-width':1.5,'border-color':e.target.data('border')}}); }});

// ---------------- buscador de tablas
const IDX = body.nodes().map(n => ({{id:n.id(), t:n.data('tbl'), c:COLN[META[n.id()].c] || ''}}));
const q = document.getElementById('q'), sr = document.getElementById('sr');
let hits = [], sel = 0;
function hl(t, toks) {{
  const low = t.toLowerCase(), mk = new Array(t.length).fill(false);
  toks.forEach(k => {{
    let i = low.indexOf(k);
    while (i >= 0) {{ for (let j = i; j < i + k.length; j++) mk[j] = true; i = low.indexOf(k, i + k.length); }}
  }});
  let out = '', open = false;
  for (let i = 0; i < t.length; i++) {{
    if (mk[i] && !open) {{ out += '<mark>'; open = true; }}
    if (!mk[i] && open) {{ out += '</mark>'; open = false; }}
    out += esc(t[i]);
  }}
  return out + (open ? '</mark>' : '');
}}
function run() {{
  const toks = q.value.toLowerCase().split(' ').filter(Boolean);
  if (!toks.length) {{ sr.style.display = 'none'; hits = []; return; }}
  hits = IDX.filter(o => toks.every(k => o.t.toLowerCase().includes(k)));
  hits.sort((a, b) => a.t.localeCompare(b.t));
  sel = 0;
  let h = '<div class="n">' + hits.length + ' resultado' + (hits.length === 1 ? '' : 's') +
          (hits.length > 40 ? ' (se muestran 40)' : '') + '</div>';
  hits.slice(0, 40).forEach((o, i) => {{
    h += '<div data-i="' + i + '"' + (i === 0 ? ' class="on"' : '') + '>' + hl(o.t, toks) + '<small>' + esc(o.c) + '</small></div>';
  }});
  sr.innerHTML = h; sr.style.display = 'block';
}}
function go(i) {{
  const o = hits[i];
  if (!o) return;
  sr.style.display = 'none'; q.blur();
  selectNode(cy.getElementById(o.id));
}}
q.addEventListener('input', run);
q.addEventListener('focus', run);
q.addEventListener('keydown', ev => {{
  if (ev.key === 'Escape') {{ q.value = ''; run(); q.blur(); }}
  else if (ev.key === 'Enter') {{ go(sel); }}
  else if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp') {{
    ev.preventDefault();
    const n = Math.min(hits.length, 40);
    if (!n) return;
    sel = (sel + (ev.key === 'ArrowDown' ? 1 : n - 1)) % n;
    sr.querySelectorAll('div[data-i]').forEach((d, i) => d.classList.toggle('on', i === sel));
    const on = sr.querySelector('div.on');
    if (on) on.scrollIntoView({{block:'nearest'}});
  }}
}});
sr.addEventListener('mousedown', ev => {{
  const d = ev.target.closest('div[data-i]');
  if (d) {{ ev.preventDefault(); go(+d.dataset.i); }}
}});
document.addEventListener('keydown', ev => {{
  if (ev.key === '/' && document.activeElement !== q) {{ ev.preventDefault(); q.focus(); q.select(); }}
}});
</script></body></html>"""

open(OUT, "w", encoding="utf-8").write(html)

# ------------------------------------------------------------------ grafo para exportar (Lucidchart)
graph = {
    "nodes": [
        {"id": n,
         "tbl": SYSTEMS[SYSTEMS_BY_NODE[n]]["label"] if n in SYSTEMS_BY_NODE else n,
         "col": col_of(n),
         "sub": subtitle(n),
         "cls": SYSTEMS[SYSTEMS_BY_NODE[n]]["cls"] if n in SYSTEMS_BY_NODE else None,
         "rank": rank[n]}
        for n in sorted(all_nodes)
    ],
    "edges": sorted([list(e) for e in edges]),
    "gold_online": sorted(n for n in all_nodes if n.startswith("gold_products.online.")),
}
json.dump(graph, open(os.path.join(SCR, "linaje_v3_graph.json"), "w", encoding="utf-8"), ensure_ascii=False)

# ------------------------------------------------------------------ informe
print(f"Nodos: {len(all_nodes)}   Aristas: {n_edges}   Sistemas origen: {len(sys_nodes)}")
for c in COLS:
    print(f"  {COLNAME[c]:<15} {len(col_nodes[c]):>4}")
print("Lineas por nombre (nodos):", dict(sorted(n_lines.items())))
print(f"Tablas estaticas (origen = datos fijos en el codigo): {len(static_nodes)}")
print(f"Instancias por licencia sin expandir: {len(inst_nodes)}")
print(f"Prefijos TMP (no son tablas): {len(tmp_nodes)}")
print(f"Referencias sin productor: {len(dangling)}")
print(f"Producidas por un script pero sin origenes detectados: {len(nosrc_nodes)}")
sin_origen = sorted(n for n in all_nodes if n not in SYSTEMS_BY_NODE and not origins[n]
                    and n not in inst_nodes and n not in tmp_nodes)
print(f"Nodos sin ningun origen alcanzable (excluidas instancias): {len(sin_origen)}")
for n in sin_origen[:40]:
    print("   ", "(sin productor)" if n in dangling else "(depende de uno sin origen)", n)
other = [n for n in all_nodes if n not in SYSTEMS_BY_NODE and kind(n) == "other"]
print(f"Nodos de tipo desconocido: {len(other)}", other[:5])
print("\nSistemas origen:")
for sid in sorted(sys_nodes, key=lambda s: SYSTEMS[s]["order"]):
    s = SYSTEMS[sid]
    print(f"  [{s['cls']:<7}] {s['label']}  --  {s['engine']}  ({len(children['sys:'+sid])} tablas)")
print("\n->", OUT)
