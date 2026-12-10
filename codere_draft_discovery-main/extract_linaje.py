"""
Extractor determinista de linaje sobre los notebooks Databricks exportados.

Para cada script resuelve:
  - tabla(s) destino  (variables DST_*/escrituras)
  - tablas origen     (variables de tabla referenciadas en SQL / read.table)

No adivina: lo que no puede resolver lo reporta en el informe de diagnostico.
"""
import re, os, csv, json, sys
from collections import defaultdict

ROOT = r"C:\Users\miguel.traspuesto_ev\Documents\workspace\codere\propuesta\Codigo Databricks"
OUT_CSV = r"C:\Users\MIGUEL~1.TRA\AppData\Local\Temp\claude\C--Users-miguel-traspuesto-ev-Documents-workspace-codere-propuesta\b1c8d5a1-7ebd-4f98-a1d0-357d33a956eb\scratchpad\linaje_extraido.csv"
OUT_DIAG = r"C:\Users\MIGUEL~1.TRA\AppData\Local\Temp\claude\C--Users-miguel-traspuesto-ev-Documents-workspace-codere-propuesta\b1c8d5a1-7ebd-4f98-a1d0-357d33a956eb\scratchpad\diagnostico_extraccion.txt"

# catalogos conocidos del lakehouse
CATALOGS = (
    "bronze_", "silver_", "gold_", "stnd_", "enrch_", "pre_enrch_",
    "landing_", "common", "dq_", "audit_",
    "lhf_", "raw_",   # federacion directa a SQL Server y zona raw
)

# ---------------------------------------------------------------- utilidades
ASSIGN = re.compile(r'^[ \t]*([A-Z][A-Z0-9_]*)[ \t]*=[ \t]*(f?)(["\'])(.*?)\3[ \t]*(?:#.*)?$', re.M)
# Igual pero admite minusculas e indentacion: catalog_name se asigna dentro de un if.
ASSIGN_ANY = re.compile(r'^[ \t]*([A-Za-z_]\w*)[ \t]*=[ \t]*(f?)(["\'])(.*?)\3[ \t]*(?:#.*)?$', re.M)
FQN    = re.compile(r'\b((?:bronze|silver|gold|stnd|enrch|pre_enrch|landing|lhf|raw)_[a-z0-9_]+|common)\.([a-z0-9_]+)\.([a-z0-9_{}.()]+)', re.I)
PLACE  = re.compile(r'\{([A-Za-z_][A-Za-z0-9_]*)(?:\.[a-z]+\(\))?\}')

def strip_prose(src):
    """Quita celdas %md y comentarios: ahi aparecen nombres de tabla que el codigo
    no lee (documentacion, codigo comentado, restos del modelo anterior).

    Conserva las celdas %sql y %run, que si son codigo ejecutable.
    """
    out, in_md = [], False
    for line in src.split("\n"):
        ls = line.strip()
        if ls.startswith("# COMMAND"):
            in_md = False
            out.append(line); continue
        if re.match(r'#\s*MAGIC\s*%md', ls):
            in_md = True
            continue
        if in_md:
            if ls.startswith("# MAGIC"):
                continue
            in_md = False
        if ls.startswith("# MAGIC"):
            out.append(line); continue      # %sql, %run: codigo
        if ls.startswith("#"):
            continue                        # comentario o codigo comentado
        out.append(re.sub(r'\s+#\s.*$', '', line))   # comentario al final de linea
    return "\n".join(out)

def norm_placeholder(v):
    """Normaliza placeholders de pais/entorno."""
    v = v.replace("{CATALOG_PREFIX}", "").replace("{catalog_prefix}", "")
    v = re.sub(r'\{COUNTRY[^}]*\}', '{country}', v, flags=re.I)
    v = re.sub(r'\{country[^}]*\}', '{country}', v)
    v = re.sub(r'\{ENV[^}]*\}', '', v, flags=re.I)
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

ENVPFX = re.compile(r'^(?:dv|pr|qa)_', re.I)

def strip_env(s):
    """Quita el prefijo de entorno cuando viene embebido en el literal.

    Algunos scripts no usan {CATALOG_PREFIX} sino el nombre ya resuelto, p.ej.
    SRC_CATALOG = "pr_lhf_bitabular_database_windows_net_coderebi".
    """
    head, sep, rest = s.partition(".")
    return ENVPFX.sub("", head) + sep + rest

def is_table(s):
    if not s or s.count(".") < 2:
        return False
    # una UDF cualificada (common.bgt.f_xxx(...)) no es una tabla; un guion indica
    # que el regex ha cruzado un limite de token
    if "(" in s or "-" in s:
        return False
    if not strip_env(s).lower().startswith(CATALOGS):
        return False
    # descarta rutas de log y volumenes
    if "/" in s:
        return False
    parts = s.split(".")
    return len(parts) >= 3 and all(parts[:3])

def canon(s):
    """catalogo.esquema.tabla (3 primeros niveles), normalizado a minusculas.

    Unity Catalog no distingue mayusculas: ContactBase y contactbase son la misma
    tabla y deben colapsar al mismo nodo del grafo.
    """
    p = strip_env(s).split(".")
    return ".".join(p[:3]).strip().rstrip(",;)'\"").lower()

CREATE_STMT = re.compile(
    r'CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_{][\w.{}]*)',
    re.I)

# token de nombre que puede llevar parametros: {LICENSE}_bettingservice, {cat}, dbo
TOKEN = r'(?:\{\w+\}|\w+)+'
MULTIVAR = re.compile(rf'({TOKEN})\.({TOKEN})\.(\w+)')

def expand_token(tok, env_multi, resolved):
    """Todos los valores literales que puede tomar un token con parametros.

    Devuelve None si no se puede resolver: en la 2a pasada eso actua de comodin.
    """
    if "{" not in tok:
        return {tok.lower()}
    names = re.findall(r'\{(\w+)\}', tok)
    opts = []
    for n in names:
        vals = env_multi.get(n) or ({resolved[n]} if n in resolved else None)
        if not vals:
            return None
        opts.append([(n, resolve(v, {}) if "{" not in v else v) for v in vals])
    out = set()
    import itertools
    for combo in itertools.product(*opts):
        s = tok
        for n, v in combo:
            s = s.replace("{" + n + "}", v)
        if "{" in s:
            return None
        out.add(s.lower())
    return out or None

def scan_segment(seg, env, resolved, env_multi):
    """Tablas y patrones multi-valor que lee UN fragmento de codigo."""
    expanded = PLACE.sub(
        lambda m: resolved.get(m.group(1), m.group(0)) if m.group(1) in resolved else m.group(0),
        norm_placeholder(seg))
    found = {canon(m.group(0)) for m in FQN.finditer(expanded) if is_table(m.group(0))}
    cands = set()
    for m in MULTIVAR.finditer(norm_placeholder(seg)):
        t1, t2, tbl = m.groups()
        if "{" not in t1 and "{" not in t2:
            continue
        c1 = expand_token(t1, env_multi, resolved)
        c2 = expand_token(t2, env_multi, resolved)
        cands.add((frozenset(c1) if c1 else None,
                   frozenset(c2) if c2 else None,
                   tbl.lower()))
    return found, cands

def segment_sources(body, env, resolved, env_multi, dests, all_srcs):
    """Atribuye a cada CREATE TABLE solo lo que lee SU sentencia."""
    marks = [(m.start(), m.group(1)) for m in CREATE_STMT.finditer(body)]
    if len(marks) < 2:
        return {}, {}
    out, outc = defaultdict(set), defaultdict(set)
    bounds = [p for p, _ in marks] + [len(body)]
    for i, (_pos, raw) in enumerate(marks):
        tgt = resolve(raw, env)
        if not is_table(tgt):
            continue
        found, cands = scan_segment(body[bounds[i]:bounds[i + 1]], env, resolved, env_multi)
        k = canon(tgt)
        out[k] |= (found & all_srcs) - {k}
        outc[k] |= cands
    return out, outc

# ---------------------------------------------------------------- extraccion
def analyze(path):
    try:
        src = open(path, encoding="utf-8", errors="replace").read()
    except Exception as e:
        return None, {}, [f"no se pudo leer: {e}"], {}
    src = src.replace("\r\n", "\n").replace("\r", "\n")
    src = strip_prose(src)

    notes = []
    env = {}
    # env_multi guarda TODOS los valores que toma una variable. Es necesario para
    # las variables asignadas en un if/elif (catalog_name = madrid|valencia|victoria):
    # cada rama produce una tabla distinta y las tres son linaje real.
    env_multi = defaultdict(set)
    for m in ASSIGN_ANY.finditer(src):
        name, val = m.group(1), m.group(4)
        env.setdefault(name, val)
        env_multi[name].add(val)

    # Widgets: el esquema o la tabla destino a veces llegan por parametro de job.
    # Se toma el valor por defecto declarado, que es el que usa la ejecucion normal.
    # Un dropdown enumera sus valores posibles: el job se ejecuta con cada uno y
    # todos son destinos reales. Un text solo trae un valor por defecto, pero el job
    # tambien se instancia por licencia/pais, asi que se deja como parametro para que
    # case con cualquier instancia.
    wdef, wmulti = {}, {}
    for m in re.finditer(
        r"""dbutils\.widgets\.dropdown\(\s*["'](\w+)["']\s*,\s*["']([^"']*)["']\s*,\s*\[([^\]]*)\]""",
        src,
    ):
        opts = re.findall(r"""["']([^"']+)["']""", m.group(3))
        wdef[m.group(1)] = m.group(2)
        if opts:
            wmulti[m.group(1)] = opts
    for m in re.finditer(
        r"""dbutils\.widgets\.text\(\s*["'](\w+)["']""", src,
    ):
        wdef.setdefault(m.group(1), "{" + m.group(1).lower() + "}")
    for m in re.finditer(r'^[ \t]*(\w+)\s*=\s*dbutils\.widgets\.get\(\s*["\'](\w+)["\']', src, re.M):
        w = m.group(2)
        if w in wdef:
            env.setdefault(m.group(1), wdef[w])
            if w in wmulti:
                env_multi[m.group(1)].update(wmulti[w])
    # alias var-a-var (DST_SCHEMA = SCHEMA)
    for m in re.finditer(r'^[ \t]*([A-Z][A-Z0-9_]*)\s*=\s*([A-Z][A-Z0-9_]*)[ \t]*(?:#.*)?$', src, re.M):
        if m.group(2) in env:
            env.setdefault(m.group(1), env[m.group(2)])

    resolved = {k: resolve(v, env) for k, v in env.items()}

    # ---- destino ----
    dests = []
    # a) variable *FULL_TABLE_NAME / DST_TABLE_NAME ya compuesta
    for k, v in resolved.items():
        if re.search(r'(DST|DEST|TARGET|OUTPUT).*(FULL|TABLE_NAME)|^(DST|DEST|TARGET)_FULL', k):
            if is_table(v):
                dests.append(canon(v))
    # b) composicion DST_CATALOG + DST_SCHEMA + DST_TABLE
    if not dests:
        cat = next((resolved[k] for k in ("DST_CATALOG", "DEST_CATALOG", "TARGET_CATALOG") if k in resolved), None)
        sch = next((resolved[k] for k in ("DST_SCHEMA", "DEST_SCHEMA", "TARGET_SCHEMA") if k in resolved), None)
        tbl = next((resolved[k] for k in ("DST_TABLE", "DEST_TABLE", "TARGET_TABLE") if k in resolved), None)
        if cat and sch and tbl:
            schs = env_multi.get("DST_SCHEMA") or env_multi.get("SCHEMA") or {sch}
            for sc in schs:
                cand = f"{cat}.{sc}.{tbl}" if cat.count(".") == 0 else f"{cat}.{tbl}"
                if is_table(cand):
                    dests.append(canon(cand))
            cand = f"{cat}.{sch}.{tbl}" if cat.count(".") == 0 else f"{cat}.{tbl}"
            if is_table(cand):
                dests.append(canon(cand))
        elif any([cat, sch, tbl]):
            notes.append(f"destino parcial: CATALOG={cat} SCHEMA={sch} TABLE={tbl}")
    # c) saveAsTable / CREATE TABLE / MERGE INTO literal o por variable
    if not dests:
        pats = [
            r'saveAsTable\(\s*f?["\']?([A-Za-z_][\w.{}]*)',
            r'(?:CREATE|MERGE INTO|INSERT INTO|REPLACE)\s+(?:OR REPLACE\s+)?(?:TABLE\s+)?(?:IF NOT EXISTS\s+)?\{(\w+)\}',
            r'forName\(\s*spark\s*,\s*([A-Z][A-Z0-9_]*)',
            r'merge_data[\w]*\(\s*spark\s*,\s*([A-Z][A-Z0-9_]*)',
        ]
        for pat in pats:
            for m in re.finditer(pat, src, re.I):
                tok = m.group(1)
                v = resolved.get(tok) or resolve(tok, env)
                if is_table(v):
                    dests.append(canon(v))
    # d) create_table_uc_if_notExist_from_df(spark, CAT, SCH, TBL, df)
    if not dests:
        m = re.search(r'create_table_uc[\w]*\(\s*spark\s*,\s*([A-Z][A-Z0-9_]*)\s*,\s*([A-Z][A-Z0-9_]*)\s*,\s*([A-Z][A-Z0-9_]*)', src)
        if m:
            c, s_, t = (resolved.get(g, "") for g in m.groups())
            cand = f"{c}.{s_}.{t}" if c.count(".") == 0 else f"{c}.{t}"
            if is_table(cand):
                dests.append(canon(cand))
    dests_primary = list(dests)

    # e) tablas intermedias creadas y leidas dentro del propio notebook.
    #    Codere las materializa como Delta reales (CREATE OR REPLACE TABLE), no como
    #    vistas temporales, asi que son nodos del linaje y hay que migrarlas.
    for pat in (
        r'CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_{][\w.{}]*)',
        r'saveAsTable\(\s*f?["\']([^"\']+)["\']',   # escritura directa del DataFrame
    ):
        for m in re.finditer(pat, src, re.I):
            v = resolve(m.group(1), env)
            if is_table(v):
                dests.append(canon(v))

    dests = sorted(set(dests))
    if not dests:
        notes.append("SIN DESTINO detectado")

    # ---- origenes ----
    srcs = set()
    candidates = set()   # combinaciones multi-valor, se validan en la 2a pasada

    # a) variables de tabla referenciadas en el cuerpo (SQL o read.table).
    #    Se quitan los DROP: una tabla que solo se borra no es un origen de datos.
    body = re.sub(r'DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?[A-Za-z_{][\w.{}]*', '', src, flags=re.I)
    used_vars = set(re.findall(r'\{([A-Z][A-Z0-9_]*)\}', body))
    used_vars |= set(re.findall(r'(?:read\.table|spark\.table)\(\s*([A-Z][A-Z0-9_]*)\s*\)', body))

    # Las plantillas genericas no interpolan la fuente: la declaran en SRC_* y la
    # pasan como argumento a dbutils.notebook.run(main_standard_process). Esas
    # variables son el enlace bronze->silver de ~400 tablas.
    used_vars |= {k for k in resolved if re.match(r'^(SRC|SOURCE|ORIGIN)_', k)}

    for vn in used_vars:
        if re.search(r'^(DST|DEST|TARGET|OUTPUT)', vn):
            continue
        v = resolved.get(vn)
        if v and is_table(v):
            srcs.add(canon(v))

    # b) nombres cualificados en el SQL.
    #    Se sustituyen primero TODAS las variables del cuerpo y despues se buscan
    #    los nombres. Asi se cubre tanto el literal completo como la composicion
    #    {CATALOG_VAR}.esquema.tabla, que es el patron dominante en las dims Gold.
    #    Se excluyen las lineas de declaracion: una constante TABLE_X = "cat.esq.tbl"
    #    que el notebook nunca llega a usar no es un origen.
    body_nodecl = ASSIGN_ANY.sub("", body)
    expanded = PLACE.sub(
        lambda m: resolved.get(m.group(1), m.group(0)) if m.group(1) in resolved else m.group(0),
        norm_placeholder(body_nodecl),
    )
    for m in FQN.finditer(expanded):
        full = m.group(0)
        if is_table(full):
            srcs.add(canon(full))

    #    Variables con varios valores posibles ({catalog_name}.{schema_name}.umnodes):
    #    se expanden todas las combinaciones y se validan despues contra el conjunto
    #    real de tablas, para no inventar pares que no existen.
    for m in re.finditer(r'\{(\w+)\}\.\{?(\w+)\}?\.(\w+)', norm_placeholder(body_nodecl)):
        v1, v2, tbl = m.groups()
        cats = {resolve(c, env).lower() for c in env_multi.get(v1, ())} or None
        schs = {s.lower() for s in env_multi.get(v2, ())} or (
            None if v2 in env_multi or "{" + v2 + "}" in m.group(0) else {v2.lower()}
        )
        # None = no resuelta; en la 2a pasada se casa contra las tablas que existen
        candidates.add((frozenset(cats) if cats else None,
                        frozenset(schs) if schs else None,
                        tbl.lower()))

    # quita la autoreferencia al destino principal (MERGE / lectura de checkpoint),
    # pero conserva las tablas temporales intra-script: son eslabones del linaje.
    srcs -= set(dests_primary)

    # las tablas de control de carga incremental no son linaje de datos
    srcs = {s for s in srcs if not s.endswith(".load_checkpoint")}

    # c) Volumes (ficheros) como fuente externa
    for m in re.finditer(r'/Volumes/\{?[A-Za-z_]*\}?([a-z_]+)/([a-z_0-9/]+)', src):
        srcs.add(f"[Volume] {m.group(1)}/{m.group(2)}")

    # ---- atribucion por sentencia ----
    # Un notebook que crea varias tablas no alimenta a todas con las mismas fuentes.
    # Se parte el cuerpo por cada CREATE TABLE y se atribuyen a cada destino solo las
    # tablas que aparecen en SU sentencia; lo que queda fuera va al destino principal.
    seg_src, seg_cand = segment_sources(body_nodecl, env, resolved, env_multi,
                                        set(dests), srcs)
    if seg_src:
        per_dest = {d: set(seg_src.get(d, ())) for d in dests}
        per_cand = {d: set(seg_cand.get(d, ())) for d in dests}
        # lo que no cae en ninguna sentencia CREATE pertenece al destino principal
        atribuido = set().union(*seg_src.values()) if seg_src else set()
        for d in dests_primary:
            per_dest[d] |= (srcs - atribuido)
            per_cand[d] |= candidates
    else:
        per_dest = {d: set(srcs) for d in dests}
        per_cand = {d: set(candidates) for d in dests}
    for d in list(per_dest):
        per_dest[d] = sorted(set(per_dest[d]) - {d})

    return dests, per_dest, notes, per_cand

# ---------------------------------------------------------------- recorrido
rows, diag = [], []
nfiles = 0
for dirpath, _dirs, files in os.walk(ROOT):
    if "qa_migration" in dirpath.replace("\\", "/"):
        continue
    for fn in files:
        if not fn.endswith(".py"):
            continue
        p = os.path.join(dirpath, fn)
        rel = os.path.relpath(p, ROOT).replace("\\", "/")
        nfiles += 1
        dests, srcs, notes, cands = analyze(p)
        if dests is None:
            diag.append(f"{rel}: {notes}")
            continue
        for d in dests:
            rows.append({"dest": d, "srcs": list(srcs.get(d, [])), "script": rel,
                         "cands": cands.get(d, set())})
        if notes:
            diag.append(f"{rel}: " + " ; ".join(notes) +
                        (f"  [destinos: {len(dests)}]" if dests else "  [sin origenes]"))

# 2a pasada: una combinacion {catalog}.{schema}.tabla solo se acepta si esa tabla
# existe de verdad en el lakehouse (la produce algun script o es capa terminal).
known = {r["dest"] for r in rows}
by_tbl = defaultdict(list)
for k in known:
    by_tbl[k.rsplit(".", 1)[-1]].append(k)

n_add = 0
for r in rows:
    add = set()
    for cats, schs, tbl in r.get("cands", ()):
        for cand in by_tbl.get(tbl, ()):
            cat, sch, _t = cand.split(".", 2)
            if cats is not None and cat not in cats:
                continue
            if schs is not None and sch not in schs:
                continue
            if cand != r["dest"]:
                add.add(cand)
    new = add - set(r["srcs"])
    if new:
        r["srcs"] = sorted(set(r["srcs"]) | new)
        n_add += len(new)
print(f"Combinaciones multi-valor validadas: {n_add}")

with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f, quoting=csv.QUOTE_ALL)
    w.writerow(["tabla_destino", "tablas_origen", "script"])
    for r in sorted(rows, key=lambda x: (x["dest"], x["script"])):
        w.writerow([r["dest"], " | ".join(r["srcs"]), r["script"]])

with open(OUT_DIAG, "w", encoding="utf-8") as f:
    f.write(f"Ficheros .py analizados: {nfiles}\n")
    f.write(f"Pares (destino, script) extraidos: {len(rows)}\n")
    f.write(f"Tablas destino distintas: {len({r['dest'] for r in rows})}\n\n")
    f.write("== Scripts con incidencias ==\n")
    for d in diag:
        f.write(d + "\n")

print(f"Ficheros analizados : {nfiles}")
print(f"Filas extraidas     : {len(rows)}")
print(f"Destinos distintos  : {len({r['dest'] for r in rows})}")
print(f"Scripts con avisos  : {len(diag)}")
print(f"\nCSV : {OUT_CSV}")
print(f"Diag: {OUT_DIAG}")
