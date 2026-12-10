#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Inventario a nivel de COLUMNA de las tablas de traders/trading.

No vuelve a extraer el linaje (eso ya esta en linaje_traders.csv, que este
script lee pero NO toca ni regenera). Para cada tabla rastrea de nuevo el
codigo fuente de los scripts que la escriben (campo "scripts" del CSV de
linaje) para sacar lo que SI se puede determinar de forma estatica:

  columna, tipo, nullable   -> de CREATE TABLE explicitos, de diccionarios de
                               mapeo columna->tipo, de la proyeccion final de
                               un SELECT, o de las funciones de auditoria de
                               core.library (hashcode/insert_date/... tienen
                               nombre y tipo fijos en su codigo).
  es_pk                     -> cruzando LST_KEY/PRIMARY_KEY/MERGE_KEYS (o el
                               parametro primary_keys del workflow) contra las
                               columnas encontradas.
  fk_referencia/fk_evidencia -> de condiciones JOIN ... ON a.col = b.col; la
                               evidencia es siempre el texto literal del ON.
                               Se descartan las autorreferencias del propio
                               MERGE (delta_table.x = source.x no es una FK).
  job_databricks,
  frecuencia_actualizacion   -> del job y el quartz_cron_expression del .yml
                               que llama a ese notebook.
  tipo_carga, detalle_carga -> del write_mode/widgets del .yml o de las
                               llamadas MERGE/INSERT OVERWRITE/CREATE OR
                               REPLACE detectadas en el codigo.
  descripcion                -> solo si la tabla aparece en el catalogo
                               maestros_css_databricks.csv (descripciones ya
                               escritas a mano por el equipo), nunca inventada.

num_filas, tamano_gb, fecha_volumetria, frecuencia_observada y
tipo_carga_observado NO estan en ningun fichero del repositorio: exigen
consultar Unity Catalog o el historial de ejecuciones de los jobs. Se dejan en
blanco (nunca se inventan) y se listan en el diagnostico para rellenarlas a
mano o por una integracion aparte.

Cuando una tabla no tiene ninguna columna determinable de forma estatica (el
caso mas comun: un SELECT * o un esquema que llega por parametro), se escribe
una unica fila con columna = "(no determinable desde el codigo estatico)" en
vez de inventar nombres. Cuando solo se detectan las columnas de auditoria
(hashcode/insert_date/...) se escribe esa fila igualmente, pero se marca en
el diagnostico como cobertura PARCIAL: la tabla real tiene mas columnas de
negocio que no se pueden leer del codigo (llegan por joins/withColumn de
DataFrame, no por SQL literal).

Salidas, junto a este script:
  catalogo_columnas.csv              el inventario, una fila por columna
  catalogo_columnas_diagnostico.txt  que se ha podido determinar y que no

Uso:  python3 generar_catalogo_columnas.py
"""
import csv
import os
import re
import sys
from collections import defaultdict

import extraer_linaje as EX   # reutiliza strip_prose, resolve, canon, yml_tasks...

SCR = os.path.dirname(os.path.abspath(__file__))
IN_LINAJE = os.path.join(SCR, "linaje_traders.csv")
IN_MAESTROS = os.path.join(SCR, "maestros_css_databricks.csv")
OUT_CSV = os.path.join(SCR, "catalogo_columnas.csv")
OUT_DIAG = os.path.join(SCR, "catalogo_columnas_diagnostico.txt")

CAMPOS = [
    "tabla_completa", "capa", "columna", "tipo", "nullable", "descripcion",
    "script_origen", "es_pk", "tablas_origen", "fk_referencia", "fk_evidencia",
    "job_databricks", "frecuencia_actualizacion", "tipo_carga", "detalle_carga",
    "num_filas", "tamano_gb", "fecha_volumetria", "frecuencia_observada",
    "tipo_carga_observado",
]
NO_DETERMINABLE = "(no determinable desde el codigo estatico)"
PENDIENTE = ""   # exige Unity Catalog / historial de jobs; nunca se inventa

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


# ------------------------------------------------------------- utilidades
def balanced(s, start):
    """Indice justo despues del parentesis que cierra el que abre en start."""
    depth = 0
    for i in range(start, len(s)):
        if s[i] == "(":
            depth += 1
        elif s[i] == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def top_level_split(s, sep=","):
    """Divide por sep ignorando el que cae dentro de parentesis o comillas."""
    out, depth, cur, quote = [], 0, [], None
    i = 0
    while i < len(s):
        c = s[i]
        if quote:
            cur.append(c)
            if c == quote and s[i - 1] != "\\":
                quote = None
        elif c in "'\"":
            quote = c
            cur.append(c)
        elif c == "(":
            depth += 1
            cur.append(c)
        elif c == ")":
            depth -= 1
            cur.append(c)
        elif c == sep and depth == 0:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(c)
        i += 1
    out.append("".join(cur))
    return out


# ----------------------------------------------------- a) CREATE TABLE (...)
CREATE_TABLE_OPEN = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?[\w.{}]+\s*\(",
    re.I)
CONSTRAINT_KW = ("PRIMARY", "FOREIGN", "CONSTRAINT", "CHECK", "UNIQUE")


def cols_from_create_table(src):
    cols = []
    for m in CREATE_TABLE_OPEN.finditer(src):
        open_paren = m.end() - 1
        close = balanced(src, open_paren)
        if close < 0:
            continue
        body = src[open_paren + 1:close]
        for entry in top_level_split(body):
            entry = entry.strip()
            if not entry:
                continue
            first = entry.split(None, 1)[0].strip("`").upper()
            if first in CONSTRAINT_KW:
                continue
            mm = re.match(r"`?([A-Za-z_]\w*)`?\s+([A-Za-z][\w<>(),\s]*?)"
                         r"(?:\s+(NOT\s+NULL))?\s*(?:COMMENT\s+'.*)?$",
                         entry, re.I | re.S)
            if not mm:
                continue
            name, tipo, notnull = mm.group(1), mm.group(2).strip(), mm.group(3)
            tipo = re.sub(r"\s+", " ", tipo).rstrip(",").strip()
            cols.append((name.lower(), tipo.upper(), not bool(notnull)))
    return cols


# ------------------------------------------------- b) dict "src": ("dst","tipo")
COLUMN_MAPPING = re.compile(
    r'"[\w]+"\s*:\s*\(\s*"([a-zA-Z_]\w*)"\s*,\s*"(\w+)"\s*\)')


def cols_from_mapping_dict(src):
    return [(dst.lower(), tipo.upper(), None) for dst, tipo in COLUMN_MAPPING.findall(src)]


# --------------------------------------------- c) proyeccion del SELECT final
def outer_select_columns(sql):
    """Columnas de el `SELECT <lista> FROM ...` de nivel superior de un SQL.

    Busca el primer SELECT y, contando parentesis, el FROM que le corresponde
    en su mismo nivel (no uno de una subconsulta). None si no es un listado
    explicito (SELECT *, DISTINCT * o algo que no se puede partir con
    seguridad): mejor no determinable que una columna inventada.
    """
    m = re.search(r"\bSELECT\b", sql, re.I)
    if not m:
        return None
    i, depth = m.end(), 0
    while i < len(sql):
        c = sql[i]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth < 0:
                return None
        elif depth == 0 and sql[i:i + 4].upper() == "FROM" and \
                (i == 0 or not sql[i - 1].isalnum()) and \
                (i + 4 >= len(sql) or not sql[i + 4].isalnum()):
            proyeccion = sql[m.end():i]
            break
        i += 1
    else:
        return None
    proyeccion = proyeccion.strip()
    if re.match(r"^(DISTINCT\s+)?\*$", proyeccion, re.I):
        return None
    cols = []
    for expr in top_level_split(proyeccion):
        expr = expr.strip().strip("\n").strip()
        if not expr:
            continue
        mm = re.search(r"\bAS\s+`?([A-Za-z_]\w*)`?\s*$", expr, re.I)
        if mm:
            name = mm.group(1)
        else:
            tail = expr.split(".")[-1].strip("` \n\t")
            name = tail if IDENT.match(tail) else None
        if not name or not IDENT.match(name):
            return None          # una expresion no resoluble invalida todo el listado
        cols.append(name.lower())
    if not (1 <= len(cols) <= 80):
        return None
    return cols


ASSIGN_SQL_HEAD = re.compile(r'^[ \t]*\w+\s*=\s*spark\.sql\(\s*f?"""', re.M)


def sql_blocks(src):
    """Contenido de cada `VAR = spark.sql(f\"\"\"...\"\"\")` del fichero.

    Busqueda literal (str.find), no regex: con muchos bloques de este tipo en
    el mismo fichero, una regex con (.*?) en modo DOTALL para capturar el SQL
    completo degenera en backtracking catastrofico (minutos por fichero).
    """
    out = []
    for m in ASSIGN_SQL_HEAD.finditer(src):
        fin = src.find('"""', m.end())
        if fin != -1:
            out.append(src[m.end():fin])
    return out


def cols_from_final_select(src):
    for sql in reversed(sql_blocks(src)):   # la ultima asignacion suele ser la que se escribe
        cols = outer_select_columns(sql)
        if cols:
            return [(c, None, None) for c in cols]
    return []


# --------------------------------------------------- d) columnas de auditoria
AUDIT_FUNCS = {
    "add_audit_columns": [("hashcode", "STRING", None),
                          ("insert_date", "TIMESTAMP", False),
                          ("update_date", "TIMESTAMP", False)],
    "playtech_add_audit_columns": [("audit_creation_date", "TIMESTAMP", False),
                                   ("audit_modification_date", "TIMESTAMP", False)],
}
AUDIT_COL_NAMES = {n for added in AUDIT_FUNCS.values() for n, _t, _nn in added}


def cols_from_audit_helpers(src):
    cols = []
    for fn, added in AUDIT_FUNCS.items():
        if re.search(rf"\b{fn}\(", src):
            cols += added
    return cols


# ------------------------------------------------------------- e) claves (PK)
KEY_VAR = re.compile(
    r"\b(?:LST_KEY|LIST_KEY|PRIMARY_KEY|MERGE_KEYS?)\s*=\s*"
    r"(\[[^\]]*\]|\"[^\"]*\"|'[^']*')", re.I)
STR_LIT = re.compile(r"""["']([A-Za-z_]\w*)["']""")


def keys_from_code(src):
    keys = set()
    for m in KEY_VAR.finditer(src):
        keys |= {s.lower() for s in STR_LIT.findall(m.group(1))}
    return keys


# ------------------------------------------------------------- f) FK (JOIN..ON)
JOIN_HEAD = re.compile(r"\bJOIN\s+([\w.{}]+)\s+(?:AS\s+)?(\w+)?\s*\n?\s*ON\b", re.I)
EQ_COLS = re.compile(r"(\w+)\.(\w+)\s*=\s*(\w+)\.(\w+)")
FROM_JOIN_ALIAS = re.compile(
    r"\b(?:FROM|JOIN)\s+([\w.{}]+)\s+(?:AS\s+)?(\w+)\b", re.I)
STOP_ON = re.compile(
    r"\b(?:LEFT|RIGHT|INNER|FULL|JOIN|WHERE|GROUP\s+BY|ORDER\s+BY|UNION)\b", re.I)


def extraer_on(src, inicio):
    """Texto de la condicion ON a partir de `inicio`, con un escaner manual.

    Nada de regex con (.*?) sobre el resto del fichero (eso es justo lo que
    provocaba el backtracking catastrofico en cols_from_final_select): se
    avanza caracter a caracter contando parentesis y se corta en el primer
    ) que sobra, en la primera palabra clave de corte, en el cierre de la
    cadena ("\"\"\") o a los 260 caracteres, lo que llegue antes.
    """
    depth, i, limite = 0, inicio, min(len(src), inicio + 260)
    while i < limite:
        c = src[i]
        if c == "(":
            depth += 1
        elif c == ")":
            if depth == 0:
                break
            depth -= 1
        elif src[i:i + 3] == '"""':
            break
        elif depth == 0:
            m = STOP_ON.match(src, i)
            if m:
                break
        i += 1
    return src[inicio:i]


def fks_from_code(src, env, resolved, tabla_propia):
    """[(col_local, fk_referencia_o_None, evidencia_literal), ...]

    tabla_propia es la tabla que escribe este script (canon()): una condicion
    MERGE ... ON delta_table.x = source.x compara la tabla consigo misma (la
    vista temporal de origen), no es una FK y se descarta.
    """
    out = []
    alias_tabla = {}
    for tabla_tok, alias in FROM_JOIN_ALIAS.findall(src):
        if alias:
            alias_tabla.setdefault(alias.lower(), tabla_tok)

    def resuelve(tok):
        v = resolved.get(tok) or EX.resolve(tok, env)
        return EX.canon(v) if EX.is_table(v) else None

    for m in JOIN_HEAD.finditer(src):
        tabla_tok, alias = m.groups()
        on = re.sub(r"\s+", " ", extraer_on(src, m.end())).strip()
        joined_fqn = resuelve(tabla_tok)
        alias_tabla.setdefault((alias or "").lower(), tabla_tok)
        for a1, c1, a2, c2 in EQ_COLS.findall(on):
            a1l, a2l = a1.lower(), a2.lower()
            if alias and a2l == alias.lower():
                local_col, ref_tok, ref_col = c1, tabla_tok, c2
            elif alias and a1l == alias.lower():
                local_col, ref_tok, ref_col = c2, tabla_tok, c1
            elif a2l in alias_tabla:
                local_col, ref_tok, ref_col = c1, alias_tabla[a2l], c2
            elif a1l in alias_tabla:
                local_col, ref_tok, ref_col = c2, alias_tabla[a1l], c1
            else:
                continue
            ref_fqn = joined_fqn if ref_tok == tabla_tok else resuelve(ref_tok)
            # MERGE ... AS delta_table ... ON delta_table.x = source.x: la
            # condicion de MERGE es el emparejamiento consigo misma, no una FK.
            if ref_fqn and ref_fqn == tabla_propia:
                continue
            fk_ref = f"{ref_fqn}.{ref_col.lower()}" if ref_fqn else ""
            out.append((local_col.lower(), fk_ref, on[:260]))
    return out


# --------------------------------------------------------- g) carga / cadencia
def detalle_carga(src):
    etiquetas = []
    if re.search(r"\bmerge_data\w*\(|MERGE\s+(?:WITH\s+SCHEMA\s+EVOLUTION\s+)?INTO\b", src, re.I):
        etiquetas.append("MERGE por clave")
    if re.search(r"\bINSERT\s+OVERWRITE\b", src, re.I):
        etiquetas.append("INSERT OVERWRITE")
    if re.search(r"\binsert_data_uc_schema_evolution_append\(", src):
        etiquetas.append("INSERT append")
    if not etiquetas and re.search(r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\b", src, re.I):
        etiquetas.append("CREATE (OR REPLACE) TABLE")
    return " | ".join(dict.fromkeys(etiquetas))


# ------------------------------------------------------- lectura de entradas
def leer_linaje():
    if not os.path.isfile(IN_LINAJE):
        sys.exit("Falta linaje_traders.csv. Ejecuta antes extraer_linaje.py")
    return list(csv.DictReader(open(IN_LINAJE, encoding="utf-8")))


def leer_descripciones():
    """Ubicacion -> Descripcion del catalogo ya escrito a mano por el equipo."""
    if not os.path.isfile(IN_MAESTROS):
        return {}
    out = {}
    for r in csv.DictReader(open(IN_MAESTROS, encoding="utf-8"), delimiter=";"):
        ubic = (r.get("Ubicacion") or "").strip()
        desc = (r.get("Descripcion") or "").strip()
        if ubic.count(".") >= 2 and desc:
            out[EX.canon(ubic)] = desc
    return out


def mapa_jobs():
    """script relativo -> lista de (job, cron, params) de cada .yml que lo llama."""
    ymls = []
    for dirpath, _d, fns in os.walk(EX.ROOT):
        rel_dir = "/" + os.path.relpath(dirpath, EX.ROOT).replace("\\", "/") + "/"
        if any(sk in rel_dir for sk in EX.SKIP_PARTS):
            continue
        ymls += [os.path.join(dirpath, fn) for fn in fns if fn.endswith((".yml", ".yaml"))]

    by_key = defaultdict(list)
    for dirpath, _d, fns in os.walk(EX.ROOT):
        rel_dir = "/" + os.path.relpath(dirpath, EX.ROOT).replace("\\", "/") + "/"
        if any(sk in rel_dir for sk in EX.SKIP_PARTS):
            continue
        for fn in fns:
            if fn.endswith(".py"):
                p = os.path.join(dirpath, fn)
                rel = os.path.relpath(p, EX.ROOT).replace("\\", "/")
                by_key[rel[:-3].lower()].append(rel)

    out = defaultdict(list)
    for y in ymls:
        tasks, _diag = EX.yml_tasks(y)
        for nb, params, job, cron in tasks:
            key = EX.nb_key(nb)
            hits = [r for k, rs in by_key.items()
                    if k.endswith(key) or key.endswith(k) for r in rs]
            if len(hits) == 1:
                out[hits[0]].append((job, cron, params))
    return out


# ------------------------------------------------------------------ principal
def main():
    linaje = leer_linaje()
    descripciones = leer_descripciones()
    jobs_por_script = mapa_jobs()

    filas = []
    sin_columnas, con_pk, con_fk, con_job, con_cron, con_desc = [], [], [], [], [], []
    solo_auditoria = []   # cobertura parcial: solo se vieron hashcode/insert_date/...

    for r in linaje:
        tabla = r["tabla_destino"]
        capa = EX.layer_of(tabla) or ""
        scripts = [s.strip() for s in r["scripts"].split("|") if s.strip()]
        tablas_origen = r["tablas_origen"]

        columnas = {}           # nombre -> [tipo, nullable]
        keys_declaradas = set()
        fks = []
        jobs, crons, modos = set(), set(), set()
        detalles = set()
        raw = ""

        for rel_script in scripts:
            path = os.path.join(EX.ROOT, rel_script)
            try:
                raw = open(path, encoding="utf-8", errors="replace").read()
            except Exception:
                continue
            raw = raw.replace("\r\n", "\n").replace("\r", "\n")
            src = EX.strip_sql_comments(raw) if rel_script.endswith(".sql") \
                else EX.strip_prose(raw)

            # Prioridad por fiabilidad: un CREATE TABLE explicito o un dict de
            # mapeo documentan el esquema real. El SELECT final es un ultimo
            # recurso (best-effort) y solo se usa cuando no hay nada mejor:
            # si se combinara siempre con el CREATE TABLE, una query de
            # validacion al final del script (p.ej. "SELECT COUNT(*) AS cnt"
            # de una migracion) se cuela como si fuera una columna real.
            principal = cols_from_create_table(src) or cols_from_mapping_dict(src)
            if not principal:
                principal = cols_from_final_select(src)
            for nombre, tipo, nn in principal + cols_from_audit_helpers(src):
                cur = columnas.setdefault(nombre, [None, None])
                if tipo and not cur[0]:
                    cur[0] = tipo
                if nn is not None and cur[1] is None:
                    cur[1] = nn

            keys_declaradas |= keys_from_code(src)
            env, _notes = EX.build_env(src, {})
            resolved = {k: EX.resolve(v, env) for k, v in env.items()}
            fks += fks_from_code(src, env, resolved, tabla)
            d = detalle_carga(src)
            if d:
                detalles.add(d)

            for job, cron, params in jobs_por_script.get(rel_script, ()):
                jobs.add(job)
                if cron:
                    crons.add(cron)
                pk_param = params.get("primary_keys")
                if pk_param:
                    keys_declaradas |= {k.strip().lower() for k in pk_param.split(",") if k.strip()}
                wm = params.get("write_mode")
                if wm:
                    modos.add(wm)

        if not modos and scripts:
            m = re.search(r'dbutils\.widgets\.dropdown\(\s*"MODE"\s*,\s*"(\w+)"', raw)
            if m:
                modos.add(m.group(1))

        fk_por_col = defaultdict(list)
        for col, ref, ev in fks:
            if col in columnas:
                fk_por_col[col].append((ref, ev))

        if columnas and set(columnas) <= AUDIT_COL_NAMES:
            # Solo se ven las columnas de auditoria que anade core.library:
            # las columnas de negocio llegan por operaciones del DataFrame
            # (joins, withColumn, CSV con inferSchema...) que no se pueden
            # leer de forma estatica. La tabla seguro que tiene mas columnas.
            solo_auditoria.append(tabla)

        if not columnas:
            sin_columnas.append(tabla)
            filas.append({
                "tabla_completa": tabla, "capa": capa,
                "columna": NO_DETERMINABLE, "tipo": PENDIENTE, "nullable": PENDIENTE,
                "descripcion": descripciones.get(tabla, PENDIENTE),
                "script_origen": " | ".join(scripts), "es_pk": PENDIENTE,
                "tablas_origen": tablas_origen,
                "fk_referencia": PENDIENTE, "fk_evidencia": PENDIENTE,
                "job_databricks": " | ".join(sorted(jobs)),
                "frecuencia_actualizacion": " | ".join(sorted(crons)),
                "tipo_carga": " | ".join(sorted(modos)),
                "detalle_carga": " | ".join(sorted(detalles)),
                "num_filas": PENDIENTE, "tamano_gb": PENDIENTE,
                "fecha_volumetria": PENDIENTE, "frecuencia_observada": PENDIENTE,
                "tipo_carga_observado": PENDIENTE,
            })
        else:
            for nombre in sorted(columnas):
                tipo, nullable = columnas[nombre]
                es_pk = nombre in keys_declaradas
                refs = fk_por_col.get(nombre, [])
                filas.append({
                    "tabla_completa": tabla, "capa": capa,
                    "columna": nombre,
                    "tipo": tipo or PENDIENTE,
                    "nullable": ("NO" if nullable is False else
                                "SI" if nullable is True else PENDIENTE),
                    "descripcion": descripciones.get(tabla, PENDIENTE),
                    "script_origen": " | ".join(scripts),
                    "es_pk": "SI" if es_pk else "NO",
                    "tablas_origen": tablas_origen,
                    "fk_referencia": " | ".join(dict.fromkeys(ref for ref, _ev in refs if ref)),
                    "fk_evidencia": " | ".join(dict.fromkeys(ev for _ref, ev in refs)),
                    "job_databricks": " | ".join(sorted(jobs)),
                    "frecuencia_actualizacion": " | ".join(sorted(crons)),
                    "tipo_carga": " | ".join(sorted(modos)),
                    "detalle_carga": " | ".join(sorted(detalles)),
                    "num_filas": PENDIENTE, "tamano_gb": PENDIENTE,
                    "fecha_volumetria": PENDIENTE, "frecuencia_observada": PENDIENTE,
                    "tipo_carga_observado": PENDIENTE,
                })
            if any(nombre in keys_declaradas for nombre in columnas):
                con_pk.append(tabla)
            if any(fk_por_col.get(n) for n in columnas):
                con_fk.append(tabla)
        if jobs:
            con_job.append(tabla)
        if crons:
            con_cron.append(tabla)
        if tabla in descripciones:
            con_desc.append(tabla)

    with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAMPOS, quoting=csv.QUOTE_ALL)
        w.writeheader()
        w.writerows(filas)

    with open(OUT_DIAG, "w", encoding="utf-8") as f:
        W = lambda s="": f.write(s + "\n")
        W("INFORME - catalogo de columnas (traders)")
        W("=" * 56)
        W(f"Tablas en linaje_traders.csv         : {len(linaje)}")
        W(f"Filas escritas en catalogo_columnas.csv: {len(filas)}")
        W(f"Tablas con columnas determinadas      : {len(linaje) - len(sin_columnas)}")
        W(f"Tablas SIN columnas determinables     : {len(sin_columnas)}")
        W(f"Tablas con alguna PK identificada     : {len(con_pk)}")
        W(f"Tablas con alguna FK identificada     : {len(con_fk)}")
        W(f"Tablas con job de Databricks asociado : {len(con_job)}")
        W(f"Tablas con cron (frecuencia) asociado : {len(con_cron)}")
        W(f"Tablas con descripcion (maestros_css) : {len(con_desc)}")
        W(f"Tablas con cobertura PARCIAL (solo audit) : {len(solo_auditoria)}")
        W()
        W("== Campos que NUNCA se rellenan desde el repositorio ==")
        W("   (exigen consultar Unity Catalog o el historial de ejecuciones de los jobs;")
        W("    se dejan en blanco para no inventar un dato)")
        W("  num_filas, tamano_gb, fecha_volumetria, frecuencia_observada, tipo_carga_observado")
        W()
        W("== Tablas sin ninguna columna determinable desde el codigo estatico ==")
        for t in sorted(sin_columnas):
            W(f"  {t}")
        W()
        W("== Tablas con cobertura PARCIAL: solo se ven las columnas de auditoria ==")
        W("   (hashcode/insert_date/... de core.library; las columnas de negocio llegan")
        W("    por operaciones de DataFrame -joins, withColumn, CSV con inferSchema- que")
        W("    no se pueden leer de forma estatica: la tabla real tiene mas columnas)")
        for t in sorted(solo_auditoria):
            W(f"  {t}")

    print(f"Tablas            : {len(linaje)}")
    print(f"Filas (columnas)  : {len(filas)}")
    print(f"Sin columnas      : {len(sin_columnas)}")
    print(f"Con PK            : {len(con_pk)}")
    print(f"Con FK            : {len(con_fk)}")
    print(f"Con job asociado  : {len(con_job)}")
    print(f"Con cron          : {len(con_cron)}")
    print(f"Con descripcion   : {len(con_desc)}")
    print(f"Solo audit (parcial): {len(solo_auditoria)}")
    print(f"\nCSV : {OUT_CSV}")
    print(f"Diag: {OUT_DIAG}")


if __name__ == "__main__":
    main()
