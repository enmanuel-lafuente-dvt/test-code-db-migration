#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Paso 2 de 2 - GENERACION del diagrama interactivo de linaje de traders.

Lee los CSV que deja extraer_linaje.py y escribe un HTML autocontenido con
Cytoscape.js 3.28 (cdnjs) y layout 'preset': las posiciones se calculan aqui,
en Python, no en el navegador.

Estructura: cinco columnas fijas de izquierda a derecha
    ORIGEN | BRONZE | SILVER | SILVER STAGING | GOLD
La capa sale del catalogo de la tabla. ORIGEN son los sistemas externos
(BD SQL Server, API, ficheros): las tablas federadas ya vienen plegadas en su
sistema desde la extraccion.

Dentro de cada columna los nodos se ordenan para minimizar los cruces de
aristas (baricentro + regresion isotonica + intercambios de vecinos).

Uso:  python3 generar_linaje.py
"""
import csv
import json
import os
import sys
import time
from collections import defaultdict

SCR = os.path.dirname(os.path.abspath(__file__))
IN_CSV = os.path.join(SCR, "linaje_traders.csv")
IN_SYS = os.path.join(SCR, "linaje_traders_sistemas.csv")
OUT = os.path.join(SCR, "linaje_traders.html")
OUT_ART = os.path.join(SCR, "linaje_traders_artifact.html")

COLS = ["origen", "bronze", "silver", "staging", "gold"]
COLNAME = {"origen": "ORIGEN", "bronze": "BRONZE", "silver": "SILVER",
           "staging": "SILVER STAGING", "gold": "GOLD"}
XS = {"origen": 0, "bronze": 460, "silver": 920, "staging": 1380, "gold": 1840}
STEP = 58
NODE_W = 340
WRAP = 52

# Catalogos del modelo anterior que algun notebook sigue usando. Se les asigna
# capa para no perder el nodo, pero el diagrama lo avisa.
LEGACY_LAYER = (("stnd_", "silver"), ("pre_enrch_", "gold"), ("enrch_", "gold"))


def col_of_table(t):
    """Columna a partir del catalogo. None = fuera del modelo de 5 capas."""
    cat = t.split(".", 1)[0]
    if cat.startswith("bronze_"):
        return "bronze"
    if cat.startswith("silver_staging"):
        return "staging"
    if cat.startswith("silver_"):
        return "silver"
    if cat.startswith("gold_"):
        return "gold"
    for pfx, col in LEGACY_LAYER:
        if cat.startswith(pfx):
            return col
    return None


def is_legacy(t):
    return t.split(".", 1)[0].startswith(tuple(p for p, _c in LEGACY_LAYER))


# ------------------------------------------------------------------- lectura
def read_inputs():
    for p in (IN_CSV, IN_SYS):
        if not os.path.isfile(p):
            sys.exit(f"Falta {os.path.basename(p)}. Ejecuta antes extraer_linaje.py")
    rows = list(csv.DictReader(open(IN_CSV, encoding="utf-8")))
    systems = {}
    for r in csv.DictReader(open(IN_SYS, encoding="utf-8")):
        systems[r["id_sistema"]] = {
            "label": r["etiqueta"], "short": r["corto"], "engine": r["motor"],
            "detail": r["detalle"], "cls": r["clase"], "order": int(r["orden"]),
            "remote": [x.strip() for x in r["objetos_remotos"].split(" | ") if x.strip()],
        }
    return rows, systems


def split_list(s):
    return [x.strip() for x in s.split(" | ") if x.strip()]


# ------------------------------------------------------------------- estilos
# (fondo, borde, texto) por familia. El borde es lo que distingue la familia.
FAM = {
    "bgt_madrid":   ("#431407", "#fb923c", "#fed7aa"),
    "bgt_valencia": ("#431407", "#f97316", "#fed7aa"),
    "bgt_victoria": ("#431407", "#ea580c", "#fed7aa"),
    "bgt_viena":    ("#431407", "#fbbf24", "#fef3c7"),
    "playtech":     ("#172554", "#38bdf8", "#bae6fd"),
    "dynamics":     ("#172554", "#818cf8", "#c7d2fe"),
    "area":         ("#172554", "#14b8a6", "#99f6e4"),
    "silver_otro":  ("#172554", "#60a5fa", "#bfdbfe"),
    "stg_trader":   ("#2e1065", "#c4b5fd", "#ede9fe"),
    "stg_bgt":      ("#2e1065", "#8b5cf6", "#ddd6fe"),
    "stg_online":   ("#2e1065", "#a78bfa", "#ede9fe"),
    "stg_otro":     ("#2e1065", "#6d28d9", "#ddd6fe"),
    "gold_dim":     ("#052e16", "#22c55e", "#bbf7d0"),
    "gold_fact":    ("#451a03", "#f59e0b", "#fde68a"),
    "gold_otra":    ("#083344", "#06b6d4", "#a5f3fc"),
}
# Sistemas origen por clase
SCLASS = {
    "db":      ("#0c4a6e", "#38bdf8", "#e0f2fe", "solid"),
    "api":     ("#14532d", "#4ade80", "#dcfce7", "solid"),
    "file":    ("#713f12", "#facc15", "#fef9c3", "solid"),
    "unknown": ("#3f0d0d", "#f87171", "#fee2e2", "dashed"),
}
AVISO = "#f87171"       # borde discontinuo: sin productor u origen no determinado

FAM_LABEL = {
    "bgt_madrid": "BGT Madrid", "bgt_valencia": "BGT Valencia",
    "bgt_victoria": "BGT Victoria", "bgt_viena": "BGT Viena",
    "playtech": "Playtech", "dynamics": "Dynamics CRM", "area": "Area / traders",
    "silver_otro": "Otros", "stg_trader": "trader", "stg_bgt": "bgt",
    "stg_online": "online", "stg_otro": "otros esquemas",
    "gold_dim": "Dimensiones", "gold_fact": "Hechos", "gold_otra": "Otras",
}
LEG_GROUPS = [
    ("Bronze", ["bgt_madrid", "bgt_valencia", "bgt_victoria", "bgt_viena", "playtech"]),
    ("Silver", ["bgt_madrid", "bgt_valencia", "bgt_victoria", "bgt_viena",
                "playtech", "dynamics", "area", "silver_otro"]),
    ("Silver staging", ["stg_trader", "stg_bgt", "stg_online", "stg_otro"]),
    ("Gold", ["gold_dim", "gold_fact", "gold_otra"]),
]


def fam_of(t):
    """Familia de una tabla: el sistema del que viene o el area funcional."""
    cat, sch, name = (t.split(".") + ["", ""])[:3]
    if cat.startswith(("bronze_bgt_", "silver_bgt_")):
        return "bgt_" + cat.rsplit("_", 1)[-1]
    if "playtech" in cat:
        return "playtech"
    if "dynamics" in cat:
        return "dynamics"
    if cat.endswith("_area"):
        return "area"
    if cat.startswith("silver_staging"):
        return {"trader": "stg_trader", "bgt": "stg_bgt",
                "online": "stg_online"}.get(sch, "stg_otro")
    if col_of_table(t) == "gold":
        if name.startswith("dim"):
            return "gold_dim"
        if name.startswith("fact"):
            return "gold_fact"
        return "gold_otra"
    return "silver_otro"


# ------------------------------------------------------- orden y posiciones
def inversions(seq):
    """Cruces entre dos capas = inversiones de la secuencia de destinos."""
    if len(seq) < 2:
        return 0
    mid = len(seq) // 2
    left, right = seq[:mid], seq[mid:]
    n = inversions(left) + inversions(right)
    i = j = 0
    while i < len(left) and j < len(right):
        if left[i] <= right[j]:
            i += 1
        else:
            n += len(left) - i
            j += 1
    return n


def pava_median(targets):
    """y_i >= y_(i-1) + STEP lo mas cerca posible de targets, por mediana.

    Regresion isotonica en L1 (pool adjacent violators). Con minimos cuadrados
    una sola arista atipica arrastra el tramo entero; con la mediana el bloque
    se queda a la altura de la mayoria de sus aristas.
    """
    def med(vs):
        s = sorted(vs)
        return s[(len(s) - 1) // 2]

    blocks = []
    for i, v in enumerate(targets):
        blocks.append([[v - i * STEP], v - i * STEP])
        while len(blocks) > 1 and blocks[-2][1] > blocks[-1][1]:
            b2, b1 = blocks.pop(), blocks.pop()
            vs = b1[0] + b2[0]
            blocks.append([vs, med(vs)])
    out = []
    for vs, m in blocks:
        out.extend([m] * len(vs))
    return [v + i * STEP for i, v in enumerate(out)]


def layout(order, nbr, edges, col_of):
    """Ordena cada columna para minimizar cruces y devuelve la y de cada nodo.

    Barrido de baricentro de Sugiyama en las dos direcciones (hacia la derecha
    mirando a los padres, hacia la izquierda mirando a los hijos), alternando
    media y mediana, y despues intercambios de vecinos adyacentes mientras
    bajen los cruces. Se queda con el mejor orden visto, no con el ultimo.
    """
    spans = defaultdict(list)
    izq, der = defaultdict(list), defaultdict(list)
    for a, b in edges:
        xa, xb = XS[col_of[a]], XS[col_of[b]]
        if xa == xb:
            continue                       # arista intra-columna: se dibuja en arco
        spans[(min(xa, xb), max(xa, xb))].append((a, b) if xa < xb else (b, a))
        if xa < xb:
            der[a].append(b)
            izq[b].append(a)
        else:
            der[b].append(a)
            izq[a].append(b)

    def crossings(y):
        """Cruces por pares de columnas = inversiones de cada haz de aristas."""
        total = 0
        for lst in spans.values():
            lst.sort(key=lambda e: (y[e[0]], y[e[1]]))
            total += inversions([y[b] for _a, b in lst])
        return total

    # Arranque: SILVER es la columna mas poblada y fija la escala vertical.
    y = {}
    for i, n in enumerate(order["silver"]):
        y[n] = (i - (len(order["silver"]) - 1) / 2) * STEP
    alto = max(1, len(order["silver"]) - 1) * STEP
    for c in COLS:
        if c == "silver":
            continue
        for i, n in enumerate(order[c]):
            y[n] = (i / max(1, len(order[c]) - 1) - 0.5) * alto

    def sweep(c, lado, mediana):
        tg = {}
        for n in order[c]:
            vs = sorted([y[m] for m in lado[n]] or [y[m] for m in nbr[n]])
            if not vs:
                tg[n] = y[n]
            elif mediana:
                tg[n] = (vs[(len(vs) - 1) // 2] + vs[len(vs) // 2]) / 2
            else:
                tg[n] = sum(vs) / len(vs)
        order[c] = sorted(order[c], key=lambda n: (tg[n], n))
        for n, v in zip(order[c], pava_median([tg[n] for n in order[c]])):
            y[n] = v

    best = (crossings(y), {c: list(v) for c, v in order.items()}, dict(y))
    print(f"  cruces con el orden alfabetico       : {best[0]}")
    for it in range(80):
        mediana = (it // 2) % 2 == 1
        if it % 2 == 0:
            for c in COLS[1:]:
                sweep(c, izq, mediana)
        else:
            for c in reversed(COLS[:-1]):
                sweep(c, der, mediana)
        cur = crossings(y)
        if cur < best[0]:
            best = (cur, {c: list(v) for c, v in order.items()}, dict(y))
    order.update(best[1])
    y = dict(best[2])
    print(f"  cruces tras el barrido por baricentro: {best[0]}")

    cur = best[0]
    for rnd in range(10):
        mejoras = 0
        for c in COLS:
            lst = order[c]
            for i in range(len(lst) - 1):
                u, v = lst[i], lst[i + 1]
                y[u], y[v] = y[v], y[u]
                nuevo = crossings(y)
                if nuevo < cur:
                    cur, mejoras = nuevo, mejoras + 1
                    lst[i], lst[i + 1] = v, u
                else:
                    y[u], y[v] = y[v], y[u]
        print(f"  ronda {rnd + 1} de intercambios: {mejoras} -> {cur} cruces")
        if not mejoras:
            break
    return y, cur


def compactar(y, alto_nodo, hueco_max=90):
    """Recorta las bandas verticales en las que no hay ningun nodo.

    El baricentro deja a veces un tramo entero vacio (un bloque aislado arriba
    del todo). Se comprime la banda vacia conservando el orden y la altura
    relativa del resto, asi que no cambia ningun cruce.
    """
    iv = sorted((y[n] - alto_nodo[n] / 2, y[n] + alto_nodo[n] / 2) for n in y)
    mapa, acumulado, tope = [], 0.0, iv[0][1]
    for a, b in iv[1:]:
        if a - tope > hueco_max:
            acumulado += (a - tope) - hueco_max
            mapa.append((a, acumulado))
        tope = max(tope, b)
    if not mapa:
        return y

    def desplaza(v):
        d = 0.0
        for limite, acc in mapa:
            if v < limite:
                break
            d = acc
        return v - d

    return {n: desplaza(v) for n, v in y.items()}


# ---------------------------------------------------------------- etiquetas
def wrap_name(name, width=WRAP):
    """Parte un nombre sin espacios, preferentemente tras '.' o '_'."""
    lines, cur = [], name
    while len(cur) > width:
        cut = max(cur.rfind(".", 0, width), cur.rfind("_", 0, width))
        if cut < 20:
            cut = width - 1
        lines.append(cur[:cut + 1])
        cur = cur[cut + 1:]
    lines.append(cur)
    return lines


def js(o):
    return json.dumps(o, ensure_ascii=False).replace("</", "<\\/")


# -------------------------------------------------------------------- main
def main():
    rows, systems = read_inputs()
    t0 = time.time()

    info = {r["tabla_destino"]: r for r in rows}
    tables = set(info)
    edges = set()
    for r in rows:
        for s in split_list(r["tablas_origen"]):
            if s in tables and s != r["tabla_destino"]:
                edges.add((s, r["tabla_destino"]))

    # Nodos de sistema: un nodo por sistema origen usado, y una arista a cada
    # tabla que lo lee. Es la columna ORIGEN.
    sid_node = lambda sid: "sys:" + sid
    used_sys = set()
    for r in rows:
        for sid in split_list(r["sistemas_origen"]):
            if sid not in systems:
                print(f"  AVISO: sistema desconocido {sid} en {r['tabla_destino']}")
                continue
            used_sys.add(sid)
            edges.add((sid_node(sid), r["tabla_destino"]))

    # Columna de cada nodo
    col_of, sin_columna = {}, []
    for t in tables:
        c = col_of_table(t)
        if c is None:
            sin_columna.append(t)
        else:
            col_of[t] = c
    for sid in used_sys:
        col_of[sid_node(sid)] = "origen"
    if sin_columna:
        edges = {(a, b) for a, b in edges
                 if a not in sin_columna and b not in sin_columna}

    nodes = set(col_of)
    parents, children = defaultdict(set), defaultdict(set)
    for a, b in edges:
        children[a].add(b)
        parents[b].add(a)

    # Sistemas alcanzables aguas arriba de cada tabla
    def reach_up(n):
        seen, st = set(), [n]
        while st:
            for p in parents.get(st.pop(), ()):
                if p not in seen:
                    seen.add(p)
                    st.append(p)
        return seen

    origins = {}
    for n in nodes:
        if n.startswith("sys:"):
            origins[n] = [n[4:]]
        else:
            origins[n] = sorted({u[4:] for u in reach_up(n) if u.startswith("sys:")},
                                key=lambda s: systems[s]["order"])

    # ---- orden inicial y posiciones
    order = {c: [] for c in COLS}
    for n in nodes:
        order[col_of[n]].append(n)
    for c in COLS:
        order[c].sort()
    order["origen"].sort(key=lambda n: (systems[n[4:]]["order"], n))

    nbr = defaultdict(list)
    for a, b in sorted(edges):
        if col_of[a] != col_of[b]:
            nbr[a].append(b)
            nbr[b].append(a)

    alto_nodo = {n: (46 if n.startswith("sys:")
                     else 12 * (len(wrap_name(n)) + 1) + 18) for n in nodes}

    print("Colocando los nodos:")
    y, cruces = layout(order, nbr, sorted(edges), col_of)
    y = compactar(y, alto_nodo)
    ymin, ymax = min(y.values()), max(y.values())
    shift = -(ymin + ymax) / 2
    alto = ymax - ymin
    pos = {n: (XS[col_of[n]], round(y[n] + shift)) for n in nodes}
    rank = {n: i for c in COLS for i, n in enumerate(order[c])}

    # ---- elementos del grafo
    def subtitle(n):
        if n.startswith("sys:"):
            return systems[n[4:]]["engine"]
        cortos = []
        for sid in origins[n]:
            s = systems[sid]["short"]
            if s not in cortos:
                cortos.append(s)
        if not cortos:
            return "← origen no determinado"
        if len(cortos) <= 3:
            return "← " + " · ".join(cortos)
        return f"← {len(cortos)} sistemas origen"

    elements, META = [], {}
    sin_productor, sin_origen = [], []
    for n in sorted(nodes):
        x, yy = pos[n]
        if n.startswith("sys:"):
            s = systems[n[4:]]
            bg, bd, tc, bst = SCLASS.get(s["cls"], SCLASS["unknown"])
            label = s["label"] + "\n" + s["engine"]
            titulo, h = s["label"], alto_nodo[n]
        else:
            r = info[n]
            bg, bd, tc = FAM.get(fam_of(n), FAM["silver_otro"])
            bst = "solid"
            producido = bool(r["scripts"]) or bool(r["sistemas_origen"])
            if not producido:
                sin_productor.append(n)
            if not origins[n]:
                sin_origen.append(n)
            if not producido or not origins[n]:
                bg, bd, bst = "#3f0d0d", AVISO, "dashed"
            label = "\n".join(wrap_name(n)) + "\n" + subtitle(n)
            titulo, h = n, alto_nodo[n]
        elements.append({"data": {"id": n, "label": label, "tbl": titulo,
                                  "col": col_of[n], "bg": bg, "border": bd,
                                  "textColor": tc, "bstyle": bst,
                                  "w": NODE_W, "h": h},
                         "position": {"x": x, "y": yy}})

        m = {"c": col_of[n], "o": origins[n]}
        if n.startswith("sys:"):
            m["r"] = systems[n[4:]]["remote"][:40]
            m["rn"] = len(systems[n[4:]]["remote"])
        else:
            r = info[n]
            m["r"] = sorted(p for p in parents[n] if not p.startswith("sys:"))
            m["rn"] = len(m["r"])
            m["sc"] = split_list(r["scripts"])
            avisos = []
            if n in sin_productor:
                avisos.append("Ningun script del repositorio escribe esta tabla: "
                              "la leen, pero su productor no esta en el codigo.")
            elif n in sin_origen:
                avisos.append("Origen externo no determinado: ningun antecesor "
                              "llega a un sistema de la columna ORIGEN.")
            if is_legacy(n):
                avisos.append("Catalogo del modelo anterior: la capa esta inferida "
                              "por el prefijo del catalogo.")
            fuera = int(r["origenes_fuera_alcance"] or 0)
            if fuera:
                avisos.append(f"{fuera} tabla(s) origen quedan fuera del recorte de "
                              "traders y no se dibujan.")
            if r["alcance"] == "aguas abajo":
                avisos.append("Nodo aguas abajo del linaje de traders: solo se "
                              "muestran sus origenes relacionados con traders.")
            if avisos:
                m["n"] = avisos
        META[n] = m

    for a, b in sorted(edges):
        d = {"id": f"e|{a}|{b}", "source": a, "target": b}
        clases = ""
        if col_of[a] == col_of[b]:
            salto = abs(rank[a] - rank[b])
            d["dist"] = str(-min(520, 120 + 36 * salto))
            clases = "intra"
        elements.append({"data": d, "classes": clases})

    for c in COLS:
        elements.append({"data": {"id": "hdr_" + c,
                                  "label": f"{COLNAME[c]}  ({len(order[c])})",
                                  "tbl": c, "hdr": 1, "bg": "#0f172a",
                                  "border": "#0f172a", "textColor": "#e2e8f0",
                                  "bstyle": "solid", "w": 320, "h": 40},
                         "position": {"x": XS[c], "y": round(-alto / 2 - 120)},
                         "classes": "hdr", "selectable": False, "grabbable": False})

    SYSJ = {sid: {"l": systems[sid]["label"], "e": systems[sid]["engine"],
                  "d": systems[sid]["detail"], "k": systems[sid]["cls"]}
            for sid in used_sys}

    # ---- leyenda
    cnt_fam = defaultdict(int)
    for n in nodes:
        if not n.startswith("sys:"):
            cnt_fam[(col_of[n], fam_of(n))] += 1
    cnt_cls = defaultdict(int)
    for sid in used_sys:
        cnt_cls[systems[sid]["cls"]] += 1

    def fila(color, texto, n=None, dashed=False):
        if n == 0:
            return ""
        suf = f" ({n})" if n is not None else ""
        st = (f"border:2px dashed {color};background:transparent" if dashed
              else f"background:{color}")
        return f'<div class="r"><span class="d" style="{st}"></span>{texto}{suf}</div>'

    leyenda = ['<div class="g">Origen (sistema externo)</div>',
               fila(SCLASS["db"][1], "Base de datos SQL", cnt_cls["db"]),
               fila(SCLASS["api"][1], "API HTTP", cnt_cls["api"]),
               fila(SCLASS["file"][1], "Ficheros", cnt_cls["file"]),
               fila(SCLASS["unknown"][1], "Sin clasificar", cnt_cls["unknown"], True)]
    col_de_grupo = {"Bronze": "bronze", "Silver": "silver",
                    "Silver staging": "staging", "Gold": "gold"}
    for titulo, fams in LEG_GROUPS:
        c = col_de_grupo[titulo]
        filas = [fila(FAM[f][1], FAM_LABEL[f], cnt_fam[(c, f)]) for f in fams]
        filas = [x for x in filas if x]
        if filas:
            leyenda.append(f'<div class="g">{titulo}</div>')
            leyenda += filas
    leyenda.append('<div class="g">Aviso</div>')
    leyenda.append(fila(AVISO, "Sin productor u origen no determinado",
                        len(set(sin_productor) | set(sin_origen)), True))
    LEGEND = "".join(leyenda)

    # ---- HTML
    def rellena(txt):
        return (txt.replace("@@ELEMENTS@@", js(elements))
                   .replace("@@META@@", js(META))
                   .replace("@@SYS@@", js(SYSJ))
                   .replace("@@COLN@@", js(COLNAME))
                   .replace("@@LEGEND@@", LEGEND)
                   .replace("@@NNODES@@", str(len(nodes)))
                   .replace("@@NEDGES@@", str(len(edges)))
                   .replace("@@STEP@@", str(STEP)))

    cabeza, cuerpo = rellena(CABEZA), rellena(CUERPO)
    # a) fichero autonomo, se abre con doble click
    open(OUT, "w", encoding="utf-8").write(
        '<!DOCTYPE html>\n<html lang="es"><head><meta charset="UTF-8">\n'
        '<meta name="viewport" content="width=device-width,initial-scale=1">\n'
        + cabeza + "</head><body>\n" + cuerpo + "\n</body></html>\n")
    # b) mismo diagrama como fragmento, para publicarlo como Artifact
    #    (el contenedor ya pone doctype, html, head y body)
    open(OUT_ART, "w", encoding="utf-8").write(cabeza + "\n" + cuerpo + "\n")

    # ---------------------------------------------------------- validacion
    print()
    print("VALIDACION")
    print("=" * 56)
    print(f"Nodos            : {len(nodes)}  "
          f"({len(used_sys)} sistemas + {len(nodes) - len(used_sys)} tablas)")
    print(f"Aristas          : {len(edges)}")
    for c in COLS:
        print(f"  {COLNAME[c]:<15}: {len(order[c]):>4}")
    print(f"Cruces de aristas: {cruces}")
    print(f"Tablas sin productor en el repositorio: {len(sin_productor)}")
    for n in sorted(sin_productor):
        print(f"  - {n}")
    print(f"Tablas sin origen externo determinado : {len(sin_origen)}")
    for n in sorted(sin_origen):
        if n not in sin_productor:
            print(f"  - {n}")
    print(f"Nodos sin columna asignada            : {len(sin_columna)}")
    for n in sorted(sin_columna):
        print(f"  - {n}")

    # comprobaciones duras: si algo de esto falla, el HTML no es fiable
    assert all(n in col_of for n in nodes), "hay nodos sin columna"
    assert all(a in nodes and b in nodes for a, b in edges), "arista a un nodo inexistente"
    assert len({e["data"]["id"] for e in elements}) == len(elements), "id repetido"
    huerfanos = [n for n in nodes if not parents[n] and not children[n]]
    print(f"Nodos aislados (ni entra ni sale)     : {len(huerfanos)}")
    for n in huerfanos:
        print(f"  - {n}")
    print(f"\nTiempo: {time.time() - t0:.0f}s")
    print(f"HTML autonomo : {OUT}")
    print(f"HTML Artifact : {OUT_ART}")


CABEZA = r"""<title>Linaje de traders Codere</title>
<style>
html,body{margin:0;padding:0;background:#0f172a;width:100%;height:100%;overflow:hidden}
#cy{width:100%;height:100%;display:block}
#lg{position:fixed;top:10px;left:10px;background:#1e293bee;border:1px solid #334155;
  border-radius:8px;padding:10px 14px;font:11px system-ui,sans-serif;color:#94a3b8;z-index:9;
  max-height:90vh;overflow:auto;backdrop-filter:blur(4px)}
#lg b{display:block;color:#e2e8f0;margin-bottom:4px;font-size:12px}
#lgt{cursor:pointer}
#lgt::after{content:' \25be'}
#lg.c #lgt::after{content:' \25b8'}
#lg.c #lgb{display:none}
#lg .g{color:#cbd5e1;font-weight:600;margin:7px 0 2px}
.r{display:flex;align-items:center;gap:6px;margin:2px 0}
.d{width:10px;height:10px;border-radius:2px;flex-shrink:0;box-sizing:border-box}
#tot{margin-top:8px;padding-top:6px;border-top:1px solid #334155;color:#64748b}
#hint{position:fixed;bottom:10px;right:12px;font:10px system-ui;color:#475569}
#ip{display:none;position:fixed;top:10px;right:10px;width:380px;box-sizing:border-box;
  background:#1e293bf2;border:1px solid #475569;border-radius:10px;padding:12px 16px;
  font:12px system-ui,sans-serif;color:#e2e8f0;z-index:9;max-height:calc(100vh - 20px);
  overflow:auto;backdrop-filter:blur(4px)}
#ip .t{font:600 12px 'Courier New',monospace;word-break:break-all}
#ip .m{color:#94a3b8;margin:3px 0 6px}
#ip .s{color:#94a3b8;font-size:11px;margin-top:8px}
#ip ul{margin:3px 0 0;padding-left:18px}
#ip li{margin:1px 0;word-break:break-all;font-family:'Courier New',monospace;font-size:11px}
#ip .b{display:inline-block;margin:2px 0 6px;padding:3px 10px;border:1px solid #475569;
  border-radius:6px;cursor:pointer;color:#7dd3fc;font-size:11px}
#ip .b:hover{background:#334155}
#ip .e{color:#7dd3fc}
#ip .w{color:#fca5a5;margin-top:6px}
#ip .x{float:right;cursor:pointer;color:#64748b;padding-left:12px}
#sb{position:fixed;top:10px;left:50%;transform:translateX(-50%);
  width:min(540px,calc(100vw - 760px));min-width:300px;z-index:10}
#q{width:100%;box-sizing:border-box;background:#1e293bf2;border:1px solid #475569;
  border-radius:8px;padding:8px 12px;color:#e2e8f0;font:13px system-ui,sans-serif;outline:none}
#q:focus{border-color:#38bdf8}
#sr{display:none;margin-top:4px;background:#1e293bfa;border:1px solid #475569;border-radius:8px;
  max-height:55vh;overflow:auto;font:12px 'Courier New',monospace}
#sr div{padding:5px 10px;cursor:pointer;color:#cbd5e1;border-bottom:1px solid #334155;
  word-break:break-all;display:flex;justify-content:space-between;gap:10px}
#sr div:hover,#sr div.on{background:#334155}
#sr div.n{color:#64748b;cursor:default;font:11px system-ui,sans-serif;display:block}
#sr small{color:#64748b;font:10px system-ui,sans-serif;white-space:nowrap;flex-shrink:0}
#sr mark{background:#854d0e;color:#fde68a}
</style>
"""

CUERPO = r"""<script src="https://cdnjs.cloudflare.com/ajax/libs/cytoscape/3.28.1/cytoscape.min.js"></script>
<div id="lg"><b id="lgt" title="Plegar / desplegar">Linaje de traders &mdash; Codere</b>
<div id="lgb">@@LEGEND@@
<div id="tot">@@NNODES@@ nodos &middot; @@NEDGES@@ dependencias</div></div></div>
<div id="sb"><input id="q" type="search" autocomplete="off" spellcheck="false"
  placeholder="Buscar tabla...  (varias palabras: todas deben aparecer; / para enfocar)"><div id="sr"></div></div>
<div id="cy"></div>
<div id="hint">Rueda: zoom &middot; Arrastrar: mover &middot; Click en una tabla: su linaje</div>
<div id="ip"></div>
<script>
const elements = @@ELEMENTS@@;
const META = @@META@@;
const SYS = @@SYS@@;
const COLN = @@COLN@@;
const STEP = @@STEP@@;

const cy = cytoscape({
  container: document.getElementById('cy'), elements,
  style: [
    {selector:'node', style:{
      'label':'data(label)','background-color':'data(bg)','border-color':'data(border)',
      'border-width':1.5,'border-style':'data(bstyle)','color':'data(textColor)',
      'font-size':10,'font-family':'Courier New,monospace','text-valign':'center',
      'text-halign':'center','text-wrap':'wrap','text-max-width':'320px',
      'width':'data(w)','height':'data(h)','shape':'roundrectangle'}},
    {selector:'node.hdr', style:{'font-size':22,'font-family':'system-ui,sans-serif',
      'font-weight':700,'background-opacity':0,'border-width':0,'events':'no','text-wrap':'none'}},
    {selector:'edge', style:{'curve-style':'bezier','target-arrow-shape':'triangle',
      'target-arrow-color':'#475569','line-color':'#475569','width':1,
      'arrow-scale':0.55,'opacity':0.32}},
    {selector:'edge.intra', style:{'curve-style':'unbundled-bezier',
      'control-point-distances':'data(dist)','control-point-weights':[0.5]}},
    {selector:'.hidden', style:{'display':'none'}},
    {selector:'.faded', style:{'opacity':0.06}},
    {selector:'node.sel', style:{'border-width':4,'border-color':'#fbbf24','opacity':1}},
    {selector:'node.up', style:{'border-width':3,'border-color':'#fb923c','opacity':1}},
    {selector:'node.dn', style:{'border-width':3,'border-color':'#4ade80','opacity':1}},
    {selector:'edge.up', style:{'line-color':'#fb923c','target-arrow-color':'#fb923c',
      'width':2.2,'opacity':1}},
    {selector:'edge.dn', style:{'line-color':'#4ade80','target-arrow-color':'#4ade80',
      'width':2.2,'opacity':1}}
  ],
  layout:{name:'preset'}, minZoom:0.02, maxZoom:1.4, wheelSensitivity:0.25
});
cy.fit(undefined, 40);
cy.panBy({x:0, y:34});   // las cabeceras no quedan tapadas por el buscador

document.getElementById('lgt').onclick = () =>
  document.getElementById('lg').classList.toggle('c');

const body = cy.elements().not('.hdr');
const ORIG = {};
body.nodes().forEach(n => { ORIG[n.id()] = {x:n.position('x'), y:n.position('y')}; });
const HDRY = cy.getElementById('hdr_origen').position('y'), HLAB = {};
cy.nodes('.hdr').forEach(h => { HLAB[h.id()] = h.data('label'); });
let act = null, lin = null, soloLinaje = false;

function esc(s){ return String(s).replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }

/* --------------------------------------------------- mostrar solo el linaje */
function aplicarSolo(){
  body.not(lin).addClass('hidden');
  const porCol = {}; let maxN = 1;
  lin.nodes().forEach(n => { const c = META[n.id()].c; (porCol[c] = porCol[c] || []).push(n); });
  Object.keys(porCol).forEach(c => {
    const arr = porCol[c].sort((a,b) => ORIG[a.id()].y - ORIG[b.id()].y);
    maxN = Math.max(maxN, arr.length);
    arr.forEach((n,i) => n.position({x:ORIG[n.id()].x, y:(i - (arr.length-1)/2) * STEP}));
  });
  cy.nodes('.hdr').forEach(h => {
    const c = h.id().slice(4), k = (porCol[c] || []).length;
    h.position({x:h.position('x'), y:-((maxN-1)/2) * STEP - 110});
    h.data('label', COLN[c] + '  (' + k + ')');
    k ? h.removeClass('hidden') : h.addClass('hidden');
  });
}
function quitarSolo(){
  body.removeClass('hidden');
  body.nodes().forEach(n => n.position(ORIG[n.id()]));
  cy.nodes('.hdr').forEach(h => {
    h.position({x:h.position('x'), y:HDRY});
    h.data('label', HLAB[h.id()]); h.removeClass('hidden');
  });
}
function textoBoton(){
  const b = document.getElementById('fbtn');
  if (b) b.textContent = soloLinaje ? 'Ver todo el diagrama' : 'Mostrar solo este linaje';
}
function alternarSolo(){
  if (!act) return;
  soloLinaje = !soloLinaje;
  soloLinaje ? aplicarSolo() : quitarSolo();
  textoBoton();
  cy.animate({fit:{eles:lin, padding:70}}, {duration:300});
}

/* ------------------------------------------------------------ panel lateral */
function sitio(abierto){
  document.getElementById('cy').style.width = abierto ? 'calc(100% - 400px)' : '100%';
  cy.resize();
}
function reset(){
  quitarSolo(); soloLinaje = false;
  body.removeClass('faded sel up dn');
  act = null; lin = null;
  document.getElementById('ip').style.display = 'none';
  sitio(false);
  cy.animate({fit:{eles:body, padding:40}}, {duration:300});
}
function lista(items, max){
  let h = '<ul>' + items.slice(0,max).map(x => '<li>' + esc(x) + '</li>').join('');
  if (items.length > max) h += '<li>&hellip; y ' + (items.length - max) + ' mas</li>';
  return h + '</ul>';
}
function panel(n, up, dn){
  const m = META[n.id()] || {}, esSistema = n.id().startsWith('sys:');
  let h = '<span class="x" onclick="reset()">&#10005;</span><div class="t">' +
          esc(n.data('tbl')) + '</div>';
  h += '<div class="m">' + esc(COLN[m.c] || '') +
       ' &middot; <span style="color:#fb923c">&uarr; ' + up.nodes().length + ' upstream</span>' +
       ' &middot; <span style="color:#4ade80">&darr; ' + dn.nodes().length + ' downstream</span></div>';
  h += '<div id="fbtn" class="b" onclick="alternarSolo()"></div>';
  if (esSistema){
    const s = SYS[(m.o || [])[0]] || {};
    h += '<div><span class="e">' + esc(s.e || '') + '</span></div>' +
         '<div class="s">' + esc(s.d || '') + '</div>';
    if (m.r && m.r.length){
      h += '<div class="s">Objetos que se leen de este sistema (' + m.rn + ')</div>' +
           lista(m.r, 12);
    }
  } else {
    const os = m.o || [];
    h += '<div class="s">Sistema' + (os.length === 1 ? '' : 's') + ' origen (' + os.length + ')</div>';
    if (!os.length) h += '<div class="w">No determinado en el codigo.</div>';
    else h += '<ul>' + os.slice(0,20).map(id => {
      const s = SYS[id] || {l:id, e:''};
      return '<li>' + esc(s.l) + ' &mdash; <span class="e">' + esc(s.e) + '</span></li>';
    }).join('') + (os.length > 20 ? '<li>&hellip; y ' + (os.length-20) + ' mas</li>' : '') + '</ul>';
    if (m.r && m.r.length){
      h += '<div class="s">Lee directamente de (' + m.rn + ')</div>' + lista(m.r, 10);
    }
    if (m.sc && m.sc.length){
      h += '<div class="s">La escribe</div>' + lista(m.sc, 6);
    }
  }
  (m.n || []).forEach(t => { h += '<div class="w">' + esc(t) + '</div>'; });
  const p = document.getElementById('ip');
  p.innerHTML = h; p.style.display = 'block';
  textoBoton();
}
function seleccionar(n){
  if (soloLinaje){ quitarSolo(); soloLinaje = false; }
  body.removeClass('faded sel up dn');
  act = n.id();
  const up = n.predecessors(), dn = n.successors();
  lin = n.union(up).union(dn);
  body.addClass('faded');
  n.removeClass('faded').addClass('sel');
  up.removeClass('faded').addClass('up');
  dn.removeClass('faded').addClass('dn');
  panel(n, up, dn);
  sitio(true);
  cy.animate({fit:{eles:lin, padding:70}}, {duration:350});
}
cy.on('tap', 'node', e => {
  const n = e.target;
  if (n.hasClass('hdr')) return;
  if (act === n.id()){ reset(); return; }
  seleccionar(n);
});
cy.on('tap', e => { if (e.target === cy && act) reset(); });
cy.on('mouseover', 'node', e => {
  if (!act && !e.target.hasClass('hdr'))
    e.target.style({'border-width':3,'border-color':'#f59e0b'});
});
cy.on('mouseout', 'node', e => {
  if (!act && !e.target.hasClass('hdr'))
    e.target.style({'border-width':1.5,'border-color':e.target.data('border')});
});

/* ----------------------------------------------------------------- buscador */
const IDX = body.nodes().map(n => ({id:n.id(), t:n.data('tbl'), c:COLN[META[n.id()].c] || ''}));
const q = document.getElementById('q'), sr = document.getElementById('sr');
let hits = [], sel = 0;
function resaltar(t, toks){
  const low = t.toLowerCase(), mk = new Array(t.length).fill(false);
  toks.forEach(k => {
    let i = low.indexOf(k);
    while (i >= 0){ for (let j = i; j < i + k.length; j++) mk[j] = true; i = low.indexOf(k, i + k.length); }
  });
  let out = '', abierto = false;
  for (let i = 0; i < t.length; i++){
    if (mk[i] && !abierto){ out += '<mark>'; abierto = true; }
    if (!mk[i] && abierto){ out += '</mark>'; abierto = false; }
    out += esc(t[i]);
  }
  return out + (abierto ? '</mark>' : '');
}
function buscar(){
  const toks = q.value.toLowerCase().split(' ').filter(Boolean);
  if (!toks.length){ sr.style.display = 'none'; hits = []; return; }
  hits = IDX.filter(o => toks.every(k => o.t.toLowerCase().includes(k)));
  hits.sort((a,b) => a.t.localeCompare(b.t));
  sel = 0;
  let h = '<div class="n">' + hits.length + ' resultado' + (hits.length === 1 ? '' : 's') +
          (hits.length > 40 ? ' (se muestran 40)' : '') + '</div>';
  hits.slice(0,40).forEach((o,i) => {
    h += '<div data-i="' + i + '"' + (i === 0 ? ' class="on"' : '') + '><span>' +
         resaltar(o.t, toks) + '</span><small>' + esc(o.c) + '</small></div>';
  });
  sr.innerHTML = h; sr.style.display = 'block';
}
function ir(i){
  const o = hits[i];
  if (!o) return;
  sr.style.display = 'none'; q.blur();
  seleccionar(cy.getElementById(o.id));
}
q.addEventListener('input', buscar);
q.addEventListener('focus', buscar);
q.addEventListener('keydown', ev => {
  if (ev.key === 'Escape'){ q.value = ''; buscar(); q.blur(); }
  else if (ev.key === 'Enter'){ ir(sel); }
  else if (ev.key === 'ArrowDown' || ev.key === 'ArrowUp'){
    ev.preventDefault();
    const n = Math.min(hits.length, 40);
    if (!n) return;
    sel = (sel + (ev.key === 'ArrowDown' ? 1 : n - 1)) % n;
    sr.querySelectorAll('div[data-i]').forEach((d,i) => d.classList.toggle('on', i === sel));
    const on = sr.querySelector('div.on');
    if (on) on.scrollIntoView({block:'nearest'});
  }
});
sr.addEventListener('mousedown', ev => {
  const d = ev.target.closest('div[data-i]');
  if (d){ ev.preventDefault(); ir(+d.dataset.i); }
});
document.addEventListener('keydown', ev => {
  if (ev.key === '/' && document.activeElement !== q){ ev.preventDefault(); q.focus(); q.select(); }
});
</script>
"""


if __name__ == "__main__":
    main()
