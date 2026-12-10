# Databricks notebook source
# MAGIC %md
# MAGIC # QA HTML Report Utils
# MAGIC Utilidades reutilizables para generar informes HTML de QA de migración.
# MAGIC Uso en otros notebooks: `%run ./qa_html_report_utils`

# COMMAND ----------

from datetime import datetime

class QaHtmlReport:
    """Generador de informes HTML para QA de migración. Reutilizable entre tablas."""

    _CSS = """
    *{box-sizing:border-box;margin:0;padding:0}
    body{font-family:'Segoe UI',Arial,sans-serif;background:#f0f2f5;color:#333;padding:24px}
    code{font-family:monospace;background:#1e293b;color:#e2e8f0;padding:2px 7px;border-radius:3px;font-size:.88em}
    .rpt-header{background:linear-gradient(135deg,#1b3a6b,#2d5fa6);color:#fff;padding:28px 36px;border-radius:12px;margin-bottom:24px;box-shadow:0 4px 12px rgba(0,0,0,.15)}
    .rpt-header h1{font-size:1.9em;margin-bottom:6px}
    .rpt-header p{opacity:.88;font-size:.95em;margin-top:4px}
    .interval-block{background:#fff;border-radius:12px;padding:24px 28px;margin-bottom:28px;box-shadow:0 2px 10px rgba(0,0,0,.08)}
    .interval-title{font-size:1.25em;font-weight:700;color:#1b3a6b;padding-bottom:10px;margin-bottom:16px;border-bottom:2px solid #e0e7ef}
    .semaforo{display:flex;gap:10px;flex-wrap:wrap;margin-bottom:20px}
    .badge{padding:5px 15px;border-radius:20px;font-size:.85em;font-weight:700;letter-spacing:.02em}
    .b-ok{background:#d4edda;color:#155724;border:1px solid #c3e6cb}
    .b-warn{background:#fff3cd;color:#856404;border:1px solid #ffeeba}
    .b-fail{background:#f8d7da;color:#721c24;border:1px solid #f5c6cb}
    .lic-title{font-size:1.05em;font-weight:700;color:#1b3a6b;margin:18px 0 8px;padding-left:10px;border-left:4px solid #4472C4}
    details{margin:7px 0;border:1px solid #dde3ec;border-radius:8px;overflow:hidden}
    summary{background:#eef2f8;padding:9px 16px;cursor:pointer;font-weight:600;color:#1b3a6b;list-style:none;display:flex;align-items:center;gap:8px}
    summary::-webkit-details-marker{display:none}
    summary::before{content:"▶";font-size:.7em;transition:transform .2s}
    details[open]>summary::before{content:"▼"}
    .di{padding:14px 16px;overflow-x:auto}
    .desc{color:#555;font-size:.91em;margin-bottom:12px;line-height:1.55;background:#fafbfd;padding:8px 12px;border-radius:6px;border-left:3px solid #4472C4}
    table{border-collapse:collapse;width:100%;font-size:.88em}
    th{background:#1b3a6b;color:#fff;padding:8px 11px;text-align:left;white-space:nowrap}
    td{padding:7px 11px;border-bottom:1px solid #eaecf0;white-space:nowrap}
    tr:hover td{background:#f5f7fa}
    .ok{color:#155724;font-weight:700}
    .warn{color:#856404;font-weight:700}
    .fail{color:#721c24;font-weight:700;background:#fff0f0}
    .nota{background:#fffbe6;border-left:4px solid #f5a623;padding:9px 14px;margin:8px 0 12px;font-size:.88em;color:#6b4c00;border-radius:0 6px 6px 0}
    .empty{color:#888;font-style:italic;padding:8px 0}
    .lic-block{background:#fff;border-radius:12px;margin-bottom:20px;box-shadow:0 2px 10px rgba(0,0,0,.08);overflow:hidden}
    .lic-summary{font-size:1.15em;font-weight:700;color:#fff;background:linear-gradient(90deg,#1b3a6b,#2d5fa6);padding:14px 20px}
    .year-summary{background:#eef2f8;padding:10px 16px;font-size:.95em;color:#1b3a6b}
    """

    _DESCS = {
        "vol":   ("📊 Volumetría",
                  "Comparativa de volumen entre <b>origen (LHF)</b> y <b>destino (Silver Staging)</b>. "
                  "<b>Solo origen</b>: tickets en LHF que no llegaron a Silver. "
                  "<b>Solo destino</b>: tickets en Silver sin correspondencia en LHF."),
        "sum":   ("💰 Sumatorios numéricos",
                  "Suma de los 11 campos numéricos sobre tickets <b>coincidentes por PK</b>. "
                  "Una diferencia entre origen y destino indica un problema de transformación."),
        "dup":   ("🔑 PKs duplicadas",
                  "Tickets con PK duplicada (IdTicket + Sistema). "
                  "Cualquier valor &gt; 0 indica un problema de integridad."),
        "no":    ("🟡 Nodos con descuadre en origen",
                  "Nodos cuyo conteo de tickets es mayor en LHF que en Silver para este intervalo. "
                  "El cliente debe validar si esos nodos deberían estar en el alcance de la migración."),
        "nd":    ("🔵 Nodos con descuadre en destino",
                  "Nodos cuyo conteo de tickets es mayor en Silver que en LHF. "
                  "Puede indicar carga duplicada o nodos con datos fuera de alcance."),
        "mo":    ("🔍 Muestra tickets — solo en origen",
                  "Hasta 20 tickets de ejemplo presentes en LHF pero ausentes en Silver. "
                  "El cliente puede verificar estos IDs directamente en su sistema de origen."),
        "md":    ("🔍 Muestra tickets — solo en destino",
                  "Hasta 20 tickets de ejemplo presentes en Silver pero ausentes en LHF. "
                  "Útil para detectar cargas erróneas o tickets de nodos fuera de alcance."),
        "test":  ("⚠️ Nodos TEST en destino",
                  "Tickets en Silver Staging cuyo nodo está marcado como TEST. "
                  "Estos registros no deberían existir en el entorno de producción."),
        "vol_temp": ("📅 Volumêtría por año / mes",
                     "Desglose temporal del conteo de registros. "
                     "Expanda cada año para ver el detalle mensual. "
                     "Diff = Origen − Destino. Períodos en rojo indican discrepancia."),
        "sum_sample": ("🔍 Muestra — campo con descuadre",
                       "Hasta 5 tickets donde el valor del campo difiere entre origen y destino."),
        "hash": ("🔐 Hash comparativo por fila",
                 "Comparativa SHA-256 sobre todos los campos mapeados (excluyendo PKs, auditoría y hashcode). "
                 "Solo se comparan filas con PK coincidente en origen y destino. "
                 "<b>Hash distinto</b> &gt; 0 indica que algún campo difiere entre origen y destino."),
        "hash_sample": ("🔍 Muestra — tickets con hash distinto",
                        "Hasta 50 tickets donde el hash SHA-256 difiere entre origen y destino. "
                        "Permite identificar qué tickets investigar campo a campo."),
    }

    _MESES = {1:"Ene",2:"Feb",3:"Mar",4:"Abr",5:"May",6:"Jun",
              7:"Jul",8:"Ago",9:"Sep",10:"Oct",11:"Nov",12:"Dic"}

    def __init__(self, titulo, tabla, generado_por="Data Engineering"):
        self.titulo = titulo
        self.tabla  = tabla
        self.generado_por = generado_por
        self.fecha  = datetime.now().strftime("%d/%m/%Y %H:%M")
        self._sections            = []   # list of (fi, ff, blocks)
        self._semaforo            = []   # list of (fi, ff, lic, estado, css, solo_o, solo_d)
        self._cur_fi              = None
        self._cur_ff              = None
        self._cur_blocks          = []
        self._ckpt_path           = None
        self._completed_intervals = set()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _to_pandas(df):
        return df.toPandas() if hasattr(df, "toPandas") else df

    def _table(self, df, color_fn=None, max_rows=None):
        pdf = self._to_pandas(df)
        if max_rows:
            pdf = pdf.head(max_rows)
        if pdf.empty:
            return '<p class="empty">Sin resultados.</p>'
        cols = list(pdf.columns)
        head = "".join(f"<th>{c}</th>" for c in cols)
        body = ""
        for _, row in pdf.iterrows():
            cells = ""
            for c in cols:
                v   = row[c]
                cls = color_fn(c, v) if color_fn else ""
                cells += f'<td class="{cls}">{v if v is not None else ""}</td>'
            body += f"<tr>{cells}</tr>"
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"

    @staticmethod
    def _badge(solo_o, solo_d):
        total = (solo_o or 0) + (solo_d or 0)
        if total == 0:      return "✓ OK",       "b-ok"
        if total < 100:     return f"⚠ {total:,}", "b-warn"
        return               f"✗ {total:,}",       "b-fail"

    def _block(self, key, df, color_fn=None, max_rows=None):
        title, desc = self._DESCS[key]
        tbl = self._table(df, color_fn, max_rows)
        return (f'<details><summary>{title}</summary>'
                f'<div class="di"><p class="desc">{desc}</p>{tbl}</div></details>')

    # ------------------------------------------------------------------
    # API pública — registro de resultados
    # ------------------------------------------------------------------
    def add_intervalo_inicio(self, fi, ff):
        self._cur_fi, self._cur_ff, self._cur_blocks = fi, ff, []

    def cerrar_intervalo(self):
        clave = (self._cur_fi, self._cur_ff)
        if clave in self._completed_intervals:
            # Cambio #2: evita duplicar un intervalo ya cerrado si el notebook
            # llamante olvidó comprobar get_completed_intervals() antes de reprocesar.
            print(f"⚠️ Intervalo {self._cur_fi} → {self._cur_ff} ya estaba completado, "
                  f"se omite para no duplicar bloques/badges en el informe.")
            self._cur_blocks = []
            return
        self._sections.append((self._cur_fi, self._cur_ff, list(self._cur_blocks)))
        self._completed_intervals.add(clave)
        self._cur_blocks = []
        if self._ckpt_path:
            self._save_checkpoint()

    def _color_vol(self, col, val):
        if col in ("solo_orig", "solo_dest"):
            try:
                return "fail" if int(val) > 0 else "ok"
            except Exception:
                pass
        if col == "pct_discrepancia":
            try:
                return "fail" if float(str(val).replace(",","")) > 0 else "ok"
            except Exception:
                pass
        return ""

    def _color_sum(self, col, val):
        if col in ("diff", "pct_diff"):
            try:
                return "fail" if float(str(val).replace(",","")) != 0 else "ok"
            except Exception:
                pass
        return ""

    def _color_dup(self, col, val):
        if col in ("dup_orig", "dup_dest", "pct_dup_orig", "pct_dup_dest"):
            try:
                return "fail" if float(str(val).replace(",","")) > 0 else "ok"
            except Exception:
                pass
        return ""

    def _color_hash(self, col, val):
        if col in ("hash_distinto", "pct_discrepancia"):
            try:
                return "fail" if float(str(val).replace(",","")) > 0 else "ok"
            except Exception:
                pass
        return ""

    def add_volumetria(self, lic, df):
        p = self._to_pandas(df)
        try:
            so = int(p["solo_orig"].iloc[0]) if not p.empty else 0
            sd = int(p["solo_dest"].iloc[0]) if not p.empty else 0
        except Exception:
            so = sd = 0
        estado, css = self._badge(so, sd)
        self._semaforo.append((self._cur_fi, self._cur_ff, lic, estado, css, so, sd))
        self._cur_blocks.append(("vol", lic, p))

    def add_sumarios(self, lic, df):
        self._cur_blocks.append(("sum", lic, self._to_pandas(df)))

    def add_duplicados(self, lic, df):
        self._cur_blocks.append(("dup", lic, self._to_pandas(df)))

    def add_nodos_solo_orig(self, lic, df):
        self._cur_blocks.append(("no", lic, self._to_pandas(df)))

    def add_nodos_solo_dest(self, lic, df):
        self._cur_blocks.append(("nd", lic, self._to_pandas(df)))

    def add_muestra_orig(self, lic, df):
        self._cur_blocks.append(("mo", lic, self._to_pandas(df)))

    def add_muestra_dest(self, lic, df):
        self._cur_blocks.append(("md", lic, self._to_pandas(df)))

    def add_nodos_test(self, df):
        self._cur_blocks.append(("test", None, self._to_pandas(df)))

    def add_vol_temporal(self, lic, df):
        self._cur_blocks.append(("vol_temp", lic, self._to_pandas(df)))

    def add_vt_muestras_orig(self, lic, df):
        self._cur_blocks.append(("vt_samp_o", lic, self._to_pandas(df)))

    def add_vt_muestras_dest(self, lic, df):
        self._cur_blocks.append(("vt_samp_d", lic, self._to_pandas(df)))

    def add_sumario_muestra(self, lic, campo, df_sample):
        self._cur_blocks.append(("sum_sample", lic, (campo, self._to_pandas(df_sample))))

    def add_hash(self, lic, df):
        self._cur_blocks.append(("hash", lic, self._to_pandas(df)))

    def add_hash_muestra(self, lic, df):
        self._cur_blocks.append(("hash_sample", lic, self._to_pandas(df)))

    # ------------------------------------------------------------------
    # Render de sección por intervalo
    # ------------------------------------------------------------------
    def _render_intervalo(self, fi, ff, blocks):
        # Semáforo del intervalo
        badges = "".join(
            f'<span class="badge {css}">{lic}: {est}</span>'
            for (bfi, bff, lic, est, css, _, _) in self._semaforo
            if bfi == fi and bff == ff
        )
        _es_anno = ff == f"{int(fi[:4])+1}-01-01" and fi.endswith("-01-01")
        _lbl     = f"Año: {fi[:4]}" if _es_anno else f"Intervalo: {fi} → {ff}"
        html = (f'<div class="interval-block">'
                f'<div class="interval-title">📅 {_lbl}</div>'
                f'<div class="semaforo">{badges}</div>')

        # Agrupar por licencia
        lic_order, lic_map, test_df = [], {}, None
        for (tipo, lic, df) in blocks:
            if tipo == "test":
                test_df = df
            else:
                if lic not in lic_map:
                    lic_map[lic] = []
                    lic_order.append(lic)
                lic_map[lic].append((tipo, df))

        color_map = {
            "vol": self._color_vol,
            "sum": self._color_sum,
            "dup": self._color_dup,
            "hash": self._color_hash,
        }
        max_map = {"mo": 20, "md": 20, "hash_sample": 50}

        for lic in lic_order:
            html += f'<div class="lic-title">{lic}</div>'
            items = lic_map[lic]
            skip  = set()
            for i, (tipo, df) in enumerate(items):
                if i in skip:
                    continue
                if tipo == "vol_temp":
                    samp_o = next((d for _t,d in items[i+1:] if _t=="vt_samp_o"), None)
                    samp_d = next((d for _t,d in items[i+1:] if _t=="vt_samp_d"), None)
                    for j,(_t,_) in enumerate(items):
                        if j > i and _t in ("vt_samp_o","vt_samp_d"):
                            skip.add(j)
                    html += self._block_vol_temp(df, samp_o, samp_d)
                elif tipo in ("vt_samp_o","vt_samp_d"):
                    pass
                elif tipo == "sum_sample":
                    campo, df_s = df
                    _, sdesc = self._DESCS["sum_sample"]
                    tbl = self._table(df_s, max_rows=5)
                    html += (f'<details style="margin-left:20px;border-color:#f0d0a0">'
                             f'<summary style="background:#fffaf0;font-size:.85em;color:#7a4f00">'
                             f'🔍 Muestra: <b>{campo}</b></summary>'
                             f'<div class="di"><p class="desc" style="border-color:#f5a623">{sdesc}</p>'
                             f'{tbl}</div></details>')
                else:
                    cfn = color_map.get(tipo)
                    mx  = max_map.get(tipo)
                    html += self._block(tipo, df, color_fn=cfn, max_rows=mx)

        if test_df is not None:
            html += self._block("test", test_df)

        html += "</div>"
        return html

    # ------------------------------------------------------------------
    # Render volumêtría temporal
    # ------------------------------------------------------------------
    def _render_vol_temporal_block(self, df_vt, df_samp_o=None, df_samp_d=None):
        pdf = self._to_pandas(df_vt)
        if pdf.empty:
            return '<p class="empty">Sin resultados temporales.</p>'
        html = ""
        for anno, grp in pdf.groupby("anno"):
            anno = int(anno)
            grp  = grp.sort_values("mes")
            tot_o = int(grp["cnt_orig"].sum())
            tot_d = int(grp["cnt_dest"].sum())
            diff  = tot_o - tot_d
            dcls  = "fail" if diff != 0 else "ok"
            dsign = f"+{diff:,}" if diff > 0 else f"{diff:,}"
            month_rows = ""
            for _, row in grp.iterrows():
                mn    = self._MESES.get(int(row["mes"]), str(int(row["mes"])))
                mo    = int(row["cnt_orig"])
                md    = int(row["cnt_dest"])
                mdiff = mo - md
                mpct  = round(mdiff * 100.0 / mo, 2) if mo else 0.0
                mcls  = "fail" if mdiff != 0 else ""
                msign = f"+{mdiff:,}" if mdiff > 0 else f"{mdiff:,}"
                month_rows += (f"<tr><td>{mn}</td><td>{mo:,}</td><td>{md:,}</td>"
                               f'<td class="{mcls}">{msign}</td>'
                               f'<td class="{mcls}">{mpct}%</td></tr>')
            mtbl = (f'<table><thead><tr><th>Mes</th><th>Origen</th>'
                    f'<th>Destino</th><th>Diff</th><th>% Diff</th></tr></thead>'
                    f'<tbody>{month_rows}</tbody></table>')
            samp_html = ""
            if df_samp_o is not None:
                po = self._to_pandas(df_samp_o)
                po = po[po["anno"] == anno] if "anno" in po.columns else po
                if not po.empty:
                    samp_html += (f'<details style="margin:6px 0 0 0"><summary style="background:#fff8f0;'
                                  f'font-size:.85em">🔍 IDs solo en origen ({anno})</summary>'
                                  f'<div class="di">{self._table(po.drop(columns=["anno"],errors="ignore"))}</div></details>')
            if df_samp_d is not None:
                pd_ = self._to_pandas(df_samp_d)
                pd_ = pd_[pd_["anno"] == anno] if "anno" in pd_.columns else pd_
                if not pd_.empty:
                    samp_html += (f'<details style="margin:6px 0 0 0"><summary style="background:#f0f8ff;'
                                  f'font-size:.85em">🔍 IDs solo en destino ({anno})</summary>'
                                  f'<div class="di">{self._table(pd_.drop(columns=["anno"],errors="ignore"))}</div></details>')
            ypct = round(diff * 100.0 / tot_o, 2) if tot_o else 0.0
            ylbl = (f'📅 {anno} &nbsp; Orig:<b>{tot_o:,}</b> / Dest:<b>{tot_d:,}</b> / '
                    f'Diff:<b class="{dcls}">{dsign}</b> ({ypct}%)')
            html += (f'<details><summary style="background:#f5f0ff">{ylbl}</summary>'
                     f'<div class="di">{mtbl}{samp_html}</div></details>')
        return html

    def _block_vol_temp(self, df_vt, df_samp_o=None, df_samp_d=None):
        title, desc = self._DESCS["vol_temp"]
        inner = self._render_vol_temporal_block(df_vt, df_samp_o, df_samp_d)
        return (f'<details><summary>{title}</summary>'
                f'<div class="di"><p class="desc">{desc}</p>{inner}</div></details>')

    # ------------------------------------------------------------------
    # Resumen ejecutivo global
    # ------------------------------------------------------------------
    def _render_resumen(self):
        rows = ""
        for (fi, ff, lic, est, css, so, sd) in self._semaforo:
            so_cls = "fail" if so > 0 else "ok"
            sd_cls = "fail" if sd > 0 else "ok"
            rows += (f"<tr><td>{fi}</td><td>{ff}</td><td>{lic}</td>"
                     f'<td class="{so_cls}">{so:,}</td>'
                     f'<td class="{sd_cls}">{sd:,}</td>'
                     f'<td><span class="badge {css}">{est}</span></td></tr>')
        desc = ("Vista global del resultado de volumetría para todas las combinaciones "
                "intervalo × licencia. "
                "<b style='color:#155724'>Verde</b> = sin descuadre. "
                "<b style='color:#856404'>Amarillo</b> = descuadre &lt; 100 tickets. "
                "<b style='color:#721c24'>Rojo</b> = descuadre ≥ 100 tickets.")
        table = (f'<table><thead><tr>'
                 f'<th>Desde</th><th>Hasta</th><th>Licencia</th>'
                 f'<th>Solo origen</th><th>Solo destino</th><th>Estado</th>'
                 f'</tr></thead><tbody>{rows}</tbody></table>')
        return (f'<details open><summary>📋 Resumen ejecutivo global</summary>'
                f'<div class="di"><p class="desc">{desc}</p>{table}</div></details>')

    # ------------------------------------------------------------------
    # Checkpoint
    #
    # Diseño (revisado): en vez de un único pickle que se reescribe entero en
    # cada intervalo (coste O(n²) de I/O total), self._ckpt_path es ahora una
    # CARPETA con:
    #   - _meta.pkl                      -> semaforo + completed_intervals (pequeño)
    #   - interval_<fi>_<ff>.pkl         -> un fichero por intervalo cerrado
    # cerrar_intervalo() solo escribe el fichero del intervalo nuevo + reescribe
    # el meta (pequeño). Coste total pasa de O(n²) a O(n).
    #
    # IMPORTANTE: esto es un cambio de contrato. `set_checkpoint(path)` ahora
    # espera una ruta de CARPETA, no de fichero .pkl como en la versión anterior.
    # ------------------------------------------------------------------
    def set_checkpoint(self, path):
        """path: ruta de una carpeta (se crea si no existe) donde se guardará
        el checkpoint en varios ficheros pequeños en vez de un único pickle grande."""
        self._ckpt_path = path

    def get_completed_intervals(self):
        return set(self._completed_intervals)

    def reset_checkpoint(self, path=None):
        import os, shutil
        p = path or self._ckpt_path
        self._completed_intervals = set()
        if p and os.path.isdir(p):
            shutil.rmtree(p)
            print(f"🗑️ Checkpoint eliminado: {p}")
        else:
            print("🗑️ Checkpoint reseteado (sin carpeta previa)")

    @staticmethod
    def _interval_filename(fi, ff):
        # fi/ff son strings de fecha tipo "2023-01-01"; se sanean por si acaso
        # apareciera algún separador no válido en nombres de fichero.
        safe = lambda s: str(s).replace("/", "-").replace(":", "-").replace(" ", "_")
        return f"interval_{safe(fi)}__{safe(ff)}.pkl"

    def _save_checkpoint(self):
        """Guarda SOLO el intervalo recién cerrado (no toda la historia) +
        el meta (semaforo/completed), ambos con escritura atómica (tmp + os.replace)."""
        import pickle, os
        os.makedirs(self._ckpt_path, exist_ok=True)

        # 1) Fichero del intervalo nuevo (el último añadido a _sections)
        fi, ff, blocks = self._sections[-1]
        fpath = os.path.join(self._ckpt_path, self._interval_filename(fi, ff))
        tmp = fpath + ".tmp"
        with open(tmp, "wb") as f:
            pickle.dump({"fi": fi, "ff": ff, "blocks": blocks}, f)
        os.replace(tmp, fpath)  # atómico: nunca deja un .pkl a medias

        # 2) Meta (pequeño, se puede permitir reescribir entero cada vez)
        meta = {
            "semaforo":  self._semaforo,
            "completed": self._completed_intervals,
        }
        meta_path = os.path.join(self._ckpt_path, "_meta.pkl")
        meta_tmp = meta_path + ".tmp"
        with open(meta_tmp, "wb") as f:
            pickle.dump(meta, f)
        os.replace(meta_tmp, meta_path)

        n = len(self._completed_intervals)
        done_years = sorted(d[0][:4] for d in self._completed_intervals)
        print(f"💾 Checkpoint: {n} intervalo(s) completado(s) {done_years}")

    @classmethod
    def from_checkpoint(cls, path, titulo, tabla, generado_por="Data Engineering"):
        import pickle, os, glob, shutil

        meta_path = os.path.join(path, "_meta.pkl")
        if not os.path.isdir(path) or not os.path.exists(meta_path):
            return None

        inst = cls(titulo, tabla, generado_por=generado_por)
        inst._ckpt_path = path

        try:
            with open(meta_path, "rb") as f:
                meta = pickle.load(f)

            sections = []
            for fpath in sorted(glob.glob(os.path.join(path, "interval_*.pkl"))):
                with open(fpath, "rb") as f:
                    data = pickle.load(f)
                sections.append((data["fi"], data["ff"], data["blocks"]))
            # Orden cronológico determinista (fi es "YYYY-MM-DD", ordena bien como string)
            sections.sort(key=lambda s: (s[0], s[1]))

        except Exception as e:
            # Cambio #3: un único except Exception es suficiente (EOFError y
            # UnpicklingError ya son subclases de Exception); cubre además
            # KeyError por metadatos incompletos u otros fallos de deserialización.
            print(f"⚠️ Checkpoint corrupto/ilegible ({e}), se eliminará y se creará uno nuevo.")
            try:
                shutil.rmtree(path)
            except OSError:
                pass
            return None

        inst._sections            = sections
        inst._semaforo            = meta["semaforo"]
        inst._completed_intervals = meta["completed"]
        n = len(inst._completed_intervals)
        done_years = sorted(d[0][:4] for d in inst._completed_intervals)
        print(f"✅ Checkpoint cargado: {n} intervalo(s) ya completados")
        print(f"   Años completados: {done_years}")
        return inst

    # ------------------------------------------------------------------
    # Render jerárquico: Licencia → Año → bloques
    # ------------------------------------------------------------------
    def _render_lic_year_blocks(self, items):
        """Renderiza los bloques de una licencia en un año concreto."""
        color_map = {"vol": self._color_vol, "sum": self._color_sum, "dup": self._color_dup, "hash": self._color_hash}
        max_map   = {"mo": 20, "md": 20, "hash_sample": 50}
        html = ""
        skip = set()
        for i, (tipo, df) in enumerate(items):
            if i in skip:
                continue
            if tipo == "vol_temp":
                samp_o = next((d for _t, d in items[i+1:] if _t == "vt_samp_o"), None)
                samp_d = next((d for _t, d in items[i+1:] if _t == "vt_samp_d"), None)
                for j, (_t, _) in enumerate(items):
                    if j > i and _t in ("vt_samp_o", "vt_samp_d"):
                        skip.add(j)
                html += self._block_vol_temp(df, samp_o, samp_d)
            elif tipo in ("vt_samp_o", "vt_samp_d"):
                pass
            elif tipo == "sum_sample":
                campo, df_s = df
                _, sdesc = self._DESCS["sum_sample"]
                tbl = self._table(df_s, max_rows=5)
                html += (f'<details style="margin-left:20px;border-color:#f0d0a0">'
                         f'<summary style="background:#fffaf0;font-size:.85em;color:#7a4f00">'
                         f'\U0001f50d Muestra: <b>{campo}</b></summary>'
                         f'<div class="di"><p class="desc" style="border-color:#f5a623">{sdesc}</p>'
                         f'{tbl}</div></details>')
            else:
                cfn = color_map.get(tipo)
                mx  = max_map.get(tipo)
                html += self._block(tipo, df, color_fn=cfn, max_rows=mx)
        return html

    def _render_por_licencia(self):
        """Renderiza la jerarquía Licencia → Año → bloques."""
        lic_order, lic_seen = [], set()
        for fi, ff, blocks in self._sections:
            for tipo, lic, _ in blocks:
                if lic is not None and lic not in lic_seen:
                    lic_order.append(lic)
                    lic_seen.add(lic)

        html = ""
        for lic in lic_order:
            all_badges = "".join(
                f'<span class="badge {css}" title="{bfi[:4]}">{bfi[:4]}: {est}</span>'
                for (bfi, bff, blic, est, css, _, _) in self._semaforo
                if blic == lic
            )
            years_html = ""
            for fi, ff, blocks in self._sections:
                lic_items = [(tipo, df) for tipo, lc, df in blocks if lc == lic]
                if not lic_items:
                    continue
                year_badge = "".join(
                    f'<span class="badge {css}">{est}</span>'
                    for (bfi, bff, blic, est, css, _, _) in self._semaforo
                    if bfi == fi and bff == ff and blic == lic
                )
                _es_anno = ff == f"{int(fi[:4])+1}-01-01" and fi.endswith("-01-01")
                _lbl = f"A\u00f1o: {fi[:4]}" if _es_anno else f"{fi} \u2192 {ff}"
                inner = self._render_lic_year_blocks(lic_items)
                years_html += (
                    f'<details style="margin:6px 0">'
                    f'<summary class="year-summary">\U0001f4c5 {_lbl}&nbsp;&nbsp;{year_badge}</summary>'
                    f'<div class="di">{inner}</div>'
                    f'</details>'
                )
            if not years_html:
                continue
            html += (
                f'<details class="lic-block">'
                f'<summary class="lic-summary">\U0001f3e2 {lic}</summary>'
                f'<div style="padding:12px 20px 16px">'
                f'<div class="semaforo" style="margin-bottom:12px">{all_badges}</div>'
                f'{years_html}'
                f'</div></details>'
            )

        # Nodos test: sección separada agrupada por año
        test_html = ""
        for fi, ff, blocks in self._sections:
            test_df = next((df for tipo, lc, df in blocks if tipo == "test"), None)
            if test_df is None or (hasattr(test_df, "empty") and test_df.empty):
                continue
            _es_anno = ff == f"{int(fi[:4])+1}-01-01" and fi.endswith("-01-01")
            _lbl = f"A\u00f1o: {fi[:4]}" if _es_anno else f"{fi} \u2192 {ff}"
            _, tdesc = self._DESCS["test"]
            tbl = self._table(test_df)
            test_html += (
                f'<details style="margin:6px 0">'
                f'<summary class="year-summary">\U0001f4c5 {_lbl}</summary>'
                f'<div class="di"><p class="desc">{tdesc}</p>{tbl}</div>'
                f'</details>'
            )
        if test_html:
            title, _ = self._DESCS["test"]
            html += (
                f'<details class="lic-block">'
                f'<summary class="lic-summary">{title}</summary>'
                f'<div style="padding:12px 20px 16px">{test_html}</div>'
                f'</details>'
            )
        return html

    # ------------------------------------------------------------------
    # Build / guardar / previsualizar
    # ------------------------------------------------------------------
    def build(self):
        secciones = self._render_por_licencia()
        return f"""<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{self.titulo}</title>
<style>{self._CSS}</style>
</head>
<body>
<div class="rpt-header">
  <h1>{self.titulo}</h1>
  <p>Tabla: <code>{self.tabla}</code></p>
  <p>Fecha de generación: {self.fecha}</p>
</div>
{self._render_resumen()}
{secciones}
</body>
</html>"""

    def guardar(self, ruta):
        """Escribe el HTML en la ruta indicada.
        Soporta rutas /Workspace/, /dbfs/ y rutas locales.
        """
        import os
        dir_path = os.path.dirname(ruta)
        if dir_path and not ruta.startswith("/Workspace"):
            os.makedirs(dir_path, exist_ok=True)
        with open(ruta, "w", encoding="utf-8") as f:
            f.write(self.build())
        print(f"✅ Informe guardado en: {ruta}")
        return ruta

    def previsualizar(self):
        """Previsualiza el HTML dentro del notebook Databricks."""
        displayHTML(self.build())

print("✅ QaHtmlReport cargado y disponible.")