# Databricks notebook source
# MAGIC %md
# MAGIC ## Delete Check Dynamics — Limpieza de registros borrados en origen
# MAGIC
# MAGIC ### Problema
# MAGIC El pipeline incremental de Dynamics (SQL Server → Silver) **no maneja borrados**.
# MAGIC Cuando un registro se elimina en SQL Server, Silver lo retiene indefinidamente.
# MAGIC Este notebook detecta y elimina esos registros obsoletos.
# MAGIC
# MAGIC ### Multi-ambiente
# MAGIC Este notebook funciona en **dv**, **qa** y **pr**.
# MAGIC El ambiente se detecta automáticamente desde la variable de entorno `ENV` y se construye el prefijo de catálogo:
# MAGIC - `dv` → `dv_silver_dynamics`, `dv_lhf_codereid_cdrid_mscrm`, etc.
# MAGIC - `qa` → `qa_silver_dynamics`, `qa_lhf_codereid_cdrid_mscrm`, etc.
# MAGIC - `pr` → `pr_silver_dynamics`, `pr_lhf_codereid_cdrid_mscrm`, etc.
# MAGIC
# MAGIC La tabla de control debe existir en cada ambiente: `{ENV}_silver_dynamics.config.delete_check_tablas`
# MAGIC
# MAGIC ### ¿Cómo funciona?
# MAGIC
# MAGIC | Celda | Qué hace |
# MAGIC | --- | --- |
# MAGIC | **2 — Configuración** | Detecta el ambiente (`ENV`), lee la tabla de control y calcula la ventana de tiempo por tabla (`hoy - lookback_months`). Define las funciones de referencia a catálogos de origen (LHF) y destino (Silver). |
# MAGIC | **3 — Detección** | Para cada tabla de control, compara Silver vs Origen con LEFT ANTI JOIN. Los PKs que existen en Silver pero NO en Origen se guardan en `borrados_por_tabla{}`. |
# MAGIC | **4 — Respaldo** | Genera un detalle con PK + fecha de cada registro a borrar (sirve para saber qué ventana recargar si algo falla). |
# MAGIC | **5 — DELETE** | Ejecuta MERGE DELETE en Silver usando los PKs detectados. El Change Data Feed (CDF) queda activado para trazabilidad. |
# MAGIC | **6 — Verificación** | Re-ejecuta la detección para confirmar que Silver y Origen cuadran (0 borrados pendientes). |
# MAGIC
# MAGIC ### Tabla de control
# MAGIC Ubicación: `{ENV}_silver_dynamics.config.delete_check_tablas`
# MAGIC
# MAGIC | Columna | Descripción |
# MAGIC | --- | --- |
# MAGIC | `dominio` | Identificador del dominio: `cdrid`, `caba`, etc. |
# MAGIC | `tabla` | Nombre de la tabla en Silver |
# MAGIC | `pk` | Primary key usada para el LEFT ANTI JOIN y el MERGE DELETE |
# MAGIC | `date_field` | Campo de fecha para filtrar la ventana. `NULL` = comparación FULL (ej: StringMapBase) |
# MAGIC | `cdf_enabled` | Si está en `true`, el notebook la procesa |
# MAGIC | `lookback_months` | Meses hacia atrás desde hoy para definir la ventana |
# MAGIC
# MAGIC ### Dominios y catálogos
# MAGIC
# MAGIC | Dominio | Origen (LHF) | Silver |
# MAGIC | --- | --- | --- |
# MAGIC | **cdrid** | `{ENV}_lhf_codereid_cdrid_mscrm.dbo` | `{ENV}_silver_dynamics.codereid_cdrid_mscrm` |
# MAGIC | **caba** | `{ENV}_lhf_caba_mscrm.dbo` | `{ENV}_silver_dynamics.caba_mscrm` |
# MAGIC
# MAGIC ### Ejecución
# MAGIC Este notebook está diseñado para correr como **task final de un workflow diario**.
# MAGIC No tiene dependencias externas — solo necesita la variable de entorno `ENV`, la tabla de control y acceso a los catálogos.
# MAGIC Si no hay borrados, todas las celdas terminan OK sin hacer cambios.
# MAGIC
# MAGIC ### Para agregar tablas nuevas
# MAGIC ```sql
# MAGIC INSERT INTO {ENV}_silver_dynamics.config.delete_check_tablas
# MAGIC VALUES ('dominio', 'nombre_tabla', 'pk_column', 'CreatedOn', true, 6)
# MAGIC ```

# COMMAND ----------

# DBTITLE 1,Tabla de control y configuración de catálogos
import os
import pandas as pd
from pyspark.sql import functions as F
from datetime import datetime
from dateutil.relativedelta import relativedelta

# ═══════════════════════════════════════════════════════════════════════════════
# CELDA 2 — CONFIGURACIÓN
#
# Qué hace:
#   1. Detecta el ambiente (dv/qa/pr) desde la variable de entorno ENV
#   2. Construye CATALOG_PREFIX para que todos los catálogos sean dinámicos
#   3. Lee la tabla de control desde Unity Catalog (solo filas con cdf_enabled=true)
#   4. Calcula la ventana de búsqueda por tabla: [hoy - lookback_months, hoy)
#   5. Define las funciones ref_origen() y ref_silver() que construyen
#      las referencias completas a las tablas de LHF (SQL Server) y Silver.
#
# Convención de ambientes (misma que constants.py del proyecto):
#   ENV = "dv" → CATALOG_PREFIX = "dv_"  → dv_silver_dynamics, dv_lhf_...
#   ENV = "qa" → CATALOG_PREFIX = "qa_"  → qa_silver_dynamics, qa_lhf_...
#   ENV = "pr" → CATALOG_PREFIX = "pr_"  → pr_silver_dynamics, pr_lhf_...
#
# Variables que exporta (usadas por las celdas siguientes):
#   - ENV            : str           → ambiente actual (dv/qa/pr)
#   - CATALOG_PREFIX : str           → prefijo de catálogo (ej: "qa_")
#   - TABLE_CONTROL  : str           → nombre completo de la tabla de control
#   - DATE_TO        : str           → fecha de corte (hoy) en formato YYYY-MM-DD
#   - CONTROL        : pd.DataFrame  → tabla de control con columna date_from calculada
#   - CATALOG_MAP    : dict          → mapeo dominio → catálogos origen/silver
#   - ref_origen()   : función       → referencia completa a tabla en LHF
#   - ref_silver()   : función       → referencia completa a tabla en Silver
# ═══════════════════════════════════════════════════════════════════════════════

# ── Detección de ambiente ────────────────────────────────────────────────────
# Misma lógica que constants.py del proyecto core.rep_dyn_online.
# Lee ENV desde la variable de entorno del cluster.
ENV = os.environ['ENV']
CATALOG_PREFIX = f"{ENV}_" if ENV in ["dv", "qa", "pr"] else ""

# ── Tabla de control en Unity Catalog ─────────────────────────────────────────
# Se construye dinámicamente según el ambiente.
# Para agregar tablas: INSERT INTO esta tabla con el dominio, nombre, PK, etc.
TABLE_CONTROL = f"{CATALOG_PREFIX}silver_dynamics.config.delete_check_tablas"

# ── Fecha de corte dinámica: siempre el día de ejecución ─────────────────────
# En ejecución diaria como parte de un workflow, DATE_TO = hoy.
# DATE_FROM se calcula por tabla según su lookback_months.
dt_to   = datetime.now()
DATE_TO = dt_to.strftime("%Y-%m-%d")

# ── Leer tabla de control ────────────────────────────────────────────────────
# Solo se procesan tablas con cdf_enabled = true.
# Si se quiere desactivar una tabla temporalmente, poner cdf_enabled = false.
CONTROL = spark.sql(f"SELECT * FROM {TABLE_CONTROL} WHERE cdf_enabled = true").toPandas()

# ── Calcular date_from por tabla ─────────────────────────────────────────────
# Cada tabla puede tener un lookback_months distinto.
# Ej: lookback_months=6 y DATE_TO=2026-04-13 → date_from=2025-10-13
# Para tablas sin date_field (NULL), date_from existe pero no se usa (WHERE queda vacío).
CONTROL["date_from"] = CONTROL["lookback_months"].apply(
    lambda m: (dt_to - relativedelta(months=int(m))).strftime("%Y-%m-%d")
)

# ═══════════════════════════════════════════════════════════════════════════════
# MAPEO DE CATÁLOGOS POR DOMINIO
#
# Cada dominio tiene su propio par de catálogos, construidos dinámicamente
# con CATALOG_PREFIX para que funcionen en cualquier ambiente (dv/qa/pr):
#   - lhf_catalog/schema : Lakehouse Federation → apunta a SQL Server (origen)
#   - slv_catalog/schema : Silver en Databricks (destino)
#
# Para agregar un dominio nuevo: agregar una entrada aquí con sus 4 valores.
# ═══════════════════════════════════════════════════════════════════════════════

CATALOG_MAP = {
    "cdrid": {
        "lhf_catalog": f"{CATALOG_PREFIX}lhf_codereid_cdrid_mscrm",
        "lhf_schema":  "dbo",
        "slv_catalog": f"{CATALOG_PREFIX}silver_dynamics",
        "slv_schema":  "codereid_cdrid_mscrm",
    },
    "caba": {
        "lhf_catalog": f"{CATALOG_PREFIX}lhf_caba_mscrm",
        "lhf_schema":  "dbo",
        "slv_catalog": f"{CATALOG_PREFIX}silver_dynamics",
        "slv_schema":  "caba_mscrm",
    },
}

def ref_origen(dominio: str, tabla: str) -> str:
    """Construye la referencia completa a la tabla de origen (SQL Server vía LHF)."""
    c = CATALOG_MAP[dominio]
    return f"`{c['lhf_catalog']}`.`{c['lhf_schema']}`.`{tabla.lower()}`"

def ref_silver(dominio: str, tabla: str) -> str:
    """Construye la referencia completa a la tabla Silver en Databricks."""
    c = CATALOG_MAP[dominio]
    return f"`{c['slv_catalog']}`.`{c['slv_schema']}`.`{tabla.lower()}`"

# ── Vista previa de la configuración ─────────────────────────────────────────
print("═" * 80)
print(f"  AMBIENTE: {ENV.upper()}  |  CATALOG_PREFIX: {CATALOG_PREFIX}")
print(f"  TABLA DE CONTROL: {TABLE_CONTROL}")
print(f"  Fecha de ejecución (DATE_TO): {DATE_TO}")
print("═" * 80)
for _, r in CONTROL.iterrows():
    if pd.notna(r['date_field']):
        ventana = f"{r['date_field']} >= {r['date_from']} AND < {DATE_TO}"
    else:
        ventana = "FULL (sin ventana)"
    print(f"  [{r['dominio'].upper():6s}] {r['tabla']:<35s} PK: {r['pk']:<30s} Ventana: {ventana}")
print(f"\n  Total tablas a verificar: {len(CONTROL)}")
print("═" * 80)

# COMMAND ----------

# DBTITLE 1,Detección de registros borrados en origen
# ═══════════════════════════════════════════════════════════════════════════════
# CELDA 3 — DETECCIÓN DE REGISTROS BORRADOS EN ORIGEN
#
# Qué hace:
#   Para cada tabla de la tabla de control:
#   1. Consulta Silver y Origen dentro de la ventana [date_from, DATE_TO)
#      - Si date_field es NULL → compara la tabla completa (FULL)
#   2. Hace LEFT ANTI JOIN: Silver vs Origen
#      - Devuelve registros que EXISTEN en Silver pero NO en Origen
#      - Estos son los "borrados en origen" que Silver retiene
#   3. Guarda los PKs de los borrados en borrados_por_tabla{}
#
# Variables que exporta:
#   - borrados_por_tabla : dict  → {(dominio, tabla): [lista de PKs]}
#   - df_resultado       : pd.DataFrame → resumen con conteos por tabla
# ═══════════════════════════════════════════════════════════════════════════════

resultados = []
borrados_por_tabla = {}   # clave: (dominio, tabla), valor: lista de PKs a borrar

print("═" * 80)
print("  DETECCIÓN DE BORRADOS — Origen vs Silver")
print(f"  Fecha de corte: {DATE_TO}")
print(f"  Fecha de ejecución: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
print("═" * 80)

for _, row in CONTROL.iterrows():
    dominio    = row["dominio"]
    tabla      = row["tabla"]
    pk         = row["pk"]
    date_field = row["date_field"]
    date_from  = row["date_from"]    # calculado en celda 2

    tbl_origen = ref_origen(dominio, tabla)
    tbl_silver = ref_silver(dominio, tabla)

    print(f"\n{'─' * 80}")
    print(f"  [{dominio.upper()}] {tabla}")
    print(f"  Origen : {tbl_origen}")
    print(f"  Silver : {tbl_silver}")

    try:
        # ── Construir filtro de ventana ───────────────────────────────────────
        # Si date_field existe → WHERE date_field >= date_from AND < DATE_TO
        # Si date_field es NULL → sin WHERE (comparación FULL, ej: StringMapBase)
        if pd.notna(date_field):
            where = f"WHERE {date_field} >= '{date_from}' AND {date_field} < '{DATE_TO}'"
            print(f"  Ventana : {date_field} >= {date_from} AND < {DATE_TO}")
        else:
            where = ""
            print(f"  Ventana : FULL (tabla completa)")

        # ── Leer PKs de Silver y Origen ──────────────────────────────────────
        sdf_silver = spark.sql(f"SELECT {pk} FROM {tbl_silver} {where}")
        sdf_origen = spark.sql(f"SELECT {pk} FROM {tbl_origen} {where}")

        n_silver = sdf_silver.count()
        n_origen = sdf_origen.count()

        # ── LEFT ANTI JOIN ───────────────────────────────────────────────────
        # Devuelve registros de Silver cuyo PK NO existe en Origen.
        # Estos son registros que fueron borrados en SQL Server después de
        # haber sido cargados a Silver por el pipeline incremental.
        sdf_borrados = sdf_silver.join(sdf_origen, on=pk, how="left_anti")
        n_borrados = sdf_borrados.count()

        print(f"  Silver : {n_silver:>10,} registros")
        print(f"  Origen : {n_origen:>10,} registros")
        print(f"  Borrados en origen : {n_borrados:>6,} {'⚠️' if n_borrados > 0 else '✅'}")

        # ── Guardar PKs para el DELETE en celda 5 ────────────────────────────
        if n_borrados > 0:
            pks_borrados = [r[pk] for r in sdf_borrados.collect()]
            borrados_por_tabla[(dominio, tabla)] = pks_borrados

            print(f"  Muestra de PKs (máx 10):")
            for p in pks_borrados[:10]:
                print(f"    {p}")

        resultados.append({
            "dominio":  dominio,
            "tabla":    tabla,
            "pk":       pk,
            "silver":   n_silver,
            "origen":   n_origen,
            "borrados": n_borrados,
        })

    except Exception as e:
        print(f"  ❌ ERROR: {e}")
        resultados.append({
            "dominio":  dominio,
            "tabla":    tabla,
            "pk":       pk,
            "silver":   -1,
            "origen":   -1,
            "borrados": -1,
        })

# ── Resumen final ────────────────────────────────────────────────────────────
df_resultado = pd.DataFrame(resultados)

print(f"\n{'═' * 80}")
print("  RESUMEN")
print(f"{'═' * 80}")

total_borrados = df_resultado["borrados"].sum()
tablas_con_borrados = (df_resultado["borrados"] > 0).sum()

print(f"  Tablas verificadas       : {len(df_resultado)}")
print(f"  Tablas con borrados      : {tablas_con_borrados}")
print(f"  Total registros borrados : {total_borrados:,}")
print(f"\n  PKs recolectados en borrados_por_tabla para DELETE (celda 5).")
print(f"{'═' * 80}")

display(df_resultado)

# COMMAND ----------

# DBTITLE 1,Detalle de registros a borrar con fechas (respaldo)
# ═══════════════════════════════════════════════════════════════════════════════
# CELDA 4 — DETALLE DE REGISTROS A BORRAR (RESPALDO)
#
# Qué hace:
#   Para cada tabla con borrados detectados en celda 3:
#   1. Busca en Silver el PK + fecha de cada registro a borrar
#   2. Genera un DataFrame consolidado (df_respaldo) con dominio, tabla, PK y fecha
#   3. Imprime un desglose por mes para tener claro qué ventana recargar si falla
#
# ¿Por qué existe esta celda?
#   Si el DELETE causa un problema, df_respaldo tiene toda la info necesaria
#   para saber exactamente qué se borró y en qué rango de fechas hacer un reload.
#
# Si no hay borrados → crea df_respaldo vacío y sigue sin error.
#
# Variables que exporta:
#   - df_respaldo : pd.DataFrame → detalle de todos los registros a borrar
# ═══════════════════════════════════════════════════════════════════════════════

if not borrados_por_tabla:
    print("✅ No hay registros para borrar. Saltando detalle de respaldo.")
    df_respaldo = pd.DataFrame(columns=["dominio", "tabla", "pk_value", "fecha"])
else:
    # Mapas de PK y date_field por (dominio, tabla) para acceso rápido
    pk_map = dict(zip(zip(CONTROL["dominio"], CONTROL["tabla"]), CONTROL["pk"]))
    df_map = dict(zip(zip(CONTROL["dominio"], CONTROL["tabla"]), CONTROL["date_field"]))

    frames = []

    print("═" * 80)
    print("  DETALLE DE REGISTROS A BORRAR")
    print("═" * 80)

    for (dominio, tabla), pks in borrados_por_tabla.items():
        pk = pk_map[(dominio, tabla)]
        date_field = df_map[(dominio, tabla)]
        tbl_silver = ref_silver(dominio, tabla)

        # Crear DF temporal con los PKs detectados para hacer JOIN
        sdf_pks = spark.createDataFrame([(p,) for p in pks], [pk])

        # Si la tabla tiene campo de fecha → traer PK + fecha de Silver
        # Si no tiene (NULL) → solo PK, sin fecha
        if pd.notna(date_field):
            sdf_detalle = (
                spark.sql(f"SELECT {pk}, {date_field} FROM {tbl_silver}")
                .join(sdf_pks, on=pk, how="inner")
            )
            pdf = sdf_detalle.toPandas()
            pdf["fecha"] = pd.to_datetime(pdf[date_field])
        else:
            pdf = pd.DataFrame({pk: pks})
            pdf["fecha"] = pd.NaT

        pdf["dominio"] = dominio
        pdf["tabla"] = tabla
        pdf = pdf.rename(columns={pk: "pk_value"})[["dominio", "tabla", "pk_value", "fecha"]]
        frames.append(pdf)

        # ── Imprimir resumen por mes ─────────────────────────────────────────
        print(f"\n{'─' * 80}")
        print(f"  [{dominio.upper()}] {tabla}  —  {len(pks)} registros")
        if pd.notna(date_field) and pdf["fecha"].notna().any():
            fecha_min = pdf["fecha"].min().strftime("%Y-%m-%d")
            fecha_max = pdf["fecha"].max().strftime("%Y-%m-%d")
            print(f"  Rango de {date_field}: {fecha_min} → {fecha_max}")
            print(f"  Desglose por mes:")
            resumen = (
                pdf.assign(año=pdf["fecha"].dt.year, mes=pdf["fecha"].dt.month)
                .groupby(["año", "mes"]).size().reset_index(name="count")
            )
            for _, r in resumen.iterrows():
                print(f"    {int(r['año'])}-{int(r['mes']):02d}  →  {r['count']} registro(s)")
        else:
            # Tabla sin campo de fecha (ej: StringMapBase) → listar PKs directo
            print(f"  Sin campo de fecha (tabla FULL)")
            for p in pks:
                print(f"    {p}")

    df_respaldo = pd.concat(frames, ignore_index=True)

    print(f"\n{'═' * 80}")
    print(f"  Total registros a borrar: {len(df_respaldo):,}")
    print(f"  Respaldo guardado en df_respaldo")
    print(f"{'═' * 80}")

    display(df_respaldo)

# COMMAND ----------

# DBTITLE 1,DELETE de registros borrados en origen
# ═══════════════════════════════════════════════════════════════════════════════
# CELDA 5 — DELETE DE REGISTROS BORRADOS EN ORIGEN
#
# Qué hace:
#   Para cada tabla con borrados detectados en celda 3:
#   1. Crea un DataFrame temporal con los PKs a borrar
#   2. Ejecuta MERGE INTO ... WHEN MATCHED THEN DELETE
#      (se usa MERGE en vez de DELETE directo para compatibilidad con CDF)
#   3. El Change Data Feed registra automáticamente cada borrado
#      para trazabilidad y auditoría.
#
# Si borrados_por_tabla está vacío → imprime OK y no hace nada.
#
# ¿Por qué MERGE y no DELETE WHERE IN?
#   MERGE es la forma recomendada para Delta con CDF activado.
#   Además escala mejor cuando hay muchos PKs (evita IN-list gigantes).
# ═══════════════════════════════════════════════════════════════════════════════

if not borrados_por_tabla:
    print("✅ No hay registros para borrar. borrados_por_tabla está vacío.")
else:
    print("═" * 80)
    print("  EJECUCIÓN DE DELETE EN SILVER")
    print(f"  CDF activado → los borrados quedan registrados")
    print("═" * 80)

    # Mapa de PK por (dominio, tabla)
    pk_map = dict(zip(zip(CONTROL["dominio"], CONTROL["tabla"]), CONTROL["pk"]))

    total_deleted = 0

    for (dominio, tabla), pks in borrados_por_tabla.items():
        pk = pk_map[(dominio, tabla)]
        tbl_silver = ref_silver(dominio, tabla)
        n = len(pks)

        print(f"\n{'─' * 80}")
        print(f"  [{dominio.upper()}] {tabla}")
        print(f"  Tabla  : {tbl_silver}")
        print(f"  PKs a eliminar : {n}")

        try:
            # Crear vista temporal con los PKs a borrar
            sdf_pks = spark.createDataFrame([(p,) for p in pks], [pk])
            sdf_pks.createOrReplaceTempView("_pks_to_delete")

            # MERGE DELETE: borra de Silver los registros que matchean con los PKs
            delete_sql = f"""
                MERGE INTO {tbl_silver} AS target
                USING _pks_to_delete AS source
                ON target.{pk} = source.{pk}
                WHEN MATCHED THEN DELETE
            """
            spark.sql(delete_sql)

            print(f"  ✅ {n} registros eliminados")
            total_deleted += n

        except Exception as e:
            print(f"  ❌ ERROR: {e}")

    print(f"\n{'═' * 80}")
    print(f"  Total eliminados de Silver : {total_deleted:,}")
    print(f"{'═' * 80}")

# COMMAND ----------

# DBTITLE 1,Verificación post-DELETE
# ═══════════════════════════════════════════════════════════════════════════════
# CELDA 6 — VERIFICACIÓN POST-DELETE
#
# Qué hace:
#   Re-ejecuta la misma lógica de detección (LEFT ANTI JOIN) de celda 3
#   para confirmar que los borrados se aplicaron correctamente.
#
# Resultado esperado:
#   - Todas las tablas con 0 borrados pendientes (✅)
#   - Si alguna tabla sigue con borrados (❌), algo falló en el DELETE
#
# Nota: esta celda usa las mismas variables de celda 2 (CONTROL, DATE_TO,
# ref_origen, ref_silver). No depende de borrados_por_tabla.
# ═══════════════════════════════════════════════════════════════════════════════

verificacion = []
errores_verif = 0

print("═" * 80)
print("  VERIFICACIÓN POST-DELETE — Origen vs Silver")
print(f"  Fecha de corte: {DATE_TO}")
print("═" * 80)

for _, row in CONTROL.iterrows():
    dominio    = row["dominio"]
    tabla      = row["tabla"]
    pk         = row["pk"]
    date_field = row["date_field"]
    date_from  = row["date_from"]

    tbl_origen = ref_origen(dominio, tabla)
    tbl_silver = ref_silver(dominio, tabla)

    try:
        # Misma lógica de ventana que celda 3
        if pd.notna(date_field):
            where = f"WHERE {date_field} >= '{date_from}' AND {date_field} < '{DATE_TO}'"
        else:
            where = ""

        sdf_silver = spark.sql(f"SELECT {pk} FROM {tbl_silver} {where}")
        sdf_origen = spark.sql(f"SELECT {pk} FROM {tbl_origen} {where}")

        n_silver = sdf_silver.count()
        n_origen = sdf_origen.count()

        # LEFT ANTI JOIN — debería dar 0 si el DELETE fue exitoso
        sdf_borrados = sdf_silver.join(sdf_origen, on=pk, how="left_anti")
        n_borrados = sdf_borrados.count()

        estado = '✅' if n_borrados == 0 else '❌'
        print(f"  {estado} [{dominio.upper()}] {tabla:<35s} Silver: {n_silver:>10,}  Origen: {n_origen:>10,}  Borrados: {n_borrados}")

        verificacion.append({
            "dominio": dominio, "tabla": tabla,
            "silver": n_silver, "origen": n_origen,
            "borrados": n_borrados, "estado": estado,
        })

    except Exception as e:
        # Registrar el error en el resultado para que no desaparezca silenciosamente.
        # Sin esto, si todas las tablas fallan, total_pendientes=0 y reportaría
        # "TODAS CUADRAN" cuando en realidad la verificación falló.
        errores_verif += 1
        print(f"  ❌ [{dominio.upper()}] {tabla}: {e}")
        verificacion.append({
            "dominio": dominio, "tabla": tabla,
            "silver": -1, "origen": -1,
            "borrados": -1, "estado": "❌ ERROR",
        })

df_verif = pd.DataFrame(verificacion)
total_pendientes = df_verif[df_verif["borrados"] >= 0]["borrados"].sum()

print(f"\n{'═' * 80}")
if errores_verif > 0:
    print(f"  ⚠️  {errores_verif} tabla(s) fallaron en la verificación")
elif total_pendientes == 0:
    print("  ✅ TODAS LAS TABLAS CUADRAN — 0 borrados pendientes")
else:
    print(f"  ⚠️  Aún quedan {total_pendientes} registros por limpiar")
print(f"{'═' * 80}")

display(df_verif)
