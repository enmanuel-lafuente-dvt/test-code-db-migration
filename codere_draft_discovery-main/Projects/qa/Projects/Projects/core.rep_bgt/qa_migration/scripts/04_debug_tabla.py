# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIGURACIÓN — Debug suite ALL (Silver = QA ∪ PR dedup) ──────
# Misma ventana global que volumetría: fecha < END_DATE antes del union/dedup.

dbutils.widgets.text("dominio",  "victoria",       "Dominio (madrid/valencia/victoria)")
dbutils.widgets.text("servicio", "bettingservice", "Servicio")
dbutils.widgets.text("tabla",    "BetLegs",        "Tabla")
dbutils.widgets.text("año",      "2026",           "Año")
dbutils.widgets.text("mes",      "2",              "Mes (número)")

DOMINIO  = dbutils.widgets.get("dominio").lower().strip()
SERVICIO = dbutils.widgets.get("servicio").lower().strip()
TABLA    = dbutils.widgets.get("tabla").strip()
AÑO      = int(dbutils.widgets.get("año"))
MES      = int(dbutils.widgets.get("mes"))
END_DATE = "2026-04-01"

MAX_IDS_LEVEL_B = 500_000

# COMMAND ----------
# ─── CELDA 2 — SHARED + CARGA DE CONFIG ──────────────────────────────────────
# MAGIC %run ./00_all_shared

import pandas as pd

CATALOG = get_catalog(DOMINIO)
key     = f"{SERVICIO}.{TABLA}"

if key not in CATALOG:
    raise ValueError(
        f"Combinación '{key}' no encontrada.\n"
        f"Claves disponibles:\n" + "\n".join(f"  - {k}" for k in sorted(CATALOG))
    )

cfg = CATALOG[key]
if not cfg["has_date"]:
    raise ValueError(
        "Este notebook de debug por año/mes solo aplica a tablas con campo fecha.\n"
        "Para catálogos sin fecha usa volumetría global (01/02) o consultas adhoc."
    )

DA  = cfg["date_alias"]
DF  = cfg["date_field"]
PA  = cfg["pk_alias"]
PK  = cfg["pk"]

SLV_WITH = build_silver_unified_with_clause(DOMINIO, cfg, END_DATE)

print(f"{'═'*60}")
print(f"  DEBUG ALL: {DOMINIO.upper()} | {SERVICIO} | {TABLA} | {AÑO}-{MES:02d}")
print(f"  Corte Silver: {DA}.{DF} < {END_DATE} → union QA∪PR → dedup PK (PR prioridad)")
print(f"  Clave PK    : {PA}.{PK}")
print(f"{'═'*60}")

# COMMAND ----------
# ─── CELDA 3 — NIVEL C: ESTADÍSTICAS GENERALES ──────────────────────────────

print(f"\n{'═'*60}")
print(f"  NIVEL C — ESTADÍSTICAS GENERALES  |  {AÑO}-{MES:02d}")
print(f"{'═'*60}")

sql_stats = query_jdbc(DOMINIO, SERVICIO, f"""
    SELECT
        COUNT(*)        AS total,
        MIN({DA}.{DF})  AS min_fecha,
        MAX({DA}.{DF})  AS max_fecha
    FROM {cfg['sql_from']}
    WHERE YEAR({DA}.{DF})  = {AÑO}
      AND MONTH({DA}.{DF}) = {MES}
""")

slv_stats = spark.sql(f"""
WITH {SLV_WITH}
    SELECT
        COUNT(*)        AS total,
        MIN(_dt)        AS min_fecha,
        MAX(_dt)        AS max_fecha
    FROM deduped
    WHERE YEAR(_dt)  = {AÑO}
      AND MONTH(_dt) = {MES}
""").toPandas()

total_sql = int(sql_stats["total"].iloc[0])
total_slv = int(slv_stats["total"].iloc[0])
diff      = total_sql - total_slv
sign      = "+" if diff > 0 else ""

df_stats = pd.DataFrame({
    "Métrica":    ["Total registros", "Fecha mínima", "Fecha máxima"],
    "SQL Server": [f"{total_sql:,}", str(sql_stats["min_fecha"].iloc[0]), str(sql_stats["max_fecha"].iloc[0])],
    "Silver QA∪PR": [f"{total_slv:,}", str(slv_stats["min_fecha"].iloc[0]), str(slv_stats["max_fecha"].iloc[0])],
    "Diferencia": [f"{sign}{diff:,}", "—", "—"],
})
display(df_stats)

# COMMAND ----------
# ─── CELDA 4 — NIVEL A: DESGLOSE HORA A HORA ────────────────────────────────

print(f"\n{'═'*60}")
print(f"  NIVEL A — REGISTROS POR HORA  |  {AÑO}-{MES:02d}")
print(f"{'═'*60}")

sql_hourly = query_jdbc(DOMINIO, SERVICIO, f"""
    SELECT
        DATEPART(HOUR, {DA}.{DF})  AS hora,
        COUNT(*)                    AS sql_count
    FROM {cfg['sql_from']}
    WHERE YEAR({DA}.{DF})  = {AÑO}
      AND MONTH({DA}.{DF}) = {MES}
    GROUP BY DATEPART(HOUR, {DA}.{DF})
""")
sql_hourly = sql_hourly.sort_values("hora").reset_index(drop=True)

slv_hourly = spark.sql(f"""
WITH {SLV_WITH}
    SELECT
        HOUR(_dt)  AS hora,
        COUNT(*)   AS silver_count
    FROM deduped
    WHERE YEAR(_dt)  = {AÑO}
      AND MONTH(_dt) = {MES}
    GROUP BY HOUR(_dt)
""").toPandas()

df_hourly = pd.merge(sql_hourly, slv_hourly, on="hora", how="outer").fillna(0)
df_hourly["sql_count"]    = df_hourly["sql_count"].astype(int)
df_hourly["silver_count"] = df_hourly["silver_count"].astype(int)
df_hourly["diferencia"]   = df_hourly["sql_count"] - df_hourly["silver_count"]
df_hourly["estado"]       = df_hourly["diferencia"].apply(
    lambda d: "✅ OK" if d == 0 else ("⬆ SQL+" if d > 0 else "⬇ SLV+")
)
df_hourly = df_hourly.sort_values("hora").reset_index(drop=True)
df_hourly["hora"] = df_hourly["hora"].apply(lambda h: f"{int(h):02d}:00")
df_hourly.columns = ["Hora", "SQL Server", "Silver QA∪PR", "Diferencia", "Estado"]

display(df_hourly)

total_diff_hour = df_hourly["Diferencia"].sum()
horas_fallo     = (df_hourly["Diferencia"] != 0).sum()
print(f"\n  Horas con diferencia : {horas_fallo}/24")
print(f"  Diferencia total     : {'+' if total_diff_hour > 0 else ''}{total_diff_hour:,}")

# COMMAND ----------
# ─── CELDA 5 — NIVEL B: IDs HUÉRFANOS ───────────────────────────────────────

print(f"\n{'═'*60}")
print(f"  NIVEL B — IDs EN UN SISTEMA PERO NO EN EL OTRO  |  {AÑO}-{MES:02d}")
print(f"{'═'*60}")

if total_sql > MAX_IDS_LEVEL_B or total_slv > MAX_IDS_LEVEL_B:
    print(f"\n  ⚠️  Demasiados registros para Level B:")
    print(f"     SQL Server : {total_sql:,}")
    print(f"     Silver     : {total_slv:,}")
    print(f"     Límite     : {MAX_IDS_LEVEL_B:,}")
    print(f"\n  Usa el Nivel A para localizar la hora exacta y acotar el análisis.")
else:
    print(f"\n  Cargando PKs... ({total_sql:,} SQL | {total_slv:,} Silver QA∪PR)")

    df_sql_ids = query_jdbc(DOMINIO, SERVICIO, f"""
        SELECT {PA}.{PK} AS id
        FROM {cfg['sql_from']}
        WHERE YEAR({DA}.{DF})  = {AÑO}
          AND MONTH({DA}.{DF}) = {MES}
    """)

    df_slv_ids = spark.sql(f"""
WITH {SLV_WITH}
        SELECT _pk AS id
        FROM deduped
        WHERE YEAR(_dt)  = {AÑO}
          AND MONTH(_dt) = {MES}
    """).toPandas()

    ids_sql  = set(df_sql_ids["id"].tolist())
    ids_slv  = set(df_slv_ids["id"].tolist())
    solo_sql = sorted(ids_sql - ids_slv)
    solo_slv = sorted(ids_slv - ids_sql)

    print(f"\n  IDs solo en SQL Server (faltan en Silver unificado) : {len(solo_sql):,}")
    print(f"  IDs solo en Silver QA∪PR (extras)                   : {len(solo_slv):,}")

    SAMPLE = 100

    if solo_sql:
        print(f"\n  ── Muestra (máx {SAMPLE}) — En SQL pero NO en Silver ──")
        display(pd.DataFrame({PK: solo_sql[:SAMPLE]}))

    if solo_slv:
        print(f"\n  ── Muestra (máx {SAMPLE}) — En Silver pero NO en SQL ──")
        display(pd.DataFrame({PK: solo_slv[:SAMPLE]}))

    if not solo_sql and not solo_slv:
        print(f"\n  ✅ No hay IDs huérfanos.")
        print(f"     Los mismos IDs existen en ambos sistemas pero con diferente fecha asignada.")
        print(f"     Causa probable: desfase de timezone en el GROUP BY.")
