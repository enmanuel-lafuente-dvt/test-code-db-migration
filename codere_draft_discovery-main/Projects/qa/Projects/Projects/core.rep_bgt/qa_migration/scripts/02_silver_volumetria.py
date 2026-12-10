# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIGURACIÓN — Silver unificado QA ∪ PR (dedup PK) ───────────

dbutils.widgets.text("dominio", "valencia", "Dominio (madrid / valencia / victoria)")

DOMINIO   = dbutils.widgets.get("dominio").lower().strip()
END_DATE  = "2026-04-01"
BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/QA - BGT"

# COMMAND ----------
# ─── CELDA 2 — SHARED ────────────────────────────────────────────────────────
# MAGIC %run ./00_all_shared

import os
import pandas as pd

os.makedirs(BASE_PATH, exist_ok=True)

TABLE_QUERIES = build_silver_unified_volumetria_queries(DOMINIO, END_DATE)

print(f"{'='*60}")
print(f"  Suite ALL — Silver QA ∪ PR (dedup por PK, PR prioridad)")
print(f"  Dominio    : {DOMINIO.upper()}")
print(f"  Fecha corte: < {END_DATE}")
print(f"  Tablas     : {len(TABLE_QUERIES)}")
print(f"  Ruta       : {BASE_PATH}")
print(f"{'='*60}")

# COMMAND ----------
# ─── CELDA 3 — EJECUCIÓN ────────────────────────────────────────────────────

results = []
total   = len(TABLE_QUERIES)

for idx, (cat_key, servicio, tabla, sql) in enumerate(TABLE_QUERIES, start=1):
    print(f"  [{idx:02d}/{total}] Consultando {cat_key} ...", end=" ", flush=True)
    try:
        df = spark.sql(sql.strip()).toPandas()
        df.insert(0, "dominio",  DOMINIO)
        df.insert(1, "servicio", servicio)

        for col in ["año", "mes", "dia"]:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")

        results.append(df)
        print(f"OK  ({len(df)} filas)")
    except Exception as e:
        print(f"ERROR → {e}")

if not results:
    raise RuntimeError("No se obtuvo ningún resultado de Silver. Revisa permisos PR y errores arriba.")

df_final    = pd.concat(results, ignore_index=True)
output_path = f"{BASE_PATH}/{DOMINIO}_all_silver_volumetria.csv"
df_final.to_csv(output_path, index=False, encoding="utf-8-sig")

print(f"{'='*60}")
print(f"  CSV guardado: {output_path}")
print(f"  Total filas : {len(df_final)}")
print(f"{'='*60}")

display(df_final)
