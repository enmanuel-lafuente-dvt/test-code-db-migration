# Databricks notebook source

# COMMAND ----------
# ─── CELDA 1 — CONFIGURACIÓN — Adhoc SQL Server + Silver QA / PR (solo lectura) ─
# Notas:
#   · sql(query)     → JDBC al SQL Server del dominio/servicio.
#   · silver_qa(q)   → spark.sql contra tablas qa_silver_bgt_{dominio}.
#   · silver_pr(q)   → spark.sql contra tablas pr_silver_bgt_{dominio} (lectura desde QA).

dbutils.widgets.text("dominio",  "victoria",       "Dominio (madrid/valencia/victoria)")
dbutils.widgets.text("servicio", "bettingservice", "Servicio")

DOMINIO  = dbutils.widgets.get("dominio").lower().strip()
SERVICIO = dbutils.widgets.get("servicio").lower().strip()

# COMMAND ----------
# ─── CELDA 2 — SHARED ────────────────────────────────────────────────────────
# MAGIC %run ./00_all_shared

def sql(query: str):
    """Ejecuta T-SQL contra el SQL Server configurado (JDBC → pandas)."""
    return query_jdbc(DOMINIO, SERVICIO, query)

def silver_qa(query: str):
    """Spark SQL sobre catálogo QA Silver (solo lectura)."""
    return spark.sql(query.strip()).toPandas()

def silver_pr(query: str):
    """Spark SQL sobre catálogo PR Silver (solo lectura desde workspace QA)."""
    return spark.sql(query.strip()).toPandas()

print(f"SQL Server : {DOMINIO.upper()} → {SERVICE_KEY_MAP.get(SERVICIO, SERVICIO)}")
print(f"Silver QA  : qa_silver_bgt_{DOMINIO}")
print(f"Silver PR  : pr_silver_bgt_{DOMINIO}")
print(f"Usa sql(QUERY), silver_qa(QUERY) o silver_pr(QUERY) en la celda siguiente.")

# COMMAND ----------
# ─── CELDA 3 — EJEMPLO SQL SERVER ───────────────────────────────────────────

QUERY = """
SELECT TOP 10 *
FROM [dbo].[BetTickets] WITH(NOLOCK)
"""

display(sql(QUERY))

# COMMAND ----------
# ─── CELDA 4 — EJEMPLO SILVER QA (opcional: ejecutar aparte) ────────────────
# Descomenta y ajusta tabla/schema según necesites.

# ejemplo_qa = f"""
# SELECT COUNT(*) AS n
# FROM {silver_tbl(DOMINIO, SERVICIO, 'BetTickets')}
# """
# display(silver_qa(ejemplo_qa))

# COMMAND ----------
# ─── CELDA 5 — EJEMPLO SILVER PR (opcional: ejecutar aparte) ────────────────

# ejemplo_pr = f"""
# SELECT COUNT(*) AS n
# FROM {silver_tbl_pr(DOMINIO, SERVICIO, 'BetTickets')}
# """
# display(silver_pr(ejemplo_pr))
