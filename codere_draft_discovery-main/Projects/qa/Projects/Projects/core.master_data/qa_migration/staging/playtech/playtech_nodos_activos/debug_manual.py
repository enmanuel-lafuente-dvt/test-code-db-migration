# Databricks notebook source
# MAGIC %md
# MAGIC # Debug Manual - Validación playtech_actives_nodes_mx (DBX vs LHF)
# MAGIC Ejecutar celda a celda. Compara volumetría, IDs origen<->destino y flag is_test.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuración (ajusta catálogos aquí)

# COMMAND ----------

# Tabla DESTINO (Databricks)
DBX_TABLE = "qa_silver_staging.playtech.playtech_actives_nodes_mx"

# Tabla ORIGEN (Legacy LHF / SQL Server)
LHF_TABLE = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"

# Clave de negocio para conciliar
DBX_KEY = "cust_casino_id"
LHF_KEY = "CustCasinoId"

# Flag de test en cada lado
DBX_TEST = "is_test"
LHF_TEST = "IsTest"

# Filtro de fecha OPCIONAL (dejar None para NO filtrar y ver la foto completa).
# Si quieres acotar, usa p.ej. "2026-06-26"
DATE_CUTOFF = None
DBX_DATE_COL = "casino_creation_utc_date"
LHF_DATE_COL = "CasinoCreationUtcDate"

# Tamaño de muestreo cuando haya discrepancias
SAMPLE_SIZE = 500

print("DBX :", DBX_TABLE)
print("LHF :", LHF_TABLE)
print("Cutoff:", DATE_CUTOFF)

# COMMAND ----------

# Construcción de cláusulas de filtro reutilizables (vacías si DATE_CUTOFF is None)
dbx_date_where  = f" WHERE {DBX_DATE_COL} < '{DATE_CUTOFF}'" if DATE_CUTOFF else ""
lhf_date_where  = f" WHERE {LHF_DATE_COL} < '{DATE_CUTOFF}'" if DATE_CUTOFF else ""
dbx_date_and    = f" AND d.{DBX_DATE_COL} < '{DATE_CUTOFF}'" if DATE_CUTOFF else ""

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Volumetría global (total, test y no-test) en ambos lados

# COMMAND ----------

volumetria = spark.sql(f"""
    SELECT 'DBX' AS origen,
        COUNT(*)                                           AS total,
        SUM(CASE WHEN {DBX_TEST} = 1 THEN 1 ELSE 0 END)    AS test,
        SUM(CASE WHEN {DBX_TEST} = 0 THEN 1 ELSE 0 END)    AS no_test,
        COUNT(DISTINCT {DBX_KEY})                          AS ids_distintos
    FROM {DBX_TABLE}{dbx_date_where}
    UNION ALL
    SELECT 'LHF' AS origen,
        COUNT(*)                                           AS total,
        SUM(CASE WHEN {LHF_TEST} = 1 THEN 1 ELSE 0 END)    AS test,
        SUM(CASE WHEN {LHF_TEST} = 0 THEN 1 ELSE 0 END)    AS no_test,
        COUNT(DISTINCT {LHF_KEY})                          AS ids_distintos
    FROM {LHF_TABLE}{lhf_date_where}
""")
display(volumetria)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Duplicados de la clave (calidad de datos)
# MAGIC Si hay duplicados, la conciliación por clave puede dar falsos positivos.

# COMMAND ----------

print("== Duplicados en DBX ==")
display(spark.sql(f"""
    SELECT {DBX_KEY} AS id, COUNT(*) AS n
    FROM {DBX_TABLE}{dbx_date_where}
    GROUP BY {DBX_KEY}
    HAVING COUNT(*) > 1
    ORDER BY n DESC
    LIMIT {SAMPLE_SIZE}
"""))

print("== Duplicados en LHF ==")
display(spark.sql(f"""
    SELECT {LHF_KEY} AS id, COUNT(*) AS n
    FROM {LHF_TABLE}{lhf_date_where}
    GROUP BY {LHF_KEY}
    HAVING COUNT(*) > 1
    ORDER BY n DESC
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Resumen de conciliación de IDs (ambas direcciones)
# MAGIC Usa DISTINCT para no inflar por duplicados. Sin filtros sobre la tabla contraria en el WHERE.

# COMMAND ----------

resumen_ids = spark.sql(f"""
    WITH dbx AS (
        SELECT DISTINCT {DBX_KEY} AS id FROM {DBX_TABLE}{dbx_date_where}
    ),
    lhf AS (
        SELECT DISTINCT {LHF_KEY} AS id FROM {LHF_TABLE}{lhf_date_where}
    )
    SELECT
        (SELECT COUNT(*) FROM dbx)                                          AS ids_dbx,
        (SELECT COUNT(*) FROM lhf)                                          AS ids_lhf,
        (SELECT COUNT(*) FROM dbx d INNER JOIN lhf l ON d.id = l.id)        AS en_ambos,
        (SELECT COUNT(*) FROM lhf l LEFT ANTI JOIN dbx d ON l.id = d.id)    AS solo_en_lhf_faltan_en_dbx,
        (SELECT COUNT(*) FROM dbx d LEFT ANTI JOIN lhf l ON d.id = l.id)    AS solo_en_dbx_sobran_vs_lhf
""")
display(resumen_ids)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. IDs que están en LHF (origen) pero NO en DBX (destino)  -> FALTANTES

# COMMAND ----------

faltan_en_dbx = spark.sql(f"""
    SELECT l.*
    FROM {LHF_TABLE} l
    LEFT ANTI JOIN {DBX_TABLE} d
        ON l.{LHF_KEY} = d.{DBX_KEY}
    {lhf_date_where}
""")
print("Total FALTANTES en DBX:", faltan_en_dbx.count())

# Rango de fechas de los faltantes (para detectar si es un problema de ventana temporal)
faltan_en_dbx.createOrReplaceTempView("v_faltan_en_dbx")
display(spark.sql(f"""
    SELECT MIN({LHF_DATE_COL}) AS min_fecha,
           MAX({LHF_DATE_COL}) AS max_fecha,
           COUNT(*)            AS n
    FROM v_faltan_en_dbx
"""))

# Muestreo grande
display(faltan_en_dbx.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. IDs que están en DBX (destino) pero NO en LHF (origen)  -> SOBRANTES

# COMMAND ----------

sobran_en_dbx = spark.sql(f"""
    SELECT d.*
    FROM {DBX_TABLE} d
    LEFT ANTI JOIN {LHF_TABLE} l
        ON d.{DBX_KEY} = l.{LHF_KEY}
    {dbx_date_where}
""")
print("Total SOBRANTES en DBX:", sobran_en_dbx.count())

sobran_en_dbx.createOrReplaceTempView("v_sobran_en_dbx")
display(spark.sql(f"""
    SELECT MIN({DBX_DATE_COL}) AS min_fecha,
           MAX({DBX_DATE_COL}) AS max_fecha,
           COUNT(*)            AS n
    FROM v_sobran_en_dbx
"""))

display(sobran_en_dbx.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Conciliación del flag is_test (mismo ID, distinto flag)
# MAGIC Detecta nodos marcados como test en un lado y como no-test en el otro.

# COMMAND ----------

test_mismatch = spark.sql(f"""
    SELECT
        d.{DBX_KEY}   AS id,
        d.{DBX_TEST}  AS is_test_dbx,
        l.{LHF_TEST}  AS is_test_lhf
    FROM {DBX_TABLE} d
    INNER JOIN {LHF_TABLE} l
        ON d.{DBX_KEY} = l.{LHF_KEY}
    WHERE d.{DBX_TEST} <> l.{LHF_TEST}
        {dbx_date_and}
""")
print("Total mismatches is_test:", test_mismatch.count())

# Desglose por combinación de flags
test_mismatch.createOrReplaceTempView("v_test_mismatch")
display(spark.sql("""
    SELECT is_test_dbx, is_test_lhf, COUNT(*) AS n
    FROM v_test_mismatch
    GROUP BY is_test_dbx, is_test_lhf
    ORDER BY n DESC
"""))

# Muestreo grande
display(test_mismatch.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Conteo de nodos de TEST en cada lado (solo IDs en común)
# MAGIC Verifica que los que sí están en ambos coinciden en volumen de test.

# COMMAND ----------

display(spark.sql(f"""
    SELECT
        SUM(CASE WHEN d.{DBX_TEST} = 1 THEN 1 ELSE 0 END) AS test_dbx,
        SUM(CASE WHEN l.{LHF_TEST} = 1 THEN 1 ELSE 0 END) AS test_lhf,
        SUM(CASE WHEN d.{DBX_TEST} = 1 AND l.{LHF_TEST} = 1 THEN 1 ELSE 0 END) AS test_en_ambos
    FROM {DBX_TABLE} d
    INNER JOIN {LHF_TABLE} l
        ON d.{DBX_KEY} = l.{LHF_KEY}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. (Opcional) Exportar muestreos a Volume para revisión offline

# COMMAND ----------

# EXPORT_PATH = "/Volumes/qa_resources/default/logs/debug_nodes/"
# faltan_en_dbx.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "faltan_en_dbx", compression="gzip")
# sobran_en_dbx.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "sobran_en_dbx", compression="gzip")
# test_mismatch.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "test_mismatch", compression="gzip")
# print("Export completado en:", EXPORT_PATH)
