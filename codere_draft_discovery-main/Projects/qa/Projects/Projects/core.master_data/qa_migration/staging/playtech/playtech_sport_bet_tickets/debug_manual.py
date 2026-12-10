# Databricks notebook source
# MAGIC %md
# MAGIC # Debug Manual - Validación playtech_sport_bet_tickets_mx (DBX vs LHF)
# MAGIC Ejecutar celda a celda.
# MAGIC - Tickets OK en ambos lados
# MAGIC - Tickets con discrepancia (faltantes y sobrantes) en ambas direcciones
# MAGIC - De los tickets con discrepancia: a qué nodo pertenecen y si el nodo es de test

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuración (ajusta catálogos/columnas aquí)

# COMMAND ----------

# ===== TABLAS DE TICKETS =====
# DESTINO (Databricks)
DBX_TICKETS = "qa_silver_staging.playtech.playtech_sport_bet_tickets_mx"
# ORIGEN (Legacy LHF / SQL Server)
LHF_TICKETS = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico"

# Clave del ticket en cada lado
DBX_TICKET_KEY = "bet_ticket_id"
LHF_TICKET_KEY = "IdTicket"

# Columna que enlaza el ticket con el cliente/nodo en cada lado.
# DBX: el ticket ya trae cust_bet_id (playtech_sport_bet_tickets_mx.py:868 ON t.cust_bet_id = n.cust_bet_id).
# LHF: verificar en la celda 0.1 el nombre real de la columna del legacy de tickets.
DBX_TICKET_CUST = "cust_bet_id"
LHF_TICKET_CUST = "CustBetId"   # <-- CONFIRMAR en celda 0.1

# Fecha de emisión en UTC en ambos lados (misma referencia horaria).
DBX_DATE_COL = "bet_ticket_creation_date"   # UTC en DBX
LHF_DATE_COL = "FechaEmisionUtc"            # UTC en LHF

# ===== TABLAS DE NODOS (para saber el nodo y si es test) =====
DBX_NODES = "qa_silver_staging.playtech.playtech_actives_nodes_mx"
LHF_NODES = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"

# Clave de cliente en la tabla de nodos
DBX_NODES_CUST = "cust_bet_id"
LHF_NODES_CUST = "CustBetId"

# Segundo identificador de cliente (casino)
DBX_NODES_CASINO = "cust_casino_id"
LHF_NODES_CASINO = "CustCasinoId"

# Campos de nodo / test en la tabla de nodos
# NOTA: en Playtech Mexico el nodo es siempre el global (23749), por eso no discrimina.
DBX_NODES_NODE = "customer_node_id"
DBX_NODES_TEST = "is_test"
LHF_NODES_NODE = "PartnerNodoId"
LHF_NODES_TEST = "IsTest"

# Ventana de fechas OPCIONAL (None = sin límite por ese extremo).
# Analizamos desde el inicio de migración de tickets.
DATE_FROM   = "2022-02-10"   # límite inferior (>=)
DATE_CUTOFF = '2026-06-20'            # límite superior (<). Ej: "2026-06-25"

# Tamaño de muestreo cuando haya discrepancias
SAMPLE_SIZE = 500

def _build_date_where(col):
    conds = []
    if DATE_FROM:
        conds.append(f"{col} >= '{DATE_FROM}'")
    if DATE_CUTOFF:
        conds.append(f"{col} < '{DATE_CUTOFF}'")
    return (" WHERE " + " AND ".join(conds)) if conds else ""

dbx_date_where = _build_date_where(DBX_DATE_COL)
lhf_date_where = _build_date_where(LHF_DATE_COL)

print("DBX tickets:", DBX_TICKETS)
print("LHF tickets:", LHF_TICKETS)
print("Ventana    :", DATE_FROM, "->", DATE_CUTOFF)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.1 Verificar columnas de las tablas implicadas (nombres reales)
# MAGIC Confirma que las columnas de clave/fecha existen. Ajusta la celda 0 si difieren.

# COMMAND ----------

print("== Columnas LHF_TICKETS ==")
display(spark.sql(f"DESCRIBE TABLE {LHF_TICKETS}"))

print("== Columnas LHF_NODES ==")
display(spark.sql(f"DESCRIBE TABLE {LHF_NODES}"))

print("== Columnas DBX_TICKETS ==")
display(spark.sql(f"DESCRIBE TABLE {DBX_TICKETS}"))

print("== Columnas DBX_NODES ==")
display(spark.sql(f"DESCRIBE TABLE {DBX_NODES}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Volumetría global de tickets (ambos lados)

# COMMAND ----------

volumetria = spark.sql(f"""
    SELECT 'DBX' AS origen,
        COUNT(*)                          AS total,
        COUNT(DISTINCT {DBX_TICKET_KEY})  AS tickets_distintos
    FROM {DBX_TICKETS}{dbx_date_where}
    UNION ALL
    SELECT 'LHF' AS origen,
        COUNT(*)                          AS total,
        COUNT(DISTINCT {LHF_TICKET_KEY})  AS tickets_distintos
    FROM {LHF_TICKETS}{lhf_date_where}
""")
display(volumetria)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Duplicados de la clave del ticket

# COMMAND ----------

print("== Duplicados en DBX ==")
display(spark.sql(f"""
    SELECT {DBX_TICKET_KEY} AS id, COUNT(*) AS n
    FROM {DBX_TICKETS}{dbx_date_where}
    GROUP BY {DBX_TICKET_KEY}
    HAVING COUNT(*) > 1
    ORDER BY n DESC
    LIMIT {SAMPLE_SIZE}
"""))

print("== Duplicados en LHF ==")
display(spark.sql(f"""
    SELECT {LHF_TICKET_KEY} AS id, COUNT(*) AS n
    FROM {LHF_TICKETS}{lhf_date_where}
    GROUP BY {LHF_TICKET_KEY}
    HAVING COUNT(*) > 1
    ORDER BY n DESC
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Resumen de conciliación de tickets (ambas direcciones)
# MAGIC - `en_ambos` = tickets OK
# MAGIC - `solo_en_lhf` = faltan en DBX
# MAGIC - `solo_en_dbx` = sobran en DBX

# COMMAND ----------

resumen = spark.sql(f"""
    WITH dbx AS (
        SELECT DISTINCT {DBX_TICKET_KEY} AS id FROM {DBX_TICKETS}{dbx_date_where}
    ),
    lhf AS (
        SELECT DISTINCT {LHF_TICKET_KEY} AS id FROM {LHF_TICKETS}{lhf_date_where}
    )
    SELECT
        (SELECT COUNT(*) FROM dbx)                                        AS tickets_dbx,
        (SELECT COUNT(*) FROM lhf)                                        AS tickets_lhf,
        (SELECT COUNT(*) FROM dbx d INNER JOIN lhf l ON d.id = l.id)      AS en_ambos_ok,
        (SELECT COUNT(*) FROM lhf l LEFT ANTI JOIN dbx d ON l.id = d.id)  AS solo_en_lhf_faltan_dbx,
        (SELECT COUNT(*) FROM dbx d LEFT ANTI JOIN lhf l ON d.id = l.id)  AS solo_en_dbx_sobran_lhf
""")
display(resumen)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Tickets OK (presentes en ambos lados) - muestreo

# COMMAND ----------

ok_ambos = spark.sql(f"""
    SELECT d.*
    FROM {DBX_TICKETS} d
    LEFT SEMI JOIN {LHF_TICKETS} l
        ON d.{DBX_TICKET_KEY} = l.{LHF_TICKET_KEY}
    {dbx_date_where}
""")
print("Total tickets OK en ambos:", ok_ambos.count())
display(ok_ambos.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. FALTANTES (en LHF, no en DBX) enriquecidos con CLIENTE + is_test
# MAGIC El nodo es siempre el global (23749), así que enriquecemos por cliente:
# MAGIC `cust_bet_id`, `cust_casino_id` y si es test (según LHF).

# COMMAND ----------

faltan_en_dbx = spark.sql(f"""
    SELECT
        l.{LHF_TICKET_KEY}     AS bet_ticket_id,
        l.{LHF_DATE_COL}       AS fecha_emision,
        n.{LHF_NODES_CUST}     AS cust_bet_id,
        n.{LHF_NODES_CASINO}   AS cust_casino_id,
        n.{LHF_NODES_NODE}     AS node_id,
        n.{LHF_NODES_TEST}     AS is_test,
        CASE WHEN n.{LHF_NODES_CUST} IS NULL THEN 'NO_EN_NODOS' ELSE 'OK' END AS enrich_status
    FROM {LHF_TICKETS} l
    LEFT ANTI JOIN {DBX_TICKETS} d
        ON l.{LHF_TICKET_KEY} = d.{DBX_TICKET_KEY}
    LEFT JOIN {LHF_NODES} n
        ON l.{LHF_TICKET_CUST} = n.{LHF_NODES_CUST}
    {lhf_date_where}
""")
faltan_en_dbx.createOrReplaceTempView("v_faltan_en_dbx")
print("Total FALTANTES en DBX:", faltan_en_dbx.count())

# Rango de fechas
display(spark.sql("""
    SELECT MIN(fecha_emision) AS min_fecha, MAX(fecha_emision) AS max_fecha, COUNT(*) AS n
    FROM v_faltan_en_dbx
"""))

# Desglose por is_test (¿cuántos faltantes son de clientes test?)
display(spark.sql("""
    SELECT
        is_test,
        COUNT(*)                       AS tickets,
        COUNT(DISTINCT cust_bet_id)    AS cust_bet_distintos,
        COUNT(DISTINCT cust_casino_id) AS cust_casino_distintos
    FROM v_faltan_en_dbx
    GROUP BY is_test
    ORDER BY is_test
"""))

# Top clientes con más faltantes (cust_bet_id + cust_casino_id + is_test)
display(spark.sql(f"""
    SELECT cust_bet_id, cust_casino_id, is_test, COUNT(*) AS tickets_faltantes
    FROM v_faltan_en_dbx
    GROUP BY cust_bet_id, cust_casino_id, is_test
    ORDER BY tickets_faltantes DESC
    LIMIT {SAMPLE_SIZE}
"""))

# Muestreo detalle
display(faltan_en_dbx.limit(SAMPLE_SIZE))

# COMMAND ----------

spark.sql(f""" select * from {LHF_TICKETS} where IdTicket in (25193753, 82296921, 82299767, 82303246, 82314632, 82330979, 82330850, 82331904, 82332157,
82337447)""").display()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT bet_id, cust_id, leg_no, part_no, bet_status, stake, bonus_bal_stake, 
# MAGIC        cr_date, modification_bets_date
# MAGIC FROM pr_silver_playtech.genbet.placed_bets
# MAGIC WHERE bet_id IN (25193753, 82296921, 82299767, 82303246, 82314632, 82330979, 82330850, 82331904, 82332157,
# MAGIC 82337447)
# MAGIC   AND leg_no = 0 AND part_no = 0; 

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'PR' origen, cust_bet_id, cust_casino_id, is_test
# MAGIC FROM pr_silver_staging.playtech.playtech_actives_nodes_mx
# MAGIC WHERE cust_bet_id IN (1474582, 3818206, 3818351)
# MAGIC UNION ALL
# MAGIC SELECT 'QA' origen, cust_bet_id, cust_casino_id, is_test
# MAGIC FROM qa_silver_staging.playtech.playtech_actives_nodes_mx
# MAGIC WHERE cust_bet_id IN (1474582, 3818206, 3818351);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT bet_id, cust_id, leg_no, part_no, bet_status,
# MAGIC        stake, bonus_bal_stake, (stake - bonus_bal_stake) AS stake_neta,
# MAGIC        bet_type, cr_date, modification_bets_date
# MAGIC FROM qa_silver_playtech.genbet.placed_bets
# MAGIC WHERE bet_id IN (25193753,82296921,82299767,82303246,82314632,
# MAGIC                  82330850,82330979,82331904,82332157,82337447)
# MAGIC ORDER BY bet_id, leg_no, part_no;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT pb.bet_type,
# MAGIC        CASE WHEN c.code IS NULL THEN 'SIN_MAPEO' ELSE 'OK' END AS estado
# MAGIC FROM qa_silver_playtech.genbet.placed_bets pb
# MAGIC LEFT JOIN pr_silver_playtech.genbet.bet_type_codes c ON pb.bet_type = c.code
# MAGIC WHERE pb.bet_id IN (25193753,82296921,82299767,82303246,82314632,
# MAGIC                     82330850,82330979,82331904,82332157,82337447);

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. SOBRANTES (en DBX, no en LHF) enriquecidos con CLIENTE + is_test
# MAGIC De los tickets que sobran en DBX: `cust_bet_id`, `cust_casino_id` y si es test (según DBX).

# COMMAND ----------

sobran_en_dbx = spark.sql(f"""
    SELECT
        d.{DBX_TICKET_KEY}    AS bet_ticket_id,
        d.{DBX_DATE_COL}      AS fecha_emision,
        d.{DBX_TICKET_CUST}   AS cust_bet_id,
        n.{DBX_NODES_CASINO}  AS cust_casino_id,
        n.{DBX_NODES_NODE}    AS node_id,
        n.{DBX_NODES_TEST}    AS is_test,
        CASE WHEN n.{DBX_NODES_CUST} IS NULL THEN 'NO_EN_NODOS' ELSE 'OK' END AS enrich_status
    FROM {DBX_TICKETS} d
    LEFT ANTI JOIN {LHF_TICKETS} l
        ON d.{DBX_TICKET_KEY} = l.{LHF_TICKET_KEY}
    LEFT JOIN {DBX_NODES} n
        ON d.{DBX_TICKET_CUST} = n.{DBX_NODES_CUST}
    {dbx_date_where}
""")
sobran_en_dbx.createOrReplaceTempView("v_sobran_en_dbx")
print("Total SOBRANTES en DBX:", sobran_en_dbx.count())

# Rango de fechas
display(spark.sql("""
    SELECT MIN(fecha_emision) AS min_fecha, MAX(fecha_emision) AS max_fecha, COUNT(*) AS n
    FROM v_sobran_en_dbx
"""))

# Desglose por is_test
display(spark.sql("""
    SELECT
        is_test,
        COUNT(*)                       AS tickets,
        COUNT(DISTINCT cust_bet_id)    AS cust_bet_distintos,
        COUNT(DISTINCT cust_casino_id) AS cust_casino_distintos
    FROM v_sobran_en_dbx
    GROUP BY is_test
    ORDER BY is_test
"""))

# Top clientes con más sobrantes (cust_bet_id + cust_casino_id + is_test)
display(spark.sql(f"""
    SELECT cust_bet_id, cust_casino_id, is_test, COUNT(*) AS tickets_sobrantes
    FROM v_sobran_en_dbx
    GROUP BY cust_bet_id, cust_casino_id, is_test
    ORDER BY tickets_sobrantes DESC
    LIMIT {SAMPLE_SIZE}
"""))

# Muestreo detalle
display(sobran_en_dbx.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Resumen final de discrepancias por is_test
# MAGIC Cuántos tickets "mal" corresponden a nodos de test vs reales.

# COMMAND ----------

display(spark.sql("""
    SELECT 'FALTAN_EN_DBX' AS tipo, is_test, COUNT(*) AS tickets
    FROM v_faltan_en_dbx
    GROUP BY is_test
    UNION ALL
    SELECT 'SOBRAN_EN_DBX' AS tipo, is_test, COUNT(*) AS tickets
    FROM v_sobran_en_dbx
    GROUP BY is_test
    ORDER BY tipo, is_test
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. (Opcional) Exportar muestreos a Volume

# COMMAND ----------

# EXPORT_PATH = "/Volumes/qa_resources/default/logs/debug_tickets/"
# faltan_en_dbx.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "faltan_en_dbx", compression="gzip")
# sobran_en_dbx.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "sobran_en_dbx", compression="gzip")
# print("Export completado en:", EXPORT_PATH)
