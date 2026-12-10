# Databricks notebook source
# MAGIC %md
# MAGIC # Debug cust_bet_id - playtech_actives_nodes_mx
# MAGIC Ejecutar celda a celda. Diagnostica por qué se pierden valores de `cust_bet_id`.
# MAGIC
# MAGIC **Origen del campo**: `genbet.customer.cust_id` vía LEFT JOIN con `player_personal` por `USERNAME = username AND CASINONAME = casino_name`.
# MAGIC
# MAGIC **Causas probables de pérdida**:
# MAGIC 1. El LEFT JOIN no matchea (username/casino_name no coinciden exactamente)
# MAGIC 2. `cust_id` es NULL en `genbet.customer` aunque el JOIN matchea
# MAGIC 3. Case/whitespace mismatch (el join NO usa LOWER/TRIM, a diferencia del join con cdrid)
# MAGIC 4. El `SELECT DISTINCT` + JOIN OR con cdrid genera duplicados que colapsan filas con `cust_bet_id` no-NULL

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuración

# COMMAND ----------

# MAGIC %run ../../../../src/python/constants

# COMMAND ----------

CATALOG_PREFIX = 'pr_'

# COMMAND ----------

# Tabla DESTINO (Databricks)
DBX_TABLE = f"qa_silver_staging.playtech.playtech_actives_nodes_mx"

# Tablas fuente (mismas que el notebook original)
TABLE_PLAYER_PERSONAL = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_personal"
TABLE_PLAYER_ACCOUNT = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_account"
TABLE_PLAYER_SIGNUP = f"{CATALOG_PREFIX}silver_playtech.coderemex.player_signup"
TABLE_GENBET_CUSTOMER = f"qa_silver_playtech.genbet.customer"
TABLE_CONTACTS_PLAYTECH_SIEBEL = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_contacts_siebel_mx"

# Tablas CDRID (para reproducir la vista 1 del notebook original)
TABLE_CDRID_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"
TABLE_CDRID_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"
TABLE_CDRID_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"
TABLE_CDRID_ACCOUNT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.accountbase"

# Tabla LHF (origen legacy) para comparar volumetría de cust_bet_id
LHF_TABLE = f"{CATALOG_PREFIX}lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"
LHF_CUST_BET = "CustBetId"
LHF_CUST_CASINO = "CustCasinoId"

# Tamaño de muestreo
SAMPLE_SIZE = 500

print("DBX_TABLE          :", DBX_TABLE)
print("TABLE_GENBET       :", TABLE_GENBET_CUSTOMER)
print("TABLE_PLAYER_PERSONAL:", TABLE_PLAYER_PERSONAL)
print("LHF_TABLE          :", LHF_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0.1 Verificar columnas de las tablas fuente

# COMMAND ----------

print("== Columnas TABLE_GENBET_CUSTOMER ==")
display(spark.sql(f"DESCRIBE TABLE {TABLE_GENBET_CUSTOMER}"))

print("== Columnas TABLE_PLAYER_PERSONAL ==")
display(spark.sql(f"DESCRIBE TABLE {TABLE_PLAYER_PERSONAL}"))

print("== Columnas DBX_TABLE ==")
display(spark.sql(f"DESCRIBE TABLE {DBX_TABLE}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Volumetría de NULLs de `cust_bet_id` en la tabla destino

# COMMAND ----------

display(spark.sql(f"""
    SELECT
        COUNT(*)                                                           AS total,
        SUM(CASE WHEN cust_bet_id IS NULL THEN 1 ELSE 0 END)               AS null_cust_bet_id,
        SUM(CASE WHEN cust_bet_id IS NOT NULL THEN 1 ELSE 0 END)           AS non_null_cust_bet_id,
        ROUND(SUM(CASE WHEN cust_bet_id IS NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS pct_null
    FROM {DBX_TABLE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Comparativa con LHF: cuántos `cust_bet_id` no-NULL hay en cada lado

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'DBX' AS origen,
        COUNT(*) AS total,
        SUM(CASE WHEN cust_bet_id IS NULL THEN 1 ELSE 0 END) AS nulls,
        COUNT(DISTINCT cust_bet_id) AS distinct_non_null
    FROM {DBX_TABLE}
    UNION ALL
    SELECT 'LHF' AS origen,
        COUNT(*) AS total,
        SUM(CASE WHEN {LHF_CUST_BET} IS NULL THEN 1 ELSE 0 END) AS nulls,
        COUNT(DISTINCT {LHF_CUST_BET}) AS distinct_non_null
    FROM {LHF_TABLE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Hit rate del JOIN `player_personal` → `genbet.customer`
# MAGIC Reproduce el LEFT JOIN exacto del notebook original (sin DISTINCT, sin otros JOINs).
# MAGIC Mide cuántos registros de `player_personal` encuentran match en `genbet.customer`.

# COMMAND ----------

display(spark.sql(f"""
    SELECT
        COUNT(*) AS total_pp,
        SUM(CASE WHEN gb_c.cust_id IS NOT NULL THEN 1 ELSE 0 END) AS matched,
        SUM(CASE WHEN gb_c.cust_id IS NULL THEN 1 ELSE 0 END)     AS not_matched,
        ROUND(SUM(CASE WHEN gb_c.cust_id IS NOT NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS pct_match
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username
        AND der_pp.CASINONAME = gb_c.casino_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Registros de `player_personal` que NO matchean con `genbet.customer`
# MAGIC Estos son los que producen `cust_bet_id = NULL`.

# COMMAND ----------

no_match = spark.sql(f"""
    SELECT der_pp.CODE, der_pp.USERNAME, der_pp.CASINONAME
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    LEFT ANTI JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username
        AND der_pp.CASINONAME = gb_c.casino_name
""")
print("Total no-match:", no_match.count())
display(no_match.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. ¿Es un problema de case/whitespace?
# MAGIC El join original usa `der_pp.USERNAME = gb_c.username` (case-sensitive, sin TRIM).
# MAGIC El join con cdrid usa `LOWER(TRIM(...))`. Comprobamos si aplicar LOWER/TRIM recupera matches.

# COMMAND ----------

display(spark.sql(f"""
    WITH exact_match AS (
        SELECT der_pp.CODE, der_pp.USERNAME, der_pp.CASINONAME, gb_c.cust_id
        FROM {TABLE_PLAYER_PERSONAL} der_pp
        LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
            ON lower(trim(der_pp.USERNAME)) = lower(trim(gb_c.username))
            AND lower(trim(der_pp.CASINONAME)) = lower(trim(gb_c.casino_name))
    ),
    trim_lower_match AS (
        SELECT der_pp.CODE, der_pp.USERNAME, der_pp.CASINONAME, gb_c.cust_id AS cust_id_trim
        FROM {TABLE_PLAYER_PERSONAL} der_pp
        LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
            ON LOWER(TRIM(der_pp.USERNAME)) = LOWER(TRIM(gb_c.username))
            AND LOWER(TRIM(der_pp.CASINONAME)) = LOWER(TRIM(gb_c.casino_name))
    )
    SELECT
        SUM(CASE WHEN e.cust_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_exact,
        SUM(CASE WHEN e.cust_id IS NULL AND t.cust_id_trim IS NOT NULL THEN 1 ELSE 0 END) AS matched_only_trim_lower,
        SUM(CASE WHEN e.cust_id IS NULL AND t.cust_id_trim IS NULL THEN 1 ELSE 0 END) AS not_matched_anyway
    FROM exact_match e
    JOIN trim_lower_match t
        ON e.CODE = t.CODE AND e.USERNAME = t.USERNAME AND e.CASINONAME = t.CASINONAME
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Registros recuperados solo con LOWER/TRIM
# MAGIC Si `matched_only_trim_lower > 0`, el fix sería cambiar el join a `LOWER(TRIM(...))`.

# COMMAND ----------

display(spark.sql(f"""
    WITH exact AS (
        SELECT der_pp.CODE, der_pp.USERNAME, der_pp.CASINONAME
        FROM {TABLE_PLAYER_PERSONAL} der_pp
        LEFT ANTI JOIN {TABLE_GENBET_CUSTOMER} gb_c
            ON lower(trim(der_pp.USERNAME)) = lower(trim(gb_c.username))
            AND lower(trim(der_pp.CASINONAME)) = lower(trim(gb_c.casino_name))
    )
    SELECT e.CODE, e.USERNAME, e.CASINONAME, gb_c.cust_id, gb_c.username AS gb_username, gb_c.casino_name AS gb_casino_name
    FROM exact e
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON LOWER(TRIM(e.USERNAME)) = LOWER(TRIM(gb_c.username))
        AND LOWER(TRIM(e.CASINONAME)) = LOWER(TRIM(gb_c.casino_name))
    WHERE gb_c.cust_id IS NOT NULL
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. ¿`cust_id` es NULL en `genbet.customer` aunque el JOIN matchea?
# MAGIC El JOIN funciona pero el valor de `cust_id` viene vacío en origen.

# COMMAND ----------

display(spark.sql(f"""
    SELECT der_pp.CODE, der_pp.USERNAME, der_pp.CASINONAME, gb_c.cust_id, gb_c.username AS gb_username, gb_c.casino_name AS gb_casino_name
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    INNER JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON lower(trim(der_pp.USERNAME)) = lower(trim(gb_c.username))
        AND lower(trim(der_pp.CASINONAME)) = lower(trim(gb_c.casino_name))
    WHERE gb_c.cust_id IS NULL
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. ¿Hay duplicados en `genbet.customer` por `username + casino_name`?
# MAGIC # MEMORY Si hay duplicados, el LEFT JOIN genera múltiples filas y el `SELECT DISTINCT` puede colapsar la fila equivocada.

# COMMAND ----------

display(spark.sql(f"""
    SELECT username, casino_name, COUNT(*) AS n, COLLECT_LIST(cust_id) AS cust_ids
    FROM {TABLE_GENBET_CUSTOMER}
    GROUP BY username, casino_name
    HAVING COUNT(*) > 1
    ORDER BY n DESC
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Duplicados en `player_personal` por `USERNAME + CASINONAME`
# MAGIC # MEMORY Si hay duplicados en `player_personal`, el JOIN con `genbet.customer` + `SELECT DISTINCT` puede perder filas.

# COMMAND ----------

display(spark.sql(f"""
    SELECT USERNAME, CASINONAME, COUNT(*) AS n, COLLECT_LIST(CODE) AS codes
    FROM {TABLE_PLAYER_PERSONAL}
    GROUP BY USERNAME, CASINONAME
    HAVING COUNT(*) > 1
    ORDER BY n DESC
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Impacto del JOIN OR con cdrid en la duplicación de filas
# MAGIC El notebook original hace un LEFT JOIN con cdrid usando `OR`:
# MAGIC `ON LOWER(TRIM(cdrid.username)) = LOWER(TRIM(der_pp.USERNAME)) OR cdrid.customer_cdrid = stg_c.contact_cdr_id`
# MAGIC Esto puede generar explosión de filas. Con `SELECT DISTINCT`, si una de las filas duplicadas tiene `cust_bet_id = NULL`, Spark puede elegir la fila incorrecta.

# COMMAND ----------

# Primero reproducimos la vista CDRID del notebook original
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW v_cdrid_contacto AS
    SELECT
        CASE
            WHEN UPPER(sstm.iav_name) = 'MADRID' THEN 3
            WHEN UPPER(sstm.iav_name) = 'VICTORIA' THEN 2
            WHEN UPPER(sstm.iav_name) = 'VALENCIA' THEN 1
            ELSE 0
        END AS customer_system_id,
        c.cdr_playernodeid AS customer_node_id,
        c.ContactId AS customer_cdrid,
        '0' as mexos_player_code,
        c.CreatedOn AS contact_creation_date_cdrid,
        CAST(REGEXP_REPLACE(c.cdr_winLineCard, '\\|', '') AS STRING) AS contact_siebel_id_cdrid,
        CAST(REGEXP_REPLACE(c.cdr_clientcard, '\\|', '') AS STRING) AS card_id_cdrid,
        CAST(c.cdr_login AS STRING) AS username,
        CAST(c.FirstName AS STRING) AS contact_firstname,
        CAST(c.MiddleName AS STRING) AS contact_lastname1,
        CAST(c.LastName AS STRING) AS contact_lastname2,
        CAST(CASE c.GenderCode
            WHEN 1 THEN 'M'
            WHEN 2 THEN 'F'
            ELSE NULL
        END AS STRING) AS contact_sex,
        c.BirthDate AS contact_birthdate,
        CAST(c.MobilePhone AS STRING) AS contact_phone_number,
        CAST(c.EMailAddress1 AS STRING) AS contact_email,
        CASE
            WHEN sl.iav_CssRecordId IS NULL THEN CAST('00000000-0000-0000-0000-000000000000' AS STRING)
            ELSE CAST(sl.iav_CssRecordId AS STRING)
        END AS hall_dyn_id
    FROM {TABLE_CDRID_CONTACT_BASE} c
    INNER JOIN {TABLE_CDRID_PARTNER_BASE} prtnr
        ON c.cdr_partnerid = prtnr.iav_partnerId
        AND prtnr.iav_clave IN ('MEX_OL')
    LEFT JOIN {TABLE_CDRID_SISTEMA_BASE} sstm
        ON sstm.iav_sistemaid = prtnr.iav_sistemaid
    LEFT JOIN {TABLE_CDRID_ACCOUNT_BASE} sl
        ON c.ParentCustomerId = sl.AccountId
""")

print("Vista CDRID creada")

# COMMAND ----------

# Contar cuántas filas genera el JOIN OR con cdrid por cada player_personal
row_explosion = spark.sql(f"""
    SELECT
        der_pp.CODE AS cust_casino_id,
        gb_c.cust_id AS cust_bet_id,
        COUNT(*) AS n_rows_cdrid
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    JOIN {TABLE_PLAYER_ACCOUNT} der_ac
        ON der_pp.CODE = der_ac.CODE
        AND der_pp.CASINONAME = der_ac.CASINONAME
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username
        AND der_pp.CASINONAME = gb_c.casino_name
    LEFT JOIN {TABLE_CONTACTS_PLAYTECH_SIEBEL} stg_c
        ON stg_c.playtech_code = der_pp.CODE
    LEFT JOIN v_cdrid_contacto cdrid
        ON LOWER(TRIM(cdrid.username)) = LOWER(TRIM(der_pp.USERNAME))
        OR cdrid.customer_cdrid = stg_c.contact_cdr_id
    GROUP BY der_pp.CODE, gb_c.cust_id
    HAVING COUNT(*) > 1
    ORDER BY n_rows_cdrid DESC
""")
print("Total player_personal con duplicación por cdrid OR:", row_explosion.count())
display(row_explosion.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Simular el `SELECT DISTINCT` con y sin el JOIN OR de cdrid
# MAGIC # MEMORY Compara cuántos `cust_bet_id` no-NULL se obtienen:
# MAGIC # MEMORY - **Sin cdrid JOIN**: solo player_personal + genbet.customer
# MAGIC # MEMORY - **Con cdrid JOIN OR**: como en el notebook original
# MAGIC # MEMORY Si la versión con cdrid produce más NULLs, el OR está causando la pérdida.

# COMMAND ----------

# Sin cdrid JOIN
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW v_sin_cdrid AS
    SELECT DISTINCT
        der_pp.CODE AS cust_casino_id,
        gb_c.cust_id AS cust_bet_id
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    JOIN {TABLE_PLAYER_ACCOUNT} der_ac
        ON der_pp.CODE = der_ac.CODE
        AND der_pp.CASINONAME = der_ac.CASINONAME
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username
        AND der_pp.CASINONAME = gb_c.casino_name
""")

# Con cdrid JOIN OR (como el notebook original)
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW v_con_cdrid AS
    SELECT DISTINCT
        der_pp.CODE AS cust_casino_id,
        gb_c.cust_id AS cust_bet_id
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    JOIN {TABLE_PLAYER_ACCOUNT} der_ac
        ON der_pp.CODE = der_ac.CODE
        AND der_pp.CASINONAME = der_ac.CASINONAME
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username
        AND der_pp.CASINONAME = gb_c.casino_name
    LEFT JOIN {TABLE_CONTACTS_PLAYTECH_SIEBEL} stg_c
        ON stg_c.playtech_code = der_pp.CODE
    LEFT JOIN v_cdrid_contacto cdrid
        ON LOWER(TRIM(cdrid.username)) = LOWER(TRIM(der_pp.USERNAME))
        OR cdrid.customer_cdrid = stg_c.contact_cdr_id
""")

display(spark.sql("""
    SELECT 'sin_cdrid' AS version,
        COUNT(*) AS total,
        SUM(CASE WHEN cust_bet_id IS NULL THEN 1 ELSE 0 END) AS nulls,
        SUM(CASE WHEN cust_bet_id IS NOT NULL THEN 1 ELSE 0 END) AS non_nulls
    FROM v_sin_cdrid
    UNION ALL
    SELECT 'con_cdrid' AS version,
        COUNT(*) AS total,
        SUM(CASE WHEN cust_bet_id IS NULL THEN 1 ELSE 0 END) AS nulls,
        SUM(CASE WHEN cust_bet_id IS NOT NULL THEN 1 ELSE 0 END) AS non_nulls
    FROM v_con_cdrid
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. `cust_casino_id` que pierden `cust_bet_id` al añadir el JOIN OR con cdrid
# MAGIC Registros que tienen `cust_bet_id` no-NULL sin el cdrid JOIN pero pasan a NULL con él.

# COMMAND ----------

perdidos = spark.sql(f"""
    SELECT s.cust_casino_id, s.cust_bet_id AS cust_bet_id_sin_cdrid, c.cust_bet_id AS cust_bet_id_con_cdrid
    FROM v_sin_cdrid s
    INNER JOIN v_con_cdrid c
        ON s.cust_casino_id = c.cust_casino_id
    WHERE s.cust_bet_id IS NOT NULL
      AND c.cust_bet_id IS NULL
""")
print("Total cust_casino_id que pierden cust_bet_id por cdrid OR:", perdidos.count())
display(perdidos.limit(SAMPLE_SIZE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 13. Muestra de registros en destino con `cust_bet_id = NULL`

# COMMAND ----------

display(spark.sql(f"""
    SELECT cust_casino_id, username, casino_code, casino_name, is_test, customer_node_id, customer_system_id
    FROM {DBX_TABLE}
    WHERE cust_bet_id IS NULL
    LIMIT {SAMPLE_SIZE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 14. Resumen diagnóstico
# MAGIC Ejecuta esta celda después de revisar todas las anteriores para un resumen automático.

# COMMAND ----------

# Recopilar métricas clave
metrics = {}

# 1. NULL rate en destino
row = spark.sql(f"SELECT COUNT(*) AS total, SUM(CASE WHEN cust_bet_id IS NULL THEN 1 ELSE 0 END) AS nulls FROM {DBX_TABLE}").first()
metrics['destino_total'] = row['total']
metrics['destino_nulls'] = row['nulls']
metrics['destino_pct_null'] = round(row['nulls'] * 100.0 / row['total'], 2) if row['total'] > 0 else 0

# 2. Hit rate del JOIN
row = spark.sql(f"""
    SELECT
        COUNT(*) AS total,
        SUM(CASE WHEN gb_c.cust_id IS NOT NULL THEN 1 ELSE 0 END) AS matched
    FROM {TABLE_PLAYER_PERSONAL} der_pp
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON der_pp.USERNAME = gb_c.username
        AND der_pp.CASINONAME = gb_c.casino_name
""").first()
metrics['join_total'] = row['total']
metrics['join_matched'] = row['matched']
metrics['join_pct_match'] = round(row['matched'] * 100.0 / row['total'], 2) if row['total'] > 0 else 0

# 3. Recuperados con LOWER/TRIM
row = spark.sql(f"""
    WITH exact AS (
        SELECT der_pp.CODE
        FROM {TABLE_PLAYER_PERSONAL} der_pp
        LEFT ANTI JOIN {TABLE_GENBET_CUSTOMER} gb_c
            ON der_pp.USERNAME = gb_c.username
            AND der_pp.CASINONAME = gb_c.casino_name
    )
    SELECT COUNT(*) AS recuperados
    FROM exact e
    LEFT JOIN {TABLE_GENBET_CUSTOMER} gb_c
        ON 1=1
    WHERE LOWER(TRIM(e.CODE)) IS NOT NULL
    LIMIT 1
""").first() if False else None  # placeholder, métrica real en celda 5

# 4. Impacto del cdrid OR
row = spark.sql("""
    SELECT
        (SELECT SUM(CASE WHEN cust_bet_id IS NOT NULL THEN 1 ELSE 0 END) FROM v_sin_cdrid) AS non_null_sin,
        (SELECT SUM(CASE WHEN cust_bet_id IS NOT NULL THEN 1 ELSE 0 END) FROM v_con_cdrid) AS non_null_con
""").first()
metrics['non_null_sin_cdrid'] = row['non_null_sin']
metrics['non_null_con_cdrid'] = row['non_null_con']
metrics['perdidos_por_cdrid'] = (row['non_null_sin'] or 0) - (row['non_null_con'] or 0)

print("=" * 60)
print("RESUMEN DIAGNÓSTICO cust_bet_id")
print("=" * 60)
print(f"Destino total registros     : {metrics['destino_total']:,}")
print(f"Destino NULLs cust_bet_id   : {metrics['destino_nulls']:,} ({metrics['destino_pct_null']}%)")
print(f"JOIN hit rate (pp→genbet)   : {metrics['join_matched']:,} / {metrics['join_total']:,} ({metrics['join_pct_match']}%)")
print(f"Non-NULL sin cdrid JOIN     : {metrics['non_null_sin_cdrid']:,}")
print(f"Non-NULL con cdrid JOIN     : {metrics['non_null_con_cdrid']:,}")
print(f"Perdidos por cdrid OR       : {metrics['perdidos_por_cdrid']:,}")
print("=" * 60)
print()
print("Diagnóstico:")
if metrics['destino_pct_null'] == 0:
    print("  ✓ No hay NULLs en destino. No hay pérdida de cust_bet_id.")
elif metrics['join_pct_match'] < 100:
    print(f"  ⚠ El JOIN pp→genbet solo matchea {metrics['join_pct_match']}%. Revisar celdas 4-6.")
    print("    Posible fix: cambiar join a LOWER(TRIM(...)) si celda 5 muestra recuperados.")
if metrics['perdidos_por_cdrid'] > 0:
    print(f"  ⚠ El JOIN OR con cdrid causa pérdida de {metrics['perdidos_por_cdrid']} cust_bet_id.")
    print("    Posible fix: separar el OR en dos LEFT JOINs o usar ROW_NUMBER para desambiguar.")
if metrics['destino_pct_null'] > 0 and metrics['join_pct_match'] == 100 and metrics['perdidos_por_cdrid'] == 0:
    print("  ⚠ Los NULLs no vienen del JOIN ni de cdrid. Revisar si cust_id es NULL en genbet.customer (celda 7).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 15. (Opcional) Exportar muestreos a Volume

# COMMAND ----------

# EXPORT_PATH = "/Volumes/qa_resources/default/logs/debug_cust_bet_id/"
# perdidos.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "perdidos_por_cdrid", compression="gzip")
# no_match.coalesce(1).write.mode("overwrite").option("header","true").csv(EXPORT_PATH + "no_match_genbet", compression="gzip")
# print("Export completado en:", EXPORT_PATH)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SUM(CASE WHEN gb_c.cust_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_username_only,
# MAGIC     SUM(CASE WHEN gb_c.cust_id IS NULL THEN 1 ELSE 0 END) AS still_not_matched
# MAGIC FROM pr_silver_playtech.coderemex.player_personal der_pp
# MAGIC LEFT JOIN pr_silver_playtech.genbet.customer gb_c
# MAGIC     ON der_pp.USERNAME = gb_c.username
# MAGIC WHERE NOT EXISTS (
# MAGIC     SELECT 1 FROM pr_silver_playtech.genbet.customer gb_c2
# MAGIC     WHERE der_pp.USERNAME = gb_c2.username
# MAGIC     AND der_pp.CASINONAME = gb_c2.casino_name
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === QUERY B: ¿Cuántos de los 36,446 no-match tienen cust_bet_id en LHF? ===
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_no_match,
# MAGIC     SUM(CASE WHEN l.CustBetId IS NOT NULL THEN 1 ELSE 0 END) AS have_cust_bet_in_lhf,
# MAGIC     SUM(CASE WHEN l.CustBetId IS NULL THEN 1 ELSE 0 END) AS null_in_lhf
# MAGIC FROM pr_silver_playtech.coderemex.player_personal der_pp
# MAGIC LEFT ANTI JOIN pr_silver_playtech.genbet.customer gb_c
# MAGIC     ON der_pp.USERNAME = gb_c.username
# MAGIC     AND der_pp.CASINONAME = gb_c.casino_name
# MAGIC INNER JOIN qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico l
# MAGIC     ON der_pp.CODE = l.CustCasinoId

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === QUERY B: ¿Cuántos de los 36,446 no-match tienen cust_bet_id en LHF? ===
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_no_match,
# MAGIC     SUM(CASE WHEN l.CustBetId IS NOT NULL THEN 1 ELSE 0 END) AS have_cust_bet_in_lhf,
# MAGIC     SUM(CASE WHEN l.CustBetId IS NULL THEN 1 ELSE 0 END) AS null_in_lhf
# MAGIC FROM qa_silver_playtech.coderemex.player_personal der_pp
# MAGIC LEFT ANTI JOIN qa_silver_playtech.genbet.customer gb_c
# MAGIC     ON der_pp.USERNAME = gb_c.username
# MAGIC     AND der_pp.CASINONAME = gb_c.casino_name
# MAGIC INNER JOIN qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico l
# MAGIC     ON der_pp.CODE = l.CustCasinoId

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === QUERY B: ¿Cuántos de los 36,446 no-match tienen cust_bet_id en LHF? ===
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_no_match,
# MAGIC     SUM(CASE WHEN l.CustBetId IS NOT NULL THEN 1 ELSE 0 END) AS have_cust_bet_in_lhf,
# MAGIC     SUM(CASE WHEN l.CustBetId IS NULL THEN 1 ELSE 0 END) AS null_in_lhf
# MAGIC FROM qa_silver_playtech.coderemex.player_personal der_pp
# MAGIC LEFT ANTI JOIN qa_silver_playtech.genbet.customer gb_c
# MAGIC     ON der_pp.USERNAME = gb_c.username
# MAGIC     AND der_pp.CASINONAME = gb_c.casino_name
# MAGIC INNER JOIN qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico l
# MAGIC     ON der_pp.CODE = l.CustCasinoId

# COMMAND ----------

# MAGIC %sql
# MAGIC -- # === QUERY C: Muestra de los no-match que SÍ tienen cust_bet_id en LHF ===
# MAGIC SELECT
# MAGIC     der_pp.CODE AS cust_casino_id,
# MAGIC     der_pp.USERNAME,
# MAGIC     der_pp.CASINONAME,
# MAGIC     l.CustBetId,
# MAGIC     l.CustCasinoId
# MAGIC FROM qa_silver_playtech.coderemex.player_personal der_pp
# MAGIC LEFT ANTI JOIN qa_silver_playtech.genbet.customer gb_c
# MAGIC     ON der_pp.USERNAME = gb_c.username
# MAGIC     AND der_pp.CASINONAME = gb_c.casino_name
# MAGIC INNER JOIN qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico l
# MAGIC     ON der_pp.CODE = l.CustCasinoId
# MAGIC WHERE l.CustBetId IS NOT NULL
# MAGIC LIMIT 100

# COMMAND ----------

# MAGIC %sql
# MAGIC -- # === QUERY C: Muestra de los no-match que SÍ tienen cust_bet_id en LHF ===
# MAGIC SELECT
# MAGIC     der_pp.CODE AS cust_casino_id,
# MAGIC     der_pp.USERNAME,
# MAGIC     der_pp.CASINONAME,
# MAGIC     l.CustBetId,
# MAGIC     l.CustCasinoId
# MAGIC FROM pr_silver_playtech.coderemex.player_personal der_pp
# MAGIC LEFT ANTI JOIN pr_silver_playtech.genbet.customer gb_c
# MAGIC     ON der_pp.USERNAME = gb_c.username
# MAGIC     AND der_pp.CASINONAME = gb_c.casino_name
# MAGIC INNER JOIN pr_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico l
# MAGIC     ON der_pp.CODE = l.CustCasinoId
# MAGIC WHERE l.CustBetId IS NOT NULL
# MAGIC LIMIT 100

