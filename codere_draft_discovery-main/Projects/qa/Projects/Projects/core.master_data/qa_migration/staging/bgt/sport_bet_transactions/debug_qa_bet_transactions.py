# Databricks notebook source
# MAGIC %md
# MAGIC # 🔎 Debug QA Manual — BGT Sports Bet Transactions
# MAGIC
# MAGIC Versión manual del QA automático. Configura licencia y fechas y lanza celda a celda.
# MAGIC
# MAGIC | Celda | Prueba |
# MAGIC |---|---|
# MAGIC | Config | LICENSE / FI / FF |
# MAGIC | 1 | Volumetría (orig / dest / match / solo_orig / solo_dest) |
# MAGIC | 1b | Volumetría temporal por año-mes |
# MAGIC | 1c | Muestras transacciones solo en origen |
# MAGIC | 1d | Muestras transacciones solo en destino |
# MAGIC | 2 | Sumatorios numéricos (22 campos) |
# MAGIC | 2b | Muestras por campo con descuadre numérico |
# MAGIC | 3 | PKs duplicadas en origen y destino |
# MAGIC | 4 | Solo en origen agrupado por nodo |
# MAGIC | 4b | Muestra transacciones solo en origen (20 filas) |
# MAGIC | 5 | Solo en destino agrupado por nodo |
# MAGIC | 5b | Muestra transacciones solo en destino (20 filas) |
# MAGIC | 6 | Nodos TEST en destino (3 licencias) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Config — ajusta aquí antes de lanzar

# COMMAND ----------

LICENSE = "victoria"    # victoria | madrid | valencia
FI      = "2025-01-01"  # fecha inicio (inclusive)
FF      = "2026-01-01"  # fecha fin    (exclusive)

if LICENSE == "victoria":
    SISTEMA = 2
elif LICENSE == "madrid":
    SISTEMA = 3
elif LICENSE == "valencia":
    SISTEMA = 1
else:
    raise ValueError(f"LICENSE desconocida: {LICENSE}")

T_ORIG       = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionesps"
T_DEST       = f"qa_silver_staging.bgt.bgt_sports_bet_transactions_{LICENSE}"
T_NODOS      = "qa_silver_staging.bgt.active_nodes_bgt"
T_NODOS_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos"

# DiaHoraCreacionTransaccion es entero yyyyMMddHH
fi_dh = int(FI.replace('-', '')) * 100   # ej: 2025010100
ff_dh = int(FF.replace('-', '')) * 100

_join      = f"tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id"
_orig_date = f"tc.DiaHoraCreacionTransaccion >= {fi_dh} AND tc.DiaHoraCreacionTransaccion < {ff_dh}"
_dest_date = f"v.transactions_local_creation_date >= '{FI}' AND v.transactions_local_creation_date < '{FF}'"

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | FI={FI} | FF={FF}")
print(f"fi_dh={fi_dh} | ff_dh={ff_dh}")
print(f"T_DEST={T_DEST}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Volumetría

# COMMAND ----------

spark.sql(f"""
    WITH
    o  AS (SELECT COUNT(*) c FROM {T_ORIG} tc WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}),
    d  AS (SELECT COUNT(*) c FROM {T_DEST} v    WHERE v.src_system_id={SISTEMA} AND {_dest_date}),
    so AS (SELECT COUNT(*) c FROM {T_ORIG} tc
           WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
             AND NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})),
    sd AS (SELECT COUNT(*) c FROM {T_DEST} v
           WHERE v.src_system_id={SISTEMA} AND {_dest_date}
             AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{SISTEMA}'))
    SELECT '{LICENSE}' licencia, '{FI}' fi, '{FF}' ff,
           o.c orig, d.c dest,
           o.c - so.c match,
           so.c solo_orig, sd.c solo_dest
    FROM o, d, so, sd
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1b️⃣ Volumetría temporal por año-mes

# COMMAND ----------

spark.sql(f"""
    WITH
    orig_ym AS (
        SELECT CAST(tc.DiaHoraCreacionTransaccion / 1000000 AS INT) anno,
               CAST((tc.DiaHoraCreacionTransaccion / 10000) % 100 AS INT) mes,
               COUNT(*) cnt_orig
        FROM {T_ORIG} tc WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
        GROUP BY 1, 2
    ),
    dest_ym AS (
        SELECT YEAR(v.transactions_local_creation_date) anno,
               MONTH(v.transactions_local_creation_date) mes,
               COUNT(*) cnt_dest
        FROM {T_DEST} v WHERE v.src_system_id={SISTEMA} AND {_dest_date}
        GROUP BY 1, 2
    )
    SELECT COALESCE(o.anno, d.anno) anno,
           COALESCE(o.mes,  d.mes)  mes,
           COALESCE(o.cnt_orig, 0) cnt_orig,
           COALESCE(d.cnt_dest, 0) cnt_dest,
           COALESCE(o.cnt_orig, 0) - COALESCE(d.cnt_dest, 0) diff
    FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
    ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1c️⃣ Muestras — transacciones solo en ORIGEN (top 5 por mes)

# COMMAND ----------

spark.sql(f"""
    WITH ranked AS (
        SELECT tc.t_TransactionsId id_transaccion, tc.a_NodesNr bgt_nodes_id,
               tc.DiaHoraCreacionTransaccion,
               CAST(tc.DiaHoraCreacionTransaccion / 1000000 AS INT) anno,
               CAST((tc.DiaHoraCreacionTransaccion / 10000) % 100 AS INT) mes,
               ROW_NUMBER() OVER (
                   PARTITION BY CAST(tc.DiaHoraCreacionTransaccion/1000000 AS INT),
                                CAST((tc.DiaHoraCreacionTransaccion/10000)%100 AS INT)
                   ORDER BY tc.t_TransactionsId
               ) rn
        FROM {T_ORIG} tc
        WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
          AND NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join} AND {_dest_date})
    )
    SELECT id_transaccion, bgt_nodes_id, DiaHoraCreacionTransaccion, anno, mes
    FROM ranked WHERE rn <= 5
    ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1d️⃣ Muestras — transacciones solo en DESTINO (top 5 por mes)

# COMMAND ----------

spark.sql(f"""
    WITH ranked AS (
        SELECT v.transactions_id id_transaccion, v.bgt_nodes_id,
               v.transactions_local_creation_date,
               YEAR(v.transactions_local_creation_date) anno,
               MONTH(v.transactions_local_creation_date) mes,
               ROW_NUMBER() OVER (
                   PARTITION BY YEAR(v.transactions_local_creation_date),
                                MONTH(v.transactions_local_creation_date)
                   ORDER BY v.transactions_id
               ) rn
        FROM {T_DEST} v
        WHERE v.src_system_id={SISTEMA} AND {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{SISTEMA}' AND {_orig_date})
    )
    SELECT id_transaccion, bgt_nodes_id, transactions_local_creation_date, anno, mes
    FROM ranked WHERE rn <= 5
    ORDER BY anno, mes
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Sumatorios numéricos (22 campos)

# COMMAND ----------

spark.sql(f"""
    WITH
    orig AS (
        SELECT
            SUM(CAST(tc.OpenStakes             AS DECIMAL(38,6))) o1,
            SUM(CAST(tc.LostStakes             AS DECIMAL(38,6))) o2,
            SUM(CAST(tc.WonStakes              AS DECIMAL(38,6))) o3,
            SUM(CAST(tc.CancelledStakes        AS DECIMAL(38,6))) o4,
            SUM(CAST(tc.WonAmount              AS DECIMAL(38,6))) o5,
            SUM(CAST(tc.BonusAmount            AS DECIMAL(38,6))) o6,
            SUM(CAST(tc.CancelledAmount        AS DECIMAL(38,6))) o7,
            SUM(CAST(tc.Tax1Amount             AS DECIMAL(38,6))) o8,
            SUM(CAST(tc.Tax2Amount             AS DECIMAL(38,6))) o9,
            SUM(CAST(tc.PaidOutTax1            AS DECIMAL(38,6))) o10,
            SUM(CAST(tc.PaidOutTax2            AS DECIMAL(38,6))) o11,
            SUM(CAST(tc.FreeBetOpenStakes      AS DECIMAL(38,6))) o12,
            SUM(CAST(tc.FreeBetLostStakes      AS DECIMAL(38,6))) o13,
            SUM(CAST(tc.FreeBetWonStakes       AS DECIMAL(38,6))) o14,
            SUM(CAST(tc.FreeBetCancelledStakes AS DECIMAL(38,6))) o15,
            SUM(CAST(tc.RealWonAmount          AS DECIMAL(38,6))) o16,
            SUM(CAST(tc.FreeBetWonAmount       AS DECIMAL(38,6))) o17,
            SUM(CAST(tc.FreeBetCancelledAmount AS DECIMAL(38,6))) o18,
            SUM(CAST(tc.FreeBetRealWonAmount   AS DECIMAL(38,6))) o19,
            SUM(CAST(tc.FreeBetTax1Amount      AS DECIMAL(38,6))) o20,
            SUM(CAST(tc.FreeBetTax2Amount      AS DECIMAL(38,6))) o21,
            SUM(CAST(tc.FreeBonusAmount        AS DECIMAL(38,6))) o22
        FROM {T_ORIG} tc WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
    ),
    dest AS (
        SELECT
            SUM(CAST(v.open_stakes               AS DECIMAL(38,6))) d1,
            SUM(CAST(v.lost_stakes               AS DECIMAL(38,6))) d2,
            SUM(CAST(v.won_stakes                AS DECIMAL(38,6))) d3,
            SUM(CAST(v.cancelled_stakes          AS DECIMAL(38,6))) d4,
            SUM(CAST(v.won_amount                AS DECIMAL(38,6))) d5,
            SUM(CAST(v.bonus_amount              AS DECIMAL(38,6))) d6,
            SUM(CAST(v.cancelled_amount          AS DECIMAL(38,6))) d7,
            SUM(CAST(v.tax1_amount               AS DECIMAL(38,6))) d8,
            SUM(CAST(v.tax2_amount               AS DECIMAL(38,6))) d9,
            SUM(CAST(v.paid_out_tax1             AS DECIMAL(38,6))) d10,
            SUM(CAST(v.paid_out_tax2             AS DECIMAL(38,6))) d11,
            SUM(CAST(v.free_bet_open_stakes      AS DECIMAL(38,6))) d12,
            SUM(CAST(v.free_bet_lost_stakes      AS DECIMAL(38,6))) d13,
            SUM(CAST(v.free_bet_won_stakes       AS DECIMAL(38,6))) d14,
            SUM(CAST(v.freebet_cancelled_stakes  AS DECIMAL(38,6))) d15,
            SUM(CAST(v.real_won_amount           AS DECIMAL(38,6))) d16,
            SUM(CAST(v.free_bet_won_amount       AS DECIMAL(38,6))) d17,
            SUM(CAST(v.free_bet_cancelled_amount AS DECIMAL(38,6))) d18,
            SUM(CAST(v.free_bet_real_won_amount  AS DECIMAL(38,6))) d19,
            SUM(CAST(v.free_bet_tax1_amount      AS DECIMAL(38,6))) d20,
            SUM(CAST(v.free_bet_tax2_amount      AS DECIMAL(38,6))) d21,
            SUM(CAST(v.free_bonus_amount         AS DECIMAL(38,6))) d22
        FROM {T_DEST} v WHERE v.src_system_id={SISTEMA} AND {_dest_date}
    )
    SELECT '{LICENSE}' lic, '{FI}' fi, '{FF}' ff,
           'OpenStakes'              campo, 'open_stakes'                campo_dest, ROUND(o1,2)  s_orig, ROUND(d1,2)  s_dest, ROUND(o1-d1,2)   diff FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','LostStakes',             'lost_stakes',              ROUND(o2,2),  ROUND(d2,2),  ROUND(o2-d2,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','WonStakes',              'won_stakes',               ROUND(o3,2),  ROUND(d3,2),  ROUND(o3-d3,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','CancelledStakes',        'cancelled_stakes',         ROUND(o4,2),  ROUND(d4,2),  ROUND(o4-d4,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','WonAmount',              'won_amount',               ROUND(o5,2),  ROUND(d5,2),  ROUND(o5-d5,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','BonusAmount',            'bonus_amount',             ROUND(o6,2),  ROUND(d6,2),  ROUND(o6-d6,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','CancelledAmount',        'cancelled_amount',         ROUND(o7,2),  ROUND(d7,2),  ROUND(o7-d7,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','Tax1Amount',             'tax1_amount',              ROUND(o8,2),  ROUND(d8,2),  ROUND(o8-d8,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','Tax2Amount',             'tax2_amount',              ROUND(o9,2),  ROUND(d9,2),  ROUND(o9-d9,2)   FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','PaidOutTax1',            'paid_out_tax1',            ROUND(o10,2), ROUND(d10,2), ROUND(o10-d10,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','PaidOutTax2',            'paid_out_tax2',            ROUND(o11,2), ROUND(d11,2), ROUND(o11-d11,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetOpenStakes',      'free_bet_open_stakes',     ROUND(o12,2), ROUND(d12,2), ROUND(o12-d12,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetLostStakes',      'free_bet_lost_stakes',     ROUND(o13,2), ROUND(d13,2), ROUND(o13-d13,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetWonStakes',       'free_bet_won_stakes',      ROUND(o14,2), ROUND(d14,2), ROUND(o14-d14,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetCancelledStakes', 'freebet_cancelled_stakes', ROUND(o15,2), ROUND(d15,2), ROUND(o15-d15,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','RealWonAmount',          'real_won_amount',          ROUND(o16,2), ROUND(d16,2), ROUND(o16-d16,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetWonAmount',       'free_bet_won_amount',      ROUND(o17,2), ROUND(d17,2), ROUND(o17-d17,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetCancelledAmount', 'free_bet_cancelled_amount',ROUND(o18,2), ROUND(d18,2), ROUND(o18-d18,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetRealWonAmount',   'free_bet_real_won_amount', ROUND(o19,2), ROUND(d19,2), ROUND(o19-d19,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetTax1Amount',      'free_bet_tax1_amount',     ROUND(o20,2), ROUND(d20,2), ROUND(o20-d20,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBetTax2Amount',      'free_bet_tax2_amount',     ROUND(o21,2), ROUND(d21,2), ROUND(o21-d21,2) FROM orig,dest
    UNION ALL SELECT '{LICENSE}','{FI}','{FF}','FreeBonusAmount',        'free_bonus_amount',        ROUND(o22,2), ROUND(d22,2), ROUND(o22-d22,2) FROM orig,dest
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2b️⃣ Muestras por campo con descuadre numérico
# MAGIC
# MAGIC Pon en `CAMPO_ORIG` / `CAMPO_DEST` el par con descuadre y lanza.

# COMMAND ----------

CAMPO_ORIG = "OpenStakes"    # nombre en T_ORIG (ej: WonAmount, Tax1Amount...)
CAMPO_DEST = "open_stakes"   # nombre en T_DEST (ej: won_amount, tax1_amount...)

spark.sql(f"""
    SELECT tc.t_TransactionsId id_transaccion, tc.a_NodesNr bgt_nodes_id,
           tc.DiaHoraCreacionTransaccion,
           CAST(tc.{CAMPO_ORIG} AS DECIMAL(38,6)) val_origen,
           CAST(v.{CAMPO_DEST}  AS DECIMAL(38,6)) val_destino,
           ROUND(CAST(tc.{CAMPO_ORIG} AS DECIMAL(38,6))
                 - CAST(v.{CAMPO_DEST} AS DECIMAL(38,6)), 6) diferencia
    FROM {T_ORIG} tc
    INNER JOIN {T_DEST} v ON {_join}
    WHERE tc.Sistema='{SISTEMA}' AND {_orig_date} AND {_dest_date}
      AND (
          CAST(tc.{CAMPO_ORIG} AS DECIMAL(38,6)) != CAST(v.{CAMPO_DEST} AS DECIMAL(38,6))
          OR (tc.{CAMPO_ORIG} IS NOT NULL AND v.{CAMPO_DEST} IS NULL)
          OR (tc.{CAMPO_ORIG} IS NULL     AND v.{CAMPO_DEST} IS NOT NULL)
      )
    ORDER BY diferencia DESC NULLS LAST
    LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ PKs duplicadas en origen y destino

# COMMAND ----------

spark.sql(f"""
    WITH do AS (
        SELECT COUNT(1) c FROM (
            SELECT tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr,
                   tc.CodProducto, tc.CodSubProducto
            FROM {T_ORIG} tc
            WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
            GROUP BY tc.t_TransactionsId, tc.Sistema, tc.a_NodesNr,
                     tc.CodProducto, tc.CodSubProducto
            HAVING COUNT(1) > 1
        )
    ),
    dd AS (
        SELECT COUNT(1) c FROM (
            SELECT v.transactions_id, v.src_system_id, v.bgt_nodes_id,
                   v.product_cd, v.subproduct_cd
            FROM {T_DEST} v
            WHERE v.src_system_id={SISTEMA} AND {_dest_date}
            GROUP BY v.transactions_id, v.src_system_id, v.bgt_nodes_id,
                     v.product_cd, v.subproduct_cd
            HAVING COUNT(1) > 1
        )
    )
    SELECT '{LICENSE}' lic, '{FI}' fi, '{FF}' ff, do.c dup_orig, dd.c dup_dest
    FROM do, dd
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4️⃣ Solo en origen — agrupado por nodo

# COMMAND ----------

spark.sql(f"""
    SELECT tc.a_NodesNr bgt_nodes_id,
           no.n_Name nombre_nodo_origen,
           CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
           nd.bgt_node_name nombre_nodo_destino,
           CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
           COUNT(1) solo_orig_count,
           CAST(MIN(tc.DiaHoraCreacionTransaccion) AS STRING) min_dia_hora,
           CAST(MAX(tc.DiaHoraCreacionTransaccion) AS STRING) max_dia_hora
    FROM {T_ORIG} tc
    LEFT JOIN {T_NODOS_ORIG} no
        ON tc.a_NodesNr=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
    LEFT JOIN {T_NODOS} nd
        ON tc.a_NodesNr=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
    WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
      AND NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
    GROUP BY tc.a_NodesNr, no.n_Name, no.IsTest, nd.bgt_node_name, nd.is_test
    ORDER BY solo_orig_count DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4b️⃣ Muestra — transacciones solo en ORIGEN (20 filas)

# COMMAND ----------

spark.sql(f"""
    SELECT tc.t_TransactionsId id_transaccion, tc.Sistema src_system_id,
           tc.a_NodesNr bgt_nodes_id, tc.t_BetTicketsNr bet_ticket_id,
           tc.DiaHoraCreacionTransaccion, tc.CodProducto product_cd,
           ROUND(tc.OpenStakes,  2) open_stakes,
           ROUND(tc.WonAmount,   2) won_amount,
           ROUND(tc.LostStakes,  2) lost_stakes
    FROM {T_ORIG} tc
    WHERE tc.Sistema='{SISTEMA}' AND {_orig_date}
      AND NOT EXISTS(SELECT 1 FROM {T_DEST} v WHERE {_join})
    LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5️⃣ Solo en destino — agrupado por nodo

# COMMAND ----------

spark.sql(f"""
    SELECT v.bgt_nodes_id,
           nd.bgt_node_name nombre_nodo_destino,
           CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
           no.n_Name nombre_nodo_origen,
           CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
           COUNT(1) solo_dest_count,
           MIN(v.transactions_local_creation_date) min_fecha,
           MAX(v.transactions_local_creation_date) max_fecha
    FROM {T_DEST} v
    LEFT JOIN {T_NODOS} nd
        ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={SISTEMA}
    LEFT JOIN {T_NODOS_ORIG} no
        ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{SISTEMA}' AS INT)
    WHERE v.src_system_id={SISTEMA} AND {_dest_date}
      AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{SISTEMA}')
    GROUP BY v.bgt_nodes_id, nd.bgt_node_name, nd.is_test, no.n_Name, no.IsTest
    ORDER BY solo_dest_count DESC
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5b️⃣ Muestra — transacciones solo en DESTINO (20 filas)

# COMMAND ----------

spark.sql(f"""
    SELECT v.transactions_id, v.src_system_id, v.bgt_nodes_id, v.bet_ticket_id,
           v.transactions_local_creation_date, v.product_cd,
           ROUND(v.open_stakes,  2) open_stakes,
           ROUND(v.won_amount,   2) won_amount,
           ROUND(v.lost_stakes,  2) lost_stakes
    FROM {T_DEST} v
    WHERE v.src_system_id={SISTEMA} AND {_dest_date}
      AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{SISTEMA}')
    LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6️⃣ Nodos TEST en destino (3 licencias)
# MAGIC
# MAGIC Siempre lanza las 3 licencias independientemente de la config de arriba.

# COMMAND ----------

spark.sql(f"""
    SELECT 'Victoria' sistema, '{FI}' fi, '{FF}' ff, COUNT(1) transacciones_nodos_test
    FROM qa_silver_staging.bgt.bgt_sports_bet_transactions_victoria v
    INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=2
    WHERE an.is_test=true
      AND v.transactions_local_creation_date>='{FI}'
      AND v.transactions_local_creation_date<'{FF}'
    UNION ALL
    SELECT 'Valencia', '{FI}', '{FF}', COUNT(1)
    FROM qa_silver_staging.bgt.bgt_sports_bet_transactions_valencia v
    INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=1
    WHERE an.is_test=true
      AND v.transactions_local_creation_date>='{FI}'
      AND v.transactions_local_creation_date<'{FF}'
    UNION ALL
    SELECT 'Madrid', '{FI}', '{FF}', COUNT(1)
    FROM qa_silver_staging.bgt.bgt_sports_bet_transactions_madrid v
    INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=3
    WHERE an.is_test=true
      AND v.transactions_local_creation_date>='{FI}'
      AND v.transactions_local_creation_date<'{FF}'
    ORDER BY sistema
""").display()
