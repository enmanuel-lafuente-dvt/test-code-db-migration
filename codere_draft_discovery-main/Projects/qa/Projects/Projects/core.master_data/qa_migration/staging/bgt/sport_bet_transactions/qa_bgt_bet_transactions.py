# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA BGT Sports Bet Transactions
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen por nodo | 5-Solo destino por nodo | 6-Nodos TEST
# MAGIC
# MAGIC Join key: (t_TransactionsId, Sistema, a_NodesNr, CodProducto, CodSubProducto)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

licencias = [
    {"nombre": "Victoria", "sistema": "2", "tbl": "pr_silver_staging.bgt.bgt_sports_bet_transactions_victoria"},
    {"nombre": "Valencia", "sistema": "1", "tbl": "pr_silver_staging.bgt.bgt_sports_bet_transactions_valencia"},
    {"nombre": "Madrid",   "sistema": "3", "tbl": "pr_silver_staging.bgt.bgt_sports_bet_transactions_madrid"},
]
FI_GLOBAL  = "2022-01-01"
FF_GLOBAL  = "2026-06-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/bgt/sport_bet_transactions"
intervalos = []
for y in range(int(FI_GLOBAL[:4]), int(FF_GLOBAL[:4]) + 1):
    start = f"{y}-01-01"
    end   = f"{y + 1}-01-01"
    if end > FF_GLOBAL:
        end = FF_GLOBAL
    if start < FF_GLOBAL:
        intervalos.append((start, end))
T_ORIG       = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionesps"
T_NODOS      = "qa_silver_staging.bgt.active_nodes_bgt"
T_NODOS_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos"
_CAMPO_SQL = {
    "OpenStakes":             ("OpenStakes",             "open_stakes"),
    "LostStakes":             ("LostStakes",             "lost_stakes"),
    "WonStakes":              ("WonStakes",              "won_stakes"),
    "CancelledStakes":        ("CancelledStakes",        "cancelled_stakes"),
    "WonAmount":              ("WonAmount",              "won_amount"),
    "BonusAmount":            ("BonusAmount",            "bonus_amount"),
    "CancelledAmount":        ("CancelledAmount",        "cancelled_amount"),
    "Tax1Amount":             ("Tax1Amount",             "tax1_amount"),
    "Tax2Amount":             ("Tax2Amount",             "tax2_amount"),
    "PaidOutTax1":            ("PaidOutTax1",            "paid_out_tax1"),
    "PaidOutTax2":            ("PaidOutTax2",            "paid_out_tax2"),
    "FreeBetOpenStakes":      ("FreeBetOpenStakes",      "free_bet_open_stakes"),
    "FreeBetLostStakes":      ("FreeBetLostStakes",      "free_bet_lost_stakes"),
    "FreeBetWonStakes":       ("FreeBetWonStakes",       "free_bet_won_stakes"),
    "FreeBetCancelledStakes": ("FreeBetCancelledStakes", "freebet_cancelled_stakes"),
    "RealWonAmount":          ("RealWonAmount",          "real_won_amount"),
    "FreeBetWonAmount":       ("FreeBetWonAmount",       "free_bet_won_amount"),
    "FreeBetCancelledAmount": ("FreeBetCancelledAmount", "free_bet_cancelled_amount"),
    "FreeBetRealWonAmount":   ("FreeBetRealWonAmount",   "free_bet_real_won_amount"),
    "FreeBetTax1Amount":      ("FreeBetTax1Amount",      "free_bet_tax1_amount"),
    "FreeBetTax2Amount":      ("FreeBetTax2Amount",      "free_bet_tax2_amount"),
    "FreeBonusAmount":        ("FreeBonusAmount",        "free_bonus_amount"),
}
print("Configuracion OK. Licencias:", [l['nombre'] for l in licencias], "| Intervalos:", len(intervalos), f"({FI_GLOBAL}→{FF_GLOBAL})")

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_bgt_transactions.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(_CKPT_PATH, titulo="QA BGT Sports Bet Transactions", tabla="pr_silver_staging.bgt.bgt_sports_bet_transactions_*") or
    QaHtmlReport(titulo="QA BGT Sports Bet Transactions", tabla="pr_silver_staging.bgt.bgt_sports_bet_transactions_*")
)
reporte.set_checkpoint(_CKPT_PATH)
print(f"QaHtmlReport listo | completados: {len(reporte.get_completed_intervals())}/{len(intervalos)} intervalos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pruebas

# COMMAND ----------

for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Intervalo {fi} → {ff} ya completado — saltando")
        continue
    print(f"\n{'='*70}\nINTERVALO: {fi} → {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)
    fi_dh = int(fi.replace('-', '')) * 100   # ej: 2023010100
    ff_dh = int(ff.replace('-', '')) * 100

    for lic in licencias:
        n, s, t = lic["nombre"], lic["sistema"], lic["tbl"]
        print(f"\n  -- {n} (sistema={s}) --")

        _join = f"""tc.t_TransactionsId = v.transactions_id
                   AND tc.Sistema        = v.src_system_id"""
        _orig_date = f"tc.DiaHoraCreacionTransaccion >= {fi_dh} AND tc.DiaHoraCreacionTransaccion < {ff_dh}"
        _dest_date = f"v.transactions_local_creation_date >= '{fi}' AND v.transactions_local_creation_date < '{ff}'"

        # --- 1. VOLUMETRIA ---
        print("    1. Volumetria")
        df1 = spark.sql(f"""
            WITH
            o  AS (SELECT COUNT(*) c FROM {T_ORIG} tc WHERE tc.Sistema='{s}' AND {_orig_date}),
            d  AS (SELECT COUNT(*) c FROM {t} v    WHERE v.src_system_id={s} AND {_dest_date}),
            so AS (SELECT COUNT(*) c FROM {T_ORIG} tc
                   WHERE tc.Sistema='{s}' AND {_orig_date}
                     AND NOT EXISTS (
                         SELECT 1 FROM {t} v WHERE {_join}
                     )),
            sd AS (SELECT COUNT(*) c FROM {t} v
                   WHERE v.src_system_id={s} AND {_dest_date}
                     AND NOT EXISTS (
                         SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{s}'
                     ))
            SELECT '{n}' licencia,'{fi}' fi,'{ff}' ff,
                   o.c orig, d.c dest,
                   o.c - so.c match,
                   so.c solo_orig, sd.c solo_dest
            FROM o, d, so, sd""")
        display(df1)
        reporte.add_volumetria(n, df1)

        # --- 1b. VOLUMETRIA TEMPORAL ---
        print("    1b. Volumetria temporal")
        df_vt = spark.sql(f"""
            WITH
            orig_ym AS (
                SELECT CAST(tc.DiaHoraCreacionTransaccion / 1000000 AS INT) anno,
                       CAST((tc.DiaHoraCreacionTransaccion / 10000) % 100 AS INT) mes,
                       COUNT(*) cnt_orig
                FROM {T_ORIG} tc WHERE tc.Sistema='{s}' AND {_orig_date}
                GROUP BY 1,2
            ),
            dest_ym AS (
                SELECT YEAR(v.transactions_local_creation_date) anno,
                       MONTH(v.transactions_local_creation_date) mes,
                       COUNT(*) cnt_dest
                FROM {t} v WHERE v.src_system_id={s} AND {_dest_date}
                GROUP BY 1,2
            )
            SELECT COALESCE(o.anno,d.anno) anno, COALESCE(o.mes,d.mes) mes,
                   COALESCE(o.cnt_orig,0) cnt_orig, COALESCE(d.cnt_dest,0) cnt_dest,
                   COALESCE(o.cnt_orig,0)-COALESCE(d.cnt_dest,0) diff
            FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
            ORDER BY anno,mes""")
        reporte.add_vol_temporal(n, df_vt)

        # --- 1c. MUESTRAS TEMPORALES ---
        print("    1c. Muestras temporales solo en origen")
        df_vts_o = spark.sql(f"""
            WITH ranked AS (
                SELECT tc.t_TransactionsId id_transaccion, tc.a_NodesNr bgt_nodes_id,
                       tc.DiaHoraCreacionTransaccion,
                       CAST(tc.DiaHoraCreacionTransaccion / 1000000 AS INT) anno,
                       CAST((tc.DiaHoraCreacionTransaccion / 10000) % 100 AS INT) mes,
                       ROW_NUMBER() OVER (PARTITION BY CAST(tc.DiaHoraCreacionTransaccion/1000000 AS INT),
                                          CAST((tc.DiaHoraCreacionTransaccion/10000)%100 AS INT)
                                          ORDER BY tc.t_TransactionsId) rn
                FROM {T_ORIG} tc WHERE tc.Sistema='{s}' AND {_orig_date}
                  AND NOT EXISTS(SELECT 1 FROM {t} v WHERE {_join} AND {_dest_date})
            )
            SELECT id_transaccion,bgt_nodes_id,DiaHoraCreacionTransaccion,anno,mes
            FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
        reporte.add_vt_muestras_orig(n, df_vts_o)

        print("    1c. Muestras temporales solo en destino")
        df_vts_d = spark.sql(f"""
            WITH ranked AS (
                SELECT v.transactions_id id_transaccion, v.bgt_nodes_id,
                       v.transactions_local_creation_date,
                       YEAR(v.transactions_local_creation_date) anno,
                       MONTH(v.transactions_local_creation_date) mes,
                       ROW_NUMBER() OVER (PARTITION BY YEAR(v.transactions_local_creation_date),
                                          MONTH(v.transactions_local_creation_date)
                                          ORDER BY v.transactions_id) rn
                FROM {t} v WHERE v.src_system_id={s} AND {_dest_date}
                  AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{s}' AND {_orig_date})
            )
            SELECT id_transaccion,bgt_nodes_id,transactions_local_creation_date,anno,mes
            FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
        reporte.add_vt_muestras_dest(n, df_vts_d)

        # --- 2. SUMATORIOS NUMERICOS ---
        print("    2. Sumatorios numericos")
        df2 = spark.sql(f"""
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
                FROM {T_ORIG} tc WHERE tc.Sistema='{s}' AND {_orig_date}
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
                FROM {t} v WHERE v.src_system_id={s} AND {_dest_date}
            )
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff,'OpenStakes'              campo,'open_stakes'                campo_dest,ROUND(o1,2),  ROUND(d1,2),  ROUND(o1-d1,2)   diff FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','LostStakes',             'lost_stakes',              ROUND(o2,2),  ROUND(d2,2),  ROUND(o2-d2,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','WonStakes',              'won_stakes',               ROUND(o3,2),  ROUND(d3,2),  ROUND(o3-d3,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','CancelledStakes',        'cancelled_stakes',         ROUND(o4,2),  ROUND(d4,2),  ROUND(o4-d4,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','WonAmount',              'won_amount',               ROUND(o5,2),  ROUND(d5,2),  ROUND(o5-d5,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','BonusAmount',            'bonus_amount',             ROUND(o6,2),  ROUND(d6,2),  ROUND(o6-d6,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','CancelledAmount',        'cancelled_amount',         ROUND(o7,2),  ROUND(d7,2),  ROUND(o7-d7,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','Tax1Amount',             'tax1_amount',              ROUND(o8,2),  ROUND(d8,2),  ROUND(o8-d8,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','Tax2Amount',             'tax2_amount',              ROUND(o9,2),  ROUND(d9,2),  ROUND(o9-d9,2)   FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','PaidOutTax1',            'paid_out_tax1',            ROUND(o10,2), ROUND(d10,2), ROUND(o10-d10,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','PaidOutTax2',            'paid_out_tax2',            ROUND(o11,2), ROUND(d11,2), ROUND(o11-d11,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetOpenStakes',      'free_bet_open_stakes',     ROUND(o12,2), ROUND(d12,2), ROUND(o12-d12,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetLostStakes',      'free_bet_lost_stakes',     ROUND(o13,2), ROUND(d13,2), ROUND(o13-d13,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetWonStakes',       'free_bet_won_stakes',      ROUND(o14,2), ROUND(d14,2), ROUND(o14-d14,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetCancelledStakes', 'freebet_cancelled_stakes', ROUND(o15,2), ROUND(d15,2), ROUND(o15-d15,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','RealWonAmount',          'real_won_amount',          ROUND(o16,2), ROUND(d16,2), ROUND(o16-d16,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetWonAmount',       'free_bet_won_amount',      ROUND(o17,2), ROUND(d17,2), ROUND(o17-d17,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetCancelledAmount', 'free_bet_cancelled_amount',ROUND(o18,2), ROUND(d18,2), ROUND(o18-d18,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetRealWonAmount',   'free_bet_real_won_amount', ROUND(o19,2), ROUND(d19,2), ROUND(o19-d19,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetTax1Amount',      'free_bet_tax1_amount',     ROUND(o20,2), ROUND(d20,2), ROUND(o20-d20,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBetTax2Amount',      'free_bet_tax2_amount',     ROUND(o21,2), ROUND(d21,2), ROUND(o21-d21,2) FROM orig,dest
            UNION ALL SELECT '{n}','{fi}','{ff}','FreeBonusAmount',        'free_bonus_amount',        ROUND(o22,2), ROUND(d22,2), ROUND(o22-d22,2) FROM orig,dest""")
        display(df2)
        reporte.add_sumarios(n, df2)

        # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE ---
        print("    2b. Muestras por campo con descuadre")
        for _, _row in df2.toPandas().iterrows():
            if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
                _co, _cd = _CAMPO_SQL[_row["campo"]]
                _df_s = spark.sql(f"""
                    SELECT tc.t_TransactionsId id_transaccion, tc.a_NodesNr bgt_nodes_id,
                           tc.DiaHoraCreacionTransaccion,
                           CAST(tc.{_co} AS DECIMAL(38,6)) val_origen,
                           CAST(v.{_cd}  AS DECIMAL(38,6)) val_destino,
                           ROUND(CAST(tc.{_co} AS DECIMAL(38,6))-CAST(v.{_cd} AS DECIMAL(38,6)),6) diferencia
                    FROM {T_ORIG} tc INNER JOIN {t} v ON {_join}
                    WHERE tc.Sistema='{s}' AND {_orig_date} AND {_dest_date}
                      AND (CAST(tc.{_co} AS DECIMAL(38,6)) != CAST(v.{_cd} AS DECIMAL(38,6))
                           OR (tc.{_co} IS NOT NULL AND v.{_cd} IS NULL)
                           OR (tc.{_co} IS NULL     AND v.{_cd} IS NOT NULL))
                    ORDER BY diferencia DESC NULLS LAST LIMIT 5""")
                reporte.add_sumario_muestra(n, _row["campo"], _df_s)

        # --- 3. PKs DUPLICADAS ---
        print("    3. PKs duplicadas")
        df3 = spark.sql(f"""
            WITH do AS (SELECT COUNT(1) c FROM (
                    SELECT tc.t_TransactionsId,tc.Sistema,tc.a_NodesNr,tc.CodProducto,tc.CodSubProducto FROM {T_ORIG} tc
                    WHERE tc.Sistema='{s}' AND {_orig_date}
                    GROUP BY tc.t_TransactionsId,tc.Sistema,tc.a_NodesNr,tc.CodProducto,tc.CodSubProducto HAVING COUNT(1)>1)),
            dd AS (SELECT COUNT(1) c FROM (
                    SELECT v.transactions_id,v.src_system_id,v.bgt_nodes_id,v.product_cd,v.subproduct_cd FROM {t} v
                    WHERE v.src_system_id={s} AND {_dest_date}
                    GROUP BY v.transactions_id,v.src_system_id,v.bgt_nodes_id,v.product_cd,v.subproduct_cd HAVING COUNT(1)>1))
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff, do.c dup_orig, dd.c dup_dest FROM do,dd""")
        display(df3)
        reporte.add_duplicados(n, df3)

        # --- 4. SOLO EN ORIGEN POR NODO ---
        print("    4. Solo en origen por nodo")
        df4 = spark.sql(f"""
            SELECT tc.a_NodesNr bgt_nodes_id,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   COUNT(1) solo_orig_count,
                   CAST(MIN(tc.DiaHoraCreacionTransaccion) AS STRING) min_dia_hora,
                   CAST(MAX(tc.DiaHoraCreacionTransaccion) AS STRING) max_dia_hora
            FROM {T_ORIG} tc
            LEFT JOIN {T_NODOS_ORIG} no ON tc.a_NodesNr=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            LEFT JOIN {T_NODOS} nd ON tc.a_NodesNr=nd.bgt_nodes_id AND nd.src_system_id={s}
            WHERE tc.Sistema='{s}' AND {_orig_date}
              AND NOT EXISTS(SELECT 1 FROM {t} v WHERE {_join})
            GROUP BY tc.a_NodesNr,no.n_Name,no.IsTest,nd.bgt_node_name,nd.is_test
            ORDER BY solo_orig_count DESC""")
        display(df4)
        reporte.add_nodos_solo_orig(n, df4)

        # --- 4b. MUESTRA SOLO EN ORIGEN ---
        print("    4b. Muestra transacciones solo en origen")
        df4b = spark.sql(f"""
            SELECT tc.t_TransactionsId id_transaccion, tc.Sistema src_system_id,
                   tc.a_NodesNr bgt_nodes_id, tc.t_BetTicketsNr bet_ticket_id,
                   tc.DiaHoraCreacionTransaccion, tc.CodProducto product_cd,
                   ROUND(tc.OpenStakes,2) open_stakes, ROUND(tc.WonAmount,2) won_amount
            FROM {T_ORIG} tc
            WHERE tc.Sistema='{s}' AND {_orig_date}
              AND NOT EXISTS(SELECT 1 FROM {t} v WHERE {_join})
            LIMIT 20""")
        reporte.add_muestra_orig(n, df4b)

        # --- 5. SOLO EN DESTINO POR NODO ---
        print("    5. Solo en destino por nodo")
        df5 = spark.sql(f"""
            SELECT v.bgt_nodes_id,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   COUNT(1) solo_dest_count,
                   MIN(v.transactions_local_creation_date) min_fecha,
                   MAX(v.transactions_local_creation_date) max_fecha
            FROM {t} v
            LEFT JOIN {T_NODOS} nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={s}
            LEFT JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            WHERE v.src_system_id={s} AND {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{s}')
            GROUP BY v.bgt_nodes_id,nd.bgt_node_name,nd.is_test,no.n_Name,no.IsTest
            ORDER BY solo_dest_count DESC""")
        display(df5)
        reporte.add_nodos_solo_dest(n, df5)

        # --- 5b. MUESTRA SOLO EN DESTINO ---
        print("    5b. Muestra transacciones solo en destino")
        df5b = spark.sql(f"""
            SELECT v.transactions_id, v.src_system_id, v.bgt_nodes_id, v.bet_ticket_id,
                   v.transactions_local_creation_date, v.product_cd,
                   ROUND(v.open_stakes,2) open_stakes, ROUND(v.won_amount,2) won_amount
            FROM {t} v
            WHERE v.src_system_id={s} AND {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc WHERE {_join} AND tc.Sistema='{s}')
            LIMIT 20""")
        reporte.add_muestra_dest(n, df5b)

        # --- 7. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
        # 22 campos numericos con mapeo directo 1:1 LHF → destino
        print("    7. Hash comparativo")
        df7 = spark.sql(f"""
            WITH matched AS (
                SELECT
                    sha2(concat_ws('|',
                        coalesce(cast(cast(tc.OpenStakes             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.LostStakes             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.WonStakes              AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.CancelledStakes        AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.WonAmount              AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.BonusAmount            AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.CancelledAmount        AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.Tax1Amount             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.Tax2Amount             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.PaidOutTax1            AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.PaidOutTax2            AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetOpenStakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetLostStakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetWonStakes       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetCancelledStakes AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.RealWonAmount          AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetWonAmount       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetCancelledAmount AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetRealWonAmount   AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetTax1Amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetTax2Amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBonusAmount        AS DECIMAL(38,6)) as string), '')
                    ), 256) AS hash_origen,
                    sha2(concat_ws('|',
                        coalesce(cast(cast(v.open_stakes               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.lost_stakes               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.won_stakes                AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.cancelled_stakes          AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.won_amount                AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.bonus_amount              AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.cancelled_amount          AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.tax1_amount               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.tax2_amount               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.paid_out_tax1             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.paid_out_tax2             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_open_stakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_lost_stakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_won_stakes       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.freebet_cancelled_stakes  AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.real_won_amount           AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_won_amount       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_cancelled_amount AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_real_won_amount  AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_tax1_amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_tax2_amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bonus_amount         AS DECIMAL(38,6)) as string), '')
                    ), 256) AS hash_destino
                FROM {T_ORIG} tc
                INNER JOIN {t} v
                    ON  tc.t_TransactionsId = v.transactions_id
                    AND tc.Sistema        = v.src_system_id
                WHERE tc.Sistema='{s}' AND {_orig_date}
                  AND {_dest_date}
            )
            SELECT '{n}' licencia, '{fi}' fi, '{ff}' ff,
                   COUNT(1) total_pks,
                   SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
                   SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto
            FROM matched
        """)
        display(df7)
        reporte.add_hash(n, df7)

        # --- 7b. MUESTRA TRANSACCIONES CON HASH DISTINTO (max 50 por licencia) ---
        print("    7b. Muestra transacciones hash distinto")
        df7b = spark.sql(f"""
            WITH matched AS (
                SELECT tc.t_TransactionsId transactions_id,
                       tc.a_NodesNr bgt_nodes_id,
                       tc.DiaHoraCreacionTransaccion,
                    sha2(concat_ws('|',
                        coalesce(cast(cast(tc.OpenStakes             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.LostStakes             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.WonStakes              AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.CancelledStakes        AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.WonAmount              AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.BonusAmount            AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.CancelledAmount        AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.Tax1Amount             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.Tax2Amount             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.PaidOutTax1            AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.PaidOutTax2            AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetOpenStakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetLostStakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetWonStakes       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetCancelledStakes AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.RealWonAmount          AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetWonAmount       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetCancelledAmount AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetRealWonAmount   AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetTax1Amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBetTax2Amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(tc.FreeBonusAmount        AS DECIMAL(38,6)) as string), '')
                    ), 256) AS hash_origen,
                    sha2(concat_ws('|',
                        coalesce(cast(cast(v.open_stakes               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.lost_stakes               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.won_stakes                AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.cancelled_stakes          AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.won_amount                AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.bonus_amount              AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.cancelled_amount          AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.tax1_amount               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.tax2_amount               AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.paid_out_tax1             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.paid_out_tax2             AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_open_stakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_lost_stakes      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_won_stakes       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.freebet_cancelled_stakes  AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.real_won_amount           AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_won_amount       AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_cancelled_amount AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_real_won_amount  AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_tax1_amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bet_tax2_amount      AS DECIMAL(38,6)) as string), ''),
                        coalesce(cast(cast(v.free_bonus_amount         AS DECIMAL(38,6)) as string), '')
                    ), 256) AS hash_destino
                FROM {T_ORIG} tc
                INNER JOIN {t} v
                    ON  tc.t_TransactionsId = v.transactions_id
                    AND tc.Sistema        = v.src_system_id
                WHERE tc.Sistema='{s}' AND {_orig_date}
                  AND {_dest_date}
            )
            SELECT transactions_id, bgt_nodes_id, DiaHoraCreacionTransaccion,
                   hash_origen, hash_destino
            FROM matched
            WHERE hash_origen != hash_destino
            ORDER BY transactions_id
            LIMIT 50
        """)
        display(df7b)
        reporte.add_hash_muestra(n, df7b)

    # --- 6. NODOS TEST EN DESTINO ---
    print("\n  -- 6. Nodos TEST en destino --")
    df6 = spark.sql(f"""
        SELECT 'Victoria' sistema,'{fi}' fi,'{ff}' ff,COUNT(1) tickets_nodos_test
        FROM pr_silver_staging.bgt.bgt_sports_bet_transactions_victoria v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=2
        WHERE an.is_test=true AND v.transactions_local_creation_date>='{fi}' AND v.transactions_local_creation_date<'{ff}'
        UNION ALL
        SELECT 'Valencia','{fi}','{ff}',COUNT(1)
        FROM pr_silver_staging.bgt.bgt_sports_bet_transactions_valencia v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=1
        WHERE an.is_test=true AND v.transactions_local_creation_date>='{fi}' AND v.transactions_local_creation_date<'{ff}'
        UNION ALL
        SELECT 'Madrid','{fi}','{ff}',COUNT(1)
        FROM pr_silver_staging.bgt.bgt_sports_bet_transactions_madrid v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=3
        WHERE an.is_test=true AND v.transactions_local_creation_date>='{fi}' AND v.transactions_local_creation_date<'{ff}'
        ORDER BY sistema""")
    display(df6)
    reporte.add_nodos_test(df6)
    reporte.cerrar_intervalo()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML

# COMMAND ----------

from datetime import datetime as _dt
_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/bgt_sports_bet_transactions_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
