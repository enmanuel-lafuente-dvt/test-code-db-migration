# Databricks notebook source
# MAGIC %md
# MAGIC # QA BGT Sports Bet Leg Transactions
# MAGIC
# MAGIC Validacion de migracion Databricks Silver Staging (SIN leer LHF).
# MAGIC
# MAGIC El destino `bgt_sports_bet_leg_transactions` NO es una copia 1:1 del LHF: el ETL real
# MAGIC construye el destino DISTRIBUYENDO los importes agregados de `bgt_sports_bet_transactions`
# MAGIC (nivel ticket) entre las patas de `bgt_sports_bet_leg_tickets`, con reparto equitativo o
# MAGIC proporcional segun `bet_ticket_type_id`. Por eso este QA calcula una tabla ESPERADA que
# MAGIC replica esa logica desde las tablas fuente reales, y compara ESPERADO vs destino.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo en origen | 5-Solo en destino | 6-Hash comparativo (SHA-256 sobre 9 campos)

# COMMAND ----------

# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

licencias = [
    {"nombre": "Victoria", "sistema": "2",
     "tbl":      "pr_silver_staging.bgt.bgt_sports_bet_leg_transactions_victoria",
     "tbl_tx":   "pr_silver_staging.bgt.bgt_sports_bet_transactions_victoria",
     "tbl_legs": "pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_victoria"},
    {"nombre": "Valencia", "sistema": "1",
     "tbl":      "pr_silver_staging.bgt.bgt_sports_bet_leg_transactions_valencia",
     "tbl_tx":   "pr_silver_staging.bgt.bgt_sports_bet_transactions_valencia",
     "tbl_legs": "pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_valencia"},
    {"nombre": "Madrid",   "sistema": "3",
     "tbl":      "pr_silver_staging.bgt.bgt_sports_bet_leg_transactions_madrid",
     "tbl_tx":   "pr_silver_staging.bgt.bgt_sports_bet_transactions_madrid",
     "tbl_legs": "pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_madrid"},
]

FI_GLOBAL  = "2022-01-01"
FF_GLOBAL  = "2026-06-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/bgt/sport_bet_leg_transactions"
_PAUSA_SEG = 60

from datetime import datetime as _dt

intervalos = []
_start = _dt.strptime(FI_GLOBAL, '%Y-%m-%d')
_end   = _dt.strptime(FF_GLOBAL, '%Y-%m-%d')
_cur   = _start.replace(day=1)
while _cur < _end:
    _next = _cur.replace(year=_cur.year + 1, month=1) if _cur.month == 12 else _cur.replace(month=_cur.month + 1)
    _fi = max(_cur, _start).strftime('%Y-%m-%d')
    _ff = min(_next, _end).strftime('%Y-%m-%d')
    intervalos.append((_fi, _ff))
    _cur = _next

_CAMPOS = ["open_stakes", "won_stakes", "lost_stakes", "cancelled_stakes", "won_amount", "tax1_amount", "tax2_amount"]
_CAMPO_SQL = {c: (c, c) for c in _CAMPOS}

print("Configuracion OK. Licencias:", [l["nombre"] for l in licencias],
      "| Intervalos:", len(intervalos), f"({FI_GLOBAL}→{FF_GLOBAL})")

# COMMAND ----------

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_bgt_leg_transactions.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(
        _CKPT_PATH,
        titulo="PR BGT Sports Bet Leg Transactions",
        tabla="pr_silver_staging.bgt.bgt_sports_bet_leg_transactions_*",
    )
    or QaHtmlReport(
        titulo="PR BGT Sports Bet Leg Transactions",
        tabla="pr_silver_staging.bgt.bgt_sports_bet_leg_transactions_*",
    )
)
reporte.set_checkpoint(_CKPT_PATH)
print(f"QaHtmlReport listo | completados: {len(reporte.get_completed_intervals())}/{len(intervalos)} intervalos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pruebas

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS qa_silver_staging.etl")

for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Intervalo {fi} → {ff} ya completado — saltando")
        continue
    print(f"\n{'=' * 70}\nINTERVALO: {fi} → {ff}\n{'=' * 70}")
    reporte.add_intervalo_inicio(fi, ff)

    _ym = fi[:7].replace("-", "_")
    _dest_tmp_tables = []
    _exp_tmp_tables = []

    for lic in licencias:
        n, s, t_real, tx_real, legs_real = lic["nombre"], lic["sistema"], lic["tbl"], lic["tbl_tx"], lic["tbl_legs"]
        print(f"\n  -- {n} (sistema={s}) --")

        # --- Materializar tabla temporal DESTINO ---
        _T_DEST_TMP = f"qa_silver_staging.etl.qa_bgt_leg_tx_dbx_{n.lower()}_{_ym}"
        spark.sql(f"""
            CREATE OR REPLACE TABLE {_T_DEST_TMP} AS
            SELECT * FROM {t_real}
            WHERE src_system_id = {s}
              AND transactions_local_creation_date >= CAST('{fi}' AS TIMESTAMP)
              AND transactions_local_creation_date <  CAST('{ff}' AS TIMESTAMP)
        """)
        _dest_tmp_tables.append(_T_DEST_TMP)
        t = _T_DEST_TMP

        # --- Materializar tabla temporal ESPERADA (replica reparto eq/prop del ETL
        #     desde bgt_sports_bet_transactions + bgt_sports_bet_leg_tickets) ---
        _T_EXP_TMP = f"qa_silver_staging.etl.qa_bgt_leg_tx_expected_{n.lower()}_{_ym}"
        spark.sql(f"""
            CREATE OR REPLACE TABLE {_T_EXP_TMP} AS
            WITH agregadas AS (
                SELECT
                    bet_ticket_id,
                    src_system_id,
                    DATE_TRUNC('hour', transactions_local_creation_date) AS transactions_local_creation_date,
                    SUM(open_stakes)                          AS open_stakes,
                    SUM(won_stakes)                            AS won_stakes,
                    SUM(lost_stakes)                           AS lost_stakes,
                    SUM(cancelled_stakes)                      AS cancelled_stakes,
                    SUM(won_amount)      * -1                  AS won_amount,
                    SUM(bonus_amount)    * -1                  AS bonus_amount,
                    SUM(cancelled_amount)                      AS cancelled_amount,
                    SUM(tax1_amount)                           AS tax1_amount,
                    SUM(tax2_amount)                           AS tax2_amount
                FROM {tx_real}
                WHERE src_system_id = {s}
                  AND transactions_local_creation_date >= CAST('{fi}' AS TIMESTAMP)
                  AND transactions_local_creation_date <  CAST('{ff}' AS TIMESTAMP)
                GROUP BY bet_ticket_id, src_system_id, DATE_TRUNC('hour', transactions_local_creation_date)
            ),
            leg_stats AS (
                SELECT
                    tc.src_system_id, tc.bet_ticket_id, tc.results_id, tc.cod_results, tc.cod_bet_leg_types,
                    tc.initial_multiplier, tc.settlement_multiplier, tc.cod_status AS settlement_status,
                    COUNT(*) OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS number_of_leg_combinations,
                    CASE WHEN tc.bet_ticket_x = 1 AND tc.is_bank = 0 THEN 1
                         WHEN COALESCE(tc.bet_ticket_x, 0) = COALESCE(tc.bet_ticket_y, 0)
                           AND COALESCE(tc.bet_ticket_x, 0) > 1 THEN
                             CASE WHEN COALESCE(tc.qty_single_bet, 0) > 1 THEN 2 ELSE 3 END
                         WHEN COALESCE(tc.bet_ticket_x, 0) < COALESCE(tc.bet_ticket_y, 0)
                           AND COALESCE(tc.bet_ticket_x, 0) >= 0 THEN 4
                         ELSE 0
                    END AS bet_ticket_type_id,
                    SUM(tc.initial_multiplier)    OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_initial_multiplier,
                    SUM(tc.settlement_multiplier) OVER (PARTITION BY tc.bet_ticket_id, tc.src_system_id) AS total_settlement_multiplier
                FROM {legs_real} tc
                WHERE tc.src_system_id = {s}
            ),
            joined AS (
                SELECT
                    tc.src_system_id, tc.bet_ticket_id, tc.results_id, tc.cod_results, tc.cod_bet_leg_types,
                    tc.initial_multiplier, tc.settlement_multiplier, tc.settlement_status,
                    tc.number_of_leg_combinations, tc.bet_ticket_type_id,
                    tc.total_initial_multiplier, tc.total_settlement_multiplier,
                    tps.transactions_local_creation_date,
                    tps.open_stakes, tps.won_stakes, tps.lost_stakes, tps.cancelled_stakes,
                    tps.won_amount, tps.bonus_amount, tps.cancelled_amount, tps.tax1_amount, tps.tax2_amount
                FROM agregadas tps
                INNER JOIN leg_stats tc
                    ON tps.bet_ticket_id = tc.bet_ticket_id AND tps.src_system_id = tc.src_system_id
            )
            SELECT
                src_system_id, bet_ticket_id, results_id, cod_results, cod_bet_leg_types,
                transactions_local_creation_date, bet_ticket_type_id, number_of_leg_combinations,
                settlement_status,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(open_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(open_stakes * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS open_stakes,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(lost_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(lost_stakes * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS lost_stakes,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(cancelled_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(cancelled_stakes * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS cancelled_stakes,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(won_stakes / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_settlement_multiplier > 0 THEN ROUND(won_stakes * (settlement_multiplier / total_settlement_multiplier), 6) ELSE 0.0 END
                END AS won_stakes,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(won_amount / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_settlement_multiplier > 0 THEN ROUND(won_amount * (settlement_multiplier / total_settlement_multiplier), 6) ELSE 0.0 END
                END AS won_amount,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(bonus_amount / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(bonus_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS bonus_amount,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(cancelled_amount / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(cancelled_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS cancelled_amount,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(tax1_amount / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(tax1_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS tax1_amount,
                CASE WHEN bet_ticket_type_id IN (1, 3) THEN
                         CASE WHEN number_of_leg_combinations > 0 THEN ROUND(tax2_amount / number_of_leg_combinations, 6) ELSE 0.0 END
                     ELSE
                         CASE WHEN total_initial_multiplier > 0 THEN ROUND(tax2_amount * (initial_multiplier / total_initial_multiplier), 6) ELSE 0.0 END
                END AS tax2_amount
            FROM joined
        """)
        _exp_tmp_tables.append(_T_EXP_TMP)

        _join_exp = (
            f"e.src_system_id IS NOT DISTINCT FROM d.src_system_id "
            f"AND e.bet_ticket_id IS NOT DISTINCT FROM d.bet_ticket_id "
            f"AND e.results_id IS NOT DISTINCT FROM d.results_id "
            f"AND e.cod_results IS NOT DISTINCT FROM d.cod_results "
            f"AND e.transactions_local_creation_date IS NOT DISTINCT FROM d.transactions_local_creation_date"
        )
        _pk_exp  = "e.src_system_id, e.bet_ticket_id, e.results_id, e.cod_results, e.transactions_local_creation_date"
        _pk_dest = "d.src_system_id, d.bet_ticket_id, d.results_id, d.cod_results, d.transactions_local_creation_date"

        # --- 1. VOLUMETRIA ---
        print("    1. Volumetria")
        df1 = spark.sql(f"""
            WITH
            o  AS (SELECT COUNT(*) c FROM {_T_EXP_TMP} e),
            d  AS (SELECT COUNT(*) c FROM {t} d),
            so AS (SELECT COUNT(*) c FROM {_T_EXP_TMP} e
                   WHERE NOT EXISTS(SELECT 1 FROM {t} d WHERE {_join_exp})),
            sd AS (SELECT COUNT(*) c FROM {t} d
                   WHERE NOT EXISTS(SELECT 1 FROM {_T_EXP_TMP} e WHERE {_join_exp}))
            SELECT '{n}' licencia, '{fi}' fi, '{ff}' ff,
                   o.c orig_esperado, d.c dest,
                   o.c - so.c match,
                   so.c solo_orig, sd.c solo_dest,
                   ROUND(so.c * 100.0 / NULLIF(o.c, 0), 2) AS pct_solo_orig,
                   ROUND(sd.c * 100.0 / NULLIF(d.c, 0), 2) AS pct_solo_dest
            FROM o, d, so, sd
        """)
        #display(df1)
        reporte.add_volumetria(n, df1)

        # --- 2. SUMATORIOS NUMERICOS (sobre PKs coincidentes) ---
        print("    2. Sumatorios numericos")
        df2 = spark.sql(f"""
            WITH m AS (
                SELECT CAST(e.open_stakes      AS DECIMAL(38,6)) AS o1, CAST(d.open_stakes      AS DECIMAL(38,6)) AS d1,
                       CAST(e.won_stakes       AS DECIMAL(38,6)) AS o2, CAST(d.won_stakes       AS DECIMAL(38,6)) AS d2,
                       CAST(e.lost_stakes      AS DECIMAL(38,6)) AS o3, CAST(d.lost_stakes      AS DECIMAL(38,6)) AS d3,
                       CAST(e.cancelled_stakes AS DECIMAL(38,6)) AS o4, CAST(d.cancelled_stakes AS DECIMAL(38,6)) AS d4,
                       CAST(e.won_amount       AS DECIMAL(38,6)) AS o5, CAST(d.won_amount       AS DECIMAL(38,6)) AS d5,
                       CAST(e.tax1_amount      AS DECIMAL(38,6)) AS o6, CAST(d.tax1_amount      AS DECIMAL(38,6)) AS d6,
                       CAST(e.tax2_amount      AS DECIMAL(38,6)) AS o7, CAST(d.tax2_amount      AS DECIMAL(38,6)) AS d7
                FROM {_T_EXP_TMP} e
                INNER JOIN {t} d ON {_join_exp}
            )
            SELECT '{n}' lic, '{fi}' fi, '{ff}' ff,
                   'open_stakes' campo, 'open_stakes' campo_dest,
                   ROUND(SUM(o1), 2) s_orig, ROUND(SUM(d1), 2) s_dest, ROUND(SUM(o1) - SUM(d1), 2) diff FROM m
            UNION ALL SELECT '{n}', '{fi}', '{ff}', 'won_stakes', 'won_stakes',
                   ROUND(SUM(o2), 2), ROUND(SUM(d2), 2), ROUND(SUM(o2) - SUM(d2), 2) FROM m
            UNION ALL SELECT '{n}', '{fi}', '{ff}', 'lost_stakes', 'lost_stakes',
                   ROUND(SUM(o3), 2), ROUND(SUM(d3), 2), ROUND(SUM(o3) - SUM(d3), 2) FROM m
            UNION ALL SELECT '{n}', '{fi}', '{ff}', 'cancelled_stakes', 'cancelled_stakes',
                   ROUND(SUM(o4), 2), ROUND(SUM(d4), 2), ROUND(SUM(o4) - SUM(d4), 2) FROM m
            UNION ALL SELECT '{n}', '{fi}', '{ff}', 'won_amount', 'won_amount',
                   ROUND(SUM(o5), 2), ROUND(SUM(d5), 2), ROUND(SUM(o5) - SUM(d5), 2) FROM m
            UNION ALL SELECT '{n}', '{fi}', '{ff}', 'tax1_amount', 'tax1_amount',
                   ROUND(SUM(o6), 2), ROUND(SUM(d6), 2), ROUND(SUM(o6) - SUM(d6), 2) FROM m
            UNION ALL SELECT '{n}', '{fi}', '{ff}', 'tax2_amount', 'tax2_amount',
                   ROUND(SUM(o7), 2), ROUND(SUM(d7), 2), ROUND(SUM(o7) - SUM(d7), 2) FROM m
        """)
        # display(df2)
        reporte.add_sumarios(n, df2)

        # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE NUMERICO ---
        print("    2b. Muestras por campo con descuadre")
        for _, _row in df2.toPandas().iterrows():
            if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
                _co, _cd = _CAMPO_SQL[_row["campo"]]
                _df_s = spark.sql(f"""
                    SELECT e.bet_ticket_id id_ticket, e.results_id, e.cod_results,
                           e.cod_bet_leg_types, e.transactions_local_creation_date end_date,
                           CAST(e.{_co} AS DECIMAL(38,6)) val_origen,
                           CAST(d.{_cd} AS DECIMAL(38,6)) val_destino,
                           ROUND(CAST(e.{_co} AS DECIMAL(38,6)) - CAST(d.{_cd} AS DECIMAL(38,6)), 6) diferencia
                    FROM {_T_EXP_TMP} e
                    INNER JOIN {t} d ON {_join_exp}
                    WHERE ABS(CAST(e.{_co} AS DECIMAL(38,6)) - CAST(d.{_cd} AS DECIMAL(38,6))) > 0.01
                    ORDER BY diferencia DESC NULLS LAST
                    LIMIT 5
                """)
                reporte.add_sumario_muestra(n, _row["campo"], _df_s)

        # --- 3. PKs DUPLICADAS ---
        print("    3. PKs duplicadas")
        df3 = spark.sql(f"""
            WITH do AS (SELECT COUNT(1) c FROM (
                    SELECT {_pk_exp}
                    FROM {_T_EXP_TMP} e
                    GROUP BY {_pk_exp}
                    HAVING COUNT(1) > 1)),
            dd AS (SELECT COUNT(1) c FROM (
                    SELECT {_pk_dest}
                    FROM {t} d
                    GROUP BY {_pk_dest}
                    HAVING COUNT(1) > 1))
            SELECT '{n}' lic, '{fi}' fi, '{ff}' ff, do.c dup_orig, dd.c dup_dest FROM do, dd
        """)
        # display(df3)
        reporte.add_duplicados(n, df3)

        # --- 4. MUESTRA SOLO EN ORIGEN ---
        print("    4. Muestra solo en origen")
        df4 = spark.sql(f"""
            SELECT e.bet_ticket_id id_ticket, e.bet_ticket_type_id, e.results_id,
                   e.cod_results, e.cod_bet_leg_types,
                   e.transactions_local_creation_date end_date, e.settlement_status,
                   e.open_stakes, e.won_amount
            FROM {_T_EXP_TMP} e
            WHERE NOT EXISTS(SELECT 1 FROM {t} d WHERE {_join_exp})
            LIMIT 20
        """)
        reporte.add_muestra_orig(n, df4)

        # --- 5. MUESTRA SOLO EN DESTINO ---
        print("    5. Muestra solo en destino")
        df5 = spark.sql(f"""
            SELECT d.bet_ticket_id, d.results_id, d.cod_results, d.cod_bet_leg_types,
                   d.transactions_local_creation_date, d.settlement_status,
                   d.open_stakes, d.won_amount, d.bet_ticket_creation_date
            FROM {t} d
            WHERE NOT EXISTS(SELECT 1 FROM {_T_EXP_TMP} e WHERE {_join_exp})
            LIMIT 20
        """)
        reporte.add_muestra_dest(n, df5)

        # # --- 6. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
        # # 9 campos: settlement_status, bet_ticket_type_id +
        # #           open_stakes, won_stakes, lost_stakes, cancelled_stakes, won_amount, tax1_amount, tax2_amount
        # print("    6. Hash comparativo")
        # df6_matched = spark.sql(f"""
        #     SELECT e.bet_ticket_id id_ticket, e.results_id, e.cod_results,
        #            e.cod_bet_leg_types, e.transactions_local_creation_date end_date,
        #         sha2(concat_ws('|',
        #             coalesce(cast(e.settlement_status  as string), ''),
        #             coalesce(cast(e.bet_ticket_type_id as string), ''),
        #             coalesce(cast(cast(e.open_stakes      as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(e.won_stakes       as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(e.lost_stakes      as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(e.cancelled_stakes as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(e.won_amount       as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(e.tax1_amount      as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(e.tax2_amount      as decimal(38,6)) as string), '')
        #         ), 256) AS hash_origen,
        #         sha2(concat_ws('|',
        #             coalesce(cast(d.settlement_status  as string), ''),
        #             coalesce(cast(d.bet_ticket_type_id as string), ''),
        #             coalesce(cast(cast(d.open_stakes       as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(d.won_stakes        as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(d.lost_stakes       as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(d.cancelled_stakes  as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(d.won_amount        as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(d.tax1_amount       as decimal(38,6)) as string), ''),
        #             coalesce(cast(cast(d.tax2_amount       as decimal(38,6)) as string), '')
        #         ), 256) AS hash_destino
        #     FROM {_T_EXP_TMP} e
        #     INNER JOIN {t} d ON {_join_exp}
        # """)
        # df6_matched.cache()
        # df6_matched.createOrReplaceTempView("v_matched")

        # df6 = spark.sql(f"""
        #     SELECT '{n}' licencia, '{fi}' fi, '{ff}' ff,
        #            COUNT(1) total_pks,
        #            SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
        #            SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto
        #     FROM v_matched""")
        # display(df6)
        # reporte.add_hash(n, df6)

        # # --- 6b. MUESTRA TICKETS CON HASH DISTINTO (max 50 por licencia) ---
        # print("    6b. Muestra tickets hash distinto")
        # df6b = spark.sql("""
        #     SELECT id_ticket, results_id, cod_results, cod_bet_leg_types, end_date,
        #            hash_origen, hash_destino
        #     FROM v_matched
        #     WHERE hash_origen != hash_destino
        #     ORDER BY id_ticket
        #     LIMIT 50""")
        # display(df6b)
        # reporte.add_hash_muestra(n, df6b)
        # df6_matched.unpersist()

    reporte.cerrar_intervalo()
    print(f"    ⏸️ Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    import time
    time.sleep(_PAUSA_SEG)
    for _dest_tmp in _dest_tmp_tables:
        spark.sql(f"DROP TABLE IF EXISTS {_dest_tmp}")
    for _exp_tmp in _exp_tmp_tables:
        spark.sql(f"DROP TABLE IF EXISTS {_exp_tmp}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML

# COMMAND ----------

from datetime import datetime as _dt
_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/sport_bet_leg_transactions_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
