# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA BGT Sports Bet Leg Tickets
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen por nodo | 5-Solo destino por nodo | 6-Nodos TEST

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

mapeo_origen_destino = {
    "Sistema":                "src_system_id",
    "IdTicket":               "bet_ticket_id",
    "Ticket_PIN":             "bet_ticket_pin",
    "FechaEmision":           "bet_ticket_local_creation_date",
    "FechaEmisionSubkey":     "bet_ticket_local_creation_date_subkey",
    "X":                      "bet_ticket_x",
    "Y":                      "bet_ticket_y",
    "NumeroApuestasUnitarias":"qty_single_bet",
    "CodResults":             "cod_results",
    "IdResults":              "results_id",
    "Lineas":                 "bet_ticket_line",
    "Selecciones":            "bet_ticket_selection",
    "CodBetLegTypes":         "cod_bet_leg_types",
    "ImporteApostadoTicket":  "bet_ticket_amount",
    "MultiplicadorInicial":   "initial_multiplier",
    "MultiplicadorResolucion":"settlement_multiplier",
    "FechaResolucion":        "settled_date",
    "CodProducto":            "cod_product",
    "CodSubproducto":         "cod_subproduct",
    "CodTipoPata":            "cod_combined_leg_type",
    "Status":                 "cod_status",
    "BankLegs":               "is_bank",
    "CodCustom":              "cod_custom",
    "IsPayBack":              "is_payback",
    "Combinada":              "is_combined",
    "TipoComplejidadPata":    "complexity_leg_type",
    "CodNodo":                "bgt_nodes_id",
    "CodNodoReasignado":      "bgt_reassigned_nodes_id",
    "CodTipoMercado":         "cod_market_type",
    "GameName":               "game",
    "GameShortName":          "game_short_name",
    "CodEvento":              "cod_event",
    "EventName":              "event",
    "CodCountry":             "cod_country",
    "CountryName":            "country",
    "CodSports":              "cod_sport",
    "SportsName":             "sport",
    "CodLeague":              "cod_league",
    "LeagueName":             "league",
    "EnDirecto":              "is_live",
    "Pronostico":             "forecast",
    "EventStartDate":         "event_start_date",
    "MultiplicadorOriginal":  "original_multiplier",
    "CodGame":                "cod_game",
}
PKs_orig = ["Sistema", "IdResults", "CodBetLegTypes", "CodProducto", "CodSubproducto"]
PKs_dest = ["src_system_id", "results_id", "cod_bet_leg_types", "cod_product", "cod_subproduct"]

licencias = [
    {"nombre": "Victoria", "sistema": "2", "tbl": "pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_victoria"},
    {"nombre": "Valencia", "sistema": "1", "tbl": "pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_valencia"},
    {"nombre": "Madrid",   "sistema": "3", "tbl": "pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_madrid"},
]
FI_GLOBAL  = "2022-01-01"
FF_GLOBAL  = "2026-06-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/bgt/sport_bet_leg_tickets"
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
T_ORIG       = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecerapata"
T_NODOS      = "pr_silver_staging.bgt.active_nodes_bgt"
T_NODOS_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos"
_CAMPO_SQL = {
    "ImporteApostadoTicket":   ("ImporteApostadoTicket",   "bet_ticket_amount"),
    "MultiplicadorInicial":    ("MultiplicadorInicial",    "initial_multiplier"),
    "MultiplicadorResolucion": ("MultiplicadorResolucion", "settlement_multiplier"),
    "MultiplicadorOriginal":   ("MultiplicadorOriginal",   "original_multiplier"),
    "Lineas":                  ("Lineas",                  "bet_ticket_line"),
    "NumeroApuestasUnitarias": ("NumeroApuestasUnitarias", "qty_single_bet"),
}
print("Configuracion OK. Licencias:", [l["nombre"] for l in licencias], "| Intervalos:", len(intervalos), f"({FI_GLOBAL}→{FF_GLOBAL})")

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_bgt_leg.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(
        _CKPT_PATH,
        titulo="QA BGT Sports Bet Leg Tickets",
        tabla="pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_*",
    ) or
    QaHtmlReport(
        titulo="QA BGT Sports Bet Leg Tickets",
        tabla="pr_silver_staging.bgt.bgt_sports_bet_leg_tickets_*",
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
    print(f"\n{'='*70}\nINTERVALO: {fi} → {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    _ym = fi[:7].replace("-", "_")
    _T_ORIG_TMP = f"qa_silver_staging.etl.qa_bgt_sport_bet_leg_tickets_lhf_{_ym}"
    print(f"    Materializando tabla temporal origen...")
    _T_ORIG_SRC = T_ORIG
    spark.sql(f"CREATE OR REPLACE TABLE {_T_ORIG_TMP} AS SELECT * FROM {_T_ORIG_SRC} WHERE FechaEmision >= '{fi}' AND FechaEmision < '{ff}'")
    _dest_tmp_tables = []

    for lic in licencias:
        n, s, t_real = lic["nombre"], lic["sistema"], lic["tbl"]
        print(f"\n  -- {n} (sistema={s}) --")

        _T_DEST_TMP = f"qa_silver_staging.etl.qa_bgt_sport_bet_leg_tickets_dbx_{n.lower()}_{_ym}"
        print(f"    Materializando tabla temporal destino ({n})...")
        spark.sql(f"CREATE OR REPLACE TABLE {_T_DEST_TMP} AS SELECT * FROM {t_real} WHERE bet_ticket_local_creation_date >= '{fi}' AND bet_ticket_local_creation_date < '{ff}'")
        _dest_tmp_tables.append(_T_DEST_TMP)
        t = _T_DEST_TMP

        vn = (f"vn AS (SELECT DISTINCT bgt_nodes_id FROM {T_NODOS} "
              f"WHERE src_system_id={s} AND is_test=false "
              f"AND EXISTS(SELECT 1 FROM {_T_ORIG_TMP} x "
              f"WHERE x.CodNodo=bgt_nodes_id AND x.Sistema='{s}'))")

        # --- 1. VOLUMETRIA ---
        print("    1. Volumetria")
        df1 = spark.sql(f"""
            WITH {vn},
            o AS (SELECT COUNT(*) c FROM {_T_ORIG_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                  WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'),
            d AS (SELECT COUNT(*) c FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
                  WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'),
            m AS (SELECT COUNT(*) c FROM {_T_ORIG_TMP} tc
                  INNER JOIN {t} v
                      ON  tc.Sistema        = v.src_system_id
                      AND tc.IdResults      = v.results_id
                      AND tc.CodBetLegTypes = v.cod_bet_leg_types
                      AND tc.CodProducto    = v.cod_product
                      AND tc.CodSubproducto = v.cod_subproduct
                  INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                  WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                    AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}')
            SELECT '{n}' licencia,'{fi}' fi,'{ff}' ff,
                   o.c orig,d.c dest,m.c match,o.c-m.c solo_orig,d.c-m.c solo_dest FROM o,d,m""")
        display(df1)
        reporte.add_volumetria(n, df1)

        # --- 1b. VOLUMETRIA TEMPORAL (por año/mes) ---
        print("    1b. Volumetria temporal")
        df_vt = spark.sql(f"""
            WITH {vn},
            orig_ym AS (
                SELECT YEAR(tc.FechaEmision) anno, MONTH(tc.FechaEmision) mes, COUNT(*) cnt_orig
                FROM {_T_ORIG_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                GROUP BY YEAR(tc.FechaEmision), MONTH(tc.FechaEmision)
            ),
            dest_ym AS (
                SELECT YEAR(v.bet_ticket_local_creation_date) anno,
                       MONTH(v.bet_ticket_local_creation_date) mes, COUNT(*) cnt_dest
                FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
                WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
                GROUP BY YEAR(v.bet_ticket_local_creation_date), MONTH(v.bet_ticket_local_creation_date)
            )
            SELECT COALESCE(o.anno,d.anno) anno, COALESCE(o.mes,d.mes) mes,
                   COALESCE(o.cnt_orig,0) cnt_orig, COALESCE(d.cnt_dest,0) cnt_dest,
                   COALESCE(o.cnt_orig,0)-COALESCE(d.cnt_dest,0) diff
            FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
            ORDER BY anno, mes""")
        reporte.add_vol_temporal(n, df_vt)

        # --- 1c. MUESTRAS TEMPORALES (TOP 5 por año/mes con descuadre) ---
        print("    1c. Muestras temporales solo en origen")
        df_vts_o = spark.sql(f"""
            WITH {vn},
            ranked AS (
                SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
                       tc.CodBetLegTypes cod_bet_leg_types,
                       tc.CodProducto cod_product, tc.CodSubproducto cod_subproduct,
                       tc.CodNodo bgt_nodes_id, tc.FechaEmision fecha_emision,
                       YEAR(tc.FechaEmision) anno, MONTH(tc.FechaEmision) mes,
                       ROW_NUMBER() OVER (PARTITION BY YEAR(tc.FechaEmision), MONTH(tc.FechaEmision)
                                          ORDER BY tc.IdTicket) rn
                FROM {_T_ORIG_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                  AND NOT EXISTS(SELECT 1 FROM {t} v
                                 WHERE v.src_system_id    = tc.Sistema
                                   AND v.results_id       = tc.IdResults
                                   AND v.cod_bet_leg_types= tc.CodBetLegTypes
                                   AND v.cod_product      = tc.CodProducto
                                   AND v.cod_subproduct   = tc.CodSubproducto
                                   AND v.bet_ticket_local_creation_date>='{fi}'
                                   AND v.bet_ticket_local_creation_date<'{ff}')
            )
            SELECT id_ticket, id_results, cod_bet_leg_types, cod_product, cod_subproduct,
                   bgt_nodes_id, fecha_emision, anno, mes
            FROM ranked WHERE rn<=5 ORDER BY anno, mes""")
        reporte.add_vt_muestras_orig(n, df_vts_o)

        print("    1c. Muestras temporales solo en destino")
        df_vts_d = spark.sql(f"""
            WITH {vn},
            ranked AS (
                SELECT v.bet_ticket_id, v.results_id, v.cod_bet_leg_types,
                       v.cod_product, v.cod_subproduct,
                       v.bgt_nodes_id, v.bet_ticket_local_creation_date fecha_emision,
                       YEAR(v.bet_ticket_local_creation_date) anno,
                       MONTH(v.bet_ticket_local_creation_date) mes,
                       ROW_NUMBER() OVER (PARTITION BY YEAR(v.bet_ticket_local_creation_date),
                                          MONTH(v.bet_ticket_local_creation_date)
                                          ORDER BY v.bet_ticket_id) rn
                FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
                WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
                  AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} tc
                                 WHERE tc.Sistema        = v.src_system_id
                                   AND tc.IdResults      = v.results_id
                                   AND tc.CodBetLegTypes = v.cod_bet_leg_types
                                   AND tc.CodProducto    = v.cod_product
                                   AND tc.CodSubproducto = v.cod_subproduct
                                   AND tc.Sistema='{s}'
                                   AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}')
            )
            SELECT bet_ticket_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct,
                   bgt_nodes_id, fecha_emision, anno, mes
            FROM ranked WHERE rn<=5 ORDER BY anno, mes""")
        reporte.add_vt_muestras_dest(n, df_vts_d)

        # --- 2. SUMATORIOS NUMERICOS (sobre PKs coincidentes) ---
        print("    2. Sumatorios numericos")
        df2 = spark.sql(f"""
            WITH m AS (
                SELECT
                    CAST(tc.ImporteApostadoTicket   AS DECIMAL(38,6)) o1, CAST(v.bet_ticket_amount    AS DECIMAL(38,6)) d1,
                    CAST(tc.MultiplicadorInicial    AS DECIMAL(38,6)) o2, CAST(v.initial_multiplier   AS DECIMAL(38,6)) d2,
                    CAST(tc.MultiplicadorResolucion AS DECIMAL(38,6)) o3, CAST(v.settlement_multiplier AS DECIMAL(38,6)) d3,
                    CAST(tc.MultiplicadorOriginal   AS DECIMAL(38,6)) o4, CAST(v.original_multiplier  AS DECIMAL(38,6)) d4,
                    CAST(tc.Lineas                  AS DECIMAL(38,6)) o5, CAST(v.bet_ticket_line       AS DECIMAL(38,6)) d5,
                    CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6)) o6, CAST(v.qty_single_bet        AS DECIMAL(38,6)) d6
                FROM {_T_ORIG_TMP} tc
                INNER JOIN {t} v
                    ON  tc.Sistema        = v.src_system_id
                    AND tc.IdResults      = v.results_id
                    AND tc.CodBetLegTypes = v.cod_bet_leg_types
                    AND tc.CodProducto    = v.cod_product
                    AND tc.CodSubproducto = v.cod_subproduct
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                  AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}')
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff,'ImporteApostadoTicket' campo,'bet_ticket_amount' campo_dest,
                   ROUND(SUM(o1),2) s_orig,ROUND(SUM(d1),2) s_dest,ROUND(SUM(o1)-SUM(d1),2) diff FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','MultiplicadorInicial','initial_multiplier',ROUND(SUM(o2),2),ROUND(SUM(d2),2),ROUND(SUM(o2)-SUM(d2),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','MultiplicadorResolucion','settlement_multiplier',ROUND(SUM(o3),2),ROUND(SUM(d3),2),ROUND(SUM(o3)-SUM(d3),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','MultiplicadorOriginal','original_multiplier',ROUND(SUM(o4),2),ROUND(SUM(d4),2),ROUND(SUM(o4)-SUM(d4),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','Lineas','bet_ticket_line',ROUND(SUM(o5),2),ROUND(SUM(d5),2),ROUND(SUM(o5)-SUM(d5),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','NumeroApuestasUnitarias','qty_single_bet',ROUND(SUM(o6),2),ROUND(SUM(d6),2),ROUND(SUM(o6)-SUM(d6),2) FROM m""")
        display(df2)
        reporte.add_sumarios(n, df2)

        # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE NUMERICO ---
        print("    2b. Muestras por campo con descuadre")
        for _, _row in df2.toPandas().iterrows():
            if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
                _co, _cd = _CAMPO_SQL[_row["campo"]]
                _df_s = spark.sql(f"""
                    SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
                           tc.CodBetLegTypes cod_bet_leg_types,
                           tc.CodNodo bgt_nodes_id, tc.FechaEmision fecha_emision,
                           CAST(tc.{_co} AS DECIMAL(38,6)) val_origen,
                           CAST(v.{_cd}  AS DECIMAL(38,6)) val_destino,
                           ROUND(CAST(tc.{_co} AS DECIMAL(38,6))
                                 -CAST(v.{_cd}  AS DECIMAL(38,6)),6) diferencia
                    FROM {_T_ORIG_TMP} tc
                    INNER JOIN {t} v
                        ON  tc.Sistema        = v.src_system_id
                        AND tc.IdResults      = v.results_id
                        AND tc.CodBetLegTypes = v.cod_bet_leg_types
                        AND tc.CodProducto    = v.cod_product
                        AND tc.CodSubproducto = v.cod_subproduct
                    WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                      AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
                      AND (
                          CAST(tc.{_co} AS DECIMAL(38,6)) != CAST(v.{_cd} AS DECIMAL(38,6))
                          OR (tc.{_co} IS NOT NULL AND v.{_cd} IS NULL)
                          OR (tc.{_co} IS NULL     AND v.{_cd} IS NOT NULL)
                      )
                    ORDER BY diferencia DESC NULLS LAST
                    LIMIT 5""")
                reporte.add_sumario_muestra(n, _row["campo"], _df_s)

        # --- 3. PKs DUPLICADAS ---
        print("    3. PKs duplicadas")
        df3 = spark.sql(f"""
            WITH do AS (SELECT COUNT(1) c FROM (
                    SELECT Sistema, IdResults, CodBetLegTypes, CodProducto, CodSubproducto
                    FROM {_T_ORIG_TMP}
                    WHERE Sistema='{s}' AND FechaEmision>='{fi}' AND FechaEmision<'{ff}'
                    GROUP BY Sistema, IdResults, CodBetLegTypes, CodProducto, CodSubproducto
                    HAVING COUNT(1)>1)),
            dd AS (SELECT COUNT(1) c FROM (
                    SELECT src_system_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct
                    FROM {t}
                    WHERE bet_ticket_local_creation_date>='{fi}' AND bet_ticket_local_creation_date<'{ff}'
                    GROUP BY src_system_id, results_id, cod_bet_leg_types, cod_product, cod_subproduct
                    HAVING COUNT(1)>1))
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff,do.c dup_orig,dd.c dup_dest FROM do,dd""")
        display(df3)
        reporte.add_duplicados(n, df3)

        # --- 4. SOLO EN ORIGEN POR NODO ---
        print("    4. Solo en origen por nodo")
        df4 = spark.sql(f"""
            WITH {vn}
            SELECT tc.CodNodo bgt_nodes_id,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   COUNT(1) solo_orig_count,
                   MIN(tc.FechaEmision) min_fecha, MAX(tc.FechaEmision) max_fecha
            FROM {_T_ORIG_TMP} tc
            INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
            LEFT  JOIN {T_NODOS_ORIG} no ON tc.CodNodo=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            LEFT  JOIN {T_NODOS} nd ON tc.CodNodo=nd.bgt_nodes_id AND nd.src_system_id={s}
            WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {t} v
                             WHERE v.src_system_id    = tc.Sistema
                               AND v.results_id       = tc.IdResults
                               AND v.cod_bet_leg_types= tc.CodBetLegTypes
                               AND v.cod_product      = tc.CodProducto
                               AND v.cod_subproduct   = tc.CodSubproducto
                               AND v.bet_ticket_local_creation_date>='{fi}'
                               AND v.bet_ticket_local_creation_date<'{ff}')
            GROUP BY tc.CodNodo, no.n_Name, no.IsTest, nd.bgt_node_name, nd.is_test
            ORDER BY solo_orig_count DESC""")
        display(df4)
        reporte.add_nodos_solo_orig(n, df4)

        # --- 4b. MUESTRA PATAS SOLO EN ORIGEN ---
        print("    4b. Muestra patas solo en origen")
        df4b = spark.sql(f"""
            WITH {vn}
            SELECT tc.IdTicket id_ticket, tc.IdResults id_results,
                   tc.CodBetLegTypes cod_bet_leg_types,
                   tc.CodProducto cod_product, tc.CodSubproducto cod_subproduct,
                   tc.Sistema src_system_id, tc.CodNodo bgt_nodes_id,
                   tc.FechaEmision fecha_emision,
                   ROUND(tc.ImporteApostadoTicket, 2) importe_apostado,
                   tc.Status status
            FROM {_T_ORIG_TMP} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
            WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {t} v
                             WHERE v.src_system_id    = tc.Sistema
                               AND v.results_id       = tc.IdResults
                               AND v.cod_bet_leg_types= tc.CodBetLegTypes
                               AND v.cod_product      = tc.CodProducto
                               AND v.cod_subproduct   = tc.CodSubproducto
                               AND v.bet_ticket_local_creation_date>='{fi}'
                               AND v.bet_ticket_local_creation_date<'{ff}')
            LIMIT 20""")
        reporte.add_muestra_orig(n, df4b)

        # --- 5. SOLO EN DESTINO POR NODO ---
        print("    5. Solo en destino por nodo")
        df5 = spark.sql(f"""
            WITH {vn}
            SELECT v.bgt_nodes_id,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   COUNT(1) solo_dest_count,
                   MIN(v.bet_ticket_local_creation_date) min_fecha,
                   MAX(v.bet_ticket_local_creation_date) max_fecha
            FROM {t} v
            INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
            LEFT  JOIN {T_NODOS} nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={s}
            LEFT  JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} tc
                             WHERE tc.Sistema        = v.src_system_id
                               AND tc.IdResults      = v.results_id
                               AND tc.CodBetLegTypes = v.cod_bet_leg_types
                               AND tc.CodProducto    = v.cod_product
                               AND tc.CodSubproducto = v.cod_subproduct
                               AND tc.Sistema='{s}'
                               AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}')
            GROUP BY v.bgt_nodes_id, nd.bgt_node_name, nd.is_test, no.n_Name, no.IsTest
            ORDER BY solo_dest_count DESC""")
        display(df5)
        reporte.add_nodos_solo_dest(n, df5)

        # --- 5b. MUESTRA PATAS SOLO EN DESTINO ---
        print("    5b. Muestra patas solo en destino")
        df5b = spark.sql(f"""
            WITH {vn}
            SELECT v.bet_ticket_id, v.results_id, v.cod_bet_leg_types,
                   v.cod_product, v.cod_subproduct,
                   v.src_system_id, v.bgt_nodes_id,
                   v.bet_ticket_local_creation_date fecha_emision,
                   ROUND(v.bet_ticket_amount, 2) importe_apostado,
                   v.cod_status status
            FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
            WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} tc
                             WHERE tc.Sistema        = v.src_system_id
                               AND tc.IdResults      = v.results_id
                               AND tc.CodBetLegTypes = v.cod_bet_leg_types
                               AND tc.CodProducto    = v.cod_product
                               AND tc.CodSubproducto = v.cod_subproduct
                               AND tc.Sistema='{s}'
                               AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}')
            LIMIT 20""")
        reporte.add_muestra_dest(n, df5b)

        # --- 7. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
        # 13 campos con mapeo directo 1:1 LHF → destino
        #   Categorical:  Status→cod_status, CodTipoPata→cod_combined_leg_type, BankLegs→is_bank,
        #                 IsPayBack→is_payback, Combinada→is_combined, TipoComplejidadPata→complexity_leg_type,
        #                 EnDirecto→is_live
        #   Numerical:    ImporteApostadoTicket→bet_ticket_amount, MultiplicadorInicial→initial_multiplier,
        #                 MultiplicadorResolucion→settlement_multiplier, MultiplicadorOriginal→original_multiplier,
        #                 Lineas→bet_ticket_line, NumeroApuestasUnitarias→qty_single_bet
        print("    7. Hash comparativo")
        df7_matched = spark.sql(f"""
            SELECT tc.IdTicket id_ticket, tc.IdResults results_id,
                   tc.CodBetLegTypes cod_bet_leg_types,
                   tc.CodProducto cod_product, tc.CodSubproducto cod_subproduct,
                sha2(concat_ws('|',
                    coalesce(cast(tc.Status as string), ''),
                    coalesce(cast(tc.CodTipoPata as string), ''),
                    coalesce(cast(tc.BankLegs as string), ''),
                    coalesce(cast(tc.IsPayBack as string), ''),
                    coalesce(cast(tc.Combinada as string), ''),
                    coalesce(cast(tc.TipoComplejidadPata as string), ''),
                    coalesce(cast(tc.EnDirecto as string), ''),
                    coalesce(cast(cast(tc.ImporteApostadoTicket   as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(tc.MultiplicadorInicial    as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(tc.MultiplicadorResolucion as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(tc.MultiplicadorOriginal   as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(tc.Lineas                  as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(tc.NumeroApuestasUnitarias as decimal(38,6)) as string), '')
                ), 256) AS hash_origen,
                sha2(concat_ws('|',
                    coalesce(cast(v.cod_status           as string), ''),
                    coalesce(cast(v.cod_combined_leg_type as string), ''),
                    coalesce(cast(v.is_bank              as string), ''),
                    coalesce(cast(v.is_payback           as string), ''),
                    coalesce(cast(v.is_combined          as string), ''),
                    coalesce(cast(v.complexity_leg_type  as string), ''),
                    coalesce(cast(v.is_live              as string), ''),
                    coalesce(cast(cast(v.bet_ticket_amount      as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(v.initial_multiplier     as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(v.settlement_multiplier  as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(v.original_multiplier    as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(v.bet_ticket_line        as decimal(38,6)) as string), ''),
                    coalesce(cast(cast(v.qty_single_bet         as decimal(38,6)) as string), '')
                ), 256) AS hash_destino
            FROM {_T_ORIG_TMP} tc
            INNER JOIN {t} v
                ON  tc.Sistema        = v.src_system_id
                AND tc.IdResults      = v.results_id
                AND tc.CodBetLegTypes = v.cod_bet_leg_types
                AND tc.CodProducto    = v.cod_product
                AND tc.CodSubproducto = v.cod_subproduct
            WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
              AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        """)
        df7_matched.cache()
        df7_matched.createOrReplaceTempView("v_matched")

        df7 = spark.sql(f"""
            SELECT '{n}' licencia, '{fi}' fi, '{ff}' ff,
                   COUNT(1) total_pks,
                   SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
                   SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto
            FROM v_matched""")
        display(df7)
        reporte.add_hash(n, df7)

        # --- 7b. MUESTRA PATAS CON HASH DISTINTO (max 50 por licencia) ---
        print("    7b. Muestra patas hash distinto")
        df7b = spark.sql("""
            SELECT id_ticket, results_id, cod_bet_leg_types, cod_product, cod_subproduct,
                   hash_origen, hash_destino
            FROM v_matched
            WHERE hash_origen != hash_destino
            ORDER BY id_ticket
            LIMIT 50""")
        display(df7b)
        reporte.add_hash_muestra(n, df7b)
        df7_matched.unpersist()

    # --- 6. NODOS TEST EN DESTINO (3 licencias juntas) ---
    print("\n  -- 6. Nodos TEST en destino --")
    df6 = spark.sql(f"""
        SELECT 'Victoria' sistema,'{fi}' fi,'{ff}' ff,COUNT(1) patas_nodos_test
        FROM qa_silver_staging.bgt.bgt_sports_bet_leg_tickets_victoria v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=2
        WHERE an.is_test=true
          AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        UNION ALL
        SELECT 'Valencia','{fi}','{ff}',COUNT(1)
        FROM qa_silver_staging.bgt.bgt_sports_bet_leg_tickets_valencia v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=1
        WHERE an.is_test=true
          AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        UNION ALL
        SELECT 'Madrid','{fi}','{ff}',COUNT(1)
        FROM qa_silver_staging.bgt.bgt_sports_bet_leg_tickets_madrid v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=3
        WHERE an.is_test=true
          AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        ORDER BY sistema""")
    display(df6)
    reporte.add_nodos_test(df6)

    reporte.cerrar_intervalo()
    print(f"    ⏸️ Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    time.sleep(_PAUSA_SEG)
    spark.sql(f"DROP TABLE IF EXISTS {_T_ORIG_TMP}")
    for _dest_tmp in _dest_tmp_tables:
        spark.sql(f"DROP TABLE IF EXISTS {_dest_tmp}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML

# COMMAND ----------

from datetime import datetime as _dt
_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/sports_bet_leg_tickets_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
